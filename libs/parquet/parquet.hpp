// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once
// Ibex Parquet library — provides parquet::read() and parquet::write() for use in Ibex scripts.
//
// Reading:
//   extern fn parquet::read(path: String) -> DataFrame from "parquet.hpp";
//   let df = parquet::read("data/myfile.parquet");
//   // The local-only R package build accepts local paths only.
//   // The regular plugin additionally supports HTTPS and S3 paths.
//   let public = parquet::read("https://data.example.com/myfile.parquet");
//   let remote = parquet::read("s3://bucket/path/myfile.parquet?region=us-east-1");
//
// Writing:
//   extern fn parquet::write(df: DataFrame, path: String) -> Int from "parquet.hpp";
//   let rows = parquet::write(df, "data/out.parquet");
//
// Compile with: -I$(IBEX_ROOT)/libraries

// Arrow (and curl in the remote-capable build) eventually drags in <windows.h> on this platform
// (via winsock2.h). Without NOMINMAX its min/max macros clobber every
// std::numeric_limits<T>::max()-style call textually, which is exactly what
// breaks arrow/util/compression.h's own use of it -- must be defined before
// any of the includes below, whichever of them happens to pull windows.h in
// first.
#if defined(_WIN32)
#define NOMINMAX
#define WIN32_LEAN_AND_MEAN
#endif

#include <ibex/core/column.hpp>
#include <ibex/core/time.hpp>
#include <ibex/runtime/dataset_paths.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/row_order.hpp>
#include <ibex/runtime/safe_arith.hpp>
#include <ibex/runtime/table_format.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <array>
#include <arrow/api.h>
#include <arrow/filesystem/filesystem.h>
#include <arrow/util/config.h>
#include <charconv>
#if defined(ARROW_S3) && !defined(IBEX_ARROW_S3_MODULE_FILE) && !defined(IBEX_PARQUET_LOCAL_ONLY)
#include <arrow/filesystem/s3fs.h>
#endif
#include <arrow/io/api.h>
#include <arrow/ipc/writer.h>
#include <arrow/util/base64.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/formatting.h>
#include <atomic>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#if !defined(IBEX_PARQUET_LOCAL_ONLY)
#include <curl/curl.h>
#endif
#if defined(IBEX_ARROW_S3_MODULE_FILE)
#include <dlfcn.h>
#endif
#include <filesystem>
#include <future>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>
#include <parquet/arrow/writer.h>
#include <parquet/column_page.h>
#include <parquet/column_reader.h>
#include <parquet/column_writer.h>
#include <parquet/file_reader.h>
#include <parquet/file_writer.h>
#include <parquet/page_index.h>
#include <parquet/statistics.h>
#include <random>
#include <set>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>
#if !defined(_WIN32)
#include <sys/stat.h>
#endif

#if !defined(IBEX_PARQUET_LOCAL_ONLY)
#include "../common/curl_api.hpp"
#endif
#include "dictionary_policy.hpp"
#include "selection_check.hpp"
#include "stats_range.hpp"

namespace {

#if !defined(IBEX_PARQUET_LOCAL_ONLY)
inline auto is_s3_uri(std::string_view path) -> bool {
    return path.starts_with("s3://");
}

inline auto is_https_uri(std::string_view path) -> bool {
    return path.starts_with("https://");
}

inline void close_and_remove_temp(std::FILE* file, const std::string& path) {
    if (file != nullptr) {
        (void)std::fclose(file);
    }
    std::error_code ec;
    std::filesystem::remove(ibex::dataset::detail::to_path(path), ec);
}

// mkstemp() is POSIX-only; use stdio's "x" exclusive-create flag instead
// (a C11 addition MSVC's fopen and glibc's fopen both support), retrying
// under a random suffix on collision. Portable across POSIX and Windows
// without any #ifdef.
inline auto make_temp_parquet_file() -> std::pair<std::FILE*, std::string> {
    std::error_code ec;
    auto temp_dir = std::filesystem::temp_directory_path(ec);
    if (ec) {
        throw std::runtime_error("parquet::read: failed to locate temp directory: " + ec.message());
    }

    std::random_device rd;
    std::mt19937_64 rng(rd());
    for (int attempt = 0; attempt < 16; ++attempt) {
        std::ostringstream name;
        name << "ibex-parquet-" << std::hex << rng();
        const auto path = temp_dir / name.str();
        if (std::FILE* file = std::fopen(path.string().c_str(), "wbx")) {
            return {file, ibex::dataset::detail::to_text(path)};
        }
    }
    throw std::runtime_error("parquet::read: failed to create temp file: " +
                             std::string(std::strerror(errno)));
}

inline auto write_http_chunk(char* ptr, std::size_t size, std::size_t nmemb, void* userdata)
    -> std::size_t {
    return std::fwrite(ptr, size, nmemb, static_cast<std::FILE*>(userdata));
}

inline auto download_https_to_temp(std::string_view url) -> std::string {
    const auto& api = ibex::lazy_curl::curl_api("parquet::read");
    static const bool curl_initialized = [&api] {
        return api.global_init(CURL_GLOBAL_DEFAULT) == CURLE_OK;
    }();
    if (!curl_initialized) {
        throw std::runtime_error("parquet::read: failed to initialize HTTPS client");
    }

    auto [file, temp_path] = make_temp_parquet_file();
    CURL* curl = api.easy_init();
    if (curl == nullptr) {
        close_and_remove_temp(file, temp_path);
        throw std::runtime_error("parquet::read: failed to create HTTPS client");
    }

    std::string url_string{url};
    char error_buffer[CURL_ERROR_SIZE] = {};
    api.easy_setopt(curl, CURLOPT_URL, url_string.c_str());
    api.easy_setopt(curl, CURLOPT_ERRORBUFFER, error_buffer);
    api.easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_http_chunk);
    api.easy_setopt(curl, CURLOPT_WRITEDATA, file);
    api.easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    api.easy_setopt(curl, CURLOPT_FAILONERROR, 1L);
    api.easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
    api.easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 30L);
    api.easy_setopt(curl, CURLOPT_USERAGENT, "ibex-parquet/1");
    if (const char* ca_info = std::getenv("CURL_CA_BUNDLE");
        ca_info != nullptr && ca_info[0] != '\0') {
        api.easy_setopt(curl, CURLOPT_CAINFO, ca_info);
    } else if (const char* ssl_cert_file = std::getenv("SSL_CERT_FILE");
               ssl_cert_file != nullptr && ssl_cert_file[0] != '\0') {
        api.easy_setopt(curl, CURLOPT_CAINFO, ssl_cert_file);
    }

    const CURLcode rc = api.easy_perform(curl);
    long response_code = 0;
    api.easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &response_code);
    api.easy_cleanup(curl);

    const int close_result = std::fclose(file);
    file = nullptr;

    if (rc != CURLE_OK) {
        close_and_remove_temp(file, temp_path);
        std::string detail = error_buffer[0] != '\0' ? error_buffer : api.easy_strerror(rc);
        throw std::runtime_error("parquet::read: failed to download '" + url_string + "' (" +
                                 detail + ", HTTP " + std::to_string(response_code) + ")");
    }
    if (close_result != 0) {
        close_and_remove_temp(file, temp_path);
        throw std::runtime_error("parquet::read: failed to finish temp download for '" +
                                 url_string + "': " + std::strerror(errno));
    }

    return temp_path;
}
#endif

#if !defined(IBEX_PARQUET_LOCAL_ONLY)
/// Set when this code first opens an s3:// path. The shutdown hook reads it so
/// that a process which never touched S3 -- nearly every one -- does nothing
/// at exit, not even look for the module.
inline std::atomic<bool> s3_opened{false};
#endif

#if defined(IBEX_ARROW_S3_MODULE_FILE)
/// Where Arrow's S3 filesystem module lives: beside the libarrow this process
/// loaded, which is where the build and the install both put it.
inline auto s3_module_path() -> std::expected<std::filesystem::path, std::string> {
    Dl_info info{};
    if (dladdr(reinterpret_cast<const void*>(&arrow::fs::LoadFileSystemFactories), &info) == 0 ||
        info.dli_fname == nullptr) {
        return std::unexpected("cannot locate libarrow to find " IBEX_ARROW_S3_MODULE_FILE);
    }
    return std::filesystem::path(info.dli_fname).parent_path() / IBEX_ARROW_S3_MODULE_FILE;
}

/// Register Arrow's S3 filesystem, which this build keeps in a loadable module
/// beside libarrow rather than inside it: linking it put the bundled AWS SDK
/// and libcurl's dependency chain into every process start. Loaded the first
/// time an s3:// path is opened; `FileSystemFromUri` then resolves the scheme
/// as before. Throws (every time) if the module cannot be loaded.
inline void ensure_s3_filesystem_registered() {
    static const std::string error = []() -> std::string {
        const auto module = s3_module_path();
        if (!module) {
            return module.error();
        }
        const auto status = arrow::fs::LoadFileSystemFactories(module->string().c_str());
        if (!status.ok()) {
            return "failed to load the S3 filesystem module " + module->string() + " (" +
                   status.ToString() + ")";
        }
        return {};
    }();
    if (!error.empty()) {
        throw std::runtime_error("parquet::read: S3 support unavailable: " + error);
    }
}
#endif

#if !defined(IBEX_PARQUET_LOCAL_ONLY)
/// Shut Arrow's S3 subsystem down if this process started it. Arrow requires
/// FinalizeS3 once S3 is initialized, and calling it after static destruction
/// has begun is unsafe (GH-44071); left to Arrow's own static destructor it
/// warns "FinalizeS3 was not called even though S3 was initialized" and leaks
/// the client finalizer. `register_backend` hands this to the host's registry
/// as a shutdown hook, so it runs before `main` returns.
inline void finalize_s3_if_initialized() {
    if (!s3_opened.load(std::memory_order_acquire)) {
        return;
    }
#if defined(IBEX_ARROW_S3_MODULE_FILE)
    // The module exports the function under its C++ name; `RTLD_NOLOAD` only
    // finds it if it was loaded (a failed load leaves nothing to finalize).
    const auto module = s3_module_path();
    if (!module) {
        return;
    }
    void* handle = dlopen(module->string().c_str(), RTLD_NOW | RTLD_NOLOAD);
    if (handle == nullptr) {
        return;
    }
    using EnsureFinalized = arrow::Status (*)();
    if (auto* ensure_finalized =
            reinterpret_cast<EnsureFinalized>(dlsym(handle, "_ZN5arrow2fs17EnsureS3FinalizedEv"));
        ensure_finalized != nullptr) {
        (void)ensure_finalized();
    }
    dlclose(handle);  // balances RTLD_NOLOAD; the filesystem registry keeps it loaded
#elif defined(ARROW_S3)
    (void)arrow::fs::EnsureS3Finalized();
#endif
}
#endif

inline auto open_parquet_input(std::string_view path)
    -> std::shared_ptr<arrow::io::RandomAccessFile> {
    std::string path_string{path};
#if defined(IBEX_PARQUET_LOCAL_ONLY)
    if (path_string.find("://") != std::string::npos) {
        throw std::runtime_error("parquet::read: this build supports local files only: '" +
                                 path_string + "'");
    }
#else
    if (is_https_uri(path)) {
        auto temp_path = download_https_to_temp(path);
        auto input_result = arrow::io::ReadableFile::Open(temp_path);
        std::error_code remove_ec;
        std::filesystem::remove(ibex::dataset::detail::to_path(temp_path), remove_ec);
        if (!input_result.ok()) {
            throw std::runtime_error("parquet::read: failed to open downloaded '" + path_string +
                                     "' (" + input_result.status().ToString() + ")");
        }
        return input_result.ValueOrDie();
    }
    if (is_s3_uri(path)) {
        s3_opened.store(true, std::memory_order_release);
#if defined(IBEX_ARROW_S3_MODULE_FILE)
        ensure_s3_filesystem_registered();
#endif
        std::string object_path;
        auto fs_result = arrow::fs::FileSystemFromUri(path_string, &object_path);
        if (!fs_result.ok()) {
            throw std::runtime_error("parquet::read: failed to resolve object storage path '" +
                                     path_string + "' (" + fs_result.status().ToString() + ")");
        }

        auto input_result = fs_result.ValueOrDie()->OpenInputFile(object_path);
        if (!input_result.ok()) {
            throw std::runtime_error("parquet::read: failed to open '" + path_string + "' (" +
                                     input_result.status().ToString() + ")");
        }
        return input_result.ValueOrDie();
    }
#endif

    std::error_code ec;
    const bool exists = std::filesystem::exists(ibex::dataset::detail::to_path(path_string), ec);
    if (ec) {
        throw std::runtime_error("parquet::read: failed to inspect path '" + path_string +
                                 "': " + ec.message());
    }
    if (!exists) {
        throw std::runtime_error("parquet::read: file not found: '" + path_string + "'");
    }

    auto input_result = arrow::io::ReadableFile::Open(path_string);
    if (!input_result.ok()) {
        throw std::runtime_error("parquet::read: failed to open '" + path_string + "' (" +
                                 input_result.status().ToString() + ")");
    }
    return input_result.ValueOrDie();
}

/// Append one Arrow chunk's values to `out`, mapping each through `convert`.
///
/// Two things make this quicker than the per-row `push_back` it replaces. The
/// destination is sized once, so there is no per-element capacity check or size
/// bookkeeping to stop the compiler vectorizing. And the null test is hoisted
/// out of the loop: Arrow already knows a chunk's null count, and a Parquet
/// column with no nulls — the overwhelmingly common case, and every column in
/// TPC-H — then runs a straight branchless loop over a contiguous buffer.
///
/// A null reads as the zero value, which is what the previous per-row code did.
template <typename ArrowArray, typename Out, typename Convert>
inline void append_converted(const arrow::Array& array, std::vector<Out>& out, Convert convert) {
    const auto& typed = static_cast<const ArrowArray&>(array);
    const auto count = static_cast<std::size_t>(typed.length());
    const std::size_t base = out.size();
    out.resize(base + count);
    if (count == 0) {
        return;
    }

    Out* dst = out.data() + base;
    // Arrow offsets raw_values() by the array's own offset, so this stays
    // correct for a sliced chunk.
    const auto* src = typed.raw_values();

    if (typed.null_count() == 0) {
        for (std::size_t i = 0; i < count; ++i) {
            dst[i] = convert(src[i]);
        }
        return;
    }
    // Unlike `append_same_layout`, this keeps a per-row null check: `convert` does
    // arithmetic (a timestamp rescale multiplies), and Arrow's values buffer is
    // undefined at a null row, so converting one could overflow — which is UB.
    // Copying raw bytes cannot. The value it writes at a null slot is arbitrary;
    // nothing may read it.
    for (std::size_t i = 0; i < count; ++i) {
        dst[i] = typed.IsNull(static_cast<std::int64_t>(i)) ? Out{} : convert(src[i]);
    }
}

/// The same, for a chunk whose Arrow buffer already has the destination's exact
/// layout — `std::int64_t`, `double`, and the single-field `ibex::Date` /
/// `ibex::Timestamp` wrappers.
///
/// This copies straight from Arrow's buffer, which for a trivially copyable
/// element is one memmove. It runs over EVERY row, nulls included, and makes no
/// attempt to blank the null slots: Arrow leaves the values buffer undefined
/// where a row is null, and so do we. Nothing downstream may read a cell whose
/// validity bit is clear — the grouping key masks those slots out of its hash and
/// comparison rather than trusting a producer to have zeroed them. Copying
/// unconditionally keeps a null-bearing column on the same bulk path as a dense
/// one, with no per-row branch either way.
///
/// It deliberately does NOT go through `resize`: resize value-initializes the
/// new elements, so a resize-then-copy writes the destination twice, which is
/// enough to cancel out the gain over the per-row `push_back` this replaces.
template <typename ArrowArray, typename Out>
inline void append_same_layout(const arrow::Array& array, std::vector<Out>& out) {
    using Src = typename ArrowArray::value_type;
    static_assert(sizeof(Src) == sizeof(Out), "same-layout copy needs equal width");
    static_assert(std::is_trivially_copyable_v<Out>);

    const auto& typed = static_cast<const ArrowArray&>(array);
    const auto count = static_cast<std::size_t>(typed.length());
    if (count == 0) {
        return;
    }
    // Arrow offsets raw_values() by the array's own offset, so this stays
    // correct for a sliced chunk.
    const auto* values = reinterpret_cast<const Out*>(typed.raw_values());
    out.insert(out.end(), values, values + count);
}

/// Lift an Arrow column's nulls into an Ibex validity bitmap, or nullopt when the
/// column has none (the common case, which then costs nothing and carries no
/// bitmap at all).
///
/// Both sides mark 1 = valid and index bit i as `i / 8`'s byte, bit `i % 8`,
/// LSB-first — Ibex just views that as little-endian 64-bit words. So the bitmap
/// transfers wholesale rather than a bit at a time, which is what keeps reading a
/// null-bearing column as cheap as a dense one. `CopyBitmap` handles the
/// bit-offsets that arise from a sliced chunk, or from a chunk boundary that does
/// not land on a byte.
inline auto validity_from_arrow(const arrow::ChunkedArray& chunked)
    -> std::optional<ibex::runtime::ValidityBitmap> {
    static_assert(std::endian::native == std::endian::little,
                  "the wholesale bitmap copy assumes Arrow's LSB-first bitmap and "
                  "ValidityBitmap's word layout agree, which holds on little-endian only");

    if (chunked.null_count() == 0) {
        return std::nullopt;
    }

    ibex::runtime::ValidityBitmap validity;
    validity.assign(static_cast<std::size_t>(chunked.length()), true);
    auto* dest = reinterpret_cast<std::uint8_t*>(validity.words_data());

    std::int64_t row = 0;
    for (const auto& chunk : chunked.chunks()) {
        const auto length = chunk->length();
        const auto* bitmap = chunk->null_bitmap_data();
        // A chunk with no nulls of its own may carry no bitmap; its rows stay
        // valid from the assign() above.
        if (chunk->null_count() != 0 && bitmap != nullptr) {
            arrow::internal::CopyBitmap(bitmap, chunk->offset(), length, dest, row);
        }
        row += length;
    }
    return validity;
}

inline void append_int_column(const std::shared_ptr<arrow::ChunkedArray>& chunked,
                              std::vector<std::int64_t>& out) {
    const auto widen = [](auto value) { return static_cast<std::int64_t>(value); };
    for (const auto& chunk : chunked->chunks()) {
        switch (chunk->type_id()) {
            case arrow::Type::INT64:
                append_same_layout<arrow::Int64Array>(*chunk, out);
                break;
            case arrow::Type::INT32:
                append_converted<arrow::Int32Array>(*chunk, out, widen);
                break;
            case arrow::Type::INT16:
                append_converted<arrow::Int16Array>(*chunk, out, widen);
                break;
            case arrow::Type::INT8:
                append_converted<arrow::Int8Array>(*chunk, out, widen);
                break;
            case arrow::Type::UINT64:
                append_converted<arrow::UInt64Array>(*chunk, out, widen);
                break;
            case arrow::Type::UINT32:
                append_converted<arrow::UInt32Array>(*chunk, out, widen);
                break;
            case arrow::Type::UINT16:
                append_converted<arrow::UInt16Array>(*chunk, out, widen);
                break;
            case arrow::Type::UINT8:
                append_converted<arrow::UInt8Array>(*chunk, out, widen);
                break;
            default:
                throw std::runtime_error("parquet::read: unsupported integer column type");
        }
    }
}

inline void append_double_column(const std::shared_ptr<arrow::ChunkedArray>& chunked,
                                 std::vector<double>& out) {
    for (const auto& chunk : chunked->chunks()) {
        switch (chunk->type_id()) {
            case arrow::Type::DOUBLE:
                append_same_layout<arrow::DoubleArray>(*chunk, out);
                break;
            case arrow::Type::FLOAT:
                append_converted<arrow::FloatArray>(*chunk, out,
                                                    [](float value) { return double{value}; });
                break;
            default:
                throw std::runtime_error("parquet::read: unsupported float column type");
        }
    }
}

inline void append_bool_column(const std::shared_ptr<arrow::ChunkedArray>& chunked,
                               ibex::Column<bool>& out) {
    for (const auto& chunk : chunked->chunks()) {
        if (chunk->type_id() != arrow::Type::BOOL) {
            throw std::runtime_error("parquet::read: unsupported boolean column type");
        }
        const auto& values = static_cast<const arrow::BooleanArray&>(*chunk);
        for (std::int64_t row = 0; row < values.length(); ++row) {
            out.push_back(!values.IsNull(row) && values.Value(row));
        }
    }
}

/// Build a dictionary-encoded ibex column from an Arrow ChunkedArray of
/// DictionaryArrays.
///
/// Arrow hands back one dictionary *per chunk* (per row group), and the same
/// string may sit at a different code in each. Ibex's `Column<Categorical>` has
/// a single dictionary, so each chunk's local codes are remapped into one
/// unified dictionary. That remap is cheap precisely because this path is only
/// taken for low-cardinality columns — the per-chunk dictionaries have a handful
/// of entries, while the code vector has millions.
inline auto build_categorical_column(const std::shared_ptr<arrow::ChunkedArray>& chunked)
    -> ibex::Column<ibex::Categorical> {
    std::vector<std::string> dict;
    std::map<std::string, std::int32_t, std::less<>> index;
    ibex::Column<ibex::Categorical>::codes_storage codes;
    codes.reserve(static_cast<std::size_t>(chunked->length()));

    auto intern = [&](std::string value) -> std::int32_t {
        if (auto it = index.find(value); it != index.end()) {
            return it->second;
        }
        auto code = static_cast<std::int32_t>(dict.size());
        index.emplace(value, code);
        dict.push_back(std::move(value));
        return code;
    };

    for (const auto& chunk : chunked->chunks()) {
        const auto& dict_array = static_cast<const arrow::DictionaryArray&>(*chunk);

        const auto& values = *dict_array.dictionary();
        if (values.type_id() != arrow::Type::STRING &&
            values.type_id() != arrow::Type::LARGE_STRING) {
            throw std::runtime_error("parquet::read: unsupported dictionary value type");
        }
        const auto& strings = static_cast<const arrow::StringArray&>(values);

        std::vector<std::int32_t> local_to_global;
        local_to_global.reserve(static_cast<std::size_t>(strings.length()));
        for (int64_t i = 0; i < strings.length(); ++i) {
            local_to_global.push_back(intern(strings.GetString(i)));
        }

        const auto& indices = *dict_array.indices();
        if (indices.type_id() != arrow::Type::INT32) {
            throw std::runtime_error("parquet::read: unsupported dictionary index type");
        }
        const auto& int_indices = static_cast<const arrow::Int32Array&>(indices);
        for (int64_t i = 0; i < int_indices.length(); ++i) {
            // Match the plain-string path, which reads a null as an empty string.
            codes.push_back(int_indices.IsNull(i)
                                ? intern(std::string{})
                                : local_to_global[static_cast<std::size_t>(int_indices.Value(i))]);
        }
    }

    return ibex::Column<ibex::Categorical>{std::move(dict), std::move(codes)};
}

/// Decode straight into the column's flat char+offset buffers.
///
/// Going through a `std::vector<std::string>` first costs a heap allocation and
/// a copy for every value that does not fit libstdc++'s 15-char SSO — which is
/// every one of them for a column like c_comment (~73 chars) — and then
/// `Column<std::string>`'s constructor copies all the bytes a second time and
/// frees the strings again. Customer's four string columns are only 150k rows
/// and were costing 24ms; that was ~100 cycles per value to move ~30 bytes.
/// `GetView` hands back a view into Arrow's buffer, and push_back memcpy's it
/// into the flat buffer once.
inline void append_string_column(const std::shared_ptr<arrow::ChunkedArray>& chunked,
                                 ibex::Column<std::string>& out) {
    std::size_t rows = 0;
    std::size_t bytes = 0;
    for (const auto& chunk : chunked->chunks()) {
        rows += static_cast<std::size_t>(chunk->length());
        if (chunk->type_id() == arrow::Type::STRING) {
            bytes += static_cast<std::size_t>(
                std::static_pointer_cast<arrow::StringArray>(chunk)->total_values_length());
        } else if (chunk->type_id() == arrow::Type::LARGE_STRING) {
            bytes += static_cast<std::size_t>(
                std::static_pointer_cast<arrow::LargeStringArray>(chunk)->total_values_length());
        }
    }
    out.reserve(rows, bytes);

    for (const auto& chunk : chunked->chunks()) {
        if (chunk->type_id() == arrow::Type::STRING) {
            auto arr = std::static_pointer_cast<arrow::StringArray>(chunk);
            for (int64_t i = 0; i < arr->length(); ++i) {
                // A null row still gets an empty string, as before.
                out.push_back(arr->IsNull(i) ? std::string_view{} : arr->GetView(i));
            }
        } else if (chunk->type_id() == arrow::Type::LARGE_STRING) {
            auto arr = std::static_pointer_cast<arrow::LargeStringArray>(chunk);
            for (int64_t i = 0; i < arr->length(); ++i) {
                out.push_back(arr->IsNull(i) ? std::string_view{} : arr->GetView(i));
            }
        } else {
            throw std::runtime_error("parquet::read: unsupported string column type");
        }
    }
}

inline void append_date32_column(const std::shared_ptr<arrow::ChunkedArray>& chunked,
                                 std::vector<ibex::Date>& out) {
    // Arrow DATE32 is int32 days since epoch, exactly ibex::Date's representation.
    for (const auto& chunk : chunked->chunks()) {
        if (chunk->type_id() != arrow::Type::DATE32) {
            throw std::runtime_error("parquet::read: unsupported date32 column type");
        }
        append_same_layout<arrow::Date32Array>(*chunk, out);
    }
}

inline void append_date64_column(const std::shared_ptr<arrow::ChunkedArray>& chunked,
                                 std::vector<ibex::Date>& out) {
    // Arrow DATE64: int64 milliseconds since epoch, always a multiple of 86_400_000.
    constexpr std::int64_t kMillisPerDay = 86'400'000;
    for (const auto& chunk : chunked->chunks()) {
        if (chunk->type_id() != arrow::Type::DATE64) {
            throw std::runtime_error("parquet::read: unsupported date64 column type");
        }
        append_converted<arrow::Date64Array>(*chunk, out, [](std::int64_t millis) {
            return ibex::Date{static_cast<std::int32_t>(millis / kMillisPerDay)};
        });
    }
}

// Polars and the Ibex adapter use Int64 nanoseconds since midnight.
inline auto time_to_nanoseconds(const arrow::DataType& type) {
    const auto unit = static_cast<const arrow::TimeType&>(type).unit();
    const std::int64_t scale = unit == arrow::TimeUnit::SECOND  ? 1'000'000'000
                               : unit == arrow::TimeUnit::MILLI ? 1'000'000
                               : unit == arrow::TimeUnit::MICRO ? 1'000
                                                                : 1;
    return [scale, limit = 86'400'000'000'000LL / scale](std::int64_t value) {
        if (value < 0 || value >= limit)
            throw std::runtime_error("parquet::read: time value outside a day");
        return value * scale;
    };
}

inline auto timestamp_to_nanoseconds(const arrow::DataType& type) {
    const auto unit = static_cast<const arrow::TimestampType&>(type).unit();
    const std::int64_t scale = unit == arrow::TimeUnit::SECOND  ? 1'000'000'000
                               : unit == arrow::TimeUnit::MILLI ? 1'000'000
                               : unit == arrow::TimeUnit::MICRO ? 1'000
                                                                : 1;
    return [scale](std::int64_t value) {
        const auto nanos = ibex::runtime::checked_scale(value, scale);
        if (!nanos)
            throw std::runtime_error("parquet::read: timestamp outside the Int64 nanosecond range");
        return ibex::Timestamp{*nanos};
    };
}

/// The zone an Arrow timestamp type names, as metadata for the column read from
/// it. UTC is what a column without a zone means, so it is left unsaid.
inline auto timestamp_meta(const arrow::DataType& type) -> ibex::ColumnMeta {
    ibex::ColumnMeta meta;
    const auto& zone = static_cast<const arrow::TimestampType&>(type).timezone();
    if (!zone.empty() && zone != "UTC") {
        meta.zone = ibex::intern_zone(zone);
    }
    return meta;
}

inline void append_timestamp_column(const std::shared_ptr<arrow::ChunkedArray>& chunked,
                                    const std::shared_ptr<arrow::DataType>& type,
                                    std::vector<ibex::Timestamp>& out) {
    const auto unit = static_cast<const arrow::TimestampType&>(*type).unit();
    for (const auto& chunk : chunked->chunks()) {
        if (chunk->type_id() != arrow::Type::TIMESTAMP) {
            throw std::runtime_error("parquet::read: unsupported timestamp column type");
        }
        // A nanosecond column needs no rescaling, so it is already ibex::Timestamp's
        // layout and copies wholesale.
        if (unit == arrow::TimeUnit::NANO) {
            append_same_layout<arrow::TimestampArray>(*chunk, out);
        } else {
            append_converted<arrow::TimestampArray>(*chunk, out, timestamp_to_nanoseconds(*type));
        }
    }
}

/// Populate `sink` (an `ibex::runtime::Table` or `ibex::runtime::Chunk` —
/// both expose a matching `add_column(name, ColumnValue, optional<ValidityBitmap>)`)
/// from an already-read Arrow table. Shared by the whole-file `parquet::read()`
/// path and the row-group/batch streaming `ChunkedParquetSourceOperator` so a
/// single, tested conversion path handles both.
/// The Decimal(p, s) an Arrow decimal type maps to. Arrow allows what Ibex does
/// not store -- 256-bit, more than 38 digits, a negative scale -- and each is
/// refused by name rather than read approximately.
inline auto decimal_type_from_arrow(const arrow::DataType& type, const std::string& name)
    -> ibex::DecimalType {
    const auto& dec = static_cast<const arrow::DecimalType&>(type);
    if (type.id() == arrow::Type::DECIMAL256) {
        throw std::runtime_error("parquet::read: column '" + name + "' is Decimal256(" +
                                 std::to_string(dec.precision()) + ", " +
                                 std::to_string(dec.scale()) +
                                 "); Ibex decimals hold at most 38 digits");
    }
    if (dec.precision() < 1 || dec.precision() > ibex::decimal::kMaxPrecision || dec.scale() < 0 ||
        dec.scale() > dec.precision()) {
        throw std::runtime_error("parquet::read: column '" + name + "' has unsupported decimal(" +
                                 std::to_string(dec.precision()) + ", " +
                                 std::to_string(dec.scale()) +
                                 "): precision must be 1..38 and scale 0..precision");
    }
    return ibex::DecimalType{.precision = static_cast<std::uint8_t>(dec.precision()),
                             .scale = static_cast<std::uint8_t>(dec.scale())};
}

/// Copy an Arrow decimal32/64/128 column into a `Column<Decimal>`. Arrow keeps
/// every width little-endian two's complement, so each value is a widening
/// load; a null slot is zeroed, like every other column type here.
inline auto decimal_column_from_arrow(const arrow::ChunkedArray& col, ibex::DecimalType type)
    -> ibex::Column<ibex::Decimal> {
    ibex::Column<ibex::Decimal> out = ibex::runtime::make_decimal_column(type);
    out.resize(static_cast<std::size_t>(col.length()));
    ibex::Decimal* dst = out.data();
    std::size_t row = 0;
    for (const auto& chunk : col.chunks()) {
        const auto& fixed = static_cast<const arrow::FixedSizeBinaryArray&>(*chunk);
        const int width = fixed.byte_width();
        for (int64_t i = 0; i < chunk->length(); ++i, ++row) {
            if (chunk->IsNull(i)) {
                dst[row] = ibex::Decimal{};
                continue;
            }
            const std::uint8_t* src = fixed.GetValue(i);
            if (width == 16) {
                std::memcpy(&dst[row].units, src, sizeof(ibex::Int128));
            } else if (width == 8) {
                std::int64_t v = 0;
                std::memcpy(&v, src, sizeof(v));
                dst[row].units = ibex::Int128{v};
            } else {
                std::int32_t v = 0;
                std::memcpy(&v, src, sizeof(v));
                dst[row].units = ibex::Int128{v};
            }
        }
    }
    return out;
}

template <typename Sink>
inline void populate_from_arrow_table(const std::shared_ptr<arrow::Table>& table, Sink& sink) {
    for (int i = 0; i < table->num_columns(); ++i) {
        const auto& field = table->field(i);
        const auto& col = table->column(i);

        auto validity = validity_from_arrow(*col);

        // Hand the column to the sink, carrying its nulls when it has any.
        auto emit = [&](auto column) {
            if (validity.has_value()) {
                sink.add_column(field->name(), std::move(column), std::move(*validity));
            } else {
                sink.add_column(field->name(), std::move(column));
            }
        };
        // Restore the zero-at-a-null-slot invariant that the bulk value copy
        // does not maintain. A no-op when the column has no nulls.
        if (col->type()->id() == arrow::Type::INT32) {
            if (col->num_chunks() == 1 && col->null_count() == 0) {
                const auto& ints = static_cast<const arrow::Int32Array&>(*col->chunk(0));
                emit(ibex::Column<std::int64_t>::from_external_int32(
                    col->chunk(0), ints.raw_values(), static_cast<std::size_t>(ints.length())));
                continue;
            }
            ibex::detail::NoInitVector<std::int32_t> values;
            values.reserve(static_cast<std::size_t>(col->length()));
            for (const auto& chunk : col->chunks()) {
                const auto& ints = static_cast<const arrow::Int32Array&>(*chunk);
                for (std::int64_t row = 0; row < ints.length(); ++row) {
                    values.push_back(ints.IsNull(row) ? 0 : ints.Value(row));
                }
            }
            emit(ibex::Column<std::int64_t>::from_compact_int32(std::move(values)));
            continue;
        }
        switch (col->type()->id()) {
            case arrow::Type::INT8:
            case arrow::Type::INT16:
            case arrow::Type::INT32:
            case arrow::Type::INT64:
            case arrow::Type::UINT8:
            case arrow::Type::UINT16:
            case arrow::Type::UINT32:
            case arrow::Type::UINT64: {
                std::vector<std::int64_t> values;
                values.reserve(static_cast<std::size_t>(col->length()));
                append_int_column(col, values);
                emit(ibex::Column<std::int64_t>{std::move(values)});
                break;
            }
            case arrow::Type::FLOAT:
            case arrow::Type::DOUBLE: {
                std::vector<double> values;
                values.reserve(static_cast<std::size_t>(col->length()));
                append_double_column(col, values);
                emit(ibex::Column<double>{std::move(values)});
                break;
            }
            case arrow::Type::BOOL: {
                ibex::Column<bool> values;
                values.reserve(static_cast<std::size_t>(col->length()));
                append_bool_column(col, values);
                emit(std::move(values));
                break;
            }
            case arrow::Type::STRING:
            case arrow::Type::LARGE_STRING: {
                // The string path already writes an empty string at a null row.
                ibex::Column<std::string> values;
                append_string_column(col, values);
                emit(std::move(values));
                break;
            }
            case arrow::Type::DICTIONARY: {
                emit(build_categorical_column(col));
                break;
            }
            case arrow::Type::DATE32: {
                std::vector<ibex::Date> values;
                values.reserve(static_cast<std::size_t>(col->length()));
                append_date32_column(col, values);
                emit(ibex::Column<ibex::Date>{std::move(values)});
                break;
            }
            case arrow::Type::DATE64: {
                std::vector<ibex::Date> values;
                values.reserve(static_cast<std::size_t>(col->length()));
                append_date64_column(col, values);
                emit(ibex::Column<ibex::Date>{std::move(values)});
                break;
            }
            case arrow::Type::TIME32:
            case arrow::Type::TIME64: {
                std::vector<std::int64_t> values;
                values.reserve(static_cast<std::size_t>(col->length()));
                const auto convert = time_to_nanoseconds(*col->type());
                for (const auto& chunk : col->chunks()) {
                    if (chunk->type_id() == arrow::Type::TIME32)
                        append_converted<arrow::Time32Array>(*chunk, values, convert);
                    else
                        append_converted<arrow::Time64Array>(*chunk, values, convert);
                }
                emit(ibex::Column<std::int64_t>{std::move(values)});
                break;
            }
            case arrow::Type::TIMESTAMP: {
                std::vector<ibex::Timestamp> values;
                values.reserve(static_cast<std::size_t>(col->length()));
                append_timestamp_column(col, col->type(), values);
                ibex::Column<ibex::Timestamp> stamps{std::move(values)};
                stamps.set_meta(timestamp_meta(*col->type()));
                emit(std::move(stamps));
                break;
            }
            case arrow::Type::DECIMAL32:
            case arrow::Type::DECIMAL64:
            case arrow::Type::DECIMAL128:
            case arrow::Type::DECIMAL256: {
                const auto type = decimal_type_from_arrow(*col->type(), field->name());
                emit(decimal_column_from_arrow(*col, type));
                break;
            }
            default:
                throw std::runtime_error("parquet::read: unsupported column type for " +
                                         field->name());
        }
    }
}

/// Build a zero-row Table carrying only the names and types of `schema` — what
/// a lazy binding knows about the file before any column has been decoded.
/// Mirrors the type mapping in `populate_from_arrow_table`, so a column the
/// schema admits here is one that path can actually decode.
inline auto schema_table_from_arrow(const arrow::Schema& schema) -> ibex::runtime::Table {
    ibex::runtime::Table out;
    for (const auto& field : schema.fields()) {
        switch (field->type()->id()) {
            case arrow::Type::TIME32:
            case arrow::Type::TIME64:
            case arrow::Type::INT8:
            case arrow::Type::INT16:
            case arrow::Type::INT32:
            case arrow::Type::INT64:
            case arrow::Type::UINT8:
            case arrow::Type::UINT16:
            case arrow::Type::UINT32:
            case arrow::Type::UINT64:
                out.add_column(field->name(), ibex::Column<std::int64_t>{});
                break;
            case arrow::Type::FLOAT:
            case arrow::Type::DOUBLE:
                out.add_column(field->name(), ibex::Column<double>{});
                break;
            case arrow::Type::BOOL:
                out.add_column(field->name(), ibex::Column<bool>{});
                break;
            case arrow::Type::STRING:
            case arrow::Type::LARGE_STRING:
                out.add_column(field->name(), ibex::Column<std::string>{});
                break;
            case arrow::Type::DICTIONARY:
                out.add_column(field->name(), ibex::Column<ibex::Categorical>{});
                break;
            case arrow::Type::DATE32:
            case arrow::Type::DATE64:
                out.add_column(field->name(), ibex::Column<ibex::Date>{});
                break;
            case arrow::Type::TIMESTAMP: {
                ibex::Column<ibex::Timestamp> stamps;
                stamps.set_meta(timestamp_meta(*field->type()));
                out.add_column(field->name(), std::move(stamps));
                break;
            }
            case arrow::Type::DECIMAL32:
            case arrow::Type::DECIMAL64:
            case arrow::Type::DECIMAL128:
            case arrow::Type::DECIMAL256:
                out.add_column(field->name(),
                               ibex::runtime::make_decimal_column(
                                   decimal_type_from_arrow(*field->type(), field->name())));
                break;
            default:
                throw std::runtime_error("parquet::read: unsupported column type for " +
                                         field->name());
        }
    }
    return out;
}

/// Leaf indices of the string columns this file stores fully dictionary-encoded,
/// which are the ones worth reading back as `Column<Categorical>`.
///
/// The file's own writer is the oracle here. Parquet builds a dictionary per
/// column chunk and abandons it — falling back to PLAIN data pages — once the
/// dictionary outgrows its page size limit. So "every data page in every row
/// group is dictionary-encoded" is a cardinality test the writer already paid
/// for: on TPC-H it selects l_returnflag, l_linestatus, l_shipinstruct,
/// l_shipmode, p_brand, p_container … and rejects l_comment and p_name.
///
/// Declining is always safe: a column read dense holds the same values. Claiming
/// a column the stats prove is safe too. A chunk with no encoding stats (Polars
/// writes none) is claimed on the strength of its dictionary page, and the
/// decoder checks each data page as it goes: one that fell back to PLAIN has
/// its values interned into the same Categorical (`decode_dictionary_column`).
/// Stats that show a PLAIN data page rule the column out.
/// A column's dictionary size in bytes, summed over row groups, from metadata
/// alone. The dictionary page runs from its own offset to the first data page.
inline auto dictionary_bytes(const parquet::FileMetaData& metadata, int col) -> std::int64_t {
    std::int64_t bytes = 0;
    for (int group = 0; group < metadata.num_row_groups(); ++group) {
        auto chunk = metadata.RowGroup(group)->ColumnChunk(col);
        const auto dict_offset = chunk->dictionary_page_offset();
        const auto data_offset = chunk->data_page_offset();
        if (data_offset > dict_offset) {
            bytes += data_offset - dict_offset;
        }
    }
    return bytes;
}

/// The number of entries in a column's dictionary, summed over row groups, or
/// nullopt when any row group does not expose one.
///
/// The count is the one the dictionary page's own header declares. With
/// `input`, only that header is read: a few bytes at the start of each chunk,
/// parsed by `dictionary_header_entries`. Reading the page itself would fetch
/// and decompress every entry -- `l_comment`'s megabytes, paid by every query
/// that opens `lineitem` -- to learn a number the header already holds. The
/// page reader is the fallback for anything the header parse cannot vouch for
/// (no `input`, an encrypted column, a header that does not parse).
inline auto dictionary_entry_count(parquet::ParquetFileReader& reader, int col,
                                   arrow::io::RandomAccessFile* input = nullptr)
    -> std::optional<std::int64_t> {
    const auto& metadata = *reader.metadata();
    std::int64_t entries = 0;
    for (int group = 0; group < metadata.num_row_groups(); ++group) {
        if (input != nullptr) {
            const auto chunk = metadata.RowGroup(group)->ColumnChunk(col);
            // Where the chunk starts, as Arrow's own reader computes it.
            std::int64_t start = chunk->data_page_offset();
            if (chunk->has_dictionary_page() && chunk->dictionary_page_offset() > 0 &&
                start > chunk->dictionary_page_offset()) {
                start = chunk->dictionary_page_offset();
            }
            if (chunk->crypto_metadata() == nullptr && start >= 0) {
                const auto length = std::min<std::int64_t>(
                    ibex::parquet_dict::kDictionaryHeaderReadBytes, chunk->total_compressed_size());
                if (auto header = input->ReadAt(start, length); header.ok()) {
                    if (const auto count = ibex::parquet_dict::dictionary_header_entries(
                            (*header)->data(), static_cast<std::size_t>((*header)->size()))) {
                        entries += *count;
                        continue;
                    }
                }
            }
        }
        auto pages = reader.RowGroup(group)->GetColumnPageReader(col);
        if (pages == nullptr) {
            return std::nullopt;
        }
        const auto page = pages->NextPage();
        if (page == nullptr || page->type() != parquet::PageType::DICTIONARY_PAGE) {
            return std::nullopt;
        }
        entries += static_cast<const parquet::DictionaryPage&>(*page).num_values();
    }
    return entries;
}

/// Does this chunk say how every data page was encoded? Polars writes no
/// per-page encoding stats at all. IBEX_PARQUET_IGNORE_ENCODING_STATS treats
/// every chunk as stats-less: a test hook, since no writer at hand produces a
/// stats-less file whose data pages fall back from the dictionary to PLAIN.
inline auto has_encoding_stats(const parquet::ColumnChunkMetaData& chunk) -> bool {
    static const bool ignore = std::getenv("IBEX_PARQUET_IGNORE_ENCODING_STATS") != nullptr;
    return !ignore && !chunk.encoding_stats().empty();
}

/// Do the chunk's stats prove every data page dictionary-encoded?
inline auto stats_prove_dictionary(const parquet::ColumnChunkMetaData& chunk) -> bool {
    for (const auto& stats : chunk.encoding_stats()) {
        // Only data pages count: the dictionary page is itself PLAIN-encoded,
        // so a column's encoding list always mentions PLAIN.
        const bool is_data = stats.page_type == parquet::PageType::DATA_PAGE ||
                             stats.page_type == parquet::PageType::DATA_PAGE_V2;
        if (is_data && stats.encoding != parquet::Encoding::RLE_DICTIONARY &&
            stats.encoding != parquet::Encoding::PLAIN_DICTIONARY) {
            return false;
        }
    }
    return true;
}

/// A reader for one row group's column whose dictionary codes can be read with
/// `ReadBatchWithDictionary`, or null when the chunk's stats show a data page
/// that is not dictionary-encoded.
///
/// With stats, Arrow's own check decides. Without them (Polars' files) nothing
/// is known up front, so the plain reader is returned and each page proves
/// itself: `ReadBatchWithDictionary` checks every page's encoding and throws on
/// one that is not dictionary-encoded, before consuming anything from it (see
/// `is_dictionary_page_mismatch`). Arrow's exposure flag is only that up-front
/// gate; decoding codes does not consult it.
inline auto dictionary_column_reader(parquet::RowGroupReader& row_group, int leaf_index)
    -> std::shared_ptr<parquet::ColumnReader> {
    const auto chunk = row_group.metadata()->ColumnChunk(leaf_index);
    if (!chunk->has_dictionary_page()) {
        return nullptr;
    }
    if (!has_encoding_stats(*chunk)) {
        return row_group.Column(leaf_index);
    }
    auto column =
        row_group.ColumnWithExposeEncoding(leaf_index, parquet::ExposedEncoding::DICTIONARY);
    if (column->GetExposedEncoding() != parquet::ExposedEncoding::DICTIONARY) {
        return nullptr;
    }
    return column;
}

/// `ReadBatchWithDictionary` reached a data page that is not dictionary-encoded
/// -- a writer's fallback to PLAIN, in a chunk with no stats to warn of it. The
/// check runs before the page is consumed, so the reader can carry on with
/// `ReadBatch` from the same position. Any other exception is a real failure.
inline auto is_dictionary_page_mismatch(const parquet::ParquetException& error) -> bool {
    return std::string_view{error.what()}.find("not dictionary encoded") != std::string_view::npos;
}

inline auto dictionary_column_indices(parquet::ParquetFileReader& reader,
                                      arrow::io::RandomAccessFile* input = nullptr)
    -> std::vector<int> {
    const auto& metadata = *reader.metadata();
    std::vector<int> out;
    for (int col = 0; col < metadata.num_columns(); ++col) {
        if (metadata.schema()->Column(col)->physical_type() != parquet::Type::BYTE_ARRAY) {
            continue;
        }
        bool fully_dictionary = metadata.num_row_groups() > 0;
        for (int group = 0; group < metadata.num_row_groups() && fully_dictionary; ++group) {
            auto chunk = metadata.RowGroup(group)->ColumnChunk(col);
            if (!chunk->has_dictionary_page()) {
                fully_dictionary = false;
                break;
            }
            // Without per-page encoding stats (Polars writes none) nothing says
            // the data pages stayed dictionary-encoded: a writer may fall back
            // to PLAIN mid-chunk, and the encodings list cannot tell, since the
            // dictionary page is PLAIN itself. Such a column is still claimed:
            // `decode_dictionary_column` checks each page as it reads and
            // interns a fallen-back page's values instead. Stats that show a
            // PLAIN data page do rule the column out.
            if (has_encoding_stats(*chunk) && !stats_prove_dictionary(*chunk)) {
                fully_dictionary = false;
                break;
            }
        }
        // Decide from the actual count, never a presumed average string length.
        // Reading the dictionary costs I/O, but rejecting a small dictionary
        // of long repeated strings would materialize those strings per row.
        if (fully_dictionary) {
            const auto entries = dictionary_entry_count(reader, col, input);
            fully_dictionary = entries.has_value() &&
                               ibex::parquet_dict::worth_keeping(*entries, metadata.num_rows());
        }
        if (std::getenv("IBEX_DICT_ENTRY_DEBUG") != nullptr) {
            std::fprintf(stderr, "[dict] col=%-18s dict_bytes=%9lld -> %s\n",
                         metadata.schema()->Column(col)->name().c_str(),
                         static_cast<long long>(dictionary_bytes(metadata, col)),
                         fully_dictionary ? "categorical" : "dense");
        }
        if (fully_dictionary) {
            out.push_back(col);
        }
    }
    return out;
}

/// Open `input` as an Arrow-backed Parquet reader, reading every fully
/// dictionary-encoded string column straight back as a dictionary rather than
/// materializing one `std::string` per row.
/// `dictionary_column_indices`, computed once per file.
/// What one `fstat` says about the exact file version an open descriptor
/// reads. Two opens that agree on all of it are reading the same bytes,
/// barring the cases `parsed_footer_cache_entry` rules out or that need
/// deliberate manipulation (see there).
struct LocalFileVersion {
    std::uint64_t device = 0;
    std::uint64_t inode = 0;
    std::int64_t size = 0;
    std::int64_t mtime_ns = 0;
    std::int64_t ctime_ns = 0;
    auto operator==(const LocalFileVersion&) const -> bool = default;
};

/// The version of the local file behind `input`, or nullopt for anything that
/// is not a local file descriptor (object storage, a downloaded temporary, a
/// platform without `fstat`). Nullopt means "do not cache".
inline auto local_file_version(const arrow::io::RandomAccessFile& input)
    -> std::optional<LocalFileVersion> {
#if defined(_WIN32)
    (void)input;
    return std::nullopt;
#else
    const auto* file = dynamic_cast<const arrow::io::ReadableFile*>(&input);
    if (file == nullptr) {
        return std::nullopt;
    }
    struct stat info{};
    if (::fstat(file->file_descriptor(), &info) != 0 || !S_ISREG(info.st_mode)) {
        return std::nullopt;
    }
    const auto ns = [](const timespec& t) {
        return (static_cast<std::int64_t>(t.tv_sec) * 1'000'000'000) + t.tv_nsec;
    };
#if defined(__APPLE__)
    const std::int64_t mtime = ns(info.st_mtimespec);
    const std::int64_t ctime = ns(info.st_ctimespec);
#else
    const std::int64_t mtime = ns(info.st_mtim);
    const std::int64_t ctime = ns(info.st_ctim);
#endif
    return LocalFileVersion{.device = static_cast<std::uint64_t>(info.st_dev),
                            .inode = static_cast<std::uint64_t>(info.st_ino),
                            .size = static_cast<std::int64_t>(info.st_size),
                            .mtime_ns = mtime,
                            .ctime_ns = ctime};
#endif
}

/// The order a file's rows are in is a footer entry of Ibex's own,
/// `ibex.file_ordering`: `<rows>;<column>:asc,<column>:desc_nulls_first`, the
/// columns by position. It is believed only in a file Ibex wrote. Tools that
/// rewrite a file commonly copy such entries whatever they did to the rows
/// (pyarrow keeps them on its Table through a filter or a shuffle), but each
/// puts its own name in `created_by`. Not `ibex.ordering`, the entry on Arrow
/// data in memory: pyarrow would hand this one on as if it were that.
inline constexpr std::string_view kFileOrderingKey = "ibex.file_ordering";
inline constexpr std::string_view kFileCreatedBy = "ibex version 1.0.0 (build parquet-cpp-arrow)";

inline auto format_file_ordering(std::int64_t rows, const std::vector<ibex::ir::OrderKey>& keys,
                                 const arrow::Schema& schema) -> std::string {
    std::string out = std::to_string(rows);
    char separator = ';';
    for (const auto& key : keys) {
        out += separator;
        out += std::to_string(schema.GetFieldIndex(key.name));
        out += key.ascending ? ":asc" : ":desc";
        out += key.nulls_first ? "_nulls_first" : "";
        separator = ',';
    }
    return out;
}

/// The ordering `metadata` claims, or none: also when anything about the entry
/// is not as Ibex writes it, since only speed is lost.
inline auto parquet_file_ordering(const parquet::FileMetaData& metadata,
                                  const arrow::Schema& schema) -> std::vector<ibex::ir::OrderKey> {
    const auto entries = metadata.key_value_metadata();
    if (entries == nullptr || metadata.created_by() != kFileCreatedBy) {
        return {};
    }
    const auto found = entries->Get(std::string{kFileOrderingKey});
    if (!found.ok()) {
        return {};
    }
    std::string_view text = *found;
    const auto number = [&](char end) -> std::optional<std::int64_t> {
        std::int64_t value = 0;
        const auto [at, error] = std::from_chars(text.data(), text.data() + text.size(), value);
        if (error != std::errc{} || at == text.data() + text.size() || *at != end) {
            return std::nullopt;
        }
        text.remove_prefix(static_cast<std::size_t>(at - text.data()) + 1);
        return value;
    };
    if (number(';') != metadata.num_rows()) {
        return {};
    }
    std::vector<ibex::ir::OrderKey> keys;
    while (!text.empty()) {
        const auto column = number(':');
        if (!column.has_value() || *column < 0 || *column >= schema.num_fields()) {
            return {};
        }
        const auto direction = text.substr(0, text.find(','));
        text.remove_prefix(std::min(text.size(), direction.size() + 1));
        const bool ascending = direction.starts_with("asc");
        const auto nulls =
            direction.substr(std::min<std::size_t>(direction.size(), ascending ? 3 : 4));
        if ((!ascending && !direction.starts_with("desc")) ||
            (!nulls.empty() && nulls != "_nulls_first")) {
            return {};
        }
        keys.push_back({.name = schema.field(static_cast<int>(*column))->name(),
                        .ascending = ascending,
                        .nulls_first = !nulls.empty()});
    }
    return keys;
}

/// Put the file's ordering on `rows`, a Table or Chunk of all its columns.
template <typename Rows>
void claim_parquet_ordering(Rows& rows, std::vector<ibex::ir::OrderKey> keys) {
    if (!keys.empty()) {
        rows.set_properties(ibex::runtime::TableProperties::recovered(
            std::move(keys), std::nullopt, {}, ibex::runtime::OrderingBasis::Source));
    }
}

/// Everything `read_parquet_lazy` derives from a file's footer, none of it
/// mutable once built: shared by every LazyTable opened on that version.
struct ParsedParquetFooter {
    LocalFileVersion version;
    std::shared_ptr<parquet::FileMetaData> metadata;
    std::shared_ptr<arrow::Schema> schema;
    std::shared_ptr<const std::map<std::string, int>> indices;
    std::vector<int> dictionary_columns;
    ibex::runtime::SourceColumnStats stats;
    /// Empty when the file claims none (`parquet_file_ordering`).
    std::vector<ibex::ir::OrderKey> ordering;
};

/// A process-wide cache of parsed footers, validated on every use.
///
/// Opening a source parses its footer, probes its dictionary columns and
/// merges its column statistics: 6.8 ms for PDS-H SF10 lineitem, paid on
/// every query that reads it (a prepared engine query re-runs the script
/// each collect). Polars keeps the footer on the LazyFrame and never looks
/// at the file again, so a file rewritten in place gives silently wrong
/// counts and pruning; this cache must not.
///
/// An entry is used only when the descriptor about to be read `fstat`s to
/// the version the entry was built from -- device, inode, size, and mtime
/// and ctime to the nanosecond -- and any difference re-parses. Checking the
/// open descriptor, not the path, ties the check to the bytes actually read:
/// a file replaced by rename is a new inode.
///
/// Two gaps are closed on insert, not on lookup. File timestamps tick
/// coarsely (a few ms on Linux), so a same-size rewrite inside one tick of
/// the parse would leave every field equal: an entry is stored only once the
/// file's newest timestamp is `kParquetFooterSettleNs` old -- git's "racily
/// clean" rule. And a write landing during the parse moves the timestamps:
/// the descriptor is stat'ed again afterwards and a mismatch is not stored.
///
/// What remains needs deliberate manipulation: a same-size, same-inode
/// rewrite whose mtime AND ctime both come back unchanged. A process can set
/// mtime with `utime`, but every write and every `utime` sets ctime to the
/// current time; restoring it takes a system clock change or a write to the
/// raw device, both of which need root.
inline constexpr std::int64_t kParquetFooterSettleNs = 2'000'000'000;
/// The cache keeps this many footers, and more while they are small: a folder of
/// files is read through all of its footers on every query.
inline constexpr std::size_t kParquetFooterCacheEntries = 64;
inline constexpr std::size_t kParquetFooterCacheBytes = std::size_t{64} << 20;

struct ParsedParquetFooterCache {
    std::mutex mutex;
    /// Most recently used first; `entries` maps a path to its node.
    std::list<std::pair<std::string, std::shared_ptr<const ParsedParquetFooter>>> order;
    robin_hood::unordered_flat_map<std::string, decltype(order)::iterator> entries;
    std::size_t bytes = 0;  ///< of the footers in the files

    void erase(decltype(order)::iterator entry) {
        bytes -= entry->second->metadata->size();
        entries.erase(entry->first);
        order.erase(entry);
    }
};

inline auto parsed_footer_cache() -> ParsedParquetFooterCache& {
    static ParsedParquetFooterCache cache;
    return cache;
}

/// The cached footer for `path` if it was built from exactly `version`.
inline auto lookup_parsed_footer(const std::string& path, const LocalFileVersion& version)
    -> std::shared_ptr<const ParsedParquetFooter> {
    auto& cache = parsed_footer_cache();
    const std::lock_guard lock(cache.mutex);
    const auto it = cache.entries.find(path);
    if (it == cache.entries.end()) {
        return nullptr;
    }
    if (it->second->second->version != version) {
        cache.erase(it->second);  // stale: the file changed
        return nullptr;
    }
    cache.order.splice(cache.order.begin(), cache.order, it->second);
    return cache.order.front().second;
}

/// Whether a footer parsed from `before` may be stored, given what the
/// descriptor stats to now (`after`). See `ParsedParquetFooterCache`.
inline auto parsed_footer_cache_entry(const LocalFileVersion& before, const LocalFileVersion& after)
    -> bool {
    if (before != after) {
        return false;  // written while it was being parsed
    }
    const auto now = std::chrono::duration_cast<std::chrono::nanoseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    return now - std::max(before.mtime_ns, before.ctime_ns) >= kParquetFooterSettleNs;
}

inline void store_parsed_footer(const std::string& path,
                                std::shared_ptr<const ParsedParquetFooter> footer) {
    auto& cache = parsed_footer_cache();
    const std::lock_guard lock(cache.mutex);
    if (const auto it = cache.entries.find(path); it != cache.entries.end()) {
        cache.erase(it->second);
    }
    cache.bytes += footer->metadata->size();
    cache.order.emplace_front(path, std::move(footer));
    cache.entries[path] = cache.order.begin();
    while (cache.order.size() > kParquetFooterCacheEntries &&
           cache.bytes > kParquetFooterCacheBytes) {
        cache.erase(std::prev(cache.order.end()));
    }
}

inline auto cached_dictionary_column_indices(parquet::ParquetFileReader& reader,
                                             const std::string& path,
                                             arrow::io::RandomAccessFile* input)
    -> std::vector<int> {
    // One entry per path, replaced whenever the file it describes changes. A
    // local file is matched by its exact version (`LocalFileVersion`), so a
    // rewrite with the same row count is not answered from the old entry; a
    // remote object has no cheap version, so it is matched by row count only.
    struct Entry {
        std::int64_t rows = 0;
        std::optional<LocalFileVersion> version;
        std::vector<int> columns;
    };
    static std::mutex mutex;
    static robin_hood::unordered_node_map<std::string, Entry> cache;
    std::optional<LocalFileVersion> version;
    if (input != nullptr) {
        version = local_file_version(*input);
    }
    const std::int64_t rows = reader.metadata()->num_rows();
    {
        const std::lock_guard lock(mutex);
        if (const auto it = cache.find(path);
            it != cache.end() && it->second.rows == rows && it->second.version == version) {
            return it->second.columns;
        }
    }
    auto columns = dictionary_column_indices(reader, input);
    const std::lock_guard lock(mutex);
    cache[path] = Entry{.rows = rows, .version = version, .columns = columns};
    return columns;
}

inline auto make_parquet_reader(std::shared_ptr<arrow::io::RandomAccessFile> input,
                                const std::string& path)
    -> std::unique_ptr<parquet::arrow::FileReader> {
    parquet::arrow::FileReaderBuilder builder;
    arrow::io::RandomAccessFile* const file = input.get();
    auto status = builder.Open(std::move(input));
    if (!status.ok()) {
        throw std::runtime_error("parquet::read: failed to read: " + path + " (" +
                                 status.ToString() + ")");
    }

    auto properties = parquet::default_arrow_reader_properties();
    // Memoized per file: deciding this reads the borderline dictionaries, and
    // a reader is built many times over a query's life (the pool hands out one
    // per worker). Keyed by path and row count so a file replaced underneath a
    // long-lived process is not answered from the old entry.
    for (int col : cached_dictionary_column_indices(*builder.raw_reader(), path, file)) {
        properties.set_read_dictionary(col, true);
    }
    builder.properties(properties);
    builder.memory_pool(arrow::default_memory_pool());

    std::unique_ptr<parquet::arrow::FileReader> reader;
    status = builder.Build(&reader);
    if (!status.ok()) {
        throw std::runtime_error("parquet::read: failed to open: " + path + " (" +
                                 status.ToString() + ")");
    }
    return reader;
}

/// Build another independent reader while reusing footer metadata that was
/// already parsed at bind time. This avoids a second footer read/deserialization
/// for every factory product without sharing any mutable decoder state.
inline auto make_parquet_reader(std::shared_ptr<arrow::io::RandomAccessFile> input,
                                const std::string& path,
                                const std::shared_ptr<parquet::FileMetaData>& metadata,
                                const std::vector<int>& dictionary_columns)
    -> std::unique_ptr<parquet::arrow::FileReader> {
    parquet::arrow::FileReaderBuilder builder;
    auto status = builder.Open(std::move(input), parquet::default_reader_properties(), metadata);
    if (!status.ok()) {
        throw std::runtime_error("parquet::read: failed to read: " + path + " (" +
                                 status.ToString() + ")");
    }

    auto properties = parquet::default_arrow_reader_properties();
    for (int col : dictionary_columns) {
        properties.set_read_dictionary(col, true);
    }
    builder.properties(properties);
    builder.memory_pool(arrow::default_memory_pool());

    std::unique_ptr<parquet::arrow::FileReader> reader;
    status = builder.Build(&reader);
    if (!status.ok()) {
        throw std::runtime_error("parquet::read: failed to open: " + path + " (" +
                                 status.ToString() + ")");
    }
    return reader;
}

constexpr std::int64_t kDirectDecodeBatchRows = 64 * 1024;

struct DirectValidity {
    explicit DirectValidity(std::size_t rows) : bits(rows, true) {}

    void append(bool valid) {
        if (!valid) {
            bits.set(position, false);
            has_null = true;
        }
        ++position;
    }

    void append_valid(std::size_t count) { position += count; }

    auto finish() && -> std::optional<ibex::runtime::ValidityBitmap> {
        if (!has_null) {
            return std::nullopt;
        }
        return std::move(bits);
    }

    ibex::runtime::ValidityBitmap bits;
    std::size_t position = 0;
    bool has_null = false;
};

/// Consecutive Parquet row groups covered by one direct decode. Source row
/// indices remain file-global so the same selection machinery works for both
/// whole-file lazy reads and row-group streaming.
struct DirectDecodeGroups {
    int begin = 0;
    int end = 0;
    std::size_t source_start = 0;
    std::size_t rows = 0;
    /// In a decode of several files, the row groups before those of this file.
    int earlier = 0;
};

inline auto all_decode_groups(const parquet::FileMetaData& metadata) -> DirectDecodeGroups {
    return DirectDecodeGroups{.begin = 0,
                              .end = metadata.num_row_groups(),
                              .source_start = 0,
                              .rows = static_cast<std::size_t>(metadata.num_rows())};
}

/// Column-chunk statistics prove the chunk holds no nulls. Writers (including
/// parquet-cpp-arrow) mark columns optional even when every value is present,
/// so this is the only way the null-free fast paths ever fire on real files.
inline auto chunk_has_no_nulls(const parquet::FileMetaData& metadata, int group, int leaf_index)
    -> bool {
    const auto chunk = metadata.RowGroup(group)->ColumnChunk(leaf_index);
    // The encoded form, not `statistics()`: the null count is the same field
    // either way, and the typed object costs a pool-allocated min/max buffer
    // pair per chunk (see `chunk_stats`).
    const auto stats = chunk->encoded_statistics();
    return stats != nullptr && stats->has_null_count && stats->null_count == 0;
}

inline auto groups_have_no_nulls(const parquet::FileMetaData& metadata,
                                 const DirectDecodeGroups& groups, int leaf_index) -> bool {
    for (int group = groups.begin; group < groups.end; ++group) {
        if (!chunk_has_no_nulls(metadata, group, leaf_index)) {
            return false;
        }
    }
    return true;
}

/// `emit_run(values, count)`, when given, takes runs of consecutive selected
/// rows of a null-free group at once instead of one `emit` per row.
template <typename DType, typename Emit, typename EmitRun = std::nullptr_t>
inline auto decode_physical_column(parquet::arrow::FileReader& reader, int leaf_index,
                                   const ibex::runtime::Selection* selection,
                                   const DirectDecodeGroups& groups, Emit&& emit,
                                   EmitRun&& emit_run = nullptr) -> std::size_t;

/// Calls `run(offset, count)` for each run of consecutive rows in the strictly
/// increasing row indices [first, last), with offsets from `base`.
///
/// A filter that keeps most rows keeps them in long runs. Indices strictly
/// increase, so 64 of them are consecutive exactly when the last is 63 past
/// the first: one compare per 64 rows finds a run, which the caller then
/// copies as a block instead of gathering it row by row.
template <typename Run>
inline void for_each_selected_run(const std::size_t* first, const std::size_t* last,
                                  std::size_t base, Run&& run) {
    constexpr std::ptrdiff_t kBlock = 64;
    while (first != last) {
        const std::size_t start = *first;
        const std::size_t* end = first + 1;
        while (last - end >= kBlock &&
               end[kBlock - 1] == start + static_cast<std::size_t>(end - first + kBlock - 1)) {
            end += kBlock;
        }
        while (end != last && *end == start + static_cast<std::size_t>(end - first)) {
            ++end;
        }
        run(start - base, static_cast<std::size_t>(end - first));
        first = end;
    }
}

/// Rows a row-group range contributes: all of them, or the selected subset.
inline auto decode_output_rows(const ibex::runtime::Selection* selection,
                               const DirectDecodeGroups& groups) -> std::size_t {
    if (selection == nullptr) {
        return groups.rows;
    }
    const auto first = std::lower_bound(selection->begin(), selection->end(), groups.source_start);
    const auto last = std::lower_bound(first, selection->end(), groups.source_start + groups.rows);
    return static_cast<std::size_t>(std::distance(first, last));
}

/// Decode a row-group range into a buffer the caller already sized.
///
/// Split out from `decode_numeric_column` so that a caller holding the whole
/// column can hand each row-group range its own slice and decode the ranges
/// concurrently. It takes a raw pointer rather than the column on purpose:
/// `Column::span()` detaches copy-on-write storage, which is not safe to call
/// from several workers at once, so the destination pointer has to be taken
/// once before any of them start.
///
/// `output_data` must have room for `decode_output_rows(selection, groups)`.
template <typename DType, typename Out, bool SameLayout, typename Convert>
inline auto decode_numeric_into(parquet::arrow::FileReader& reader, int leaf_index,
                                const ibex::runtime::Selection* selection,
                                const DirectDecodeGroups& groups, Out* output_data,
                                std::size_t output_rows, DirectValidity& validity,
                                Convert&& convert) -> std::size_t {
    using Raw = typename DType::c_type;
    const auto& metadata = *reader.parquet_reader()->metadata();
    const bool optional = metadata.schema()->Column(leaf_index)->max_definition_level() != 0;
    if (selection != nullptr || (optional && !groups_have_no_nulls(metadata, groups, leaf_index))) {
        std::size_t output_pos = 0;
        const auto emitted = decode_physical_column<DType>(
            reader, leaf_index, selection, groups,
            [&](const Raw* value) {
                validity.append(value != nullptr);
                output_data[output_pos++] = value == nullptr ? Out{} : convert(*value);
            },
            [&](const Raw* run, std::size_t count) {
                validity.append_valid(count);
                if constexpr (SameLayout) {
                    std::memcpy(output_data + output_pos, run, count * sizeof(Raw));
                } else {
                    for (std::size_t i = 0; i < count; ++i) {
                        output_data[output_pos + i] = convert(run[i]);
                    }
                }
                output_pos += count;
            });
        if (output_pos != output_rows || emitted != output_rows) {
            throw std::runtime_error("parquet::read: selected decoder emitted the wrong row count");
        }
        return emitted;
    }

    std::size_t emitted = 0;
    std::unique_ptr<Raw[]> converted_values;
    if constexpr (!SameLayout) {
        converted_values.reset(new Raw[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
    } else {
        static_assert(std::is_same_v<Raw, Out>);
    }
    std::unique_ptr<std::int16_t[]> definitions;
    if (optional) {
        definitions.reset(new std::int16_t[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
    }
    for (int group = groups.begin; group < groups.end; ++group) {
        auto row_group = reader.parquet_reader()->RowGroup(group);
        auto column = row_group->Column(leaf_index);
        if (column->type() != DType::type_num) {
            throw std::runtime_error("parquet::read: physical column type does not match schema");
        }
        auto typed = std::static_pointer_cast<parquet::TypedColumnReader<DType>>(column);
        const auto group_rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        std::size_t row = 0;
        while (row < group_rows && typed->HasNext()) {
            const auto request = static_cast<std::int64_t>(std::min<std::size_t>(
                static_cast<std::size_t>(kDirectDecodeBatchRows), group_rows - row));
            std::int64_t values_read = 0;
            Raw* destination = nullptr;
            if constexpr (SameLayout) {
                destination = output_data + emitted;
            } else {
                destination = converted_values.get();
            }
            const std::int64_t levels_read =
                typed->ReadBatch(request, optional ? definitions.get() : nullptr, nullptr,
                                 destination, &values_read);
            if (levels_read <= 0 || levels_read != values_read) {
                throw std::runtime_error(
                    "parquet::read: dense column decoder made no progress or found a null "
                    "value that contradicts the column statistics");
            }
            const auto count = static_cast<std::size_t>(values_read);
            if constexpr (!SameLayout) {
                for (std::size_t i = 0; i < count; ++i) {
                    output_data[emitted + i] = convert(converted_values[i]);
                }
            }
            validity.append_valid(count);
            emitted += count;
            row += static_cast<std::size_t>(levels_read);
        }
        if (row != group_rows) {
            throw std::runtime_error("parquet::read: column ended before its row group");
        }
    }
    return emitted;
}

/// Decode a whole column, sizing its buffer first. The serial entry point;
/// `decode_numeric_into` is the same decode against a caller-owned buffer.
template <typename DType, typename Out, bool SameLayout, typename Convert>
inline auto decode_numeric_column(parquet::arrow::FileReader& reader, int leaf_index,
                                  const ibex::runtime::Selection* selection,
                                  const DirectDecodeGroups& groups, ibex::Column<Out>& out,
                                  DirectValidity& validity, Convert&& convert) -> std::size_t {
    const std::size_t output_start = out.size();
    const std::size_t output_rows = decode_output_rows(selection, groups);
    if constexpr (::ibex::detail::overwrite_safe_v<Out>) {
        out.resize_for_overwrite(output_start + output_rows);
    } else {
        out.resize(output_start + output_rows);
    }
    return decode_numeric_into<DType, Out, SameLayout>(
        reader, leaf_index, selection, groups, out.span().data() + output_start, output_rows,
        validity, std::forward<Convert>(convert));
}

/// Dense String decode — the counterpart of decode_numeric_column's bulk path,
/// which strings never had: every full read of a non-dictionary string column
/// went through the level-aware per-value loop.
///
/// Two costs disappear when the chunk statistics prove the group is null-free:
/// definition levels are not decoded at all (6M int16 of scratch traffic on
/// lineitem), and validity is bumped in bulk rather than a bit per row.
///
/// The third cost is the one that actually dominated: `Column<std::string>`'s
/// flat character buffer was never reserved (only its offsets were), so it grew
/// by doubling — re-copying l_comment's ~160MB of text about as many times as it
/// takes to reach that size. The column chunk's uncompressed byte size is a
/// close upper bound on the decoded characters (it also carries a 4-byte length
/// per value), so one reserve up front removes the whole reallocation chain.
inline auto decode_string_column(parquet::arrow::FileReader& reader, int leaf_index,
                                 const ibex::runtime::Selection* selection,
                                 const DirectDecodeGroups& groups, ibex::Column<std::string>& out,
                                 DirectValidity& validity) -> std::size_t {
    const auto& metadata = *reader.parquet_reader()->metadata();
    const bool optional = metadata.schema()->Column(leaf_index)->max_definition_level() != 0;

    if (selection != nullptr || (optional && !groups_have_no_nulls(metadata, groups, leaf_index))) {
        return decode_physical_column<parquet::ByteArrayType>(
            reader, leaf_index, selection, groups, [&](const parquet::ByteArray* value) {
                validity.append(value != nullptr);
                out.push_back(
                    value == nullptr
                        ? std::string_view{}
                        : std::string_view{
                              reinterpret_cast<const char*>(  // NOLINT(*-reinterpret-cast)
                                  value->ptr),
                              value->len});
            });
    }

    // A PLAIN chunk's uncompressed byte size bounds the characters it decodes
    // to (it also carries a 4-byte length per value, so it overshoots
    // slightly). That bound is what lets the values be written straight
    // through cursors instead of one push_back -- see
    // Column<std::string>::begin_bulk_append. A chunk with a dictionary page
    // has no such bound: each distinct value is stored once and decodes once
    // per row (Polars' `c_mktsegment`: 150,000 rows from a 178-byte
    // dictionary). Those batches reserve their own bytes first.
    std::size_t chars_bound = 0;
    for (int group = groups.begin; group < groups.end; ++group) {
        chars_bound += static_cast<std::size_t>(
            metadata.RowGroup(group)->ColumnChunk(leaf_index)->total_uncompressed_size());
    }
    auto writer = out.begin_bulk_append(groups.rows, chars_bound);

    std::unique_ptr<parquet::ByteArray[]> values(
        new parquet::ByteArray[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
    std::size_t emitted = 0;

    for (int group = groups.begin; group < groups.end; ++group) {
        auto row_group = reader.parquet_reader()->RowGroup(group);
        auto column = row_group->Column(leaf_index);
        if (column->type() != parquet::ByteArrayType::type_num) {
            throw std::runtime_error("parquet::read: physical column type does not match schema");
        }
        auto typed = std::static_pointer_cast<parquet::ByteArrayReader>(column);
        const auto group_rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        const bool unbounded =
            metadata.RowGroup(group)->ColumnChunk(leaf_index)->has_dictionary_page();
        std::size_t row = 0;
        while (row < group_rows && typed->HasNext()) {
            const auto request = static_cast<std::int64_t>(std::min<std::size_t>(
                static_cast<std::size_t>(kDirectDecodeBatchRows), group_rows - row));
            std::int64_t values_read = 0;
            const std::int64_t levels_read =
                typed->ReadBatch(request, nullptr, nullptr, values.get(), &values_read);
            if (levels_read <= 0 || levels_read != values_read) {
                throw std::runtime_error(
                    "parquet::read: dense string decoder made no progress or found a null value "
                    "that contradicts the column statistics");
            }
            const auto count = static_cast<std::size_t>(values_read);
            if (unbounded) {
                std::size_t bytes = 0;
                for (std::size_t i = 0; i < count; ++i) {
                    bytes += values[i].len;
                }
                out.ensure_bulk_capacity(writer, bytes);
            }
            // The ByteArray points into the page's decompression buffer, so the
            // copy has to happen before the next ReadBatch reuses it.
            for (std::size_t i = 0; i < count; ++i) {
                writer.append(std::string_view{
                    reinterpret_cast<const char*>(values[i].ptr),  // NOLINT(*-reinterpret-cast)
                    values[i].len});
            }
            validity.append_valid(count);
            emitted += count;
            row += static_cast<std::size_t>(levels_read);
        }
        if (row != group_rows) {
            throw std::runtime_error("parquet::read: column ended before its row group");
        }
    }
    out.finish_bulk_append(writer);
    return emitted;
}

}  // namespace

// Outside the anonymous namespace: ParquetLazyReaderFactoryState, which has
// external linkage, holds one (GCC's -Wsubobject-linkage).
/// One scan's dictionary columns, each as the first unit to decode it found
/// its labels, for the scan's later units to share.
///
/// A writer gives every row group's column chunk its own dictionary page,
/// usually over the same labels, though not in the same order (Polars lists
/// them as each row group first meets them). Each unit then built the same
/// dictionary again, string by string, and the scan's unifier interned each
/// unit's anew to remap it onto its shared one. A unit whose pages hold only a
/// cached entry's labels maps them through the entry's index -- lookups, no
/// inserts or allocations -- and shares the entry's dictionary, so the
/// unifier sees one dictionary and interns it once.
class ParquetDictionaryCache {
   public:
    struct Entry {
        /// What a unit's pages are looked up in. The cache's own copy:
        /// `shared`'s dictionary only grows, but it is shared with every
        /// column handed out, and may grow on another thread.
        std::vector<std::string> labels;
        ibex::Column<ibex::Categorical>::index_map index;  ///< label -> code in `labels`
        /// No rows; the units' columns are `shared.with_codes(codes)`.
        ibex::Column<ibex::Categorical> shared;
    };

    [[nodiscard]] auto find(int leaf_index) const -> std::shared_ptr<const Entry> {
        const std::lock_guard lock(mutex_);
        const auto found = entries_.find(leaf_index);
        return found == entries_.end() ? nullptr : found->second;
    }

    /// The entry for `leaf_index`: `labels`, unless another unit published
    /// first.
    auto publish(int leaf_index, const std::vector<std::string>& labels)
        -> std::shared_ptr<const Entry> {
        const std::lock_guard lock(mutex_);
        auto& entry = entries_[leaf_index];
        if (entry == nullptr) {
            Entry built{
                .labels = labels, .index = {}, .shared = ibex::Column<ibex::Categorical>{labels}};
            built.index.reserve(labels.size());
            for (std::size_t i = 0; i < labels.size(); ++i) {
                built.index.emplace(labels[i], static_cast<std::int32_t>(i));
            }
            entry = std::make_shared<const Entry>(std::move(built));
        }
        return entry;
    }

   private:
    mutable std::mutex mutex_;
    std::map<int, std::shared_ptr<const ParquetDictionaryCache::Entry>> entries_;
};

namespace {

/// Decode a dictionary column's selected rows as codes over `dictionary`.
///
/// With a `cache`, a unit whose every page dictionary holds only cached labels
/// maps its codes through the entry's index and sets `shared` to the entry: the
/// codes are over its dictionary, and `dictionary` is left empty. On the first
/// page with another label (or a PLAIN page) the unit falls back to interning,
/// starting from the cached labels so the codes it wrote stay valid. A unit
/// that found no entry publishes its dictionary for the units after it.
inline auto decode_dictionary_column(
    parquet::arrow::FileReader& reader, int leaf_index, const ibex::runtime::Selection* selection,
    const DirectDecodeGroups& groups, std::vector<std::string>& dictionary,
    ibex::Column<ibex::Categorical>::codes_storage& codes, DirectValidity& validity,
    ParquetDictionaryCache* cache = nullptr,
    std::shared_ptr<const ParquetDictionaryCache::Entry>* shared = nullptr) -> std::size_t {
    const auto cached = cache != nullptr ? cache->find(leaf_index) : nullptr;
    // Codes are over `cached->labels` until a page differs.
    bool on_cached = cached != nullptr;
    // Hashed and looked up by view: a label already interned costs no
    // allocation, and a unit's first dictionary no tree of string compares.
    ibex::Column<ibex::Categorical>::index_map index;
    auto leave_cached = [&] {
        if (!on_cached) {
            return;
        }
        on_cached = false;
        dictionary = cached->labels;
        index.reserve(dictionary.size());
        for (std::size_t i = 0; i < dictionary.size(); ++i) {
            index.emplace(dictionary[i], static_cast<std::int32_t>(i));
        }
    };
    auto intern = [&](std::string_view value) {
        leave_cached();
        if (auto found = index.find(value); found != index.end()) {
            return found->second;
        }
        const auto code = static_cast<std::int32_t>(dictionary.size());
        index.emplace(std::string(value), code);
        dictionary.emplace_back(value);
        return code;
    };
    // `map[i]` = the cached code of page label i, when every label is cached.
    auto map_to_cached = [&](const parquet::ByteArray* page, std::int32_t size,
                             std::vector<std::int32_t>& map) {
        map.clear();
        map.reserve(static_cast<std::size_t>(size));
        for (std::int32_t i = 0; i < size; ++i) {
            const auto found = cached->index.find(std::string_view(
                reinterpret_cast<const char*>(page[i].ptr),  // NOLINT(*-reinterpret-cast)
                page[i].len));
            if (found == cached->index.end()) {
                map.clear();
                return false;
            }
            map.push_back(found->second);
        }
        return true;
    };

    std::unique_ptr<std::int32_t[]> local_codes(
        new std::int32_t[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
    std::unique_ptr<std::int16_t[]> definitions(
        new std::int16_t[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
    // Only for a row group whose pages fall back to PLAIN (see below).
    std::unique_ptr<parquet::ByteArray[]> plain_values;
    const auto& metadata = *reader.parquet_reader()->metadata();
    std::size_t group_start = groups.source_start;
    std::size_t selected_pos =
        selection == nullptr
            ? 0
            : static_cast<std::size_t>(
                  std::lower_bound(selection->begin(), selection->end(), group_start) -
                  selection->begin());
    std::size_t emitted = 0;

    for (int group = groups.begin; group < groups.end; ++group) {
        const auto group_rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        std::size_t selected_end = selected_pos;
        if (selection != nullptr) {
            // Binary search: walking the selection to the group's end read
            // every selected row's index once more per decoded column.
            selected_end = static_cast<std::size_t>(
                std::lower_bound(selection->begin() + static_cast<std::ptrdiff_t>(selected_pos),
                                 selection->end(), group_start + group_rows) -
                selection->begin());
            if (selected_end == selected_pos) {
                group_start += group_rows;
                continue;
            }
        }

        auto row_group = reader.parquet_reader()->RowGroup(group);
        auto column = dictionary_column_reader(*row_group, leaf_index);
        if (column == nullptr) {
            throw std::runtime_error("parquet::read: dictionary column changed encoding");
        }
        const auto* descriptor = column->descr();
        if (descriptor->max_repetition_level() != 0 || descriptor->max_definition_level() > 1) {
            throw std::runtime_error("parquet::read: nested columns are not supported");
        }
        const bool optional = descriptor->max_definition_level() != 0;
        // Chunk statistics proving null_count == 0 let this group skip
        // definition-level decoding and the per-row validity branch.
        const bool use_defs = optional && !chunk_has_no_nulls(metadata, group, leaf_index);
        auto typed = std::static_pointer_cast<parquet::ByteArrayReader>(column);
        std::vector<std::int32_t> local_to_global;
        // Set when a data page turns out not to be dictionary-encoded, which a
        // chunk without encoding stats cannot rule out: a writer's fallback to
        // PLAIN, for the rest of the chunk. The column is Categorical already,
        // so the remaining values are read as strings and interned. Their
        // "local" codes are then global codes, and `local_to_global` becomes
        // the identity so the emit loops below serve both cases.
        bool plain_pages = false;
        const parquet::ByteArray* interned_dictionary = nullptr;
        std::int32_t interned_size = 0;

        std::size_t row = 0;
        while (row < group_rows && typed->HasNext()) {
            const auto request = static_cast<std::int64_t>(std::min<std::size_t>(
                static_cast<std::size_t>(kDirectDecodeBatchRows), group_rows - row));
            std::int64_t codes_read = 0;
            const parquet::ByteArray* local_dictionary = nullptr;
            std::int32_t dictionary_size = 0;
            std::int64_t levels_read = 0;
            if (!plain_pages) {
                try {
                    levels_read = typed->ReadBatchWithDictionary(
                        request, use_defs ? definitions.get() : nullptr, nullptr, local_codes.get(),
                        &codes_read, &local_dictionary, &dictionary_size);
                } catch (const parquet::ParquetException& error) {
                    if (!is_dictionary_page_mismatch(error)) {
                        throw;
                    }
                    plain_pages = true;
                }
            }
            if (plain_pages) {
                if (plain_values == nullptr) {
                    plain_values.reset(
                        new parquet::ByteArray[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
                }
                levels_read = typed->ReadBatch(request, use_defs ? definitions.get() : nullptr,
                                               nullptr, plain_values.get(), &codes_read);
                for (std::int64_t i = 0; i < codes_read; ++i) {
                    const auto& value = plain_values[static_cast<std::size_t>(i)];
                    local_codes[static_cast<std::size_t>(i)] = intern(std::string_view(
                        reinterpret_cast<const char*>(value.ptr),  // NOLINT(*-reinterpret-cast)
                        value.len));
                }
                // Rebuilt whole each batch: the dictionary is small (that is
                // why the column is Categorical), and the map it replaces was
                // the row group's local-to-global one, not an identity.
                local_to_global.resize(dictionary.size());
                std::iota(local_to_global.begin(), local_to_global.end(), 0);
            }
            if (levels_read <= 0) {
                throw std::runtime_error("parquet::read: dictionary decoder made no progress");
            }
            // Every batch exposes the chunk's dictionary again. A column chunk
            // has one dictionary page, so it is interned once, not once per
            // batch: re-interning 5000 labels per 64k rows was a third of a
            // filtered scan's CPU.
            if (local_dictionary != nullptr &&
                (local_dictionary != interned_dictionary || dictionary_size != interned_size)) {
                interned_dictionary = local_dictionary;
                interned_size = dictionary_size;
                local_to_global.clear();
                if (on_cached) {
                    (void)map_to_cached(local_dictionary, dictionary_size, local_to_global);
                }
                local_to_global.reserve(static_cast<std::size_t>(dictionary_size));
                for (std::int32_t i = static_cast<std::int32_t>(local_to_global.size());
                     i < dictionary_size; ++i) {
                    const auto& value = local_dictionary[i];
                    local_to_global.push_back(intern(std::string_view(
                        reinterpret_cast<const char*>(value.ptr),  // NOLINT(*-reinterpret-cast)
                        value.len)));
                }
            }
            if (local_to_global.empty() && codes_read != 0) {
                throw std::runtime_error("parquet::read: dictionary page was not exposed");
            }

            if (selection == nullptr && !use_defs) {
                for (std::int64_t offset = 0; offset < codes_read; ++offset) {
                    const auto local = local_codes[static_cast<std::size_t>(offset)];
                    if (local < 0 || static_cast<std::size_t>(local) >= local_to_global.size()) {
                        throw std::runtime_error("parquet::read: invalid dictionary index");
                    }
                    codes.push_back(local_to_global[static_cast<std::size_t>(local)]);
                }
                validity.append_valid(static_cast<std::size_t>(codes_read));
                emitted += static_cast<std::size_t>(codes_read);
                row += static_cast<std::size_t>(levels_read);
                continue;
            }
            if (selection != nullptr && codes_read == levels_read) {
                // No null in this batch: a row's code is at its own offset, so
                // only the selected rows are looked at, as the string scan
                // filter does, instead of walking and testing every row.
                const std::size_t batch_first = group_start + row;
                const std::size_t batch_end = batch_first + static_cast<std::size_t>(levels_read);
                const auto* first = selection->data() + selected_pos;
                const auto* last =
                    std::lower_bound(first, selection->data() + selected_end, batch_end);
                const auto taken = static_cast<std::size_t>(last - first);
                for_each_selected_run(
                    first, last, batch_first, [&](std::size_t offset, std::size_t count) {
                        for (std::size_t i = offset; i < offset + count; ++i) {
                            const auto local = local_codes[i];
                            if (local < 0 ||
                                static_cast<std::size_t>(local) >= local_to_global.size()) {
                                throw std::runtime_error("parquet::read: invalid dictionary index");
                            }
                            codes.push_back(local_to_global[static_cast<std::size_t>(local)]);
                        }
                    });
                selected_pos += taken;
                validity.append_valid(taken);
                emitted += taken;
                row += static_cast<std::size_t>(levels_read);
                continue;
            }

            std::size_t code_pos = 0;
            for (std::int64_t offset = 0; offset < levels_read; ++offset) {
                const bool valid = !use_defs || definitions[static_cast<std::size_t>(offset)] == 1;
                const std::size_t source_row = group_start + row + static_cast<std::size_t>(offset);
                bool keep = selection == nullptr;
                if (selection != nullptr && selected_pos < selected_end &&
                    (*selection)[selected_pos] == source_row) {
                    keep = true;
                    ++selected_pos;
                }
                if (keep) {
                    validity.append(valid);
                    if (!valid) {
                        codes.push_back(intern(std::string{}));
                    } else {
                        const auto local = local_codes[code_pos];
                        if (local < 0 ||
                            static_cast<std::size_t>(local) >= local_to_global.size()) {
                            throw std::runtime_error("parquet::read: invalid dictionary index");
                        }
                        codes.push_back(local_to_global[static_cast<std::size_t>(local)]);
                    }
                    ++emitted;
                }
                code_pos += static_cast<std::size_t>(valid);
            }
            if (code_pos != static_cast<std::size_t>(codes_read)) {
                throw std::runtime_error("parquet::read: inconsistent definition levels");
            }
            row += static_cast<std::size_t>(levels_read);
        }
        if (row != group_rows) {
            throw std::runtime_error("parquet::read: column ended before its row group");
        }
        group_start += group_rows;
    }
    if (shared != nullptr) {
        if (on_cached) {
            *shared = cached;
        } else if (cache != nullptr && cached == nullptr && !dictionary.empty()) {
            auto entry = cache->publish(leaf_index, dictionary);
            if (entry->labels == dictionary) {
                *shared = std::move(entry);
                dictionary.clear();
            }
        }
    }
    return emitted;
}

/// Which data pages of one column chunk a sparse selection reads, from the
/// chunk's offset index (a page index the writer stored; nullopt without one).
///
/// Skipping a row with TypedColumnReader::Skip still reads and decompresses
/// every page it passes over, so a needle-in-haystack selection paid for the
/// whole chunk: PDS-H q10 re-reads c_name/c_address/c_comment/... for its 20
/// result customers, and that decompressed nearly every page of those wide
/// zstd string columns, ~60 ms trailing off over 13 row groups. A page reader
/// whose data-page filter rejects the pages no selected row lies in never
/// decompresses them. The column reader then sees only the kept pages, so a
/// row is addressed by its position in that kept stream: `kept_before[p]` is
/// how many kept rows precede page p.
/// A selection at most this dense (rows per selected row) is worth reading the
/// offset index for: thinner ones leave most pages without a selected row.
inline constexpr std::size_t kSparsePagePlanMinRowsPerSelected = 1024;

struct SparsePagePlan {
    std::vector<char> keep;                ///< per data page: holds a selected row
    std::vector<std::size_t> first_row;    ///< per data page: group-local first row
    std::vector<std::size_t> kept_before;  ///< per data page: kept rows before it
};

inline auto sparse_page_plan(parquet::ParquetFileReader& file, int group, int leaf_index,
                             std::size_t group_rows, const ibex::runtime::Selection& selection,
                             std::size_t begin, std::size_t end, std::size_t group_start)
    -> std::optional<SparsePagePlan> {
    auto page_index = file.GetPageIndexReader();
    if (page_index == nullptr) {
        return std::nullopt;
    }
    auto group_index = page_index->RowGroup(group);
    auto offset_index = group_index == nullptr ? nullptr : group_index->GetOffsetIndex(leaf_index);
    if (offset_index == nullptr) {
        return std::nullopt;
    }
    const auto& pages = offset_index->page_locations();
    if (pages.size() < 2) {
        return std::nullopt;
    }
    SparsePagePlan plan;
    plan.first_row.reserve(pages.size());
    for (std::size_t p = 0; p < pages.size(); ++p) {
        const auto first = pages[p].first_row_index;
        // An index that does not describe this chunk's rows is not used.
        if (first < 0 || static_cast<std::size_t>(first) >= group_rows || (p == 0 && first != 0) ||
            (p > 0 && static_cast<std::size_t>(first) <= plan.first_row.back())) {
            return std::nullopt;
        }
        plan.first_row.push_back(static_cast<std::size_t>(first));
    }
    plan.keep.assign(pages.size(), 0);
    for (std::size_t i = begin; i < end; ++i) {
        const std::size_t row = selection[i] - group_start;
        const auto page = static_cast<std::size_t>(
            std::upper_bound(plan.first_row.begin(), plan.first_row.end(), row) -
            plan.first_row.begin() - 1);
        plan.keep[page] = 1;
    }
    if (std::ranges::all_of(plan.keep, [](char k) { return k != 0; })) {
        return std::nullopt;  // nothing to skip
    }
    plan.kept_before.resize(pages.size());
    std::size_t kept = 0;
    for (std::size_t p = 0; p < pages.size(); ++p) {
        plan.kept_before[p] = kept;
        if (plan.keep[p] != 0) {
            const std::size_t next = p + 1 < pages.size() ? plan.first_row[p + 1] : group_rows;
            kept += next - plan.first_row[p];
        }
    }
    return plan;
}

template <typename DType, typename Emit, typename EmitRun>
inline auto decode_physical_column(parquet::arrow::FileReader& reader, int leaf_index,
                                   const ibex::runtime::Selection* selection,
                                   const DirectDecodeGroups& groups, Emit&& emit,
                                   EmitRun&& emit_run) -> std::size_t {
    using Raw = typename DType::c_type;

    std::unique_ptr<Raw[]> values(new Raw[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
    std::unique_ptr<std::int16_t[]> definitions(
        new std::int16_t[static_cast<std::size_t>(kDirectDecodeBatchRows)]);

    const auto& metadata = *reader.parquet_reader()->metadata();
    std::size_t group_start = groups.source_start;
    std::size_t selected_pos =
        selection == nullptr
            ? 0
            : static_cast<std::size_t>(
                  std::lower_bound(selection->begin(), selection->end(), group_start) -
                  selection->begin());
    std::size_t emitted = 0;

    for (int group = groups.begin; group < groups.end; ++group) {
        const auto group_rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        std::size_t selected_end = selected_pos;
        if (selection != nullptr) {
            // Binary search: walking the selection to the group's end read
            // every selected row's index once more per decoded column.
            selected_end = static_cast<std::size_t>(
                std::lower_bound(selection->begin() + static_cast<std::ptrdiff_t>(selected_pos),
                                 selection->end(), group_start + group_rows) -
                selection->begin());
            if (selected_end == selected_pos) {
                group_start += group_rows;
                continue;
            }
        }

        auto row_group = reader.parquet_reader()->RowGroup(group);
        auto column = row_group->Column(leaf_index);
        if (column->type() != DType::type_num) {
            throw std::runtime_error("parquet::read: physical column type does not match schema");
        }
        const auto* descriptor = column->descr();
        if (descriptor->max_repetition_level() != 0 || descriptor->max_definition_level() > 1) {
            throw std::runtime_error("parquet::read: nested columns are not supported");
        }
        const bool optional = descriptor->max_definition_level() != 0;
        auto typed = std::static_pointer_cast<parquet::TypedColumnReader<DType>>(column);

        // Null-free columns (required, or optional with chunk statistics
        // proving null_count == 0) have a 1:1 mapping between logical rows
        // and physical values, which unlocks two selected fast paths.
        // Columns that may hold nulls stay on the level-aware path below
        // because TypedColumnReader::Skip counts physical values rather than
        // logical rows, and nulls have no physical value to skip.
        const bool group_null_free = !optional || chunk_has_no_nulls(metadata, group, leaf_index);
        const std::size_t group_selected = selected_end - selected_pos;
        // Skip() only avoids decode work when a gap covers the rest of a data
        // page; partial-page gaps are decoded into scratch anyway, so for
        // scattered selections the per-call overhead makes it a net loss.
        // Route needle-in-haystack selections through Skip and everything
        // else through dense batch decode + gather.
        bool group_sparse =
            group_selected > 0 &&
            group_rows / group_selected > static_cast<std::size_t>(kDirectDecodeBatchRows);
        // A page plan (see SparsePagePlan) also makes a selection sparse when
        // it skips at least half the chunk's pages: the threshold above weighs
        // Skip's per-call cost against decoding, but a skipped page is never
        // decompressed at all. q10's 20-customer refetch puts two selected rows
        // in some 122,880-row groups, which the threshold sends to the dense
        // path below -- decompressing every page of c_comment for two rows.
        // Only read the offset index for selections this thin.
        std::optional<SparsePagePlan> plan;
        if (selection != nullptr && group_null_free && group_selected > 0 &&
            (group_sparse || group_selected * kSparsePagePlanMinRowsPerSelected <= group_rows)) {
            plan = sparse_page_plan(*reader.parquet_reader(), group, leaf_index, group_rows,
                                    *selection, selected_pos, selected_end, group_start);
            if (plan.has_value() && !group_sparse) {
                const auto kept = static_cast<std::size_t>(std::ranges::count(plan->keep, 1));
                group_sparse = kept * 2 <= plan->keep.size();
            }
        }
        if (selection != nullptr && group_null_free && group_sparse) {
            // Pages holding no selected row are filtered out before they are
            // decompressed; positions below are then in the stream of kept
            // pages.
            std::vector<std::size_t> page_first;
            std::vector<std::size_t> kept_before;
            if (plan.has_value()) {
                auto pager = row_group->GetColumnPageReader(leaf_index);
                pager->set_data_page_filter([keep = std::move(plan->keep), page = std::size_t{0}](
                                                const parquet::DataPageStats& /*stats*/) mutable {
                    if (page >= keep.size()) {
                        throw std::runtime_error(
                            "parquet::read: column has more data pages than its offset "
                            "index lists");
                    }
                    return keep[page++] == 0;
                });
                typed = std::static_pointer_cast<parquet::TypedColumnReader<DType>>(
                    parquet::ColumnReader::Make(descriptor, std::move(pager)));
                page_first = std::move(plan->first_row);
                kept_before = std::move(plan->kept_before);
            }
            const auto stream_of = [&](std::size_t row) -> std::size_t {
                if (page_first.empty()) {
                    return row;
                }
                const auto page = static_cast<std::size_t>(
                    std::upper_bound(page_first.begin(), page_first.end(), row) -
                    page_first.begin() - 1);
                return kept_before[page] + (row - page_first[page]);
            };
            std::size_t stream_row = 0;
            while (selected_pos < selected_end) {
                const std::size_t target = (*selection)[selected_pos];
                const std::size_t gap = stream_of(target - group_start) - stream_row;
                if (gap != 0) {
                    const auto skipped = typed->Skip(static_cast<std::int64_t>(gap));
                    if (skipped != static_cast<std::int64_t>(gap)) {
                        throw std::runtime_error(
                            "parquet::read: column ended while skipping rejected rows");
                    }
                    stream_row += gap;
                }

                std::size_t run = 1;
                while (selected_pos + run < selected_end &&
                       (*selection)[selected_pos + run] == target + run &&
                       run < static_cast<std::size_t>(kDirectDecodeBatchRows)) {
                    ++run;
                }
                // Skip() consumes definition levels through its internal
                // scratch ReadBatch, so our reads on an optional column must
                // consume them too or the level decoder falls out of step.
                // ReadBatch stops at page boundaries, so loop until the run
                // is complete — and emit each partial batch before the next
                // read: ByteArray values point into the current page's
                // decompression buffer, which the next page's read reuses.
                std::size_t got = 0;
                while (got < run) {
                    std::int64_t values_read = 0;
                    const auto levels_read =
                        typed->ReadBatch(static_cast<std::int64_t>(run - got),
                                         optional ? definitions.get() : nullptr, nullptr,
                                         values.get(), &values_read);
                    if (levels_read <= 0 || values_read != levels_read) {
                        throw std::runtime_error(
                            "parquet::read: column ended or held an unexpected null while "
                            "reading selected rows");
                    }
                    for (std::int64_t i = 0; i < levels_read; ++i) {
                        emit(&values[static_cast<std::size_t>(i)]);
                    }
                    got += static_cast<std::size_t>(levels_read);
                }
                emitted += run;
                selected_pos += run;
                stream_row += run;
            }
            group_start += group_rows;
            continue;
        }
        if (selection != nullptr && group_null_free) {
            // Dense batch decode + gather of the selected offsets. Definition
            // levels stay unread: nothing else consumes levels in this branch
            // and the group is proven null-free. Once the selection is
            // exhausted the rest of the group is never decoded.
            std::size_t row = 0;
            while (selected_pos < selected_end) {
                if (row >= group_rows || !typed->HasNext()) {
                    throw std::runtime_error(
                        "parquet::read: column ended while reading selected rows");
                }
                const auto request = static_cast<std::int64_t>(std::min<std::size_t>(
                    static_cast<std::size_t>(kDirectDecodeBatchRows), group_rows - row));
                std::int64_t values_read = 0;
                const std::int64_t levels_read =
                    typed->ReadBatch(request, nullptr, nullptr, values.get(), &values_read);
                if (levels_read <= 0 || values_read != levels_read) {
                    throw std::runtime_error(
                        "parquet::read: column ended or held an unexpected null while reading "
                        "selected rows");
                }
                const std::size_t batch_start = group_start + row;
                const std::size_t batch_end = batch_start + static_cast<std::size_t>(levels_read);
                if constexpr (!std::is_null_pointer_v<std::remove_cvref_t<EmitRun>>) {
                    const auto* first = selection->data() + selected_pos;
                    const auto* last =
                        std::lower_bound(first, selection->data() + selected_end, batch_end);
                    for_each_selected_run(first, last, batch_start,
                                          [&](std::size_t offset, std::size_t count) {
                                              emit_run(&values[offset], count);
                                          });
                    emitted += static_cast<std::size_t>(last - first);
                    selected_pos += static_cast<std::size_t>(last - first);
                } else {
                    while (selected_pos < selected_end && (*selection)[selected_pos] < batch_end) {
                        emit(&values[(*selection)[selected_pos] - batch_start]);
                        ++emitted;
                        ++selected_pos;
                    }
                }
                row += static_cast<std::size_t>(levels_read);
            }
            group_start += group_rows;
            continue;
        }

        std::size_t row = 0;
        while (row < group_rows && typed->HasNext()) {
            const auto request = static_cast<std::int64_t>(std::min<std::size_t>(
                static_cast<std::size_t>(kDirectDecodeBatchRows), group_rows - row));
            std::int64_t values_read = 0;
            const std::int64_t levels_read =
                typed->ReadBatch(request, optional ? definitions.get() : nullptr, nullptr,
                                 values.get(), &values_read);
            if (levels_read <= 0) {
                throw std::runtime_error("parquet::read: column decoder made no progress");
            }

            std::size_t raw_pos = 0;
            for (std::int64_t offset = 0; offset < levels_read; ++offset) {
                const bool valid = !optional || definitions[static_cast<std::size_t>(offset)] == 1;
                const std::size_t source_row = group_start + row + static_cast<std::size_t>(offset);
                bool keep = selection == nullptr;
                if (selection != nullptr && selected_pos < selected_end &&
                    (*selection)[selected_pos] == source_row) {
                    keep = true;
                    ++selected_pos;
                }
                if (keep) {
                    emit(valid ? &values[raw_pos] : nullptr);
                    ++emitted;
                }
                raw_pos += static_cast<std::size_t>(valid);
            }
            if (raw_pos != static_cast<std::size_t>(values_read)) {
                throw std::runtime_error("parquet::read: inconsistent definition levels");
            }
            row += static_cast<std::size_t>(levels_read);
        }
        if (row != group_rows) {
            throw std::runtime_error("parquet::read: column ended before its row group");
        }
        group_start += group_rows;
    }
    return emitted;
}

/// Decodes one row-group range of a column into the slice starting at
/// `output_start`. Returns the rows emitted.
using ShardDecodeFn = std::function<std::size_t(
    parquet::arrow::FileReader&, const DirectDecodeGroups&, std::size_t, std::size_t)>;

/// Runs once, on the calling thread, after every `ShardDecodeFn` call for a
/// column has returned; finishes assembling `entry.column`. Only dictionary
/// needs one — see `ShardedColumn`'s comment.
using ShardFinalizeFn = std::function<void(ibex::runtime::ColumnEntry& entry)>;

/// A column whose row-group ranges can be decoded independently, with its
/// buffer already allocated and its decoder bound to that buffer.
///
/// What makes the ranges independent is that every range's output row count is
/// known before any decoding happens — from the footer, or from where the
/// selection crosses the range's row bounds — so each range owns a disjoint
/// slice of one flat buffer and there is nothing to merge afterwards, for
/// every type except one. The result is the same bytes the serial decode
/// would have written.
///
/// `Column<bool>` packs 64 rows into a word, so neighbouring ranges would
/// write the same word; a string's destination offset depends on the total
/// length of every preceding row; and a column with nulls shares a validity
/// bitmap, which has that same word-sharing problem — hence the null-free
/// requirement rather than a null-handling shard path, for every shardable
/// type including dictionary.
///
/// Dictionary is the one type that IS split despite needing a merge: its
/// codes are fixed-width, so writing them is exactly as parallel as any
/// numeric type — what differs is that a code only means something against
/// the per-row-group dictionary it was read with, and each shard reads its
/// own. `finalize`, run once on the calling thread after every shard's
/// `decode_range` has returned, unifies those per-shard dictionaries into one
/// and remaps the codes already written in place — the same per-chunk-to-one
/// remap `build_categorical_column` already does across Arrow chunks, done
/// here across shard outputs instead, and just as cheap for the same reason:
/// this path only exists for low-cardinality columns, so there are a handful
/// of strings to unify against millions of already-written codes.
struct ShardedColumn {
    ibex::runtime::ColumnEntry entry;
    ShardDecodeFn decode_range;
    /// Empty for every type except dictionary. See the class comment.
    ShardFinalizeFn finalize;
};

/// Size the destination buffer, hand its address to a decoder bound to it, and
/// leave the column in `entry`.
///
/// The address is taken once, here, rather than inside each range: `span()`
/// detaches copy-on-write storage, so several workers calling it at once would
/// race.
template <typename DType, typename Out, bool SameLayout, typename Convert>
inline auto sharded_numeric(ibex::runtime::ColumnEntry& entry, int leaf_index,
                            const ibex::runtime::Selection* selection, std::size_t output_rows,
                            Convert convert) -> ShardDecodeFn {
    entry.column = std::make_shared<ibex::runtime::ColumnValue>(ibex::Column<Out>{});
    auto& out = std::get<ibex::Column<Out>>(*entry.column);
    if constexpr (::ibex::detail::overwrite_safe_v<Out>) {
        out.resize_for_overwrite(output_rows);
    } else {
        out.resize(output_rows);
    }
    Out* const base = out.span().data();
    return [base, leaf_index, selection, convert](
               parquet::arrow::FileReader& reader, const DirectDecodeGroups& range,
               std::size_t output_start, std::size_t rows) -> std::size_t {
        DirectValidity validity(rows);
        const auto emitted = decode_numeric_into<DType, Out, SameLayout>(
            reader, leaf_index, selection, range, base + output_start, rows, validity, convert);
        if (emitted != rows || validity.position != rows || validity.has_null) {
            throw std::runtime_error("parquet::read: sharded decode produced the wrong row count");
        }
        return emitted;
    };
}

/// Plans a dictionary column's shard. Codes are fixed-width, so writing them
/// is exactly as parallel as any numeric shard — `decode_range` writes each
/// row group's codes straight into the shared flat buffer, LOCAL to that row
/// group's own dictionary (there is no way to know ahead of time what a row
/// group's dictionary holds). `finalize` then unifies the per-shard local
/// dictionaries into one global one and remaps the already-written codes in
/// place, on the calling thread, once every shard has decoded — the same
/// per-chunk-to-one remap `build_categorical_column` does across Arrow
/// chunks, done here across shard outputs instead.
inline void sharded_dictionary(ShardedColumn& planned, int leaf_index,
                               const ibex::runtime::Selection* selection,
                               const DirectDecodeGroups& groups, std::size_t output_rows) {
    const auto num_shards = static_cast<std::size_t>(groups.end - groups.begin);
    auto codes = std::make_shared<ibex::Column<ibex::Categorical>::codes_storage>(output_rows, 0);
    auto local_dicts = std::make_shared<std::vector<std::vector<std::string>>>(num_shards);
    // {output_start, rows} per shard, in row-group order. A shard the
    // selection rejects entirely is never decoded and keeps {0, 0}, which
    // `finalize`'s remap loop treats as nothing to do.
    auto shard_bounds =
        std::make_shared<std::vector<std::pair<std::size_t, std::size_t>>>(num_shards);
    std::int32_t* const base = codes->data();
    const int groups_begin = groups.begin;

    planned.decode_range = [base, leaf_index, selection, local_dicts, shard_bounds, groups_begin](
                               parquet::arrow::FileReader& reader, const DirectDecodeGroups& range,
                               std::size_t output_start, std::size_t rows) -> std::size_t {
        const auto shard = static_cast<std::size_t>(range.begin + range.earlier - groups_begin);
        DirectValidity validity(rows);
        ibex::Column<ibex::Categorical>::codes_storage local_codes;
        local_codes.reserve(rows);
        const auto emitted = decode_dictionary_column(reader, leaf_index, selection, range,
                                                      (*local_dicts)[shard], local_codes, validity);
        if (emitted != rows || validity.position != rows || validity.has_null) {
            throw std::runtime_error(
                "parquet::read: sharded dictionary decode produced the wrong row count");
        }
        std::copy(local_codes.begin(), local_codes.end(), base + output_start);
        (*shard_bounds)[shard] = {output_start, rows};
        return emitted;
    };

    planned.finalize = [codes, local_dicts,
                        shard_bounds](ibex::runtime::ColumnEntry& entry) mutable {
        std::vector<std::string> global_dict;
        std::map<std::string, std::int32_t, std::less<>> global_index;
        auto intern = [&](const std::string& value) {
            auto [it, inserted] = global_index.try_emplace(value, 0);
            if (inserted) {
                it->second = static_cast<std::int32_t>(global_dict.size());
                global_dict.push_back(value);
            }
            return it->second;
        };
        std::int32_t* const codes_base = codes->data();
        for (std::size_t shard = 0; shard < local_dicts->size(); ++shard) {
            const auto [output_start, rows] = (*shard_bounds)[shard];
            if (rows == 0) {
                continue;
            }
            std::vector<std::int32_t> remap;
            remap.reserve((*local_dicts)[shard].size());
            for (const auto& value : (*local_dicts)[shard]) {
                remap.push_back(intern(value));
            }
            for (std::size_t i = output_start; i < output_start + rows; ++i) {
                const auto local = codes_base[i];
                if (local < 0 || static_cast<std::size_t>(local) >= remap.size()) {
                    throw std::runtime_error("parquet::read: invalid sharded dictionary code");
                }
                codes_base[i] = remap[static_cast<std::size_t>(local)];
            }
        }
        entry.column = std::make_shared<ibex::runtime::ColumnValue>(
            ibex::Column<ibex::Categorical>{std::move(global_dict), std::move(*codes)});
    };
}

/// `rows` bytes, each 0 or 1, as a `Column<bool>`: 64 rows to a word.
inline auto pack_bool_bytes(const std::uint8_t* values, std::size_t rows) -> ibex::Column<bool> {
    using Word = ibex::Column<bool>::word_type;
    constexpr std::size_t kBits = sizeof(Word) * 8;
    ibex::Column<bool> out(rows, false);
    Word* const words = out.words_data();
    for (std::size_t word = 0; word * kBits < rows; ++word) {
        const std::size_t first = word * kBits;
        const std::size_t count = std::min(kBits, rows - first);
        Word packed = 0;
        for (std::size_t bit = 0; bit < count; ++bit) {
            packed |= static_cast<Word>(values[first + bit]) << bit;
        }
        words[word] = packed;
    }
    return out;
}

/// A Bool column split by row group. `Column<bool>` packs 64 rows into a word,
/// and shard boundaries fall mid-word (row groups need not be multiples of 64),
/// so shards cannot write the column itself. Each decodes into its own disjoint
/// slice of a byte-per-row buffer instead, and `finalize` packs the bytes into
/// words. Decoded serially, the one Bool column of a 10M-row trades file took
/// 81 ms, four times any other column of it.
inline void sharded_bool(ShardedColumn& planned, int leaf_index,
                         const ibex::runtime::Selection* selection, std::size_t output_rows) {
    auto bytes = std::make_shared<ibex::detail::NoInitVector<std::uint8_t>>(output_rows);
    std::uint8_t* const base = bytes->data();
    planned.decode_range = [base, leaf_index, selection](
                               parquet::arrow::FileReader& reader, const DirectDecodeGroups& range,
                               std::size_t output_start, std::size_t rows) -> std::size_t {
        DirectValidity validity(rows);
        const auto emitted = decode_numeric_into<parquet::BooleanType, std::uint8_t, false>(
            reader, leaf_index, selection, range, base + output_start, rows, validity,
            [](bool value) { return static_cast<std::uint8_t>(value ? 1U : 0U); });
        if (emitted != rows || validity.position != rows || validity.has_null) {
            throw std::runtime_error("parquet::read: sharded decode produced the wrong row count");
        }
        return emitted;
    };
    planned.finalize = [bytes, output_rows](ibex::runtime::ColumnEntry& entry) {
        entry.column = std::make_shared<ibex::runtime::ColumnValue>(
            pack_bool_bytes(bytes->data(), output_rows));
    };
}

/// Selected decodes with at most this many output rows split a string column
/// by row group (see `sharded_string`), as do whole-column decodes; a large
/// selected decode stays one task (its concat would copy most of the column
/// for a decode the selection already made cheap).
inline constexpr std::size_t kShardedStringMaxRows = 64 * 1024;

/// Above this many output bytes, `sharded_string`'s concat copies its parts in
/// parallel rather than on the calling thread.
inline constexpr std::size_t kParallelStringConcatBytes = std::size_t{8} << 20U;

/// A string column split by row group.
///
/// A string's destination offset depends on every preceding row, so shards
/// cannot write disjoint slices of one buffer while decoding. They each decode
/// into their own column instead, and `finalize` lays those end to end in
/// row-group order: each part's bytes go to a known offset and its row offsets
/// shift by a constant, so the parts copy in parallel.
///
/// Two cases. A refetch of a few rows spread over many row groups: q10's 20
/// result customers re-read c_comment, c_address and c_phone as one task per
/// column over all 13 row groups, the slowest bounding the decode at ~24 ms on
/// 8 cores. And a whole-column decode: one task decoding SF-10 lineitem's
/// l_comment end to end ran alone for ~1.8 s after the other 15 columns had
/// finished in 0.8 s (a statement-path `let` over a self-join, 2026-10-23).
inline void sharded_string(ShardedColumn& planned, int leaf_index,
                           const ibex::runtime::Selection* selection,
                           const DirectDecodeGroups& groups) {
    const auto num_shards = static_cast<std::size_t>(groups.end - groups.begin);
    auto parts = std::make_shared<std::vector<ibex::Column<std::string>>>(num_shards);
    const int groups_begin = groups.begin;
    planned.decode_range = [parts, leaf_index, selection, groups_begin](
                               parquet::arrow::FileReader& reader, const DirectDecodeGroups& range,
                               std::size_t /*output_start*/, std::size_t rows) -> std::size_t {
        auto& part = (*parts)[static_cast<std::size_t>(range.begin + range.earlier - groups_begin)];
        part.reserve(rows);
        // Null-free by construction (plan_sharded_column), so the validity
        // this collects is all-valid and not kept.
        DirectValidity validity(rows);
        const auto emitted =
            decode_string_column(reader, leaf_index, selection, range, part, validity);
        if (emitted != rows) {
            throw std::runtime_error("parquet::read: decoded column has the wrong row count");
        }
        return emitted;
    };
    planned.finalize = [parts](ibex::runtime::ColumnEntry& entry) {
        const std::size_t n_parts = parts->size();
        std::vector<std::size_t> row_start(n_parts + 1, 0);
        std::vector<std::size_t> char_start(n_parts + 1, 0);
        for (std::size_t p = 0; p < n_parts; ++p) {
            const auto& part = (*parts)[p];
            const std::size_t part_chars =
                part.size() == 0 ? 0 : part.offsets_data()[part.size()] - part.offsets_data()[0];
            row_start[p + 1] = row_start[p] + part.size();
            char_start[p + 1] = char_start[p] + part_chars;
        }
        const std::size_t rows = row_start[n_parts];
        const std::size_t chars = char_start[n_parts];
        if (chars > std::numeric_limits<std::uint32_t>::max()) {
            throw std::runtime_error("parquet::read: string column exceeds 4 GiB");
        }
        ibex::Column<std::string> out;
        out.resize_for_gather(rows, chars);
        // Taken once: the mutable accessors may detach shared storage, which
        // several workers must not do at once.
        std::uint32_t* const out_offsets = out.offsets_data();
        char* const out_chars = out.chars_data();
        out_offsets[0] = 0;
        const auto copy_part = [&](std::size_t p) {
            const auto& part = (*parts)[p];
            const std::size_t n = part.size();
            if (n == 0) {
                return;
            }
            const std::uint32_t* src = part.offsets_data();
            const auto shift = static_cast<std::uint32_t>(char_start[p]) - src[0];
            std::uint32_t* dst = out_offsets + row_start[p];
            for (std::size_t i = 1; i <= n; ++i) {
                dst[i] = src[i] + shift;
            }
            std::memcpy(out_chars + char_start[p], part.chars_data() + src[0], src[n] - src[0]);
        };
        auto& pool = ibex::runtime::process_worker_pool();
        if (chars >= kParallelStringConcatBytes && n_parts > 1 && pool.size() > 1 &&
            !ibex::runtime::on_worker_pool_thread()) {
            std::atomic<std::size_t> next{0};
            pool.submit(std::min(pool.size(), n_parts),
                        [&](std::size_t) {
                            for (std::size_t p = next.fetch_add(1, std::memory_order_relaxed);
                                 p < n_parts; p = next.fetch_add(1, std::memory_order_relaxed)) {
                                copy_part(p);
                            }
                        })
                .wait();
        } else {
            for (std::size_t p = 0; p < n_parts; ++p) {
                copy_part(p);
            }
        }
        parts->clear();
        entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
    };
}

/// Whether the footer shows that the column holds no null in `groups`, as a column
/// that is split by row group must.
inline auto shards_have_no_nulls(const parquet::FileMetaData& metadata,
                                 const DirectDecodeGroups& groups, int leaf_index) -> bool {
    return metadata.schema()->Column(leaf_index)->max_definition_level() == 0 ||
           groups_have_no_nulls(metadata, groups, leaf_index);
}

/// `plan_sharded_column` for a column that the caller knows to have no null in
/// `groups`, which may be in several files.
inline auto plan_null_free_column(parquet::arrow::FileReader& reader, const arrow::Field& field,
                                  int leaf_index, const ibex::runtime::Selection* selection,
                                  const DirectDecodeGroups& groups, std::size_t output_rows)
    -> std::optional<ShardedColumn> {
    const auto& metadata = *reader.parquet_reader()->metadata();
    ShardedColumn planned;
    planned.entry.name = field.name();
    const auto id = field.type()->id();
    if (id == arrow::Type::INT32) {
        auto col = ibex::Column<std::int64_t>::from_compact_int32(
            ibex::detail::NoInitVector<std::int32_t>(output_rows));
        auto* base = col.compact_int32_output();
        planned.entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(col));
        planned.decode_range = [base, leaf_index, selection](
                                   parquet::arrow::FileReader& file_reader,
                                   const DirectDecodeGroups& range, std::size_t start,
                                   std::size_t rows) {
            DirectValidity validity(rows);
            const auto emitted = decode_numeric_into<parquet::Int32Type, std::int32_t, true>(
                file_reader, leaf_index, selection, range, base + start, rows, validity,
                [](std::int32_t value) { return value; });
            if (emitted != rows || validity.position != rows || validity.has_null) {
                throw std::runtime_error("compact Parquet decode row-count/null mismatch");
            }
            return emitted;
        };
        return planned;
    }
    switch (id) {
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::UINT8:
        case arrow::Type::UINT16:
        case arrow::Type::UINT32:
            planned.decode_range = sharded_numeric<parquet::Int32Type, std::int64_t, false>(
                planned.entry, leaf_index, selection, output_rows, [id](std::int32_t value) {
                    if (id == arrow::Type::UINT8 || id == arrow::Type::UINT16 ||
                        id == arrow::Type::UINT32) {
                        return static_cast<std::int64_t>(static_cast<std::uint32_t>(value));
                    }
                    return static_cast<std::int64_t>(value);
                });
            break;
        case arrow::Type::INT64:
        case arrow::Type::UINT64:
            planned.decode_range = sharded_numeric<parquet::Int64Type, std::int64_t, true>(
                planned.entry, leaf_index, selection, output_rows,
                [](std::int64_t value) { return value; });
            break;
        case arrow::Type::FLOAT:
            planned.decode_range = sharded_numeric<parquet::FloatType, double, false>(
                planned.entry, leaf_index, selection, output_rows,
                [](float value) { return static_cast<double>(value); });
            break;
        case arrow::Type::DOUBLE:
            planned.decode_range = sharded_numeric<parquet::DoubleType, double, true>(
                planned.entry, leaf_index, selection, output_rows,
                [](double value) { return value; });
            break;
        case arrow::Type::DATE32:
            planned.decode_range = sharded_numeric<parquet::Int32Type, ibex::Date, false>(
                planned.entry, leaf_index, selection, output_rows,
                [](std::int32_t value) { return ibex::Date{value}; });
            break;
        case arrow::Type::DATE64: {
            constexpr std::int64_t kMillisPerDay = 86'400'000;
            planned.decode_range = sharded_numeric<parquet::Int64Type, ibex::Date, false>(
                planned.entry, leaf_index, selection, output_rows, [](std::int64_t value) {
                    return ibex::Date{static_cast<std::int32_t>(value / kMillisPerDay)};
                });
            break;
        }
        case arrow::Type::TIME32:
            planned.decode_range = sharded_numeric<parquet::Int32Type, std::int64_t, false>(
                planned.entry, leaf_index, selection, output_rows,
                time_to_nanoseconds(*field.type()));
            break;
        case arrow::Type::TIME64:
            planned.decode_range = sharded_numeric<parquet::Int64Type, std::int64_t, false>(
                planned.entry, leaf_index, selection, output_rows,
                time_to_nanoseconds(*field.type()));
            break;
        case arrow::Type::TIMESTAMP: {
            // INT96 timestamps go through the per-value physical path, which
            // this does not cover.
            if (metadata.schema()->Column(leaf_index)->physical_type() == parquet::Type::INT96) {
                return std::nullopt;
            }
            planned.decode_range = sharded_numeric<parquet::Int64Type, ibex::Timestamp, false>(
                planned.entry, leaf_index, selection, output_rows,
                timestamp_to_nanoseconds(*field.type()));
            std::get<ibex::Column<ibex::Timestamp>>(*planned.entry.column)
                .set_meta(timestamp_meta(*field.type()));
            break;
        }
        case arrow::Type::DICTIONARY:
            sharded_dictionary(planned, leaf_index, selection, groups, output_rows);
            break;
        case arrow::Type::BOOL:
            sharded_bool(planned, leaf_index, selection, output_rows);
            break;
        case arrow::Type::STRING:
        case arrow::Type::LARGE_STRING:
            if (selection != nullptr && output_rows > kShardedStringMaxRows) {
                return std::nullopt;
            }
            sharded_string(planned, leaf_index, selection, groups);
            break;
        default:
            return std::nullopt;
    }
    return planned;
}

/// nullopt when this column cannot be split by row group — see `ShardedColumn`
/// for which columns those are and why.
inline auto plan_sharded_column(parquet::arrow::FileReader& reader, const arrow::Field& field,
                                int leaf_index, const ibex::runtime::Selection* selection,
                                const DirectDecodeGroups& groups, std::size_t output_rows)
    -> std::optional<ShardedColumn> {
    if (!shards_have_no_nulls(*reader.parquet_reader()->metadata(), groups, leaf_index)) {
        return std::nullopt;
    }
    return plan_null_free_column(reader, field, leaf_index, selection, groups, output_rows);
}

inline auto direct_column(parquet::arrow::FileReader& reader, const arrow::Field& field,
                          int leaf_index, const ibex::runtime::Selection* selection,
                          const DirectDecodeGroups& groups, std::size_t output_rows,
                          ParquetDictionaryCache* dictionary_cache = nullptr)
    -> ibex::runtime::ColumnEntry {
    DirectValidity validity(output_rows);
    ibex::runtime::ColumnEntry entry;
    entry.name = field.name();

    auto verify = [&](std::size_t emitted) {
        if (emitted != output_rows || validity.position != output_rows) {
            throw std::runtime_error("parquet::read: decoded column has the wrong row count");
        }
    };

    if (field.type()->id() == arrow::Type::INT32) {
        auto out = ibex::Column<std::int64_t>::from_compact_int32(
            ibex::detail::NoInitVector<std::int32_t>(output_rows));
        verify(decode_numeric_into<parquet::Int32Type, std::int32_t, true>(
            reader, leaf_index, selection, groups, out.compact_int32_output(), output_rows,
            validity, [](std::int32_t value) { return value; }));
        entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
        entry.validity = ibex::runtime::Nullness::fresh(std::move(validity).finish());
        return entry;
    }

    switch (field.type()->id()) {
        case arrow::Type::INT8:
        case arrow::Type::INT16:
        case arrow::Type::INT32:
        case arrow::Type::UINT8:
        case arrow::Type::UINT16:
        case arrow::Type::UINT32: {
            ibex::Column<std::int64_t> out;
            out.reserve(output_rows);
            const auto id = field.type()->id();
            auto emitted = decode_numeric_column<parquet::Int32Type, std::int64_t, false>(
                reader, leaf_index, selection, groups, out, validity, [&](std::int32_t value) {
                    if (id == arrow::Type::UINT8 || id == arrow::Type::UINT16 ||
                        id == arrow::Type::UINT32) {
                        return static_cast<std::int64_t>(static_cast<std::uint32_t>(value));
                    }
                    return static_cast<std::int64_t>(value);
                });
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::TIME32:
        case arrow::Type::TIME64: {
            ibex::Column<std::int64_t> out;
            out.reserve(output_rows);
            const auto convert = time_to_nanoseconds(*field.type());
            if (field.type()->id() == arrow::Type::TIME32)
                verify(decode_numeric_column<parquet::Int32Type, std::int64_t, false>(
                    reader, leaf_index, selection, groups, out, validity, convert));
            else
                verify(decode_numeric_column<parquet::Int64Type, std::int64_t, false>(
                    reader, leaf_index, selection, groups, out, validity, convert));
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::INT64:
        case arrow::Type::UINT64: {
            ibex::Column<std::int64_t> out;
            out.reserve(output_rows);
            auto emitted = decode_numeric_column<parquet::Int64Type, std::int64_t, true>(
                reader, leaf_index, selection, groups, out, validity,
                [](std::int64_t value) { return value; });
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::FLOAT: {
            ibex::Column<double> out;
            out.reserve(output_rows);
            auto emitted = decode_numeric_column<parquet::FloatType, double, false>(
                reader, leaf_index, selection, groups, out, validity,
                [](float value) { return static_cast<double>(value); });
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::DOUBLE: {
            ibex::Column<double> out;
            out.reserve(output_rows);
            auto emitted = decode_numeric_column<parquet::DoubleType, double, true>(
                reader, leaf_index, selection, groups, out, validity,
                [](double value) { return value; });
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::BOOL: {
            // Bulk-decoded into bytes, then packed: appending each value to
            // the bit-packed column through the per-value emitter cost ~14 ns
            // a row, the slowest column of a 10M-row trades file by 3x.
            ibex::detail::NoInitVector<std::uint8_t> bytes(output_rows);
            verify(decode_numeric_into<parquet::BooleanType, std::uint8_t, false>(
                reader, leaf_index, selection, groups, bytes.data(), output_rows, validity,
                [](bool value) { return static_cast<std::uint8_t>(value ? 1U : 0U); }));
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(
                pack_bool_bytes(bytes.data(), output_rows));
            break;
        }
        case arrow::Type::STRING:
        case arrow::Type::LARGE_STRING: {
            // Straight into the flat buffers — see append_string_column. The
            // ByteArray still points into the page's decompression buffer, so
            // the copy must happen before the next page read.
            ibex::Column<std::string> out;
            out.reserve(output_rows);
            auto emitted =
                decode_string_column(reader, leaf_index, selection, groups, out, validity);
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::DICTIONARY: {
            std::vector<std::string> dictionary;
            ibex::Column<ibex::Categorical>::codes_storage codes;
            codes.reserve(output_rows);
            std::shared_ptr<const ParquetDictionaryCache::Entry> shared;
            auto emitted =
                decode_dictionary_column(reader, leaf_index, selection, groups, dictionary, codes,
                                         validity, dictionary_cache, &shared);
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(
                shared != nullptr
                    ? shared->shared.with_codes(std::move(codes))
                    : ibex::Column<ibex::Categorical>{std::move(dictionary), std::move(codes)});
            break;
        }
        case arrow::Type::DATE32: {
            ibex::Column<ibex::Date> out;
            out.reserve(output_rows);
            auto emitted = decode_numeric_column<parquet::Int32Type, ibex::Date, false>(
                reader, leaf_index, selection, groups, out, validity,
                [](std::int32_t value) { return ibex::Date{value}; });
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::DATE64: {
            constexpr std::int64_t kMillisPerDay = 86'400'000;
            ibex::Column<ibex::Date> out;
            out.reserve(output_rows);
            auto emitted = decode_numeric_column<parquet::Int64Type, ibex::Date, false>(
                reader, leaf_index, selection, groups, out, validity, [](std::int64_t value) {
                    return ibex::Date{static_cast<std::int32_t>(value / kMillisPerDay)};
                });
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::TIMESTAMP: {
            ibex::Column<ibex::Timestamp> out;
            out.set_meta(timestamp_meta(*field.type()));
            out.reserve(output_rows);

            const auto physical =
                reader.parquet_reader()->metadata()->schema()->Column(leaf_index)->physical_type();
            std::size_t emitted = 0;
            if (physical == parquet::Type::INT96) {
                emitted = decode_physical_column<parquet::Int96Type>(
                    reader, leaf_index, selection, groups, [&](const parquet::Int96* value) {
                        validity.append(value != nullptr);
                        out.push_back(ibex::Timestamp{
                            value == nullptr ? 0 : parquet::Int96GetNanoSeconds(*value)});
                    });
            } else {
                emitted = decode_numeric_column<parquet::Int64Type, ibex::Timestamp, false>(
                    reader, leaf_index, selection, groups, out, validity,
                    timestamp_to_nanoseconds(*field.type()));
            }
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        case arrow::Type::DECIMAL32:
        case arrow::Type::DECIMAL64:
        case arrow::Type::DECIMAL128:
        case arrow::Type::DECIMAL256: {
            // Parquet stores a decimal as INT32 / INT64 (unscaled, little
            // endian) or as big-endian two's complement bytes (fixed or
            // variable length). Every encoding is exact; each is widened to
            // the 128-bit unit count here.
            auto out = ibex::runtime::make_decimal_column(
                decimal_type_from_arrow(*field.type(), field.name()));
            out.reserve(output_rows);
            const auto* descr = reader.parquet_reader()->metadata()->schema()->Column(leaf_index);
            const auto big_endian = [&](const std::uint8_t* bytes, std::size_t len) {
                // Sign-extend from the first byte, then shift the rest in. More
                // than 16 bytes is legal only as sign padding.
                ibex::Int128 value = (len > 0 && (bytes[0] & 0x80U) != 0) ? -1 : 0;
                for (std::size_t i = 0; i < len; ++i) {
                    if (len - i > 16) {
                        const std::uint8_t pad = (value < 0) ? 0xFF : 0x00;
                        if (bytes[i] != pad) {
                            throw std::runtime_error("parquet::read: decimal in '" + field.name() +
                                                     "' exceeds 128 bits");
                        }
                        continue;
                    }
                    value = (value * 256) + bytes[i];
                }
                return value;
            };
            const auto push = [&](bool present, ibex::Int128 units) {
                validity.append(present);
                out.push_back(ibex::Decimal{present ? units : ibex::Int128{0}});
            };
            std::size_t emitted = 0;
            switch (descr->physical_type()) {
                case parquet::Type::INT32:
                    emitted = decode_physical_column<parquet::Int32Type>(
                        reader, leaf_index, selection, groups, [&](const std::int32_t* value) {
                            push(value != nullptr, value == nullptr ? 0 : ibex::Int128{*value});
                        });
                    break;
                case parquet::Type::INT64:
                    emitted = decode_physical_column<parquet::Int64Type>(
                        reader, leaf_index, selection, groups, [&](const std::int64_t* value) {
                            push(value != nullptr, value == nullptr ? 0 : ibex::Int128{*value});
                        });
                    break;
                case parquet::Type::FIXED_LEN_BYTE_ARRAY: {
                    const auto width = static_cast<std::size_t>(descr->type_length());
                    emitted = decode_physical_column<parquet::FLBAType>(
                        reader, leaf_index, selection, groups,
                        [&](const parquet::FixedLenByteArray* value) {
                            push(value != nullptr,
                                 value == nullptr ? 0 : big_endian(value->ptr, width));
                        });
                    break;
                }
                case parquet::Type::BYTE_ARRAY:
                    emitted = decode_physical_column<parquet::ByteArrayType>(
                        reader, leaf_index, selection, groups,
                        [&](const parquet::ByteArray* value) {
                            push(value != nullptr,
                                 value == nullptr ? 0 : big_endian(value->ptr, value->len));
                        });
                    break;
                default:
                    throw std::runtime_error(
                        "parquet::read: unsupported physical type for decimal "
                        "column " +
                        field.name());
            }
            verify(emitted);
            entry.column = std::make_shared<ibex::runtime::ColumnValue>(std::move(out));
            break;
        }
        default:
            throw std::runtime_error("parquet::read: unsupported column type for " + field.name());
    }

    entry.validity = ibex::runtime::Nullness::fresh(std::move(validity).finish());
    return entry;
}

/// One piece of decode work: a column, or one row-group range of one column.
struct DecodeTask {
    std::size_t column;
    DirectDecodeGroups range;
    std::size_t output_start;  ///< where this range's rows begin in the column
    std::size_t rows;
};

/// Decode `field_indices` using one reader per worker.
///
/// **The work is split by column and, where a column allows it, by row group.**
/// Columns alone are the wider axis on a PDS-H-shaped file — projection
/// pushdown asks for several of them — but they are a coarse one: a query that
/// wants a single column (q06 filters on `l_shipdate` alone) had no parallelism
/// at all, and three columns of very different sizes leave workers idle behind
/// the largest. Splitting by row group fixes both, for the columns whose output
/// layout can be worked out before decoding; `ShardedColumn` says which those
/// are. Either way a worker writes only into its own slice of a buffer that was
/// allocated up front, so nothing is merged or concatenated afterwards and the
/// result is the same bytes as the serial decode.
///
/// Single-row-group files (every PDS-H dimension table) still split by column
/// only. There is nothing else to split.
///
/// `readers` must hold one independent `FileReader` per worker. Page readers
/// and decode cursors are mutable, so workers cannot share one — see
/// `ParquetLazySourceReader`, which owns the pool these come from. `readers[0]`
/// may be the caller's own reader: the calling thread blocks in `wait()` for
/// the whole batch and so never touches it concurrently.
inline auto direct_decode_table(std::span<parquet::arrow::FileReader* const> readers,
                                const arrow::Schema& schema, const std::vector<int>& field_indices,
                                const ibex::runtime::Selection* selection, std::size_t source_rows,
                                const DirectDecodeGroups& groups,
                                ParquetDictionaryCache* dictionary_cache = nullptr)
    -> ibex::runtime::Table {
    if (readers.empty()) {
        throw std::runtime_error("parquet::read: no reader for decode");
    }
    auto& reader = *readers.front();
    // The selection must be strictly increasing and inside the source. Where
    // it is checked depends on whether the decode splits by row group: see
    // `slice_bounds` below.

    if (groups.begin < 0 || groups.end < groups.begin ||
        groups.end > reader.parquet_reader()->metadata()->num_row_groups() ||
        groups.source_start + groups.rows > source_rows) {
        throw std::runtime_error("parquet::read: invalid decode row-group range");
    }

    std::size_t output_rows = groups.rows;
    if (selection != nullptr) {
        const auto selection_begin =
            std::lower_bound(selection->begin(), selection->end(), groups.source_start);
        const auto selection_end =
            std::lower_bound(selection_begin, selection->end(), groups.source_start + groups.rows);
        output_rows = static_cast<std::size_t>(std::distance(selection_begin, selection_end));
    }

    // Resolve every leaf index up front. The schema checks are cheap and doing
    // them here keeps the worker body free of anything that could throw for a
    // reason unrelated to its own column.
    const auto& manifest = reader.manifest();
    std::vector<int> leaves;
    leaves.reserve(field_indices.size());
    for (int field_index : field_indices) {
        if (field_index < 0 || field_index >= schema.num_fields() ||
            field_index >= static_cast<int>(manifest.schema_fields.size()) ||
            !manifest.schema_fields[static_cast<std::size_t>(field_index)].is_leaf()) {
            throw std::runtime_error("parquet::read: nested columns are not supported");
        }
        leaves.push_back(
            manifest.schema_fields[static_cast<std::size_t>(field_index)].column_index);
    }

    std::vector<ibex::runtime::ColumnEntry> entries(field_indices.size());

    // Plan before dispatching. A column that can be split by row group gets its
    // buffer allocated here and one task per row group; anything else stays one
    // task for the whole column.
    std::vector<std::optional<ShardedColumn>> planned(field_indices.size());
    const bool may_shard = readers.size() > 1 && groups.end - groups.begin > 1;
    if (may_shard) {
        for (std::size_t i = 0; i < field_indices.size(); ++i) {
            planned[i] = plan_sharded_column(reader, *schema.field(field_indices[i]), leaves[i],
                                             selection, groups, output_rows);
        }
    }

    // Whole-column tasks are queued FIRST, ahead of every split one. They are
    // the indivisible ones — a dictionary or string column has to be decoded
    // end to end by a single worker — so whichever starts last sets the finish
    // time for the whole decode. Queued behind thirty shard tasks, q01's two
    // dictionary columns started last and cost 6.5%; started first, they run
    // under the split columns instead of after them.
    std::vector<DecodeTask> tasks;
    for (std::size_t i = 0; i < field_indices.size(); ++i) {
        if (!planned[i].has_value()) {
            tasks.push_back({.column = i, .range = groups, .output_start = 0, .rows = output_rows});
        }
    }
    for (std::size_t i = 0; i < field_indices.size(); ++i) {
        if (!planned[i].has_value()) {
            continue;
        }
        std::size_t source_start = groups.source_start;
        std::size_t output_start = 0;
        for (int group = groups.begin; group < groups.end; ++group) {
            const auto group_rows = static_cast<std::size_t>(
                reader.parquet_reader()->metadata()->RowGroup(group)->num_rows());
            const DirectDecodeGroups range{
                .begin = group, .end = group + 1, .source_start = source_start, .rows = group_rows};
            const std::size_t rows = decode_output_rows(selection, range);
            if (rows != 0) {
                tasks.push_back(
                    {.column = i, .range = range, .output_start = output_start, .rows = rows});
            }
            source_start += group_rows;
            output_start += rows;
        }
        if (output_start != output_rows) {
            throw std::runtime_error("parquet::read: row-group split lost rows");
        }
    }

    // Validating the selection used to be two full passes over it on the
    // calling thread -- up to ~6 ms per call on SF-8 lineitem, serial while
    // the pool waited, and the same at 16 cores as at 1. When every column
    // splits by row group, the check moves into the tasks instead: the slice
    // boundaries are found once here (one binary search per group), the
    // pieces outside the decoded groups (normally empty) are checked here, and
    // each task checks its own slice before decoding it. Slices whose values
    // lie inside their own group's range and increase strictly, laid end to
    // end in group order, are exactly a strictly increasing selection, so the
    // guarantee is the same one the whole-selection check gave. A task checks
    // before it decodes, so an invalid slice is never read.
    std::vector<std::size_t> slice_bounds;
    std::atomic<bool> invalid_selection{false};
    if (selection != nullptr) {
        const std::span<const std::size_t> sel{*selection};
        const bool all_planned =
            may_shard && std::all_of(planned.begin(), planned.end(),
                                     [](const auto& column) { return column.has_value(); });
        if (!all_planned) {
            if (!ibex::parquet_selection::whole_valid(sel, source_rows)) {
                throw std::runtime_error("parquet::read: invalid row selection");
            }
        } else {
            std::vector<std::size_t> group_ends;
            group_ends.reserve(static_cast<std::size_t>(groups.end - groups.begin));
            std::size_t end = groups.source_start;
            for (int group = groups.begin; group < groups.end; ++group) {
                end += static_cast<std::size_t>(
                    reader.parquet_reader()->metadata()->RowGroup(group)->num_rows());
                group_ends.push_back(end);
            }
            slice_bounds =
                ibex::parquet_selection::slice_bounds(sel, groups.source_start, group_ends);
            if (!ibex::parquet_selection::outside_valid(sel, slice_bounds, groups.source_start, end,
                                                        source_rows)) {
                throw std::runtime_error("parquet::read: invalid row selection");
            }
        }
    }
    auto slice_valid = [&](const DecodeTask& task) {
        const auto k = static_cast<std::size_t>(task.range.begin - groups.begin);
        return ibex::parquet_selection::slice_valid(
            std::span<const std::size_t>{*selection}, slice_bounds[k], slice_bounds[k + 1],
            task.range.source_start, task.range.source_start + task.range.rows);
    };

    auto run_task = [&](const DecodeTask& task, parquet::arrow::FileReader& worker_reader) {
        if (planned[task.column].has_value()) {
            if (!slice_bounds.empty() && !slice_valid(task)) {
                invalid_selection.store(true, std::memory_order_relaxed);
                return;
            }
            planned[task.column]->decode_range(worker_reader, task.range, task.output_start,
                                               task.rows);
            return;
        }
        entries[task.column] =
            direct_column(worker_reader, *schema.field(field_indices[task.column]),
                          leaves[task.column], selection, task.range, task.rows, dictionary_cache);
    };

    const std::size_t workers = std::min(readers.size(), tasks.size());
    if (workers <= 1) {
        for (const auto& task : tasks) {
            run_task(task, reader);
        }
    } else {
        // A shared cursor rather than a static split: a string column can cost
        // an order of magnitude more than an int one, so a fixed assignment
        // would leave workers idle behind whoever drew `l_comment`.
        std::atomic<std::size_t> next{0};
        auto batch = ibex::runtime::process_worker_pool().submit(workers, [&](std::size_t worker) {
            for (std::size_t i = next.fetch_add(1, std::memory_order_relaxed); i < tasks.size();
                 i = next.fetch_add(1, std::memory_order_relaxed)) {
                run_task(tasks[i], *readers[worker]);
            }
        });
        batch.wait();
    }

    if (invalid_selection.load(std::memory_order_relaxed)) {
        throw std::runtime_error("parquet::read: invalid row selection");
    }

    // Every shard for every column has now decoded. Dictionary is the only
    // planned type that leaves work for the calling thread — see
    // `ShardedColumn`'s comment — so this is cheap for every other column.
    for (auto& column : planned) {
        if (column.has_value() && column->finalize) {
            column->finalize(column->entry);
        }
    }

    ibex::runtime::Table out;
    for (std::size_t i = 0; i < entries.size(); ++i) {
        auto& entry = planned[i].has_value() ? planned[i]->entry : entries[i];
        out.add_column_shared(std::move(entry.name), std::move(entry.column),
                              std::move(entry.validity));
    }
    out.logical_rows = output_rows;
    return out;
}

inline auto direct_decode_table(parquet::arrow::FileReader& reader, const arrow::Schema& schema,
                                const std::vector<int>& field_indices,
                                const ibex::runtime::Selection* selection, std::size_t source_rows,
                                const DirectDecodeGroups& groups) -> ibex::runtime::Table {
    parquet::arrow::FileReader* one = &reader;
    return direct_decode_table(std::span{&one, 1}, schema, field_indices, selection, source_rows,
                               groups);
}

inline auto direct_decode_table(parquet::arrow::FileReader& reader, const arrow::Schema& schema,
                                const std::vector<int>& field_indices,
                                const ibex::runtime::Selection* selection, std::size_t source_rows)
    -> ibex::runtime::Table {
    return direct_decode_table(reader, schema, field_indices, selection, source_rows,
                               all_decode_groups(*reader.parquet_reader()->metadata()));
}

inline auto direct_decode_table(std::span<parquet::arrow::FileReader* const> readers,
                                const arrow::Schema& schema, const std::vector<int>& field_indices,
                                const ibex::runtime::Selection* selection, std::size_t source_rows)
    -> ibex::runtime::Table {
    if (readers.empty()) {
        throw std::runtime_error("parquet::read: no reader for decode");
    }
    return direct_decode_table(readers, schema, field_indices, selection, source_rows,
                               all_decode_groups(*readers.front()->parquet_reader()->metadata()));
}

}  // namespace

/// One column chunk's footer statistics, as the merge below wants them. Integer
/// ranges only: `span = max - min + 1` is what the planner derives a
/// distinct-count estimate from, and that arithmetic means nothing for a double
/// or a string.
inline auto chunk_stats(const parquet::ColumnChunkMetaData& chunk, bool type_defined_order)
    -> ibex::parquet_stats::ChunkStats {
    ibex::parquet_stats::ChunkStats out;
    if (!chunk.is_stats_set()) {
        return out;
    }
    // Arrow's typed `statistics()` allocates a min/max buffer pair from its
    // memory pool for every chunk, and this runs for every integer chunk of
    // a file each time it is opened: PDS-H lineitem (489 groups) opened in
    // 7.8 ms with it and 6.8 ms without, paid on every collect. The encoded
    // statistics are the same thrift fields, unparsed: read the null count
    // and the PLAIN-encoded (little-endian) integer bounds directly.
    // Typed statistics take the V2 `min_value`/`max_value` only under a
    // TYPE_DEFINED column order and the legacy pair otherwise, while the
    // encoded form prefers V2 whenever present, so the fast path is taken
    // only where the two agree (the caller reads the order off the schema).
    if (type_defined_order) {
        const auto encoded = chunk.encoded_statistics();
        if (encoded == nullptr) {
            return out;
        }
        out.present = true;
        if (encoded->has_null_count) {
            out.has_null_count = true;
            out.null_count = static_cast<std::size_t>(encoded->null_count);
        }
        if (!encoded->has_min || !encoded->has_max) {
            return out;
        }
        const auto read_bounds = [&]<typename T>() -> bool {
            if (encoded->min().size() != sizeof(T) || encoded->max().size() != sizeof(T)) {
                return false;
            }
            T low{};
            T high{};
            std::memcpy(&low, encoded->min().data(), sizeof(T));
            std::memcpy(&high, encoded->max().data(), sizeof(T));
            out.low = low;
            out.high = high;
            return true;
        };
        const auto physical = chunk.type();
        const bool read = physical == parquet::Type::INT64 ? read_bounds.operator()<std::int64_t>()
                          : physical == parquet::Type::INT32
                              ? read_bounds.operator()<std::int32_t>()
                              : false;
        if (!read) {
            return out;
        }
        out.has_range = ibex::parquet_stats::usable_signed_range(out.low, out.high);
        return out;
    }
    const auto stats = chunk.statistics();
    if (stats == nullptr) {
        return out;
    }
    out.present = true;
    if (stats->HasNullCount()) {
        out.has_null_count = true;
        out.null_count = static_cast<std::size_t>(stats->null_count());
    }
    if (!stats->HasMinMax()) {
        return out;
    }
    if (stats->physical_type() == parquet::Type::INT64) {
        const auto& typed = static_cast<const parquet::Int64Statistics&>(*stats);
        out.low = typed.min();
        out.high = typed.max();
    } else if (stats->physical_type() == parquet::Type::INT32) {
        const auto& typed = static_cast<const parquet::Int32Statistics&>(*stats);
        out.low = typed.min();
        out.high = typed.max();
    } else {
        return out;
    }
    out.has_range = ibex::parquet_stats::usable_signed_range(out.low, out.high);
    return out;
}

/// A chunk's null count alone, for a column that is not an integer (a double,
/// a string, a date): the encoded statistics carry it whatever the column's
/// sort order, where `is_stats_set` and the typed statistics are withheld for
/// an order Arrow does not define, and the null count does not depend on one.
/// Without it a Polars-written float or string column never proved null-free,
/// so every `as` that asserts one decoded the column to check. No min/max
/// object is built, so it costs one thrift field read per chunk.
inline auto chunk_null_count(const parquet::ColumnChunkMetaData& chunk)
    -> ibex::parquet_stats::ChunkStats {
    ibex::parquet_stats::ChunkStats out;
    const auto encoded = chunk.encoded_statistics();
    if (encoded != nullptr && encoded->has_null_count) {
        out.present = true;
        out.has_null_count = true;
        out.null_count = static_cast<std::size_t>(encoded->null_count);
    }
    return out;
}

/// Footers with fewer column chunks than this are merged on the calling thread.
inline constexpr std::size_t kParallelStatsMinChunks = 1024;

/// Whole-file per-column statistics, read from the footer that is already in
/// memory. No page is decoded.
///
/// Only INT32/INT64 leaves get a range (and the typed statistics object it
/// needs); the other leaves get their null count alone, from the encoded
/// statistics (`chunk_null_count`). Reading the rest in full decoded a statistics object
/// per chunk for nothing -- 16 x 489 of them for PDS-H lineitem, ~11 ms of a
/// query's serial start-up. Large footers are merged over row-group ranges on
/// the worker pool and the partial merges combined (`ColumnStatsMerge`), which
/// is exactly the serial answer.
inline auto read_column_stats(const parquet::FileMetaData& metadata,
                              const arrow::Schema& arrow_schema)
    -> ibex::runtime::SourceColumnStats {
    ibex::runtime::SourceColumnStats out;
    const auto* descr = metadata.schema();
    std::vector<int> leaves;
    std::vector<char> null_only;  // parallel to `leaves`: read the null count alone
    for (int leaf = 0; leaf < descr->num_columns(); ++leaf) {
        const auto physical = descr->Column(leaf)->physical_type();
        if (physical != parquet::Type::INT64 && physical != parquet::Type::INT32) {
            // No range for these, but a null count is still worth having.
            // Only a flat top-level column: a struct's fields share a name.
            if (arrow_schema.GetFieldByName(descr->Column(leaf)->path()->ToDotString())) {
                leaves.push_back(leaf);
                null_only.push_back(1);
            }
            continue;
        }
        // A leaf's path is the Arrow field name only for flat schemas; nested
        // columns (a struct's fields) share a top-level name and must not be
        // conflated, so take only leaves whose path is a top-level field.
        const auto field = arrow_schema.GetFieldByName(descr->Column(leaf)->path()->ToDotString());
        if (!field)
            continue;
        // Footer bounds are in file units. Rescaled temporal columns must not
        // use those bounds to prune predicates over nanosecond values. Their
        // null count holds in any unit.
        const auto type = field->type()->id();
        const bool rescaled =
            ((type == arrow::Type::TIME32 || type == arrow::Type::TIME64) &&
             static_cast<const arrow::TimeType&>(*field->type()).unit() != arrow::TimeUnit::NANO) ||
            (type == arrow::Type::TIMESTAMP &&
             static_cast<const arrow::TimestampType&>(*field->type()).unit() !=
                 arrow::TimeUnit::NANO);
        leaves.push_back(leaf);
        null_only.push_back(rescaled ? 1 : 0);
    }
    const auto groups = static_cast<std::size_t>(metadata.num_row_groups());
    if (leaves.empty() || groups == 0) {
        return out;
    }

    std::vector<char> type_defined(leaves.size(), 0);
    for (std::size_t k = 0; k < leaves.size(); ++k) {
        type_defined[k] = descr->Column(leaves[k])->column_order().get_order() ==
                                  parquet::ColumnOrder::TYPE_DEFINED_ORDER
                              ? 1
                              : 0;
    }
    using Merges = std::vector<ibex::parquet_stats::ColumnStatsMerge>;
    const auto merge_groups = [&](std::size_t begin, std::size_t end, Merges& merges) {
        merges.assign(leaves.size(), {});
        for (std::size_t group = begin; group < end; ++group) {
            const auto row_group = metadata.RowGroup(static_cast<int>(group));
            for (std::size_t k = 0; k < leaves.size(); ++k) {
                const auto owned = row_group->ColumnChunk(leaves[k]);
                const auto& chunk = *owned;
                merges[k].add(null_only[k] != 0 ? chunk_null_count(chunk)
                                                : chunk_stats(chunk, type_defined[k] != 0));
            }
        }
    };
    auto& pool = ibex::runtime::process_worker_pool();
    std::size_t ranges = 1;
    if (groups * leaves.size() >= kParallelStatsMinChunks &&
        !ibex::runtime::on_worker_pool_thread()) {
        ranges = std::min(groups, pool.size());
    }
    std::vector<Merges> parts(ranges);
    if (ranges <= 1) {
        merge_groups(0, groups, parts[0]);
    } else {
        const std::size_t grain = (groups + ranges - 1) / ranges;
        pool.submit(ranges,
                    [&](std::size_t r) {
                        const std::size_t begin = std::min(groups, r * grain);
                        merge_groups(begin, std::min(groups, begin + grain), parts[r]);
                    })
            .wait();
    }
    for (std::size_t r = 1; r < ranges; ++r) {
        for (std::size_t k = 0; k < leaves.size(); ++k) {
            parts[0][k].combine(parts[r][k]);
        }
    }

    for (std::size_t k = 0; k < leaves.size(); ++k) {
        const auto& merged = parts[0][k];
        ibex::runtime::ColumnStats stats;
        if (merged.has_range()) {
            stats.min = merged.low;
            stats.max = merged.high;
        }
        if (merged.has_null_count()) {
            stats.null_count = merged.nulls;
        }
        if (stats.min.has_value() || stats.null_count.has_value()) {
            out.emplace(descr->Column(leaves[k])->path()->ToDotString(), stats);
        }
    }
    return out;
}

/// Fused dynamic-filter key scan (dynamic filter pushdown, stage 4): decode
/// the key column batch by batch and evaluate the join-derived filter as
/// values leave the page decoder, emitting passing row indices instead of a
/// materialized column. Row groups whose footer range is disjoint from the
/// build keys' bounds are skipped without touching a page. Rows with a null
/// key fail the filter (the caller proved the scan feeds one inner join, and
/// null keys never match).
///
/// Returns nullopt when the filter stops rejecting: mirroring the runtime's
/// escape hatch, a filter that passes almost everything must not force the
/// gather-decode path, so once enough rows are scanned at a high pass rate
/// the scan gives up and the caller decodes densely.
///
/// The scan's unit of work is the row group, and row groups are independent:
/// each owns its pages and its first row index is a footer fact, so groups can
/// be scanned in any order and concatenated back in file order. That is the
/// axis this scan is parallelized on (`filtered_key_selection`); everything
/// below scans exactly one group.

/// Same policy knobs as the runtime's sampled escape hatch, applied to running
/// totals: decided per row group, so a wrong guess costs at most a couple of
/// groups' key decode.
constexpr double kAbandonPassRate = 0.75;
constexpr std::size_t kAbandonMinRows = 1 << 18;

/// One row group's contribution, appended to `selected` as absolute row
/// indices, and each passing key to `values` when it is non-null. False means
/// the column is nested, which has no fused answer at all.
///
/// The values are gathered from the batch buffer after the filter loop, never
/// stored inside it. The filter loop bounds a scan that passes many rows, and
/// an `int64_t` store there may alias the filter's own words, so the compiler
/// reloads them per row: collecting values inline nearly tripled the loop on
/// q16 (15% of partsupp passes).
template <typename DType>
inline auto filtered_key_group_scan(parquet::arrow::FileReader& reader, int leaf_index, int group,
                                    std::size_t shard_rows, std::size_t base, std::size_t skip,
                                    const ibex::runtime::DynamicScanFilter& filter,
                                    ibex::runtime::Selection& selected,
                                    std::vector<std::int64_t>* values) -> bool {
    using Raw = typename DType::c_type;

    auto column = reader.parquet_reader()->RowGroup(group)->Column(leaf_index);
    if (column->type() != DType::type_num) {
        throw std::runtime_error("parquet::read: physical column type does not match schema");
    }
    const auto* descriptor = column->descr();
    if (descriptor->max_repetition_level() != 0 || descriptor->max_definition_level() > 1) {
        return false;  // nested columns: no fused answer
    }
    const bool optional = descriptor->max_definition_level() != 0;
    auto typed = std::static_pointer_cast<parquet::TypedColumnReader<DType>>(column);
    if (skip > 0 &&
        typed->Skip(static_cast<std::int64_t>(skip)) != static_cast<std::int64_t>(skip)) {
        throw std::runtime_error("parquet::read: key column shard skip ended before its start");
    }

    std::unique_ptr<Raw[]> decoded(new Raw[static_cast<std::size_t>(kDirectDecodeBatchRows)]);
    std::unique_ptr<std::int16_t[]> definitions(
        new std::int16_t[static_cast<std::size_t>(kDirectDecodeBatchRows)]);

    std::size_t row = 0;
    while (row < shard_rows && typed->HasNext()) {
        const auto request = static_cast<std::int64_t>(std::min<std::size_t>(
            static_cast<std::size_t>(kDirectDecodeBatchRows), shard_rows - row));
        std::int64_t values_read = 0;
        const std::int64_t levels_read = typed->ReadBatch(
            request, optional ? definitions.get() : nullptr, nullptr, decoded.get(), &values_read);
        if (levels_read <= 0) {
            throw std::runtime_error("parquet::read: key column ended before its row group");
        }
        const std::size_t batch_start = selected.size();
        if (!optional || values_read == levels_read) {
            for (std::int64_t i = 0; i < values_read; ++i) {
                if (filter.passes(
                        static_cast<std::int64_t>(decoded[static_cast<std::size_t>(i)]))) {
                    selected.push_back(base + row + static_cast<std::size_t>(i));
                }
            }
            if (values != nullptr) {
                // No nulls: a passing row's value sits at its batch offset.
                for (std::size_t k = batch_start; k < selected.size(); ++k) {
                    values->push_back(static_cast<std::int64_t>(decoded[selected[k] - base - row]));
                }
            }
        } else {
            // Nulls present: values are compacted, definition levels map
            // them back to rows. A null key fails the filter.
            std::size_t value_index = 0;
            for (std::int64_t i = 0; i < levels_read; ++i) {
                if (definitions[static_cast<std::size_t>(i)] == 0) {
                    continue;
                }
                const auto key = static_cast<std::int64_t>(decoded[value_index]);
                if (filter.passes(key)) {
                    selected.push_back(base + row + static_cast<std::size_t>(i));
                    if (values != nullptr) {
                        values->push_back(key);
                    }
                }
                ++value_index;
            }
        }
        row += static_cast<std::size_t>(levels_read);
    }
    if (row != shard_rows) {
        throw std::runtime_error("parquet::read: key column ended before its row group");
    }
    return true;
}

/// A row-group SHARD this scan will actually decode: `rows` values starting
/// `skip` rows into physical row group `index`, whose file-global row index is
/// `base` (already offset by `skip`). Groups the footer proves cannot match
/// are never in here. A shard is either a whole row group (`skip == 0`, `rows
/// == the group's row count`) or one piece of one split by `split_scan_groups`
/// below — both shapes run through the same scan code.
struct KeyScanGroup {
    int index;
    std::size_t base;
    std::size_t rows;
    std::size_t skip = 0;
};

/// A consecutive run of data pages.  Its byte range begins at a real page
/// boundary, so no preceding data page is decoded just to reach this stripe.
/// Dictionary bytes, when present, are prepended once per *stripe*, never once
/// per data page.
struct StringPageStripe {
    std::size_t base;
    std::size_t rows;
    std::int64_t data_offset;
    std::int64_t data_size;
    std::int64_t dictionary_offset = 0;
    std::int64_t dictionary_size = 0;
    parquet::Compression::type compression;
    const parquet::ColumnDescriptor* descriptor;
};

/// Subdivide each scan group so at least `target` independent shards exist,
/// giving the fused filter scans a finer parallelism axis than "one task per
/// row group" — the axis alone caps a table with 1-6 row groups (every SF-1
/// PDS-H dimension table has exactly one) at 1-6x regardless of core count.
/// `parquet::ColumnReader::Skip` lets any shard start decoding partway through
/// a physical row group (cheaper than a full decode of the skipped rows, and
/// what makes this correct: each shard gets its own fresh reader/cursor from
/// `RowGroup(index)->Column(leaf)`, so concurrent shards of the same physical
/// group never share mutable decoder state).
///
/// Shards below `kMinScanShardRows` are not worth the extra `Skip()` call, so
/// a small group is left whole; this also makes the function a no-op when
/// `target <= 1`, which callers rely on to skip splitting entirely when the
/// query is not running parallel.
inline auto split_scan_groups(std::vector<KeyScanGroup> groups, std::size_t target)
    -> std::vector<KeyScanGroup> {
    constexpr std::size_t kMinScanShardRows = 1 << 16;  // 65536
    if (target <= 1) {
        return groups;
    }
    // Splitting a row group is not free the way splitting a file is: a shard
    // starts by `Skip`ping to its offset, and Parquet has no intra-row-group
    // seek, so `Skip` DECODES AND DISCARDS. Shard k therefore re-decodes every
    // preceding shard's rows and the group costs rows*(n+1)/2 instead of rows
    // -- 4.5x at eight shards, which is what q17 measured (task-clock 79ms at
    // one decode thread against 367ms at eight, rising ~41ms per thread).
    //
    // So split only when there is nothing else to spread over. With at least
    // `target` groups the file already has that axis and splitting is pure
    // redundant decode: never splitting measured q17 -32.7%, q08 -21.3%,
    // q05 -14.3%, q09 -10.9%, q18 -8.7% (all p=0.000, 14-0 pairs), suite
    // geomean -4.4%, with no query regressing and byte-identical output.
    //
    // Below `target` groups the re-decode is still the only way to reach the
    // cores -- one group over eight shards is 4.5x the work across 8 threads,
    // which is a win over deciding to stay serial -- so the old behaviour is
    // kept exactly there.
    if (groups.size() >= target) {
        return groups;
    }
    std::vector<KeyScanGroup> split;
    split.reserve(groups.size() * target);
    for (const auto& group : groups) {
        const std::size_t shards =
            std::min(target, std::max<std::size_t>(1, group.rows / kMinScanShardRows));
        if (shards <= 1) {
            split.push_back(group);
            continue;
        }
        const std::size_t shard_rows = (group.rows + shards - 1) / shards;
        std::size_t offset = 0;
        while (offset < group.rows) {
            const std::size_t take = std::min(shard_rows, group.rows - offset);
            split.push_back(KeyScanGroup{.index = group.index,
                                         .base = group.base + offset,
                                         .rows = take,
                                         .skip = group.skip + offset});
            offset += take;
        }
    }
    return split;
}

/// Row groups worth decoding, in file order. A group whose stats range is
/// disjoint from the build keys' range cannot contribute a match, so it is
/// dropped here without reading a page.
template <typename DType>
inline auto filtered_key_scan_groups(const parquet::FileMetaData& metadata, int leaf_index,
                                     const ibex::runtime::DynamicScanFilter& filter)
    -> std::vector<KeyScanGroup> {
    std::vector<KeyScanGroup> groups;
    groups.reserve(static_cast<std::size_t>(metadata.num_row_groups()));
    std::size_t base = 0;
    for (int group = 0; group < metadata.num_row_groups(); ++group) {
        const auto group_rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        bool skip = false;
        // One bound is enough to prune: `ts >= X` over a sorted key skips every
        // group below X without a max to compare against.
        if (filter.min.has_value() || filter.max.has_value()) {
            const auto chunk = metadata.RowGroup(group)->ColumnChunk(leaf_index);
            if (chunk->is_stats_set()) {
                const auto stats = chunk->statistics();
                if (stats != nullptr && stats->HasMinMax() &&
                    stats->physical_type() == DType::type_num) {
                    const auto& typed_stats =
                        static_cast<const parquet::TypedStatistics<DType>&>(*stats);
                    const auto group_min = static_cast<std::int64_t>(typed_stats.min());
                    const auto group_max = static_cast<std::int64_t>(typed_stats.max());
                    skip = ibex::parquet_stats::group_excluded(
                        group_min, group_max,
                        filter.min.value_or(std::numeric_limits<std::int64_t>::min()),
                        filter.max.value_or(std::numeric_limits<std::int64_t>::max()));
                }
            }
        }
        if (!skip) {
            groups.push_back({group, base, group_rows});
        }
        base += group_rows;
    }
    return groups;
}

/// Fraction of the rows in scope (the file, or `unit`'s row group) that sit in
/// row groups whose footer range lies wholly inside the filter's interval, i.e.
/// rows the interval cannot reject. Nulls are ignored: they only make the true
/// pass rate lower, and this decides whether to skip a scan, never which rows
/// pass.
template <typename DType>
inline auto footer_covered_fraction(const parquet::FileMetaData& metadata, int leaf_index,
                                    const ibex::runtime::DynamicScanFilter& filter,
                                    const ibex::runtime::SourceUnit* unit) -> double {
    if (!filter.min.has_value() && !filter.max.has_value()) {
        return 0.0;
    }
    const auto lo = filter.min.value_or(std::numeric_limits<std::int64_t>::min());
    const auto hi = filter.max.value_or(std::numeric_limits<std::int64_t>::max());
    std::size_t total = 0;
    std::size_t covered = 0;
    std::size_t base = 0;
    for (int group = 0; group < metadata.num_row_groups(); ++group) {
        const auto group_rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        const bool in_scope =
            unit == nullptr || (base >= unit->start && base < unit->start + unit->rows);
        base += group_rows;
        if (!in_scope) {
            continue;
        }
        total += group_rows;
        const auto chunk = metadata.RowGroup(group)->ColumnChunk(leaf_index);
        if (!chunk->is_stats_set()) {
            continue;
        }
        const auto stats = chunk->statistics();
        if (stats == nullptr || !stats->HasMinMax() || stats->physical_type() != DType::type_num) {
            continue;
        }
        const auto& typed_stats = static_cast<const parquet::TypedStatistics<DType>&>(*stats);
        if (ibex::parquet_stats::group_covered(static_cast<std::int64_t>(typed_stats.min()),
                                               static_cast<std::int64_t>(typed_stats.max()), lo,
                                               hi)) {
            covered += group_rows;
        }
    }
    return total == 0 ? 0.0 : static_cast<double>(covered) / static_cast<double>(total);
}

/// The pass rate a bitmap filter can be expected to have over `unit`'s rows,
/// from its row groups' footer ranges: each group contributes its rows times
/// the bitmap's density over the group's [min, max] (keys outside the filter's
/// interval count as rejected). Uniform keys within a group are the one
/// assumption a min/max pair supports, so a probe column over a sparse domain
/// reads low, and keeps its filter. Nullopt when a group in scope has no
/// statistics, or the filter has no bitmap.
///
/// Decided per unit, not from running totals, so clustered keys keep the
/// filter where it prunes: a unit in a sparse stretch of the build's keys reads
/// low and is filtered, while a unit the build covers densely reads high.
template <typename DType>
inline auto footer_estimated_pass(const parquet::FileMetaData& metadata, int leaf_index,
                                  const ibex::runtime::DynamicScanFilter& filter,
                                  const ibex::runtime::SourceUnit& unit) -> std::optional<double> {
    if (filter.bitmap == nullptr) {
        return std::nullopt;
    }
    double expected = 0.0;
    std::size_t total = 0;
    std::size_t base = 0;
    for (int group = 0; group < metadata.num_row_groups(); ++group) {
        const auto group_rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        const bool in_scope = base >= unit.start && base < unit.start + unit.rows;
        base += group_rows;
        if (!in_scope) {
            continue;
        }
        total += group_rows;
        const auto chunk = metadata.RowGroup(group)->ColumnChunk(leaf_index);
        if (!chunk->is_stats_set()) {
            return std::nullopt;
        }
        const auto stats = chunk->statistics();
        if (stats == nullptr || !stats->HasMinMax() || stats->physical_type() != DType::type_num) {
            return std::nullopt;
        }
        const auto& typed_stats = static_cast<const parquet::TypedStatistics<DType>&>(*stats);
        const auto lo = static_cast<std::int64_t>(typed_stats.min());
        const auto hi = static_cast<std::int64_t>(typed_stats.max());
        if (hi < lo) {
            return std::nullopt;
        }
        const double span =
            static_cast<double>(static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo)) +
            1.0;
        expected += static_cast<double>(group_rows) *
                    (static_cast<double>(filter.bitmap->count_range(lo, hi)) / span);
    }
    if (total == 0) {
        return std::nullopt;
    }
    return expected / static_cast<double>(total);
}

/// The abandon rule itself, over totals accumulated in file order. Both the
/// serial and the parallel driver ask this same question at the same points,
/// so they cannot drift apart. A pass rate limit above 1 asks for the answer
/// whatever it is: the caller has decided over more rows than these.
inline auto key_scan_abandons(const ibex::runtime::DynamicScanFilter& filter, std::size_t scanned,
                              std::size_t passing) -> bool {
    return filter.footer_pass_rate_limit <= 1.0 && scanned >= kAbandonMinRows &&
           static_cast<double>(passing) > kAbandonPassRate * static_cast<double>(scanned);
}

/// Below this many merged elements (8 MB) the copy stays on the calling
/// thread: a pool round trip costs more than it saves. Per-unit scans sit
/// below it -- q13's string filter scan merges ~270k rows per streamed unit,
/// and at a 64k floor the extra round trip per unit, taken while the workers
/// were busy with the pipeline, made q13 3% slower. Whole-source merges (q03's
/// lineitem key scans, millions of rows) are far above it.
inline constexpr std::size_t kParallelMergeMinElements = std::size_t{1} << 20;

/// Copy each part to its file-order offset in `out`, which holds the parts'
/// total and is not initialized. With `workers > 1` the parts are claimed off a
/// cursor and copied concurrently: the destination is fresh memory, and a
/// serial copy faulted it in on the calling thread while every worker that
/// had just scanned the parts sat idle (q03's two lineitem key scans spent
/// ~40 ms here, 8 cores to 1).
template <typename Part, typename T>
inline void copy_key_scan_parts(const std::vector<Part>& parts, T* out, std::size_t total,
                                std::size_t workers) {
    std::vector<std::size_t> offsets(parts.size());
    std::size_t offset = 0;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        offsets[i] = offset;
        offset += parts[i].size();
    }
    const auto copy = [&](std::size_t i) {
        if (!parts[i].empty()) {
            std::memcpy(out + offsets[i], parts[i].data(), parts[i].size() * sizeof(T));
        }
    };
    if (workers <= 1 || parts.size() <= 1 || total < kParallelMergeMinElements) {
        for (std::size_t i = 0; i < parts.size(); ++i) {
            copy(i);
        }
        return;
    }
    std::atomic<std::size_t> cursor{0};
    ibex::runtime::process_worker_pool()
        .submit(std::min(workers, parts.size()),
                [&](std::size_t) {
                    for (;;) {
                        const std::size_t i = cursor.fetch_add(1, std::memory_order_relaxed);
                        if (i >= parts.size()) {
                            return;
                        }
                        copy(i);
                    }
                })
        .wait();
}

template <typename Part>
inline auto key_scan_parts_total(const std::vector<Part>& parts) -> std::size_t {
    std::size_t total = 0;
    for (const auto& part : parts) {
        total += part.size();
    }
    return total;
}

/// Concatenate the per-group results in file order. Each part is ascending and
/// the groups partition the file in order, so the result is sorted ascending —
/// identical to what a single-threaded scan would have built, not merely
/// equivalent to it. `workers` is how many the scan itself ran on.
inline auto merge_key_scan_parts(const std::vector<ibex::runtime::Selection>& parts,
                                 std::size_t workers = 1) -> ibex::runtime::Selection {
    const std::size_t total = key_scan_parts_total(parts);
    ibex::runtime::Selection selected;
    selected.resize(total);  // not value-initialized: every slot is copied below
    copy_key_scan_parts(parts, selected.data(), total, workers);
    return selected;
}

/// The passing key values, kept per group alongside the rows, concatenate the
/// same way, straight into the column the caller hands on.
inline void merge_key_scan_values(const std::vector<std::vector<std::int64_t>>& parts,
                                  std::size_t workers, ibex::Column<std::int64_t>& out) {
    const std::size_t total = key_scan_parts_total(parts);
    out.resize_for_overwrite(total);
    copy_key_scan_parts(parts, out.data(), total, workers);
}

/// Drives the fused key scan over `groups`, one reader per worker.
///
/// Serial when handed one reader. Otherwise workers claim groups from a shared
/// cursor; each writes only its own slot, so the parts need no locking. The
/// one piece of shared state is the abandon check: a worker that completes a
/// group tries to extend the *contiguous* prefix of finished groups and replay
/// the serial rule over it, because that rule only has meaning in file order.
/// Once it fires, the answer is already known to be nullopt, so the remaining
/// groups are abandoned unscanned — the work done varies with the schedule,
/// the answer does not.
///
/// A parallel scan that ends up abandoning therefore decodes more than the
/// serial one would: the check cannot fire until a group finishes, and by then
/// every worker holds a group. The overshoot is bounded by one wave — at most
/// `readers.size()` groups past where the serial scan would have stopped — and
/// it costs CPU rather than latency, because those groups were scanned
/// concurrently with the one that triggered the check. That is the trade for
/// not serializing a leading group on every scan, including the far more
/// common one that never abandons at all.
///
/// `values`, when non-null, receives the passing keys in the same order as the
/// returned rows (left untouched when the scan gives no answer).
template <typename DType>
inline auto filtered_key_selection(std::span<parquet::arrow::FileReader* const> readers,
                                   int leaf_index, const ibex::runtime::DynamicScanFilter& filter,
                                   const std::vector<KeyScanGroup>& groups,
                                   ibex::Column<std::int64_t>* values)
    -> std::optional<ibex::runtime::Selection> {
    std::vector<ibex::runtime::Selection> parts(groups.size());
    std::vector<std::vector<std::int64_t>> value_parts(values != nullptr ? groups.size() : 0);
    const auto values_of = [&](std::size_t i) {
        return values != nullptr ? &value_parts[i] : nullptr;
    };
    const auto answer = [&] {
        if (values != nullptr) {
            merge_key_scan_values(value_parts, readers.size(), *values);
        }
        return merge_key_scan_parts(parts, readers.size());
    };

    if (readers.size() <= 1 || groups.size() <= 1) {
        std::size_t scanned = 0;
        std::size_t passing = 0;
        for (std::size_t i = 0; i < groups.size(); ++i) {
            if (!filtered_key_group_scan<DType>(*readers.front(), leaf_index, groups[i].index,
                                                groups[i].rows, groups[i].base, groups[i].skip,
                                                filter, parts[i], values_of(i))) {
                return std::nullopt;
            }
            scanned += groups[i].rows;
            passing += parts[i].size();
            if (key_scan_abandons(filter, scanned, passing)) {
                return std::nullopt;
            }
        }
        return answer();
    }

    std::atomic<std::size_t> cursor{0};
    std::atomic<bool> stop{false};
    std::atomic<bool> nested{false};
    std::mutex prefix_mutex;
    std::vector<char> done(groups.size(), 0);
    std::size_t prefix = 0;
    std::size_t scanned = 0;
    std::size_t passing = 0;

    auto batch =
        ibex::runtime::process_worker_pool().submit(readers.size(), [&](std::size_t worker) {
            while (!stop.load(std::memory_order_relaxed)) {
                const std::size_t i = cursor.fetch_add(1, std::memory_order_relaxed);
                if (i >= groups.size()) {
                    return;
                }
                if (!filtered_key_group_scan<DType>(*readers[worker], leaf_index, groups[i].index,
                                                    groups[i].rows, groups[i].base, groups[i].skip,
                                                    filter, parts[i], values_of(i))) {
                    nested.store(true, std::memory_order_relaxed);
                    stop.store(true, std::memory_order_relaxed);
                    return;
                }
                std::lock_guard const lock(prefix_mutex);
                done[i] = 1;
                while (prefix < groups.size() && done[prefix] != 0) {
                    scanned += groups[prefix].rows;
                    passing += parts[prefix].size();
                    ++prefix;
                    if (key_scan_abandons(filter, scanned, passing)) {
                        stop.store(true, std::memory_order_relaxed);
                        return;
                    }
                }
            }
        });
    batch.wait();

    if (nested.load(std::memory_order_relaxed) || stop.load(std::memory_order_relaxed)) {
        return std::nullopt;
    }
    return answer();
}

/// DATE32 is dictionary-encoded in every SF-8 lineitem row group. Evaluate the
/// range once per tiny dictionary, then scan only RLE dictionary codes rather
/// than expanding a date value for each row.
inline auto filtered_dictionary_int32_group_scan(parquet::arrow::FileReader& reader, int leaf_index,
                                                 const KeyScanGroup& group,
                                                 const ibex::runtime::DynamicScanFilter& filter,
                                                 ibex::runtime::Selection& selected) -> bool {
    auto row_group = reader.parquet_reader()->RowGroup(group.index);
    auto column =
        row_group->ColumnWithExposeEncoding(leaf_index, parquet::ExposedEncoding::DICTIONARY);
    if (column->GetExposedEncoding() != parquet::ExposedEncoding::DICTIONARY)
        return false;
    const auto* descriptor = column->descr();
    if (descriptor->max_repetition_level() != 0 || descriptor->max_definition_level() > 1 ||
        group.skip != 0)
        return false;
    const bool optional = descriptor->max_definition_level() != 0;
    auto typed = std::static_pointer_cast<parquet::TypedColumnReader<parquet::Int32Type>>(column);
    std::unique_ptr<std::int32_t[]> codes(new std::int32_t[kDirectDecodeBatchRows]);
    std::unique_ptr<std::int16_t[]> definitions(new std::int16_t[kDirectDecodeBatchRows]);
    std::vector<char> keep;
    std::size_t row = 0;
    while (row < group.rows && typed->HasNext()) {
        const auto request = static_cast<std::int64_t>(
            std::min<std::size_t>(kDirectDecodeBatchRows, group.rows - row));
        std::int64_t codes_read = 0;
        const std::int32_t* dictionary = nullptr;
        std::int32_t dictionary_size = 0;
        const auto levels =
            typed->ReadBatchWithDictionary(request, optional ? definitions.get() : nullptr, nullptr,
                                           codes.get(), &codes_read, &dictionary, &dictionary_size);
        if (levels <= 0)
            throw std::runtime_error("parquet::read: dictionary date scan made no progress");
        if (dictionary != nullptr) {
            keep.resize(static_cast<std::size_t>(dictionary_size));
            for (std::int32_t i = 0; i < dictionary_size; ++i)
                keep[static_cast<std::size_t>(i)] = filter.passes(dictionary[i]);
        }
        if (keep.empty() && codes_read != 0)
            throw std::runtime_error("parquet::read: dictionary date page was not exposed");
        std::size_t code = 0;
        for (std::int64_t offset = 0; offset < levels; ++offset) {
            const bool valid = !optional || definitions[static_cast<std::size_t>(offset)] != 0;
            if (!valid)
                continue;
            const auto value = codes[code++];
            if (value < 0 || static_cast<std::size_t>(value) >= keep.size())
                throw std::runtime_error("parquet::read: invalid dictionary date code");
            if (keep[static_cast<std::size_t>(value)])
                selected.push_back(group.base + row + static_cast<std::size_t>(offset));
        }
        if (code != static_cast<std::size_t>(codes_read))
            throw std::runtime_error("parquet::read: inconsistent dictionary date levels");
        row += static_cast<std::size_t>(levels);
    }
    if (row != group.rows)
        throw std::runtime_error("parquet::read: dictionary date column ended early");
    return true;
}

inline auto filtered_dictionary_int32_selection(
    std::span<parquet::arrow::FileReader* const> readers, int leaf_index,
    const ibex::runtime::DynamicScanFilter& filter, const std::vector<KeyScanGroup>& groups)
    -> std::optional<ibex::runtime::Selection> {
    std::vector<ibex::runtime::Selection> parts(groups.size());
    std::atomic<std::size_t> cursor{0};
    std::atomic<bool> unsupported{false};
    const auto run = [&](std::size_t worker) {
        for (;;) {
            const auto i = cursor.fetch_add(1, std::memory_order_relaxed);
            if (i >= groups.size())
                return;
            if (!filtered_dictionary_int32_group_scan(*readers[worker], leaf_index, groups[i],
                                                      filter, parts[i])) {
                unsupported.store(true, std::memory_order_relaxed);
                return;
            }
        }
    };
    if (readers.size() <= 1)
        run(0);
    else
        ibex::runtime::process_worker_pool().submit(readers.size(), run).wait();
    if (unsupported.load(std::memory_order_relaxed))
        return std::nullopt;
    return merge_key_scan_parts(parts, readers.size());
}

inline auto string_candidates(const ibex::runtime::Selection& within, std::size_t base,
                              std::size_t rows) -> std::span<const std::size_t> {
    const auto first = std::ranges::lower_bound(within, base);
    const auto last = std::ranges::lower_bound(first, within.end(), base + rows);
    return {first, last};
}

/// Continue a dictionary predicate on plain pages, in batches of non-null
/// candidate values. Views are consumed before the page reader advances.
inline void scan_plain_dictionary_pages(parquet::ByteArrayReader& column, std::size_t base,
                                        std::size_t rows,
                                        const ibex::runtime::DictionaryPredicate& keep,
                                        const ibex::runtime::Selection* within,
                                        ibex::runtime::Selection& selected) {
    auto candidates =
        within == nullptr ? std::span<const std::size_t>{} : string_candidates(*within, base, rows);
    if (within != nullptr && candidates.empty()) {
        return;
    }
    const bool optional = column.descr()->max_definition_level() != 0;
    const auto batch_rows = std::min(static_cast<std::size_t>(kDirectDecodeBatchRows), rows);
    std::unique_ptr<parquet::ByteArray[]> values(new parquet::ByteArray[batch_rows]);
    std::unique_ptr<std::int16_t[]> definitions(optional ? new std::int16_t[batch_rows] : nullptr);
    std::vector<std::string_view> views;
    ibex::runtime::Selection tested;
    std::size_t row = 0;
    while (row < rows && column.HasNext()) {
        const auto request = static_cast<std::int64_t>(std::min(batch_rows, rows - row));
        std::int64_t values_read = 0;
        const auto levels =
            column.ReadBatch(request, definitions.get(), nullptr, values.get(), &values_read);
        if (levels <= 0) {
            throw std::runtime_error(
                "parquet::read: plain dictionary filter scan made no progress");
        }
        const auto count = static_cast<std::size_t>(levels);
        views.clear();
        tested.clear();
        const auto append = [&](std::size_t index, std::size_t at) {
            const auto& value = values[index];
            views.emplace_back(reinterpret_cast<const char*>(value.ptr), value.len);
            tested.push_back(at);
        };
        const auto batch_base = base + row;
        if (within != nullptr && values_read == levels) {
            while (!candidates.empty() && candidates.front() < batch_base + count) {
                const auto at = candidates.front();
                append(at - batch_base, at);
                candidates = candidates.subspan(1);
            }
        } else {
            std::size_t value = 0;
            for (std::size_t i = 0; i < count; ++i) {
                const auto at = batch_base + i;
                const bool candidate =
                    within == nullptr || (!candidates.empty() && candidates.front() == at);
                if (candidate && within != nullptr) {
                    candidates = candidates.subspan(1);
                }
                if (!optional || definitions[i] != 0) {
                    if (candidate) {
                        append(value, at);
                    }
                    ++value;
                }
            }
        }
        if (!views.empty()) {
            const auto flags = keep(views);
            if (flags.size() != views.size()) {
                throw std::runtime_error(
                    "parquet::read: dictionary predicate answered the wrong size");
            }
            for (std::size_t i = 0; i < flags.size(); ++i) {
                if (flags[i] != 0) {
                    selected.push_back(tested[i]);
                }
            }
        }
        row += count;
    }
    if (row != rows) {
        throw std::runtime_error("parquet::read: plain dictionary filter scan ended early");
    }
}

/// Match dictionary codes while available. If a writer switches encodings,
/// continue from the same page using plain batches.
inline auto filtered_dictionary_string_group_scan(parquet::arrow::FileReader& reader,
                                                  int leaf_index, const KeyScanGroup& group,
                                                  const ibex::runtime::DictionaryPredicate& keep_fn,
                                                  const ibex::runtime::Selection* within,
                                                  ibex::runtime::Selection& selected) -> bool {
    // An unselected row group needs no reader or encoding check. A plain
    // group outside the candidate set cannot invalidate a dictionary answer.
    std::size_t next = 0;
    std::size_t candidates_end = 0;
    if (within != nullptr) {
        const auto begin = std::ranges::lower_bound(*within, group.base);
        const auto end = std::ranges::lower_bound(begin, within->end(), group.base + group.rows);
        if (begin == end) {
            return true;
        }
        next = static_cast<std::size_t>(begin - within->begin());
        candidates_end = static_cast<std::size_t>(end - within->begin());
    }
    auto row_group = reader.parquet_reader()->RowGroup(group.index);
    auto column = row_group->Column(leaf_index);
    const auto* descriptor = column->descr();
    if (descriptor->max_repetition_level() != 0 || descriptor->max_definition_level() > 1 ||
        group.skip != 0) {
        return false;
    }
    const bool optional = descriptor->max_definition_level() != 0;
    const auto rows =
        within == nullptr ? group.rows : (*within)[candidates_end - 1] - group.base + 1;
    auto typed = std::static_pointer_cast<parquet::ByteArrayReader>(column);
    if (!row_group->metadata()->ColumnChunk(leaf_index)->has_dictionary_page()) {
        scan_plain_dictionary_pages(*typed, group.base, rows, keep_fn, within, selected);
        return true;
    }
    std::unique_ptr<std::int32_t[]> codes(new std::int32_t[kDirectDecodeBatchRows]);
    std::unique_ptr<std::int16_t[]> definitions(new std::int16_t[kDirectDecodeBatchRows]);
    std::vector<char> keep;
    std::vector<std::string_view> views;
    std::vector<char> row_pass;  // per-row flags, only for a nullable column with candidates
    std::size_t row = 0;
    while (row < rows && typed->HasNext()) {
        const auto request =
            static_cast<std::int64_t>(std::min<std::size_t>(kDirectDecodeBatchRows, rows - row));
        std::int64_t codes_read = 0;
        const parquet::ByteArray* dictionary = nullptr;
        std::int32_t dictionary_size = 0;
        std::int64_t levels = 0;
        try {
            levels = typed->ReadBatchWithDictionary(request, optional ? definitions.get() : nullptr,
                                                    nullptr, codes.get(), &codes_read, &dictionary,
                                                    &dictionary_size);
        } catch (const parquet::ParquetException& error) {
            if (!is_dictionary_page_mismatch(error)) {
                throw;
            }
            // The encoding check fails before ReadBatchWithDictionary consumes
            // any levels or values, so the plain reader starts at this page.
            scan_plain_dictionary_pages(*typed, group.base + row, rows - row, keep_fn, within,
                                        selected);
            return true;
        }
        if (levels <= 0) {
            throw std::runtime_error("parquet::read: dictionary string scan made no progress");
        }
        if (dictionary != nullptr) {
            views.clear();
            views.reserve(static_cast<std::size_t>(dictionary_size));
            for (std::int32_t i = 0; i < dictionary_size; ++i) {
                views.emplace_back(reinterpret_cast<const char*>(dictionary[i].ptr),
                                   dictionary[i].len);
            }
            keep = keep_fn(views);
            if (keep.size() != views.size()) {
                throw std::runtime_error(
                    "parquet::read: dictionary predicate answered the wrong size");
            }
        }
        if (keep.empty() && codes_read != 0) {
            throw std::runtime_error("parquet::read: dictionary string page was not exposed");
        }
        const auto passes_code = [&](std::int32_t value) {
            if (value < 0 || static_cast<std::size_t>(value) >= keep.size()) {
                throw std::runtime_error("parquet::read: invalid dictionary string code");
            }
            return keep[static_cast<std::size_t>(value)] != 0;
        };
        const std::size_t batch_first = group.base + row;
        const std::size_t batch_end = batch_first + static_cast<std::size_t>(levels);
        // A nullable column whose batch holds no null is laid out like a
        // non-nullable one: every row has a code, at its own offset, so only
        // the candidates need looking at. Polars writes every column nullable,
        // so this is the common case; sending it to the per-row path below
        // walked and flagged every row of every batch (q19's l_shipinstruct
        // and l_shipmode: 476 -> 68 ms at one core).
        const bool dense = !optional || codes_read == levels;
        if (within != nullptr && dense) {
            // No nulls: a row's code is at its offset, so only candidates are
            // looked at.
            if (codes_read != levels) {
                throw std::runtime_error("parquet::read: inconsistent dictionary string levels");
            }
            for (; next < candidates_end && (*within)[next] < batch_end; ++next) {
                const std::size_t offset = (*within)[next] - batch_first;
                if (passes_code(codes[offset])) {
                    selected.push_back((*within)[next]);
                }
            }
        } else {
            std::size_t code = 0;
            if (within != nullptr) {
                row_pass.assign(static_cast<std::size_t>(levels), 0);
            }
            for (std::int64_t offset = 0; offset < levels; ++offset) {
                if (optional && definitions[static_cast<std::size_t>(offset)] == 0) {
                    continue;  // null: never passes (the caller checked the predicate on null)
                }
                if (passes_code(codes[code++])) {
                    if (within == nullptr) {
                        selected.push_back(batch_first + static_cast<std::size_t>(offset));
                    } else {
                        row_pass[static_cast<std::size_t>(offset)] = 1;
                    }
                }
            }
            if (code != static_cast<std::size_t>(codes_read)) {
                throw std::runtime_error("parquet::read: inconsistent dictionary string levels");
            }
            if (within != nullptr) {
                for (; next < candidates_end && (*within)[next] < batch_end; ++next) {
                    if (row_pass[(*within)[next] - batch_first] != 0) {
                        selected.push_back((*within)[next]);
                    }
                }
            }
        }
        row += static_cast<std::size_t>(levels);
    }
    if (row != rows) {
        throw std::runtime_error("parquet::read: dictionary string column ended early");
    }
    return true;
}

/// Drives `filtered_dictionary_string_group_scan` over whole row groups, one
/// reader per worker, parts concatenated in file order (the same shape as the
/// dictionary date scan).
inline auto filtered_dictionary_string_selection(
    std::span<parquet::arrow::FileReader* const> readers, int leaf_index,
    const ibex::runtime::DictionaryPredicate& keep, const ibex::runtime::Selection* within,
    const std::vector<KeyScanGroup>& groups) -> std::optional<ibex::runtime::Selection> {
    std::vector<ibex::runtime::Selection> parts(groups.size());
    std::atomic<std::size_t> cursor{0};
    std::atomic<bool> unsupported{false};
    const auto run = [&](std::size_t worker) {
        for (;;) {
            const auto i = cursor.fetch_add(1, std::memory_order_relaxed);
            if (i >= groups.size() || unsupported.load(std::memory_order_relaxed)) {
                return;
            }
            if (!filtered_dictionary_string_group_scan(*readers[worker], leaf_index, groups[i],
                                                       keep, within, parts[i])) {
                unsupported.store(true, std::memory_order_relaxed);
                return;
            }
        }
    };
    if (readers.size() <= 1 || groups.size() <= 1) {
        run(0);
    } else {
        ibex::runtime::process_worker_pool().submit(readers.size(), run).wait();
    }
    if (unsupported.load(std::memory_order_relaxed)) {
        return std::nullopt;
    }
    return merge_key_scan_parts(parts, readers.size());
}

/// ── Fused string filter scan ────────────────────────────────────────────────
///
/// The same trade as the key scan, for the column a query references only from
/// its filter: match the pattern against the bytes the page decoder hands back
/// and emit row indices, so no `Column<std::string>` is ever built. On TPC-H's
/// `o_comment` that is 79MB of characters copied and 1.5m offsets written, for
/// an answer that is one bit per row.
///
/// It is also what makes a string column splittable at all. Strings are
/// excluded from the row-group decode split because a shard's destination
/// offset depends on the total length of every preceding row; a predicate
/// result has no offsets, so the groups are independent and this scan is
/// parallel by row group like the key scan is.
///
/// A preceding range may provide sorted source-global candidates. Offset
/// indexes let us skip pages with none; otherwise we scan candidate row groups
/// from the start and stop after the last candidate in each. A static
/// predicate must answer every candidate, even if most of them pass.
inline void scan_string_batches(parquet::ByteArrayReader& column, std::size_t rows,
                                std::size_t base, const ibex::runtime::StringScanFilter& filter,
                                const ibex::runtime::Selection* within,
                                ibex::runtime::Selection& selected) {
    auto candidates =
        within == nullptr ? std::span<const std::size_t>{} : string_candidates(*within, base, rows);
    if (within != nullptr) {
        if (candidates.empty()) {
            return;
        }
        rows = candidates.back() - base + 1;
    }
    const bool optional = column.descr()->max_definition_level() != 0;
    const auto batch_rows = std::min(static_cast<std::size_t>(kDirectDecodeBatchRows), rows);
    std::unique_ptr<parquet::ByteArray[]> values(new parquet::ByteArray[batch_rows]);
    std::unique_ptr<std::int16_t[]> definitions(optional ? new std::int16_t[batch_rows] : nullptr);
    const auto matches = [&](const parquet::ByteArray& value) {
        return filter.passes(std::string_view{reinterpret_cast<const char*>(value.ptr), value.len});
    };
    std::size_t row = 0;
    while (row < rows && column.HasNext()) {
        const auto request = static_cast<std::int64_t>(std::min(batch_rows, rows - row));
        std::int64_t values_read = 0;
        const auto levels = column.ReadBatch(request, optional ? definitions.get() : nullptr,
                                             nullptr, values.get(), &values_read);
        if (levels <= 0) {
            throw std::runtime_error("parquet::read: string filter scan made no progress");
        }
        const auto count = static_cast<std::size_t>(levels);
        const auto batch_base = base + row;
        const auto batch_end = batch_base + count;
        const bool dense = !optional || values_read == levels;
        if (within == nullptr && dense) {
            for (std::size_t i = 0; i < count; ++i) {
                if (matches(values[i])) {
                    selected.push_back(batch_base + i);
                }
            }
        } else if (within == nullptr) {
            std::size_t value = 0;
            for (std::size_t i = 0; i < count; ++i) {
                if (definitions[i] != 0) {
                    if (matches(values[value++])) {
                        selected.push_back(batch_base + i);
                    }
                }
            }
        } else if (dense) {
            while (!candidates.empty() && candidates.front() < batch_end) {
                const auto candidate = candidates.front();
                if (matches(values[candidate - batch_base])) {
                    selected.push_back(candidate);
                }
                candidates = candidates.subspan(1);
            }
        } else {
            std::size_t value = 0;
            for (std::size_t i = 0; i < count && !candidates.empty(); ++i) {
                const bool valid = definitions[i] != 0;
                if (batch_base + i == candidates.front()) {
                    if (valid && matches(values[value])) {
                        selected.push_back(candidates.front());
                    }
                    candidates = candidates.subspan(1);
                }
                value += valid ? 1 : 0;
            }
        }
        row += count;
    }
    if (row != rows) {
        throw std::runtime_error("parquet::read: string filter scan ended early");
    }
}

inline auto filtered_string_group_scan(parquet::arrow::FileReader& reader, int leaf_index,
                                       const KeyScanGroup& group,
                                       const ibex::runtime::StringScanFilter& filter,
                                       const ibex::runtime::Selection* within,
                                       ibex::runtime::Selection& selected) -> bool {
    auto column = reader.parquet_reader()->RowGroup(group.index)->Column(leaf_index);
    if (column->type() != parquet::ByteArrayType::type_num) {
        throw std::runtime_error("parquet::read: physical column type does not match schema");
    }
    const auto* descriptor = column->descr();
    if (descriptor->max_repetition_level() != 0 || descriptor->max_definition_level() > 1) {
        return false;
    }
    auto typed = std::static_pointer_cast<parquet::ByteArrayReader>(column);
    const auto skip = static_cast<std::int64_t>(group.skip);
    if (skip > 0 && typed->Skip(skip) != skip) {
        throw std::runtime_error("parquet::read: string column shard skip ended before its start");
    }
    scan_string_batches(*typed, group.rows, group.base, filter, within, selected);
    return true;
}

inline auto string_page_stripes(parquet::arrow::FileReader& reader, int leaf_index,
                                const std::vector<KeyScanGroup>& groups, std::size_t target,
                                const ibex::runtime::Selection* within = nullptr)
    -> std::optional<std::vector<StringPageStripe>> {
    auto* raw = reader.parquet_reader();
    auto indices = raw->GetPageIndexReader();
    if (indices == nullptr)
        return std::nullopt;
    const auto* descriptor = raw->metadata()->schema()->Column(leaf_index);
    if (descriptor->max_repetition_level() != 0 || descriptor->max_definition_level() > 1)
        return std::nullopt;
    struct GroupPages {
        const KeyScanGroup* group;
        std::vector<parquet::PageLocation> pages;
        parquet::Compression::type compression;
        std::int64_t dict_offset;
        std::int64_t dict_size;
    };
    std::vector<GroupPages> all;
    std::size_t total_pages = 0;
    for (const auto& group : groups) {
        auto index = indices->RowGroup(group.index);
        auto offset = index == nullptr ? nullptr : index->GetOffsetIndex(leaf_index);
        auto chunk = raw->metadata()->RowGroup(group.index)->ColumnChunk(leaf_index);
        if (offset == nullptr || offset->page_locations().empty())
            return std::nullopt;
        auto pages = offset->page_locations();
        const std::int64_t dict_offset =
            chunk->has_dictionary_page() ? chunk->dictionary_page_offset() : 0;
        const std::int64_t dict_size =
            chunk->has_dictionary_page() ? pages.front().offset - dict_offset : 0;
        if (dict_offset < 0 || dict_size < 0)
            return std::nullopt;
        total_pages += pages.size();
        all.push_back({&group, std::move(pages), chunk->compression(), dict_offset, dict_size});
    }
    if (all.empty() || (within == nullptr && total_pages <= groups.size()))
        return std::nullopt;
    std::vector<StringPageStripe> out;
    for (const auto& entry : all) {
        const auto& pages = entry.pages;
        const std::size_t stripes = std::min(
            pages.size(),
            std::max<std::size_t>(1, (pages.size() * target + total_pages - 1) / total_pages));
        const std::size_t pages_per = (pages.size() + stripes - 1) / stripes;
        const auto row_at = [&](std::size_t page) {
            return page < pages.size() ? pages[page].first_row_index
                                       : static_cast<std::int64_t>(entry.group->rows);
        };
        if (within != nullptr) {
            if (row_at(0) != 0) {
                return std::nullopt;
            }
            for (std::size_t page = 0; page < pages.size(); ++page) {
                if (row_at(page) < 0 || row_at(page + 1) <= row_at(page)) {
                    return std::nullopt;
                }
            }
        }
        const auto has_candidate = [&](std::size_t page) {
            const auto offset = static_cast<std::size_t>(row_at(page));
            const auto rows = static_cast<std::size_t>(row_at(page + 1) - row_at(page));
            return !string_candidates(*within, entry.group->base + offset, rows).empty();
        };
        for (std::size_t first = 0; first < pages.size();) {
            if (within != nullptr && !has_candidate(first)) {
                ++first;
                continue;
            }
            const std::size_t limit = std::min(pages.size(), first + pages_per);
            std::size_t last = limit;
            if (within != nullptr) {
                last = first + 1;
                while (last < limit && has_candidate(last)) {
                    ++last;
                }
            }
            const auto first_row = row_at(first);
            const auto next_row = row_at(last);
            const auto end = pages[last - 1].offset + pages[last - 1].compressed_page_size;
            if (first_row < 0 || next_row <= first_row ||
                next_row > static_cast<std::int64_t>(entry.group->rows) ||
                end <= pages[first].offset)
                return std::nullopt;
            out.push_back({.base = entry.group->base + static_cast<std::size_t>(first_row),
                           .rows = static_cast<std::size_t>(next_row - first_row),
                           .data_offset = pages[first].offset,
                           .data_size = end - pages[first].offset,
                           .dictionary_offset = entry.dict_offset,
                           .dictionary_size = entry.dict_size,
                           .compression = entry.compression,
                           .descriptor = descriptor});
            first = last;
        }
    }
    return out;
}

inline auto filtered_string_page_stripe(const StringPageStripe& task,
                                        const std::shared_ptr<arrow::io::RandomAccessFile>& input,
                                        const ibex::runtime::StringScanFilter& filter,
                                        const ibex::runtime::Selection* within,
                                        ibex::runtime::Selection& selected) -> void {
    std::shared_ptr<arrow::io::InputStream> stream;
    if (task.dictionary_size == 0) {
        // Read the stripe into a buffer, as the dictionary case does: the page
        // reader Peeks at each page header, and the segment stream
        // `RandomAccessFile::GetStream` returns does not implement Peek.
        auto data = input->ReadAt(task.data_offset, task.data_size);
        if (!data.ok())
            throw std::runtime_error("parquet::read: failed to read string page stripe (" +
                                     data.status().ToString() + ")");
        stream = std::make_shared<arrow::io::BufferReader>(std::move(*data));
    } else {
        auto dictionary = input->ReadAt(task.dictionary_offset, task.dictionary_size);
        auto data = input->ReadAt(task.data_offset, task.data_size);
        if (!dictionary.ok() || !data.ok())
            throw std::runtime_error("parquet::read: failed to read string page stripe");
        arrow::BufferBuilder joined;
        if (auto status = joined.Append((*dictionary)->data(), (*dictionary)->size()); !status.ok())
            throw std::runtime_error(status.ToString());
        if (auto status = joined.Append((*data)->data(), (*data)->size()); !status.ok())
            throw std::runtime_error(status.ToString());
        std::shared_ptr<arrow::Buffer> buffer;
        if (auto status = joined.Finish(&buffer); !status.ok())
            throw std::runtime_error(status.ToString());
        stream = std::make_shared<arrow::io::BufferReader>(std::move(buffer));
    }
    auto pages = parquet::PageReader::Open(std::move(stream), static_cast<std::int64_t>(task.rows),
                                           task.compression);
    auto column = std::static_pointer_cast<parquet::ByteArrayReader>(
        parquet::ColumnReader::Make(task.descriptor, std::move(pages)));
    scan_string_batches(*column, task.rows, task.base, filter, within, selected);
}

inline auto filtered_string_page_stripes(const std::shared_ptr<arrow::io::RandomAccessFile>& input,
                                         const ibex::runtime::StringScanFilter& filter,
                                         const std::vector<StringPageStripe>& tasks,
                                         std::size_t workers,
                                         const ibex::runtime::Selection* within)
    -> std::optional<ibex::runtime::Selection> {
    std::vector<ibex::runtime::Selection> parts(tasks.size());
    std::atomic<std::size_t> cursor{0};
    auto run = [&](std::size_t) {
        for (;;) {
            const auto i = cursor.fetch_add(1, std::memory_order_relaxed);
            if (i >= tasks.size())
                return;
            filtered_string_page_stripe(tasks[i], input, filter, within, parts[i]);
        }
    };
    if (workers <= 1)
        run(0);
    else
        ibex::runtime::process_worker_pool().submit(workers, run).wait();
    return merge_key_scan_parts(parts, workers);
}

/// Every row group, in file order, with the file row index each starts at.
inline auto whole_file_scan_groups(const parquet::FileMetaData& metadata)
    -> std::vector<KeyScanGroup> {
    std::vector<KeyScanGroup> groups;
    groups.reserve(static_cast<std::size_t>(metadata.num_row_groups()));
    std::size_t base = 0;
    for (int group = 0; group < metadata.num_row_groups(); ++group) {
        const auto rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
        groups.push_back(KeyScanGroup{.index = group, .base = base, .rows = rows});
        base += rows;
    }
    return groups;
}

/// Drives the fused string scan over `groups`, one reader per worker. Workers
/// claim groups from a shared cursor and write only their own slot, so the
/// parts need no locking, and concatenating them in file order reproduces the
/// serial scan's answer exactly rather than merely equivalently.
inline auto filtered_string_selection(std::span<parquet::arrow::FileReader* const> readers,
                                      int leaf_index, const ibex::runtime::StringScanFilter& filter,
                                      const std::vector<KeyScanGroup>& groups,
                                      const ibex::runtime::Selection* within)
    -> std::optional<ibex::runtime::Selection> {
    std::vector<ibex::runtime::Selection> parts(groups.size());

    if (readers.size() <= 1 || groups.size() <= 1) {
        for (std::size_t i = 0; i < groups.size(); ++i) {
            if (!filtered_string_group_scan(*readers.front(), leaf_index, groups[i], filter, within,
                                            parts[i])) {
                return std::nullopt;
            }
        }
        return merge_key_scan_parts(parts);
    }

    std::atomic<std::size_t> cursor{0};
    std::atomic<bool> nested{false};

    auto batch =
        ibex::runtime::process_worker_pool().submit(readers.size(), [&](std::size_t worker) {
            while (!nested.load(std::memory_order_relaxed)) {
                const std::size_t i = cursor.fetch_add(1, std::memory_order_relaxed);
                if (i >= groups.size()) {
                    return;
                }
                if (!filtered_string_group_scan(*readers[worker], leaf_index, groups[i], filter,
                                                within, parts[i])) {
                    nested.store(true, std::memory_order_relaxed);
                    return;
                }
            }
        });
    batch.wait();

    if (nested.load(std::memory_order_relaxed)) {
        return std::nullopt;
    }
    return merge_key_scan_parts(parts, readers.size());
}

/// Immutable reader construction inputs plus the bind-time reader. The first
/// consumer takes that already-open reader; later (including concurrent)
/// consumers build independent readers from the shared, already-parsed footer.
class ParquetLazyReaderFactoryState {
   public:
    /// From a cached footer: its dictionary columns were decided when it was
    /// parsed, against the same file version.
    ParquetLazyReaderFactoryState(std::shared_ptr<arrow::io::RandomAccessFile> input,
                                  std::shared_ptr<parquet::FileMetaData> metadata,
                                  std::unique_ptr<parquet::arrow::FileReader> first_reader,
                                  std::string path, std::vector<int> dictionary_columns,
                                  std::shared_ptr<ParquetDictionaryCache> dictionary_cache =
                                      std::make_shared<ParquetDictionaryCache>())
        : input_(std::move(input)),
          metadata_(std::move(metadata)),
          dictionary_columns_(std::move(dictionary_columns)),
          first_reader_(std::move(first_reader)),
          path_(std::move(path)),
          dictionary_cache_(std::move(dictionary_cache)) {}

    ParquetLazyReaderFactoryState(std::shared_ptr<arrow::io::RandomAccessFile> input,
                                  std::shared_ptr<parquet::FileMetaData> metadata,
                                  std::unique_ptr<parquet::arrow::FileReader> first_reader,
                                  std::string path)
        : input_(std::move(input)),
          metadata_(std::move(metadata)),
          first_reader_(std::move(first_reader)),
          path_(std::move(path)) {
        // Decided here rather than in `make_reader`, because deciding it needs
        // a file reader (the dictionary entry counts come from the pages
        // themselves) and `first_reader_` is moved out on the first call. One
        // probe per file, reused by every reader the factory hands out -- which
        // also keeps the choice identical across them, as it must be: two
        // readers disagreeing would give one column two representations.
        if (first_reader_ != nullptr) {
            dictionary_columns_ =
                dictionary_column_indices(*first_reader_->parquet_reader(), input_.get());
        }
    }

    /// Shared by every unit this factory's readers decode: one scan.
    auto dictionary_cache() -> ParquetDictionaryCache& { return *dictionary_cache_; }

    auto make_reader() -> std::unique_ptr<parquet::arrow::FileReader> {
        {
            std::lock_guard lock(first_reader_mutex_);
            if (first_reader_ != nullptr) {
                return std::move(first_reader_);
            }
        }
        return make_parquet_reader(input_, path_, metadata_, dictionary_columns_);
    }

    [[nodiscard]] auto input() const -> const std::shared_ptr<arrow::io::RandomAccessFile>& {
        return input_;
    }

    [[nodiscard]] auto dictionary_columns() const -> const std::vector<int>& {
        return dictionary_columns_;
    }

   private:
    std::shared_ptr<arrow::io::RandomAccessFile> input_;
    std::shared_ptr<parquet::FileMetaData> metadata_;
    std::vector<int> dictionary_columns_;
    std::unique_ptr<parquet::arrow::FileReader> first_reader_;
    std::string path_;
    std::mutex first_reader_mutex_;
    std::shared_ptr<ParquetDictionaryCache> dictionary_cache_ =
        std::make_shared<ParquetDictionaryCache>();
};

/// One independent Parquet decoder product. The Arrow schema and name index are
/// immutable and shared by every product; the FileReader is deliberately not.
/// Its page readers and decode cursors are mutable, so sharing it would serialize
/// or race once the runtime assigns source work to multiple workers.
class ParquetLazySourceReader final : public ibex::runtime::LazySourceReader {
   public:
    ParquetLazySourceReader(std::unique_ptr<parquet::arrow::FileReader> reader,
                            std::shared_ptr<ParquetLazyReaderFactoryState> factory,
                            std::shared_ptr<const std::map<std::string, int>> indices,
                            std::shared_ptr<arrow::Schema> schema, std::size_t rows,
                            std::string path, std::size_t units_elsewhere = 0)
        : reader_(std::move(reader)),
          factory_(std::move(factory)),
          indices_(std::move(indices)),
          schema_(std::move(schema)),
          rows_(rows),
          path_(std::move(path)),
          unit_count_(units_elsewhere +
                      coalesced_units(*reader_->parquet_reader()->metadata()).size()) {}

    auto decode_units() -> std::vector<ibex::runtime::SourceUnit> override {
        return coalesced_units(*reader_->parquet_reader()->metadata());
    }

    /// The row-group range covering exactly `unit`. `decode_units` builds units
    /// from row-group boundaries, so this always lands on them; a unit that did
    /// not is a caller mixing units from a different source, which is a bug
    /// rather than something to round.
    static auto unit_decode_groups(const parquet::FileMetaData& metadata,
                                   const ibex::runtime::SourceUnit& unit) -> DirectDecodeGroups {
        std::size_t start = 0;
        int begin = -1;
        for (int group = 0; group < metadata.num_row_groups(); ++group) {
            if (start == unit.start) {
                begin = group;
            }
            start += static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
            if (begin >= 0 && start == unit.start + unit.rows) {
                return DirectDecodeGroups{.begin = begin,
                                          .end = group + 1,
                                          .source_start = unit.start,
                                          .rows = unit.rows};
            }
        }
        throw std::runtime_error("parquet::read: decode unit does not match row groups");
    }

    /// Rows a coalesced unit aims for: large enough that downstream breakers
    /// fan out within a chunk, small enough that the file still yields about
    /// `kMinUnits` units for the scan workers to balance. A fixed 1M target
    /// left orders (98 groups at SF-8) 11 units and q13 +25%: the last wave
    /// idled most workers. A function of the DATA alone, never the thread
    /// count, because the unit is the chunk and the chunk decides where
    /// reductions cut: same file, same answer, any machine.
    static auto unit_target_rows(std::size_t file_rows) -> std::size_t {
        constexpr std::size_t kMaxUnitRows = std::size_t{1} << 20;
        constexpr std::size_t kMinUnits = 64;
        return std::min(kMaxUnitRows, file_rows / kMinUnits);
    }

    /// Whole row groups, coalesced until a unit holds `unit_target_rows`. The
    /// row group is the file's own decode boundary, so a unit never splits one,
    /// but it may span several: a unit is the chunk every downstream breaker
    /// fans out over, and one per small row group (Polars writes 122,880 rows)
    /// left each breaker a fork-join per tiny chunk. q01 accumulated serially
    /// because a chunk that small is a single morsel.
    static auto coalesced_units(const parquet::FileMetaData& metadata)
        -> std::vector<ibex::runtime::SourceUnit> {
        const std::size_t target = unit_target_rows(static_cast<std::size_t>(metadata.num_rows()));
        std::vector<ibex::runtime::SourceUnit> units;
        units.reserve(static_cast<std::size_t>(metadata.num_row_groups()));
        std::size_t start = 0;
        std::size_t unit_rows = 0;
        for (int group = 0; group < metadata.num_row_groups(); ++group) {
            unit_rows += static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
            if (unit_rows >= target || group + 1 == metadata.num_row_groups()) {
                units.push_back(ibex::runtime::SourceUnit{.start = start, .rows = unit_rows});
                start += unit_rows;
                unit_rows = 0;
            }
        }
        return units;
    }

    auto decode(const std::vector<std::string>& names, const ibex::runtime::Selection* selection,
                const ibex::runtime::SourceUnit* unit, const ibex::runtime::ExecutionContext& exec)
        -> std::expected<ibex::runtime::Table, std::string> override {
        std::vector<int> column_indices;
        column_indices.reserve(names.size());
        for (const auto& name : names) {
            auto it = indices_->find(name);
            if (it == indices_->end()) {
                return std::unexpected("parquet::read: no column '" + name + "' in " + path_);
            }
            column_indices.push_back(it->second);
        }

        try {
            const auto& metadata = *reader_->parquet_reader()->metadata();
            const auto groups =
                unit == nullptr ? all_decode_groups(metadata) : unit_decode_groups(metadata, *unit);
            // Row groups multiply the units: a single-column decode still has
            // one task per row group to hand out (see direct_decode_table).
            // A unit IS one row group, so there the column count is all of it.
            const auto tasks = column_indices.size() *
                               static_cast<std::size_t>(std::max(1, groups.end - groups.begin));
            auto readers = parallel_readers(tasks, exec);
            return direct_decode_table(std::span{readers}, *schema_, column_indices, selection,
                                       rows_, groups, &factory_->dictionary_cache());
        } catch (const std::exception& e) {
            return std::unexpected("parquet::read: failed to read columns from " + path_ + " (" +
                                   e.what() + ")");
        }
    }

    auto key_filter_scan(const std::string& key, const ibex::runtime::DynamicScanFilter& filter,
                         const ibex::runtime::SourceUnit* unit,
                         const ibex::runtime::ExecutionContext& exec,
                         ibex::Column<std::int64_t>* values)
        -> std::expected<std::optional<ibex::runtime::Selection>, std::string> override {
        auto it = indices_->find(key);
        if (it == indices_->end()) {
            return std::unexpected("parquet::read: no column '" + key + "' in " + path_);
        }
        // Only types whose ordinary decode is the identity/sign-extension
        // into the key's `join_key_domain` — the fused filter must see exactly
        // the values the materialized column would hold. DATE32 holds days, as
        // a Date does; a TIMESTAMP holds nanoseconds only in NANO units (the
        // decode scales every other unit, and INT96 is checked below). Bool
        // keys have no fused scan and filter after decode. (Zero-extended
        // unsigned widths would need their own conversion; join keys are
        // never those.)
        const auto& type = schema_->field(it->second)->type();
        const auto id = type->id();
        const bool nano_timestamp =
            id == arrow::Type::TIMESTAMP &&
            static_cast<const arrow::TimestampType&>(*type).unit() == arrow::TimeUnit::NANO;
        const bool fusable = id == arrow::Type::INT8 || id == arrow::Type::INT16 ||
                             id == arrow::Type::INT32 || id == arrow::Type::INT64 ||
                             id == arrow::Type::UINT64 || id == arrow::Type::DATE32 ||
                             nano_timestamp;
        const auto& manifest = reader_->manifest();
        if (!fusable || it->second >= static_cast<int>(manifest.schema_fields.size()) ||
            !manifest.schema_fields[static_cast<std::size_t>(it->second)].is_leaf()) {
            return std::optional<ibex::runtime::Selection>{};
        }
        const int leaf_index =
            manifest.schema_fields[static_cast<std::size_t>(it->second)].column_index;
        try {
            const auto physical = reader_->parquet_reader()
                                      ->metadata()
                                      ->schema()
                                      ->Column(leaf_index)
                                      ->physical_type();
            if (physical != parquet::Type::INT64 && physical != parquet::Type::INT32) {
                // INT96 timestamps report as nanoseconds but are not stored as
                // them; nothing else here has a fused answer either.
                return std::optional<ibex::runtime::Selection>{};
            }
            const auto& metadata = *reader_->parquet_reader()->metadata();
            // A range that leaves most rows in place is answered by the ordinary
            // path without paying for a scan to find that out. Only for a
            // range-only filter: a Bloom or bitmap can reject inside the interval.
            if (!filter.has_membership() &&
                (physical == parquet::Type::INT64
                     ? footer_covered_fraction<parquet::Int64Type>(metadata, leaf_index, filter,
                                                                   unit)
                     : footer_covered_fraction<parquet::Int32Type>(
                           metadata, leaf_index, filter, unit)) > filter.footer_pass_rate_limit) {
                return std::optional<ibex::runtime::Selection>{};
            }
            // A unit whose footer predicts the bitmap passes most of its rows
            // answers "every row" without a scan. The fused scan cannot abandon
            // before it has decoded and tested a whole group, and a unit is
            // usually one group, so the scan would decode the key only to be
            // abandoned and decoded again (lineitem against 90% of part's keys).
            // The probe the filter feeds is exact, so passing rows the bitmap
            // would have rejected costs work, never rows.
            if (unit != nullptr && filter.bitmap != nullptr) {
                const auto pass = physical == parquet::Type::INT64
                                      ? footer_estimated_pass<parquet::Int64Type>(
                                            metadata, leaf_index, filter, *unit)
                                      : footer_estimated_pass<parquet::Int32Type>(
                                            metadata, leaf_index, filter, *unit);
                if (pass.has_value() && *pass > kAbandonPassRate) {
                    ibex::runtime::Selection every(unit->rows);
                    std::iota(every.begin(), every.end(), unit->start);
                    return std::optional{std::move(every)};
                }
            }
            const auto target = scan_shard_target(unit, exec);
            if (physical == parquet::Type::INT64) {
                const auto groups = restrict_to_unit(
                    split_scan_groups(
                        filtered_key_scan_groups<parquet::Int64Type>(metadata, leaf_index, filter),
                        target),
                    unit);
                auto readers = parallel_readers(groups.size(), exec);
                // The raw values are the column's values only when it
                // decodes as Int64 (UINT64 is a different column type).
                return filtered_key_selection<parquet::Int64Type>(
                    std::span{readers}, leaf_index, filter, groups,
                    id == arrow::Type::INT64 ? values : nullptr);
            }
            if (physical == parquet::Type::INT32) {
                const auto groups = restrict_to_unit(
                    split_scan_groups(
                        filtered_key_scan_groups<parquet::Int32Type>(metadata, leaf_index, filter),
                        target),
                    unit);
                auto readers = parallel_readers(groups.size(), exec);
                if (id == arrow::Type::DATE32) {
                    return filtered_dictionary_int32_selection(std::span{readers}, leaf_index,
                                                               filter, groups);
                }
                return filtered_key_selection<parquet::Int32Type>(std::span{readers}, leaf_index,
                                                                  filter, groups, nullptr);
            }
            return std::optional<ibex::runtime::Selection>{};
        } catch (const std::exception& e) {
            return std::unexpected("parquet::read: fused key filter scan failed on " + path_ +
                                   " (" + e.what() + ")");
        }
    }

    [[nodiscard]] auto file_reader() -> parquet::arrow::FileReader& { return *reader_; }

    /// The part of `unit`'s rows in row groups that the footer shows to lie wholly
    /// inside the range of `filter`.
    [[nodiscard]] auto covered_fraction(const std::string& key,
                                        const ibex::runtime::DynamicScanFilter& filter,
                                        const ibex::runtime::SourceUnit& unit) const -> double {
        const auto it = indices_->find(key);
        const auto& manifest = reader_->manifest();
        if (it == indices_->end() ||
            it->second >= static_cast<int>(manifest.schema_fields.size()) ||
            !manifest.schema_fields[static_cast<std::size_t>(it->second)].is_leaf()) {
            return 0.0;
        }
        const int leaf = manifest.schema_fields[static_cast<std::size_t>(it->second)].column_index;
        const auto& metadata = *reader_->parquet_reader()->metadata();
        switch (metadata.schema()->Column(leaf)->physical_type()) {
            case parquet::Type::INT64:
                return footer_covered_fraction<parquet::Int64Type>(metadata, leaf, filter, &unit);
            case parquet::Type::INT32:
                return footer_covered_fraction<parquet::Int32Type>(metadata, leaf, filter, &unit);
            default:
                return 0.0;
        }
    }

    auto string_filter_scan(const std::string& column,
                            const ibex::runtime::StringScanFilter& filter,
                            const ibex::runtime::Selection* within,
                            const ibex::runtime::SourceUnit* unit,
                            const ibex::runtime::ExecutionContext& exec)
        -> std::expected<std::optional<ibex::runtime::Selection>, std::string> override {
        auto it = indices_->find(column);
        if (it == indices_->end()) {
            return std::unexpected("parquet::read: no column '" + column + "' in " + path_);
        }
        // Plain strings only. A dictionary column arrives as DICTIONARY here
        // and decodes to codes plus one small dictionary, which is cheap to
        // materialize and would be *slower* matched value by value.
        const auto id = schema_->field(it->second)->type()->id();
        const auto& manifest = reader_->manifest();
        if ((id != arrow::Type::STRING && id != arrow::Type::LARGE_STRING) ||
            it->second >= static_cast<int>(manifest.schema_fields.size()) ||
            !manifest.schema_fields[static_cast<std::size_t>(it->second)].is_leaf()) {
            return std::optional<ibex::runtime::Selection>{};
        }
        const int leaf_index =
            manifest.schema_fields[static_cast<std::size_t>(it->second)].column_index;
        try {
            const auto& metadata = *reader_->parquet_reader()->metadata();
            if (metadata.schema()->Column(leaf_index)->physical_type() !=
                parquet::Type::BYTE_ARRAY) {
                return std::optional<ibex::runtime::Selection>{};
            }
            auto groups = restrict_to_unit(whole_file_scan_groups(metadata), unit);
            if (within != nullptr) {
                std::erase_if(groups, [&](const KeyScanGroup& group) {
                    return string_candidates(*within, group.base, group.rows).empty();
                });
                if (groups.empty()) {
                    return ibex::runtime::Selection{};
                }
            }
            const auto page_target = page_stripe_target(unit, exec);
            if (factory_ != nullptr && (page_target > 1 || within != nullptr)) {
                const std::size_t fallback_width = unit == nullptr ? groups.size() : 1;
                if (auto stripes =
                        string_page_stripes(*reader_, leaf_index, groups, page_target, within);
                    stripes.has_value() &&
                    (within != nullptr || stripes->size() > fallback_width)) {
                    return filtered_string_page_stripes(factory_->input(), filter, *stripes,
                                                        std::min(page_target, stripes->size()),
                                                        within);
                }
            }
            // Sharding an unindexed candidate scan could decode preceding
            // pages repeatedly. Keep one forward reader per candidate group.
            const auto target = scan_shard_target(unit, exec);
            if (within == nullptr) {
                groups = split_scan_groups(std::move(groups), target);
            }
            auto readers = parallel_readers(groups.size(), exec);
            return filtered_string_selection(std::span{readers}, leaf_index, filter, groups,
                                             within);
        } catch (const std::exception& e) {
            return std::unexpected("parquet::read: fused string filter scan failed on " + path_ +
                                   " (" + e.what() + ")");
        }
    }

    auto dictionary_filter_scan(const std::string& column,
                                const ibex::runtime::DictionaryPredicate& keep,
                                const ibex::runtime::Selection* within,
                                const ibex::runtime::SourceUnit* unit,
                                const ibex::runtime::ExecutionContext& exec)
        -> std::expected<std::optional<ibex::runtime::Selection>, std::string> override {
        auto it = indices_->find(column);
        if (it == indices_->end()) {
            return std::unexpected("parquet::read: no column '" + column + "' in " + path_);
        }
        const auto& manifest = reader_->manifest();
        if (it->second >= static_cast<int>(manifest.schema_fields.size()) ||
            !manifest.schema_fields[static_cast<std::size_t>(it->second)].is_leaf()) {
            return std::optional<ibex::runtime::Selection>{};
        }
        const int leaf_index =
            manifest.schema_fields[static_cast<std::size_t>(it->second)].column_index;
        try {
            const auto& metadata = *reader_->parquet_reader()->metadata();
            if (metadata.schema()->Column(leaf_index)->physical_type() !=
                parquet::Type::BYTE_ARRAY) {
                return std::optional<ibex::runtime::Selection>{};
            }
            // Whole row groups only: a dictionary page belongs to its row group,
            // so there is nothing smaller to split into.
            const auto groups = restrict_to_unit(whole_file_scan_groups(metadata), unit);
            auto readers = parallel_readers(groups.size(), exec);
            return filtered_dictionary_string_selection(std::span{readers}, leaf_index, keep,
                                                        within, groups);
        } catch (const std::exception& e) {
            return std::unexpected("parquet::read: dictionary filter scan failed on " + path_ +
                                   " (" + e.what() + ")");
        }
    }

   private:
    /// The scan groups lying inside `unit`. Both fused scans plan over the
    /// whole file and index their answers file-globally, so restricting them
    /// to a unit is a filter on the group list and nothing else — which is why
    /// streaming keeps the fused scans instead of declining them.
    static auto restrict_to_unit(std::vector<KeyScanGroup> groups,
                                 const ibex::runtime::SourceUnit* unit)
        -> std::vector<KeyScanGroup> {
        if (unit == nullptr) {
            return groups;
        }
        const std::size_t end = unit->start + unit->rows;
        std::erase_if(groups, [&](const KeyScanGroup& group) {
            return group.base < unit->start || group.base >= end;
        });
        return groups;
    }

    /// How many shards `split_scan_groups` should aim for before the fused
    /// scans plan their row groups. Mirrors `parallel_readers`' own gate
    /// exactly (same fields, same thresholds) because splitting only pays when
    /// that call is actually going to hand out more than one reader — a `unit`
    /// is already exactly one row group scheduled by a level above (splitting
    /// it further would just add `Skip()` calls with no reader to run them
    /// concurrently), and the on-worker-pool-thread / row-count / factory
    /// checks are the same "would this run serial anyway" question
    /// `parallel_readers` asks. Returning 1 makes `split_scan_groups` a no-op.
    [[nodiscard]] auto scan_shard_target(const ibex::runtime::SourceUnit* unit,
                                         const ibex::runtime::ExecutionContext& exec) const
        -> std::size_t {
        if (unit != nullptr || factory_ == nullptr || !exec.can_fan_out() ||
            rows_ < std::max(exec.parallel_min_rows, kParallelDecodeMinRows) ||
            ibex::runtime::on_worker_pool_thread()) {
            return 1;
        }
        const auto& pool = ibex::runtime::process_worker_pool();
        return std::min(exec.compute_budget(), pool.size());
    }

    /// The page-index stripe path has independent compressed byte ranges, so
    /// unlike Arrow FileReader shards it is safe to submit below a streamed
    /// row-group worker. The pool's cooperative nested wait guarantees that
    /// those parent workers execute the child tasks rather than deadlocking
    /// while the fixed pool is saturated. A single process-wide pool still
    /// bounds actual concurrency to its size; each source unit merely offers
    /// enough stripes for idle capacity to find useful work.
    [[nodiscard]] auto page_stripe_target(const ibex::runtime::SourceUnit* unit,
                                          const ibex::runtime::ExecutionContext& exec) const
        -> std::size_t {
        const std::size_t work_rows = unit == nullptr ? rows_ : unit->rows;
        if (factory_ == nullptr || !exec.can_fan_out() ||
            work_rows < std::max(exec.parallel_min_rows, kParallelDecodeMinRows)) {
            return 1;
        }
        const auto& pool = ibex::runtime::process_worker_pool();
        return std::min(exec.compute_budget(), pool.size());
    }

    /// Readers to spread `units` independent pieces of decode work over: this
    /// product's own reader first, then as many extra ones as the thread budget
    /// justifies. A unit is a column for a whole-table decode and a row group
    /// for the fused key scan; what they have in common is that Arrow's
    /// FileReader carries mutable page readers and cursors, so concurrent units
    /// need one reader each.
    ///
    /// Extra readers are built once and kept, because a lazy source is decoded
    /// repeatedly (a query re-scans it per statement) and re-parsing is pure
    /// waste — the footer is already shared, so an extra reader is just page
    /// readers and cursors.
    ///
    /// Serial when the query is not parallel or there is only one unit.
    ///
    /// A call already on a pool thread (a nested decode — a dimension table
    /// scanned from inside a pipeline worker) used to bail to serial: `submit`
    /// from a worker could strand its tasks against a saturated pool. The
    /// cooperative ring waits (`cooperative_ring_wait` in
    /// `pipeline_executor.cpp`) fixed that — a parked worker now runs queued
    /// tasks — so a nested decode fans out too, capped at `kNestedDecodeFanout`
    /// and only for a file with fewer row groups than the pool has threads (see
    /// the gate below). This is the lever for the small dimension tables
    /// (customer/part, 1-2 row groups) whose 5-7 columns otherwise decode on one
    /// worker while six idle: q18 −10%, q02 −5%, q10 −3%. An earlier cut sized
    /// the cap from a live `pool.size() - busy` counter; the per-task atomic
    /// cost more than the fixed cap.
    ///
    /// The settings come from the query's `ExecutionContext`, never from the
    /// environment — a decoder that read `IBEX_PARALLEL` itself would be a
    /// second authority on whether the query is parallel, free to disagree
    /// with the one the rest of the engine obeys.
    auto parallel_readers(std::size_t units, const ibex::runtime::ExecutionContext& exec)
        -> std::vector<parquet::arrow::FileReader*> {
        auto& pool = ibex::runtime::process_worker_pool();
        std::size_t want = 1;
        const bool nested = ibex::runtime::on_worker_pool_thread();
        // A nested decode (under a pipeline worker) only fans out when the
        // UNIT axis can't already fill the pool — i.e. the file has fewer
        // units than the pool has threads. lineitem (tens of units at SF-8)
        // fills the pool by unit and a per-unit column fan-out would just
        // oversubscribe it (measured: q01 +21%); customer / part (1-2 units)
        // leave most of the pool idle and are exactly what this recovers.
        const bool nested_worth_it = nested && factory_ != nullptr && unit_count_ < pool.size();
        if (factory_ != nullptr && units > 1 && exec.can_fan_out() &&
            rows_ >= std::max(exec.parallel_min_rows, kParallelDecodeMinRows) &&
            (!nested || nested_worth_it)) {
            std::size_t budget = exec.compute_budget();
            if (nested) {
                budget = std::min<std::size_t>(budget, kNestedDecodeFanout);
            }
            want = std::min({units, budget, pool.size()});
        }

        while (extra_readers_.size() + 1 < want) {
            extra_readers_.push_back(factory_->make_reader());
        }

        std::vector<parquet::arrow::FileReader*> readers;
        readers.reserve(want);
        readers.push_back(reader_.get());
        for (std::size_t i = 0; i + 1 < want; ++i) {
            readers.push_back(extra_readers_[i].get());
        }
        return readers;
    }

    /// Below this the decode is short enough that spinning up the pool and
    /// building extra readers costs more than it saves.
    static constexpr std::size_t kParallelDecodeMinRows = 65536;

    /// Extra readers a decode already on a pool worker may fan out to.
    static constexpr std::size_t kNestedDecodeFanout = 4;

    std::unique_ptr<parquet::arrow::FileReader> reader_;
    std::vector<std::unique_ptr<parquet::arrow::FileReader>> extra_readers_;
    std::shared_ptr<ParquetLazyReaderFactoryState> factory_;
    std::shared_ptr<const std::map<std::string, int>> indices_;
    std::shared_ptr<arrow::Schema> schema_;
    std::size_t rows_;
    std::string path_;
    std::size_t unit_count_;
};

/// Everything a query needs to know from the footer of the file behind `input`, kept
/// in the cache if `version` can vouch for it. `reader` is the reader that it took.
inline auto parse_parquet_footer(const std::string& path,
                                 const std::shared_ptr<arrow::io::RandomAccessFile>& input,
                                 const std::optional<LocalFileVersion>& version,
                                 std::unique_ptr<parquet::arrow::FileReader>& reader)
    -> std::shared_ptr<const ParsedParquetFooter> {
    reader = make_parquet_reader(input, path);

    std::shared_ptr<arrow::Schema> arrow_schema;
    auto st = reader->GetSchema(&arrow_schema);
    if (!st.ok()) {
        throw std::runtime_error("parquet::read: failed to read schema: " + path + " (" +
                                 st.ToString() + ")");
    }
    auto metadata = reader->parquet_reader()->metadata();

    // Column name -> field index, so a demand expressed in names can be
    // turned into the indices Arrow's selective read wants.
    auto indices = std::make_shared<std::map<std::string, int>>();
    for (int i = 0; i < arrow_schema->num_fields(); ++i) {
        indices->emplace(arrow_schema->field(i)->name(), i);
    }
    auto parsed = std::make_shared<ParsedParquetFooter>(ParsedParquetFooter{
        .version = version.value_or(LocalFileVersion{}),
        .metadata = metadata,
        .schema = arrow_schema,
        .indices = std::move(indices),
        .dictionary_columns =
            cached_dictionary_column_indices(*reader->parquet_reader(), path, input.get()),
        .stats = read_column_stats(*metadata, *arrow_schema),
        .ordering = parquet_file_ordering(*metadata, *arrow_schema)});
    if (version.has_value()) {
        const auto after = local_file_version(*input);
        if (after.has_value() && parsed_footer_cache_entry(*version, *after)) {
            store_parsed_footer(path, parsed);
        }
    }
    return parsed;
}

namespace {

/// One file of a folder that is read as one table.
struct ParquetDatasetFile {
    std::string path;
    /// Its columns that are not Categorical in every file are String in `schema`.
    std::shared_ptr<const ParsedParquetFooter> footer;
    std::optional<LocalFileVersion> version;
    std::int64_t bytes = 0;
    std::size_t start = 0;  ///< the row of the table that its first row is
    std::size_t rows = 0;
};

/// A column that the folder names give, with one value for each file.
class ParquetFolderColumn {
   public:
    /// `column.values` must be of `column.type`, or null.
    explicit ParquetFolderColumn(ibex::dataset::FolderColumn column) : column_(std::move(column)) {
        if (column_.type != ibex::dataset::FolderType::Text) {
            return;
        }
        std::map<std::string, std::int32_t, std::less<>> known;
        std::vector<std::string> labels;
        codes_.reserve(column_.values.size());
        for (const auto& value : column_.values) {
            const auto* text = std::get_if<std::string>(&value);
            if (text == nullptr) {
                codes_.push_back(0);
                continue;
            }
            const auto [label, is_new] =
                known.try_emplace(*text, static_cast<std::int32_t>(labels.size()));
            if (is_new) {
                labels.push_back(*text);
            }
            codes_.push_back(label->second);
        }
        if (labels.empty()) {
            labels.emplace_back();  // the code of a null must be one of a label
        }
        labels_ = ibex::Column<ibex::Categorical>(std::move(labels));
    }

    [[nodiscard]] auto name() const -> const std::string& { return column_.name; }

    /// The same column for only `files`.
    [[nodiscard]] auto of_files(const ibex::runtime::Selection& files) const
        -> ParquetFolderColumn {
        ibex::dataset::FolderColumn some{
            .name = column_.name, .type = column_.type, .values = {}, .texts = {}};
        some.values.reserve(files.size());
        for (const std::size_t file : files) {
            some.values.push_back(column_.values[file]);
        }
        return ParquetFolderColumn(std::move(some));
    }

    /// Some rows of a file.
    struct Run {
        std::size_t file;
        std::size_t rows;
    };

    /// Add the column with, for each of `runs`, the value of its file in all its rows.
    void add_to(ibex::runtime::Table& table, const std::vector<Run>& runs,
                const ibex::runtime::ExecutionContext& exec) const {
        using ibex::dataset::FolderType;
        std::vector<std::size_t> starts;
        starts.reserve(runs.size());
        std::size_t rows = 0;
        bool any_null = false;
        for (const auto& run : runs) {
            starts.push_back(rows);
            rows += run.rows;
            any_null = any_null || is_null(run.file);
        }
        // Written once here: taking the address of shared storage may copy it.
        const auto fill = [&](auto* to, const auto& value_of) {
            for_runs(runs.size(), rows, exec, [&](std::size_t i) {
                std::fill_n(to + starts[i], runs[i].rows, value_of(runs[i].file));
            });
        };
        const auto add = [&](ibex::runtime::ColumnValue column) {
            if (!any_null) {
                table.add_column(column_.name, std::move(column));
                return;
            }
            ibex::runtime::ValidityBitmap validity(rows, true);
            for (std::size_t i = 0; i < runs.size(); ++i) {
                for (std::size_t row = 0; is_null(runs[i].file) && row < runs[i].rows; ++row) {
                    validity.set(starts[i] + row, false);
                }
            }
            table.add_column(column_.name, std::move(column), std::move(validity));
        };
        if (column_.type == FolderType::Int) {
            ibex::Column<std::int64_t> column;
            column.resize_for_overwrite(rows);
            fill(column.data(), [&](std::size_t file) {
                const auto* value = std::get_if<std::int64_t>(&column_.values[file]);
                return value != nullptr ? *value : 0;
            });
            add(std::move(column));
        } else if (column_.type == FolderType::Date) {
            ibex::Column<ibex::Date> column;
            column.resize(rows);
            fill(column.data(), [&](std::size_t file) {
                const auto* value = std::get_if<std::chrono::sys_days>(&column_.values[file]);
                return ibex::Date{value != nullptr
                                      ? static_cast<std::int32_t>(value->time_since_epoch().count())
                                      : 0};
            });
            add(std::move(column));
        } else {
            ibex::Column<ibex::Categorical>::codes_storage codes(rows);
            fill(codes.data(), [&](std::size_t file) { return codes_[file]; });
            add(ibex::Column<ibex::Categorical>(labels_.dictionary_ptr(), labels_.index_ptr(),
                                                std::move(codes)));
        }
    }

    /// What footers would say about the column in `files`.
    [[nodiscard]] auto stats(const std::vector<ParquetDatasetFile>& files) const
        -> ibex::runtime::ColumnStats {
        ibex::runtime::ColumnStats out;
        out.null_count = 0;
        for (std::size_t i = 0; i < files.size(); ++i) {
            if (files[i].rows == 0) {
                continue;
            }
            if (is_null(i)) {
                *out.null_count += files[i].rows;
            } else if (const auto* value = std::get_if<std::int64_t>(&column_.values[i])) {
                out.min = std::min(out.min.value_or(*value), *value);
                out.max = std::max(out.max.value_or(*value), *value);
            }
        }
        return out;
    }

   private:
    [[nodiscard]] auto is_null(std::size_t file) const -> bool {
        return std::holds_alternative<std::monostate>(column_.values[file]);
    }

    template <typename Body>
    static void for_runs(std::size_t count, std::size_t rows,
                         const ibex::runtime::ExecutionContext& exec, const Body& body) {
        auto& pool = ibex::runtime::process_worker_pool();
        const std::size_t workers = std::min({exec.compute_budget(), pool.size(), count});
        if (workers < 2 || !exec.can_fan_out() || rows < exec.parallel_min_rows ||
            ibex::runtime::on_worker_pool_thread()) {
            for (std::size_t i = 0; i < count; ++i) {
                body(i);
            }
            return;
        }
        std::atomic<std::size_t> next{0};
        pool.submit(workers,
                    [&](std::size_t) {
                        for (std::size_t i = next.fetch_add(1, std::memory_order_relaxed);
                             i < count; i = next.fetch_add(1, std::memory_order_relaxed)) {
                            body(i);
                        }
                    })
            .wait();
    }

    ibex::dataset::FolderColumn column_;
    std::vector<std::int32_t> codes_;  ///< of a text column, by file
    ibex::Column<ibex::Categorical> labels_;
};

/// Rows of one file, as a unit of that file.
struct ParquetDatasetPiece {
    std::size_t file = 0;
    ibex::runtime::SourceUnit unit;
};

/// The files of a folder as one source: what all its readers share.
///
/// Files are open only while a reader is at them, and a reader is at one file at a
/// time. A folder can have more files than a process may have open.
class ParquetDatasetState {
   public:
    explicit ParquetDatasetState(std::vector<ParquetDatasetFile> files,
                                 std::vector<ParquetFolderColumn> folders = {})
        : files_(std::move(files)), folders_(std::move(folders)), open_(files_.size()) {
        for (auto& file : files_) {
            file.start = rows_;
            rows_ += file.rows;
        }
        // Row groups make units as in one file, and small files share one.
        const std::size_t target = ParquetLazySourceReader::unit_target_rows(rows_);
        std::size_t start = 0;
        std::size_t rows = 0;
        for (const auto& file : files_) {
            // A file that is here only for its columns counts as empty.
            const int groups = file.rows > 0 ? file.footer->metadata->num_row_groups() : 0;
            for (int group = 0; group < groups; ++group) {
                rows +=
                    static_cast<std::size_t>(file.footer->metadata->RowGroup(group)->num_rows());
                if (rows > 0 && rows >= target) {
                    units_.push_back({.start = start, .rows = rows});
                    start += rows;
                    rows = 0;
                }
            }
        }
        if (rows > 0) {
            units_.push_back({.start = start, .rows = rows});
        }
    }

    [[nodiscard]] auto files() const -> const std::vector<ParquetDatasetFile>& { return files_; }
    [[nodiscard]] auto folders() const -> const std::vector<ParquetFolderColumn>& {
        return folders_;
    }
    /// The column that the folders give as `name`, also when the files have it too.
    [[nodiscard]] auto folder_column(const std::string& name) const -> const ParquetFolderColumn* {
        const auto found = std::ranges::find(folders_, name, &ParquetFolderColumn::name);
        return found == folders_.end() ? nullptr : &*found;
    }
    [[nodiscard]] auto rows() const -> std::size_t { return rows_; }
    [[nodiscard]] auto units() const -> const std::vector<ibex::runtime::SourceUnit>& {
        return units_;
    }

    /// `unit` by file.
    void add_pieces(const ibex::runtime::SourceUnit& unit,
                    std::vector<ParquetDatasetPiece>& out) const {
        const std::size_t end = unit.start + unit.rows;
        auto file = std::ranges::upper_bound(files_, unit.start, {}, &ParquetDatasetFile::start);
        for (file = std::prev(file); file != files_.end() && file->start < end; ++file) {
            const std::size_t from = std::max(unit.start, file->start);
            const std::size_t to = std::min(end, file->start + file->rows);
            if (from < to) {
                out.push_back({.file = static_cast<std::size_t>(file - files_.begin()),
                               .unit = {.start = from - file->start, .rows = to - from}});
            }
        }
    }

    /// A reader of file `index`, which is opened unless another reader has it open.
    [[nodiscard]] auto make_reader(std::size_t index) -> std::unique_ptr<ParquetLazySourceReader> {
        const auto& file = files_[index];
        const auto& footer = *file.footer;
        auto open = [&] {
            const std::lock_guard lock(mutex_);
            return open_[index].lock();
        }();
        if (open == nullptr) {
            auto input = open_parquet_input(file.path);
            if (local_file_version(*input) != file.version || input_size(*input) != file.bytes) {
                throw std::runtime_error("the file changed after the folder was opened");
            }
            auto first =
                make_parquet_reader(input, file.path, footer.metadata, footer.dictionary_columns);
            // Labels are found by column number, so only equal files can share them.
            const bool same_columns =
                footer.metadata->schema()->Equals(*files_.front().footer->metadata->schema());
            open = std::make_shared<ParquetLazyReaderFactoryState>(
                std::move(input), footer.metadata, std::move(first), file.path,
                footer.dictionary_columns,
                same_columns ? dictionaries_ : std::make_shared<ParquetDictionaryCache>());
            const std::lock_guard lock(mutex_);
            open_[index] = open;
        }
        return std::make_unique<ParquetLazySourceReader>(
            open->make_reader(), open, footer.indices, footer.schema,
            static_cast<std::size_t>(footer.metadata->num_rows()), file.path, units_.size());
    }

    static auto input_size(arrow::io::RandomAccessFile& input) -> std::int64_t {
        return input.GetSize().ValueOr(-1);
    }

   private:
    std::vector<ParquetDatasetFile> files_;
    std::vector<ParquetFolderColumn> folders_;
    std::size_t rows_ = 0;
    std::vector<ibex::runtime::SourceUnit> units_;
    std::shared_ptr<ParquetDictionaryCache> dictionaries_ =
        std::make_shared<ParquetDictionaryCache>();
    std::mutex mutex_;
    std::vector<std::weak_ptr<ParquetLazyReaderFactoryState>> open_;
};

/// `parts`, one below the other. Categorical columns get one dictionary.
inline auto join_dataset_parts(std::vector<ibex::runtime::Table> parts,
                               const ibex::runtime::ExecutionContext& exec)
    -> std::expected<ibex::runtime::Table, std::string> {
    if (parts.size() == 1) {
        return std::move(parts.front());
    }
    class Column final : public ibex::runtime::Operator {
       public:
        Column(std::vector<ibex::runtime::Table>& parts, std::size_t column)
            : parts_(&parts), column_(column) {}
        [[nodiscard]] auto next()
            -> std::expected<std::optional<ibex::runtime::Chunk>, std::string> override {
            if (part_ == parts_->size()) {
                return std::optional<ibex::runtime::Chunk>{};
            }
            ibex::runtime::Chunk chunk;
            chunk.columns.push_back(std::move((*parts_)[part_++].columns[column_]));
            return std::optional{std::move(chunk)};
        }

       private:
        std::vector<ibex::runtime::Table>* parts_;
        std::size_t column_;
        std::size_t part_ = 0;
    };

    std::size_t rows = 0;
    for (const auto& part : parts) {
        rows += part.logical_rows.value_or(0);
    }
    const std::size_t columns = parts.front().columns.size();
    std::vector<std::expected<ibex::runtime::Table, std::string>> joined(columns);
    const auto join = [&](std::size_t i) {
        joined[i] = ibex::runtime::MaterializeOperator(std::make_unique<Column>(parts, i)).run();
    };
    auto& pool = ibex::runtime::process_worker_pool();
    const std::size_t workers = std::min({columns, exec.compute_budget(), pool.size()});
    if (workers > 1 && exec.can_fan_out() && rows >= exec.parallel_min_rows &&
        !ibex::runtime::on_worker_pool_thread()) {
        std::atomic<std::size_t> next{0};
        pool.submit(workers,
                    [&](std::size_t) {
                        for (std::size_t i = next.fetch_add(1, std::memory_order_relaxed);
                             i < columns; i = next.fetch_add(1, std::memory_order_relaxed)) {
                            join(i);
                        }
                    })
            .wait();
    } else {
        for (std::size_t i = 0; i < columns; ++i) {
            join(i);
        }
    }

    ibex::runtime::Table out;
    for (auto& column : joined) {
        if (!column.has_value()) {
            return std::unexpected(std::move(column.error()));
        }
        auto& entry = column->columns.front();
        out.add_column_from(entry.name, entry);
    }
    out.logical_rows = rows;
    return out;
}

/// Reads a folder of files as one source. Its work is that of the readers of the
/// files, on the pieces of its units; this only renumbers rows and joins answers.
class ParquetDatasetReader final : public ibex::runtime::LazySourceReader {
   public:
    explicit ParquetDatasetReader(std::shared_ptr<ParquetDatasetState> state)
        : state_(std::move(state)) {}

    auto decode_units() -> std::vector<ibex::runtime::SourceUnit> override {
        return state_->units();
    }

    auto decode(const std::vector<std::string>& names, const ibex::runtime::Selection* selection,
                const ibex::runtime::SourceUnit* unit, const ibex::runtime::ExecutionContext& exec)
        -> std::expected<ibex::runtime::Table, std::string> override {
        auto pieces = pieces_of(unit);
        if (selection != nullptr) {
            std::erase_if(pieces,
                          [&](const auto& piece) { return within(*selection, piece).empty(); });
        }
        std::vector<std::string> of_files;
        std::ranges::copy_if(names, std::back_inserter(of_files), [&](const auto& name) {
            return state_->folder_column(name) == nullptr;
        });
        if (of_files.size() == names.size()) {
            return decode_files(names, selection, pieces, unit != nullptr, exec);
        }
        if (selection != nullptr && !ibex::parquet_selection::whole_valid(
                                        std::span<const std::size_t>{*selection}, state_->rows())) {
            return std::unexpected("parquet::read: invalid row selection");
        }
        ibex::runtime::Table read;
        if (!of_files.empty()) {
            auto table = decode_files(of_files, selection, pieces, unit != nullptr, exec);
            if (!table.has_value()) {
                return table;
            }
            read = std::move(*table);
        }
        std::vector<ParquetFolderColumn::Run> runs;
        runs.reserve(pieces.size());
        for (const auto& piece : pieces) {
            runs.push_back({.file = piece.file, .rows = output_rows(selection, piece)});
        }
        ibex::runtime::Table out;
        for (const auto& name : names) {
            if (const auto* folder = state_->folder_column(name); folder != nullptr) {
                folder->add_to(out, runs, exec);
            } else if (const auto* entry = read.find_entry(name); entry != nullptr) {
                out.add_column_from(name, *entry);
            }
        }
        out.logical_rows = 0;
        for (const auto& run : runs) {
            *out.logical_rows += run.rows;
        }
        return out;
    }

    auto key_filter_scan(const std::string& key, const ibex::runtime::DynamicScanFilter& filter,
                         const ibex::runtime::SourceUnit* unit,
                         const ibex::runtime::ExecutionContext& exec,
                         ibex::Column<std::int64_t>* values)
        -> std::expected<std::optional<ibex::runtime::Selection>, std::string> override {
        if (state_->folder_column(key) != nullptr) {
            return std::optional<ibex::runtime::Selection>{};
        }
        const auto pieces = pieces_of(unit);
        const bool whole_answer = pieces.size() > 1 && !filter.has_membership();
        ibex::runtime::DynamicScanFilter asked = filter;
        if (whole_answer) {
            // Whether a range is worth its scan is a question about all pieces: in
            // files sorted by the key, most lie wholly inside the range or outside.
            double covered = 0.0;
            double rows = 0.0;
            for (const auto& piece : pieces) {
                auto part = with_file(piece.file, [&](ParquetLazySourceReader& reader) {
                    return std::expected<double, std::string>{
                        reader.covered_fraction(key, filter, piece.unit)};
                });
                if (!part.has_value()) {
                    return std::unexpected(std::move(part.error()));
                }
                covered += *part * static_cast<double>(piece.unit.rows);
                rows += static_cast<double>(piece.unit.rows);
            }
            if (covered > filter.footer_pass_rate_limit * rows) {
                return std::optional<ibex::runtime::Selection>{};
            }
            asked.footer_pass_rate_limit = 2.0;
        }
        std::vector<std::optional<ibex::runtime::Selection>> parts(pieces.size());
        std::vector<ibex::Column<std::int64_t>> part_values(values != nullptr ? pieces.size() : 0);
        auto done = for_pieces(
            pieces, exec,
            [&](ParquetLazySourceReader& reader, std::size_t i,
                const ibex::runtime::SourceUnit* part) -> std::expected<void, std::string> {
                auto rows = reader.key_filter_scan(key, asked, part, exec,
                                                   values != nullptr ? &part_values[i] : nullptr);
                if (!rows.has_value()) {
                    return std::unexpected(std::move(rows.error()));
                }
                parts[i] = std::move(*rows);
                return {};
            });
        if (!done.has_value()) {
            return std::unexpected(std::move(done.error()));
        }
        if (pieces.size() > 1 && filter.has_membership()) {
            // The filter of a join may keep too many rows, never too few. So a
            // piece without an answer keeps all, unless that leaves too many.
            std::size_t scanned = 0;
            std::size_t kept = 0;
            for (std::size_t i = 0; i < pieces.size(); ++i) {
                scanned += pieces[i].unit.rows;
                kept += parts[i].has_value() ? parts[i]->size() : pieces[i].unit.rows;
            }
            if (static_cast<double>(kept) > kAbandonPassRate * static_cast<double>(scanned)) {
                return std::optional<ibex::runtime::Selection>{};
            }
            for (std::size_t i = 0; i < pieces.size(); ++i) {
                if (!parts[i].has_value()) {
                    ibex::runtime::Selection every(pieces[i].unit.rows);
                    std::iota(every.begin(), every.end(), pieces[i].unit.start);
                    parts[i] = std::move(every);
                }
            }
        }
        if (values != nullptr) {
            join_values(parts, part_values, *values);
        }
        return joined_rows(pieces, parts);
    }

    auto string_filter_scan(const std::string& column,
                            const ibex::runtime::StringScanFilter& filter,
                            const ibex::runtime::Selection* within,
                            const ibex::runtime::SourceUnit* unit,
                            const ibex::runtime::ExecutionContext& exec)
        -> std::expected<std::optional<ibex::runtime::Selection>, std::string> override {
        if (state_->folder_column(column) != nullptr) {
            return std::optional<ibex::runtime::Selection>{};
        }
        return filter_scan(
            within, unit, exec,
            [&](ParquetLazySourceReader& reader, const ibex::runtime::Selection* local,
                const ibex::runtime::SourceUnit* part) {
                return reader.string_filter_scan(column, filter, local, part, exec);
            });
    }

    auto dictionary_filter_scan(const std::string& column,
                                const ibex::runtime::DictionaryPredicate& keep,
                                const ibex::runtime::Selection* within,
                                const ibex::runtime::SourceUnit* unit,
                                const ibex::runtime::ExecutionContext& exec)
        -> std::expected<std::optional<ibex::runtime::Selection>, std::string> override {
        if (state_->folder_column(column) != nullptr) {
            return std::optional<ibex::runtime::Selection>{};
        }
        return filter_scan(
            within, unit, exec,
            [&](ParquetLazySourceReader& reader, const ibex::runtime::Selection* local,
                const ibex::runtime::SourceUnit* part) {
                return reader.dictionary_filter_scan(column, keep, local, part, exec);
            });
    }

   private:
    [[nodiscard]] auto output_rows(const ibex::runtime::Selection* selection,
                                   const ParquetDatasetPiece& piece) const -> std::size_t {
        return selection != nullptr ? within(*selection, piece).size() : piece.unit.rows;
    }

    /// `decode` for columns that the files hold.
    auto decode_files(const std::vector<std::string>& names,
                      const ibex::runtime::Selection* selection,
                      const std::vector<ParquetDatasetPiece>& pieces, bool is_unit,
                      const ibex::runtime::ExecutionContext& exec)
        -> std::expected<ibex::runtime::Table, std::string> {
        if (pieces.empty()) {
            // No rows, but the columns still have their types.
            const ibex::runtime::Selection none;
            return with_file(0, [&](ParquetLazySourceReader& reader) {
                return reader.decode(names, &none, nullptr, exec);
            });
        }
        std::map<std::string, ibex::runtime::ColumnEntry> in_place;
        if (pieces.size() > 1) {
            auto done = decode_in_place(names, selection, pieces, is_unit, exec, in_place);
            if (!done.has_value()) {
                return std::unexpected(std::move(done.error()));
            }
        }
        std::vector<std::string> rest;
        std::ranges::copy_if(names, std::back_inserter(rest),
                             [&](const auto& name) { return !in_place.contains(name); });
        ibex::runtime::Table joined;
        if (!rest.empty() || names.empty()) {
            auto table = decode_and_join(rest, selection, pieces, exec);
            if (!table.has_value() || in_place.empty()) {
                return table;
            }
            joined = std::move(*table);
        }
        ibex::runtime::Table out;
        for (const auto& name : names) {
            const auto found = in_place.find(name);
            out.add_column_from(name,
                                found != in_place.end() ? found->second : *joined.find_entry(name));
        }
        out.logical_rows = 0;
        for (const auto& piece : pieces) {
            *out.logical_rows += output_rows(selection, piece);
        }
        return out;
    }

    /// Decode each piece to a table of its own, and join those: for the columns that
    /// `decode_in_place` does not take.
    auto decode_and_join(const std::vector<std::string>& names,
                         const ibex::runtime::Selection* selection,
                         const std::vector<ParquetDatasetPiece>& pieces,
                         const ibex::runtime::ExecutionContext& exec)
        -> std::expected<ibex::runtime::Table, std::string> {
        std::vector<ibex::runtime::Table> parts(pieces.size());
        auto done = for_pieces(
            pieces, exec,
            [&](ParquetLazySourceReader& reader, std::size_t i,
                const ibex::runtime::SourceUnit* part) -> std::expected<void, std::string> {
                std::optional<ibex::runtime::Selection> local;
                if (selection != nullptr) {
                    local = local_rows(*selection, pieces[i]);
                }
                auto table =
                    reader.decode(names, local.has_value() ? &*local : nullptr, part, exec);
                if (!table.has_value()) {
                    return std::unexpected(std::move(table.error()));
                }
                parts[i] = std::move(*table);
                return {};
            });
        if (!done.has_value()) {
            return std::unexpected(std::move(done.error()));
        }
        return join_dataset_parts(std::move(parts), exec);
    }

    /// Decode the row groups of `pieces` straight to their place in the column, as
    /// `direct_decode_table` does for one file (`ShardedColumn`). Takes the columns
    /// that are stored alike in all pieces and hold no null, and leaves the others.
    auto decode_in_place(const std::vector<std::string>& names,
                         const ibex::runtime::Selection* selection,
                         const std::vector<ParquetDatasetPiece>& pieces, bool is_unit,
                         const ibex::runtime::ExecutionContext& exec,
                         std::map<std::string, ibex::runtime::ColumnEntry>& out)
        -> std::expected<void, std::string> {
        struct Shard {
            std::size_t file;
            DirectDecodeGroups range;
            std::size_t output_start;
            std::size_t rows;
        };
        std::vector<Shard> shards;
        std::vector<DirectDecodeGroups> groups_of;  // by piece
        std::size_t total = 0;
        std::size_t read = 0;
        for (const auto& piece : pieces) {
            const auto& file = state_->files()[piece.file];
            const auto& metadata = *file.footer->metadata;
            auto groups = ParquetLazySourceReader::unit_decode_groups(metadata, piece.unit);
            groups.earlier = static_cast<int>(shards.size()) - groups.begin;
            groups_of.push_back(groups);
            std::size_t start = file.start + piece.unit.start;
            for (int group = groups.begin; group < groups.end; ++group) {
                const auto rows = static_cast<std::size_t>(metadata.RowGroup(group)->num_rows());
                const DirectDecodeGroups range{.begin = group,
                                               .end = group + 1,
                                               .source_start = start,
                                               .rows = rows,
                                               .earlier = groups.earlier};
                const std::size_t taken = decode_output_rows(selection, range);
                shards.push_back(
                    {.file = piece.file, .range = range, .output_start = total, .rows = taken});
                start += rows;
                total += taken;
                read += rows;
            }
        }
        if (selection != nullptr && !ibex::parquet_selection::whole_valid(
                                        std::span<const std::size_t>{*selection}, state_->rows())) {
            return std::unexpected("parquet::read: invalid row selection");
        }

        std::vector<std::pair<std::string, ShardedColumn>> columns;
        const DirectDecodeGroups all{.begin = 0,
                                     .end = static_cast<int>(shards.size()),
                                     .source_start = 0,
                                     .rows = state_->rows()};
        for (const auto& name : names) {
            const auto& first = *state_->files()[pieces.front().file].footer;
            const auto index = first.indices->find(name);
            if (index == first.indices->end()) {
                return std::unexpected("parquet::read: no column '" + name + "'");
            }
            const auto& field = *first.schema->field(index->second);
            // The codes of a unit are over the labels all units share, which only
            // the reader of a file finds.
            if (is_unit && field.type()->id() == arrow::Type::DICTIONARY) {
                continue;
            }
            const auto* const leaf = first.metadata->schema()->Column(index->second);
            bool alike = first.metadata->schema()->num_columns() == first.schema->num_fields();
            for (std::size_t i = 0; i < pieces.size() && alike; ++i) {
                const auto& footer = *state_->files()[pieces[i].file].footer;
                const auto found = footer.indices->find(name);
                alike = found != footer.indices->end() && found->second == index->second &&
                        footer.metadata->schema()->num_columns() == footer.schema->num_fields() &&
                        footer.schema->field(found->second)->type()->Equals(*field.type()) &&
                        footer.metadata->schema()->Column(found->second)->physical_type() ==
                            leaf->physical_type() &&
                        shards_have_no_nulls(*footer.metadata, groups_of[i], found->second);
            }
            if (!alike) {
                continue;
            }
            auto planned =
                with_file(pieces.front().file,
                          [&](ParquetLazySourceReader& reader)
                              -> std::expected<std::optional<ShardedColumn>, std::string> {
                              return plan_null_free_column(reader.file_reader(), field,
                                                           index->second, selection, all, total);
                          });
            if (!planned.has_value()) {
                return std::unexpected(std::move(planned.error()));
            }
            if (planned->has_value()) {
                columns.emplace_back(name, std::move(**planned));
            }
        }
        if (columns.empty()) {
            return {};
        }

        std::erase_if(shards, [](const Shard& shard) { return shard.rows == 0; });
        // A reader is at one file at a time, so a task is all columns of a row group,
        // unless that makes too few tasks.
        const std::size_t split = shards.size() < 4 * exec.compute_budget() ? columns.size() : 1;
        auto done = for_tasks(
            shards.size() * split, read, exec,
            [&](std::size_t i) { return shards[i / split].file; },
            [&](ParquetLazySourceReader& reader,
                std::size_t i) -> std::expected<void, std::string> {
                const auto& shard = shards[i / split];
                const std::size_t begin = split == 1 ? 0 : i % split;
                const std::size_t end = split == 1 ? columns.size() : begin + 1;
                for (std::size_t c = begin; c < end; ++c) {
                    columns[c].second.decode_range(reader.file_reader(), shard.range,
                                                   shard.output_start, shard.rows);
                }
                return {};
            });
        if (!done.has_value()) {
            return done;
        }
        for (auto& [name, column] : columns) {
            if (column.finalize) {
                column.finalize(column.entry);
            }
            out.emplace(name, std::move(column.entry));
        }
        return {};
    }

    [[nodiscard]] auto pieces_of(const ibex::runtime::SourceUnit* unit) const
        -> std::vector<ParquetDatasetPiece> {
        std::vector<ParquetDatasetPiece> out;
        if (unit != nullptr) {
            state_->add_pieces(*unit, out);
            return out;
        }
        for (const auto& each : state_->units()) {
            state_->add_pieces(each, out);
        }
        return out;
    }

    /// The rows of `selection` in `piece`, by their numbers in the table.
    [[nodiscard]] auto within(const ibex::runtime::Selection& selection,
                              const ParquetDatasetPiece& piece) const
        -> std::span<const std::size_t> {
        const std::size_t start = state_->files()[piece.file].start + piece.unit.start;
        const auto* const begin = selection.data();
        const auto* const end = begin + selection.size();
        const auto* const from = std::lower_bound(begin, end, start);
        return {from, std::lower_bound(from, end, start + piece.unit.rows)};
    }

    /// The same rows by their numbers in the file.
    [[nodiscard]] auto local_rows(const ibex::runtime::Selection& selection,
                                  const ParquetDatasetPiece& piece) const
        -> ibex::runtime::Selection {
        const auto rows = within(selection, piece);
        const std::size_t start = state_->files()[piece.file].start;
        ibex::runtime::Selection out;
        out.resize(rows.size());
        std::ranges::transform(rows, out.begin(), [&](std::size_t row) { return row - start; });
        return out;
    }

    /// Run `body` with a reader of file `index`; an error names the file.
    template <typename Body>
    auto with_file(std::size_t index, const Body& body)
        -> std::invoke_result_t<const Body&, ParquetLazySourceReader&> {
        try {
            if (reader_ == nullptr || file_ != index) {
                reader_ = nullptr;  // closes that file first
                reader_ = state_->make_reader(index);
                file_ = index;
            }
            return body(*reader_);
        } catch (const std::exception& e) {
            return std::unexpected("parquet::read: failed to read " + state_->files()[index].path +
                                   " (" + e.what() + ")");
        }
    }

    /// Run `body(reader, i, unit)` for each piece. With few pieces the workers are for
    /// the readers of the files, which can split a row group.
    template <typename Body>
    auto for_pieces(const std::vector<ParquetDatasetPiece>& pieces,
                    const ibex::runtime::ExecutionContext& exec, const Body& body)
        -> std::expected<void, std::string> {
        std::size_t rows = 0;
        for (const auto& piece : pieces) {
            rows += piece.unit.rows;
        }
        const bool few = pieces.size() < exec.compute_budget();
        return for_tasks(
            pieces.size(), few ? 0 : rows, exec, [&](std::size_t i) { return pieces[i].file; },
            [&](ParquetLazySourceReader& reader, std::size_t i) {
                const auto& unit = pieces[i].unit;
                const bool whole_file = few && unit.rows == state_->files()[pieces[i].file].rows;
                return body(reader, i, whole_file ? nullptr : &unit);
            });
    }

    /// Run `body(reader, i)` for each of `count` tasks, with a reader of file
    /// `file_of(i)`, and on all workers if the tasks read enough `rows`.
    template <typename FileOf, typename Body>
    auto for_tasks(std::size_t count, std::size_t rows, const ibex::runtime::ExecutionContext& exec,
                   const FileOf& file_of, const Body& body) -> std::expected<void, std::string> {
        const auto run = [&](ParquetDatasetReader& reader,
                             std::size_t i) -> std::expected<void, std::string> {
            if (ibex::runtime::interrupt_requested()) {
                return std::unexpected(ibex::runtime::interrupt_message());
            }
            return reader.with_file(file_of(i),
                                    [&](ParquetLazySourceReader& file) { return body(file, i); });
        };
        auto& pool = ibex::runtime::process_worker_pool();
        const std::size_t workers = std::min({exec.compute_budget(), pool.size(), count});
        if (workers < 2 || !exec.can_fan_out() || rows == 0 || rows < exec.parallel_min_rows ||
            ibex::runtime::on_worker_pool_thread()) {
            for (std::size_t i = 0; i < count; ++i) {
                if (auto done = run(*this, i); !done.has_value()) {
                    return done;
                }
            }
            return {};
        }
        while (others_.size() + 1 < workers) {
            others_.push_back(std::make_unique<ParquetDatasetReader>(state_));
        }
        std::atomic<std::size_t> next{0};
        std::vector<std::expected<void, std::string>> done(workers);
        pool.submit(workers,
                    [&](std::size_t worker) {
                        auto& reader = worker == 0 ? *this : *others_[worker - 1];
                        for (std::size_t i = next.fetch_add(1, std::memory_order_relaxed);
                             i < count && done[worker].has_value();
                             i = next.fetch_add(1, std::memory_order_relaxed)) {
                            done[worker] = run(reader, i);
                        }
                        if (worker != 0) {
                            reader.reader_ = nullptr;
                        }
                    })
            .wait();
        for (auto& each : done) {
            if (!each.has_value()) {
                return each;
            }
        }
        return {};
    }

    template <typename Scan>
    auto filter_scan(const ibex::runtime::Selection* candidates,
                     const ibex::runtime::SourceUnit* unit,
                     const ibex::runtime::ExecutionContext& exec, const Scan& scan)
        -> std::expected<std::optional<ibex::runtime::Selection>, std::string> {
        auto pieces = pieces_of(unit);
        if (candidates != nullptr) {
            std::erase_if(pieces,
                          [&](const auto& piece) { return within(*candidates, piece).empty(); });
        }
        std::vector<std::optional<ibex::runtime::Selection>> parts(pieces.size());
        auto done = for_pieces(
            pieces, exec,
            [&](ParquetLazySourceReader& reader, std::size_t i,
                const ibex::runtime::SourceUnit* part) -> std::expected<void, std::string> {
                std::optional<ibex::runtime::Selection> local;
                if (candidates != nullptr) {
                    local = local_rows(*candidates, pieces[i]);
                }
                auto rows = scan(reader, local.has_value() ? &*local : nullptr, part);
                if (!rows.has_value()) {
                    return std::unexpected(std::move(rows.error()));
                }
                parts[i] = std::move(*rows);
                return {};
            });
        if (!done.has_value()) {
            return std::unexpected(std::move(done.error()));
        }
        return joined_rows(pieces, parts);
    }

    /// The rows of all pieces by their numbers in the table, if every piece answered.
    [[nodiscard]] auto joined_rows(const std::vector<ParquetDatasetPiece>& pieces,
                                   std::vector<std::optional<ibex::runtime::Selection>>& parts)
        const -> std::optional<ibex::runtime::Selection> {
        std::size_t total = 0;
        for (const auto& part : parts) {
            if (!part.has_value()) {
                return std::nullopt;
            }
            total += part->size();
        }
        ibex::runtime::Selection out;
        if (parts.size() == 1) {
            out = std::move(*parts.front());
        } else {
            out.resize(total);
        }
        std::size_t at = 0;
        for (std::size_t i = 0; i < parts.size(); ++i) {
            const std::size_t start = state_->files()[pieces[i].file].start;
            if (parts.size() == 1) {
                if (start != 0) {
                    std::ranges::for_each(out, [&](std::size_t& row) { row += start; });
                }
                break;
            }
            for (const std::size_t row : *parts[i]) {
                out[at++] = row + start;
            }
        }
        return out;
    }

    /// The keys of all pieces, or none if a piece did not give them.
    static void join_values(const std::vector<std::optional<ibex::runtime::Selection>>& parts,
                            std::vector<ibex::Column<std::int64_t>>& values,
                            ibex::Column<std::int64_t>& out) {
        std::size_t total = 0;
        for (std::size_t i = 0; i < parts.size(); ++i) {
            if (!parts[i].has_value() || parts[i]->size() != values[i].size()) {
                return;
            }
            total += values[i].size();
        }
        if (parts.size() == 1) {
            out = std::move(values.front());
            return;
        }
        out.resize_for_overwrite(total);
        std::size_t at = 0;
        for (const auto& part : values) {
            for (std::size_t row = 0; row < part.size(); ++row) {
                out.data()[at++] = part[row];
            }
        }
    }

    std::shared_ptr<ParquetDatasetState> state_;
    std::unique_ptr<ParquetLazySourceReader> reader_;
    std::size_t file_ = 0;
    std::vector<std::unique_ptr<ParquetDatasetReader>> others_;
};

/// Open file `path` of a folder for its footer only.
inline auto open_dataset_file(const std::string& path) -> ParquetDatasetFile {
    auto input = open_parquet_input(path);
    ParquetDatasetFile file{.path = path,
                            .footer = nullptr,
                            .version = local_file_version(*input),
                            .bytes = ParquetDatasetState::input_size(*input)};
    if (file.version.has_value()) {
        file.footer = lookup_parsed_footer(path, *file.version);
    }
    if (file.footer == nullptr) {
        std::unique_ptr<parquet::arrow::FileReader> reader;
        file.footer = parse_parquet_footer(path, input, file.version, reader);
    }
    file.rows = static_cast<std::size_t>(file.footer->metadata->num_rows());
    return file;
}

/// What a column of `schema_table_from_arrow` is called in a message.
inline auto dataset_type_name(const ibex::runtime::ColumnValue& column) -> std::string {
    return std::visit(
        []<typename T>(const T& values) -> std::string {
            if constexpr (std::is_same_v<T, ibex::Column<std::int64_t>>) {
                return "Int64";
            } else if constexpr (std::is_same_v<T, ibex::Column<double>>) {
                return "Float64";
            } else if constexpr (std::is_same_v<T, ibex::Column<bool>>) {
                return "Bool";
            } else if constexpr (std::is_same_v<T, ibex::Column<ibex::Date>>) {
                return "Date";
            } else if constexpr (std::is_same_v<T, ibex::Column<ibex::Timestamp>>) {
                const auto& zone = values.meta().zone;
                return zone.has_value() ? "Timestamp in " + ibex::zone_name(*zone) : "Timestamp";
            } else if constexpr (std::is_same_v<T, ibex::Column<std::string>> ||
                                 std::is_same_v<T, ibex::Column<ibex::Categorical>>) {
                return "String";
            } else {
                return "Decimal";
            }
        },
        column);
}

/// Check that `files` have the same columns, in any order, and give each column one
/// type in Ibex: a text column that is Categorical in some files only is String.
inline void unify_dataset_schemas(std::vector<ParquetDatasetFile>& files) {
    const auto& first = files.front();
    const auto expected = schema_table_from_arrow(*first.footer->schema);
    std::set<std::string> plain;  // text columns that some file does not have a dictionary for
    for (const auto& file : files) {
        const auto schema = schema_table_from_arrow(*file.footer->schema);
        for (const auto& column : expected.columns) {
            const auto* found = schema.find_entry(column.name);
            if (found == nullptr) {
                throw std::runtime_error("parquet::read: '" + file.path + "' has no column '" +
                                         column.name + "', which '" + first.path + "' has");
            }
            const auto* stamps = std::get_if<ibex::Column<ibex::Timestamp>>(column.column.get());
            const auto name = dataset_type_name(*column.column);
            const auto found_name = dataset_type_name(*found->column);
            const auto& type = first.footer->schema->field(first.footer->indices->at(column.name));
            const auto& found_type =
                file.footer->schema->field(file.footer->indices->at(column.name));
            const bool same =
                name == found_name &&
                (name != "Decimal" || type->type()->Equals(*found_type->type())) &&
                (stamps == nullptr ||
                 stamps->meta().zone ==
                     std::get<ibex::Column<ibex::Timestamp>>(*found->column).meta().zone);
            if (!same) {
                const auto describe = [](const std::string& shown, const auto& field) {
                    return shown == "Decimal" ? field->type()->ToString() : shown;
                };
                throw std::runtime_error("parquet::read: column '" + column.name + "' is " +
                                         describe(found_name, found_type) + " in '" + file.path +
                                         "' but " + describe(name, type) + " in '" + first.path +
                                         "'");
            }
            // An empty file has no dictionaries, and no text to keep.
            if (file.rows > 0 &&
                std::holds_alternative<ibex::Column<std::string>>(*found->column)) {
                plain.insert(column.name);
            }
        }
        for (const auto& column : schema.columns) {
            if (expected.find_entry(column.name) == nullptr) {
                throw std::runtime_error("parquet::read: '" + first.path + "' has no column '" +
                                         column.name + "', which '" + file.path + "' has");
            }
        }
    }
    for (auto& file : files) {
        const auto& schema = *file.footer->schema;
        std::vector<std::shared_ptr<arrow::Field>> fields = schema.fields();
        bool changed = false;
        for (auto& field : fields) {
            if (field->type()->id() == arrow::Type::DICTIONARY && plain.contains(field->name())) {
                field = field->WithType(
                    static_cast<const arrow::DictionaryType&>(*field->type()).value_type());
                changed = true;
            }
        }
        if (!changed) {
            continue;
        }
        auto footer = std::make_shared<ParsedParquetFooter>(*file.footer);
        footer->schema = arrow::schema(std::move(fields), schema.metadata());
        std::erase_if(footer->dictionary_columns, [&](int leaf) {
            return plain.contains(footer->metadata->schema()->Column(leaf)->path()->ToDotString());
        });
        file.footer = std::move(footer);
    }
}

/// What the footers of all `files` together say about each column.
inline auto dataset_column_stats(const std::vector<ParquetDatasetFile>& files)
    -> ibex::runtime::SourceColumnStats {
    ibex::runtime::SourceColumnStats out;
    bool first = true;
    for (const auto& file : files) {
        if (file.rows == 0) {
            continue;
        }
        if (std::exchange(first, false)) {
            out = file.footer->stats;
            continue;
        }
        for (auto& [name, all] : out) {
            const auto found = file.footer->stats.find(name);
            if (found == file.footer->stats.end()) {
                all = {};
                continue;
            }
            const auto& stats = found->second;
            const bool ranges = all.min.has_value() && all.max.has_value() &&
                                stats.min.has_value() && stats.max.has_value();
            all.min = ranges ? std::optional{std::min(*all.min, *stats.min)} : std::nullopt;
            all.max = ranges ? std::optional{std::max(*all.max, *stats.max)} : std::nullopt;
            all.null_count = all.null_count.has_value() && stats.null_count.has_value()
                                 ? std::optional{*all.null_count + *stats.null_count}
                                 : std::nullopt;
        }
    }
    return out;
}

/// The columns that `folders` give beside or in place of those of `files`. A column
/// that the files have too keeps their type, and takes its value from the folder. An
/// error if a footer shows other values in a file.
inline auto dataset_folder_columns(std::vector<ibex::dataset::FolderColumn> folders,
                                   const std::vector<ParquetDatasetFile>& files)
    -> std::vector<ParquetFolderColumn> {
    using ibex::dataset::FolderType;
    const auto schema = schema_table_from_arrow(*files.front().footer->schema);
    std::vector<ParquetFolderColumn> out;
    out.reserve(folders.size());
    for (auto& folder : folders) {
        const auto* column = schema.find(folder.name);
        if (column == nullptr) {
            out.emplace_back(std::move(folder));
            continue;
        }
        if (std::holds_alternative<ibex::Column<std::int64_t>>(*column)) {
            folder.type = FolderType::Int;
        } else if (std::holds_alternative<ibex::Column<ibex::Date>>(*column)) {
            folder.type = FolderType::Date;
        } else if (std::holds_alternative<ibex::Column<std::string>>(*column) ||
                   std::holds_alternative<ibex::Column<ibex::Categorical>>(*column)) {
            folder.type = FolderType::Text;
        } else {
            continue;  // no folder name is exact for such a column, so the files give it
        }
        for (std::size_t i = 0; i < files.size(); ++i) {
            const auto& text = folder.texts[i];
            auto& value = folder.values[i];
            value = std::monostate{};
            if (text.has_value()) {
                if (folder.type == FolderType::Text) {
                    value = *text;
                } else if (const auto whole = ibex::dataset::detail::as_int(*text);
                           folder.type == FolderType::Int && whole.has_value()) {
                    value = *whole;
                } else if (const auto date = ibex::dataset::detail::as_date(*text);
                           folder.type == FolderType::Date && date.has_value()) {
                    value = *date;
                } else {
                    throw std::runtime_error("parquet::read: column '" + folder.name + "' is " +
                                             dataset_type_name(*column) + " in '" + files[i].path +
                                             "', and its folder says '" + *text + "'");
                }
            }
            const auto& stats = files[i].footer->stats;
            const auto found = stats.find(folder.name);
            if (folder.type != FolderType::Int || found == stats.end() ||
                !found->second.min.has_value() || !found->second.max.has_value()) {
                continue;
            }
            const auto* whole = std::get_if<std::int64_t>(&value);
            if (whole == nullptr || *found->second.min != *whole || *found->second.max != *whole) {
                throw std::runtime_error(
                    "parquet::read: column '" + folder.name + "' has other values in '" +
                    files[i].path + "' than its folder says, which is " + text.value_or("null"));
            }
        }
        out.emplace_back(std::move(folder));
    }
    return out;
}

/// `files` as one table with columns `schema`.
inline auto make_dataset_table(ibex::runtime::Table schema, std::vector<ParquetDatasetFile> files,
                               std::vector<ParquetFolderColumn> folders)
    -> ibex::runtime::LazyTablePtr {
    auto stats = dataset_column_stats(files);
    for (const auto& folder : folders) {
        stats.insert_or_assign(folder.name(), folder.stats(files));
    }
    const auto state = std::make_shared<ParquetDatasetState>(std::move(files), std::move(folders));
    auto lazy = std::make_shared<ibex::runtime::LazyTable>(
        schema, state->rows(),
        [state]() -> std::expected<ibex::runtime::LazySourceReaderPtr, std::string> {
            return std::make_unique<ParquetDatasetReader>(state);
        },
        std::move(stats));
    if (state->folders().empty()) {
        return lazy;
    }
    auto parts = std::make_shared<ibex::runtime::SourceParts>();
    std::vector<ParquetFolderColumn::Run> once;
    once.reserve(state->files().size());
    for (std::size_t file = 0; file < state->files().size(); ++file) {
        once.push_back({.file = file, .rows = 1});
    }
    for (const auto& folder : state->folders()) {
        folder.add_to(parts->values, once, ibex::runtime::ExecutionContext{});
    }
    parts->keep = [state, schema = std::move(schema)](const ibex::runtime::Selection& kept) {
        ibex::runtime::Selection some = kept;
        if (some.empty()) {
            some.push_back(0);
        }
        std::vector<ParquetDatasetFile> some_files;
        some_files.reserve(some.size());
        for (const std::size_t file : some) {
            some_files.push_back(state->files()[file]);
            some_files.back().rows = kept.empty() ? 0 : some_files.back().rows;
        }
        std::vector<ParquetFolderColumn> some_folders;
        some_folders.reserve(state->folders().size());
        for (const auto& folder : state->folders()) {
            some_folders.push_back(folder.of_files(some));
        }
        return make_dataset_table(schema, std::move(some_files), std::move(some_folders));
    };
    lazy->set_parts(std::move(parts));
    return lazy;
}

inline constexpr std::array<std::string_view, 1> kParquetEndings{".parquet"};
inline constexpr ibex::dataset::FileKind kParquetFiles{.name = "Parquet",
                                                       .endings = kParquetEndings};

/// Open the files of a folder or a pattern (`ibex::dataset`) for deferred
/// reading, as one table. Reads every footer: the row counts number the rows.
inline auto read_parquet_dataset(std::string_view path) -> ibex::runtime::LazyTablePtr {
    auto listed = ibex::dataset::list_dataset(path, kParquetFiles);
    if (!listed.has_value()) {
        throw std::runtime_error("parquet::read: " + listed.error());
    }
    const auto& paths = listed->files;
    std::vector<ParquetDatasetFile> files(paths.size());
    // Opening a file is a few small reads, so only many files pay for a fan-out.
    constexpr std::size_t kFilesPerWorker = 8;
    auto& pool = ibex::runtime::process_worker_pool();
    const std::size_t workers = std::min(pool.size(), paths.size() / kFilesPerWorker);
    if (workers < 2 || ibex::runtime::on_worker_pool_thread()) {
        std::ranges::transform(paths, files.begin(), open_dataset_file);
    } else {
        std::atomic<std::size_t> next{0};
        pool.submit(workers,
                    [&](std::size_t) {
                        for (std::size_t i = next.fetch_add(1, std::memory_order_relaxed);
                             i < paths.size(); i = next.fetch_add(1, std::memory_order_relaxed)) {
                            files[i] = open_dataset_file(paths[i]);
                        }
                    })
            .wait();
    }
    unify_dataset_schemas(files);
    // The first file with rows knows which text columns are Categorical.
    const auto shown = std::ranges::find_if(files, [](const auto& file) { return file.rows > 0; });
    auto schema =
        schema_table_from_arrow(*(shown == files.end() ? files.front() : *shown).footer->schema);
    auto folders = dataset_folder_columns(std::move(listed->columns), files);
    ibex::runtime::Table all;
    for (const auto& column : schema.columns) {
        const auto folder = std::ranges::find(folders, column.name, &ParquetFolderColumn::name);
        if (folder != folders.end()) {
            folder->add_to(all, {}, ibex::runtime::ExecutionContext{});
        } else {
            all.add_column_from(column.name, column);
        }
    }
    for (const auto& folder : folders) {
        if (all.find(folder.name()) == nullptr) {
            folder.add_to(all, {}, ibex::runtime::ExecutionContext{});
        }
    }
    return make_dataset_table(std::move(all), std::move(files), std::move(folders));
}

}  // namespace

/// Open `path` for deferred reading: take its schema and row count from the
/// footer, and hand back a handle that decodes individual columns on demand.
///
/// This is what gives `let t = parquet::read(p)` projection pushdown. Binding
/// touches metadata only; a query that references 4 of 16 columns decodes 4.
/// A folder or a pattern opens all of its files (`read_parquet_dataset`).
inline auto read_parquet_lazy(std::string_view path) -> ibex::runtime::LazyTablePtr {
    if (ibex::dataset::is_dataset(path)) {
        return read_parquet_dataset(path);
    }
    std::string path_string{path};
    auto input = open_parquet_input(path);
    const auto version = local_file_version(*input);

    std::shared_ptr<const ParsedParquetFooter> footer;
    std::shared_ptr<ParquetLazyReaderFactoryState> factory_state;
    if (version.has_value()) {
        footer = lookup_parsed_footer(path_string, *version);
    }
    if (footer != nullptr) {
        // The descriptor just opened stats to the version the entry was built
        // from (`ParsedParquetFooterCache`): no footer read, parse, dictionary
        // probe or statistics merge.
        auto first_reader =
            make_parquet_reader(input, path_string, footer->metadata, footer->dictionary_columns);
        factory_state = std::make_shared<ParquetLazyReaderFactoryState>(
            std::move(input), footer->metadata, std::move(first_reader), path_string,
            footer->dictionary_columns);
    } else {
        std::unique_ptr<parquet::arrow::FileReader> metadata_reader;
        footer = parse_parquet_footer(path_string, input, version, metadata_reader);
        factory_state = std::make_shared<ParquetLazyReaderFactoryState>(
            input, footer->metadata, std::move(metadata_reader), path_string,
            footer->dictionary_columns);
    }

    const auto rows = static_cast<std::size_t>(footer->metadata->num_rows());
    ibex::runtime::LazySourceReaderFactory reader_factory =
        [factory_state, indices = footer->indices, arrow_schema = footer->schema, rows,
         path_string]() -> std::expected<ibex::runtime::LazySourceReaderPtr, std::string> {
        try {
            auto reader = factory_state->make_reader();
            return std::make_unique<ParquetLazySourceReader>(
                std::move(reader), factory_state, indices, arrow_schema, rows, path_string);
        } catch (const std::exception& e) {
            return std::unexpected("parquet::read: failed to create reader for " + path_string +
                                   " (" + e.what() + ")");
        }
    };

    auto lazy = std::make_shared<ibex::runtime::LazyTable>(
        schema_table_from_arrow(*footer->schema), rows, std::move(reader_factory), footer->stats);
    if (!footer->ordering.empty()) {
        lazy->set_ordering(footer->ordering);
    }
    return lazy;
}

namespace ibex::ext::parquet {

inline auto read(std::string_view path) -> ibex::runtime::Table {
    std::string path_string{path};
    if (ibex::dataset::is_dataset(path)) {
        auto table = read_parquet_dataset(path)->materialize(ibex::runtime::ExecutionContext{});
        if (!table.has_value()) {
            throw std::runtime_error(table.error());
        }
        return std::move(*table);
    }
    auto input = open_parquet_input(path);

    auto reader = make_parquet_reader(std::move(input), path_string);

    std::shared_ptr<arrow::Schema> schema;
    auto st = reader->GetSchema(&schema);
    if (!st.ok()) {
        throw std::runtime_error("parquet::read: failed to read schema: " + path_string + " (" +
                                 st.ToString() + ")");
    }
    std::vector<int> fields(static_cast<std::size_t>(schema->num_fields()));
    for (int i = 0; i < schema->num_fields(); ++i) {
        fields[static_cast<std::size_t>(i)] = i;
    }
    const auto rows = static_cast<std::size_t>(reader->parquet_reader()->metadata()->num_rows());
    try {
        auto table = direct_decode_table(*reader, *schema, fields, nullptr, rows);
        claim_parquet_ordering(
            table, parquet_file_ordering(*reader->parquet_reader()->metadata(), *schema));
        return table;
    } catch (const std::exception& e) {
        throw std::runtime_error("parquet::read: failed to load table: " + path_string + " (" +
                                 e.what() + ")");
    }
}

}  // namespace ibex::ext::parquet

/// Streams a folder of files, a unit at a time.
class ChunkedParquetDatasetOperator final : public ibex::runtime::Operator {
   public:
    explicit ChunkedParquetDatasetOperator(ibex::runtime::LazyTablePtr table)
        : table_(std::move(table)), units_(table_->scan_units()) {
        for (const auto& column : table_->schema().columns) {
            names_.insert(column.name);
        }
    }

    [[nodiscard]] auto next()
        -> std::expected<std::optional<ibex::runtime::Chunk>, std::string> override {
        if (next_unit_ == units_.size()) {
            return std::optional<ibex::runtime::Chunk>{};
        }
        auto table = table_->project_where_unit(names_, {}, units_[next_unit_++],
                                                ibex::runtime::ExecutionContext{});
        if (!table.has_value()) {
            return std::unexpected(std::move(table.error()));
        }
        ibex::runtime::Chunk chunk;
        chunk.columns = std::move(table->columns);
        if (chunk.columns.empty()) {
            chunk.logical_rows = table->logical_rows;
        }
        return std::optional{std::move(chunk)};
    }

   private:
    ibex::runtime::LazyTablePtr table_;
    std::vector<ibex::runtime::SourceUnit> units_;
    std::set<std::string> names_;
    std::size_t next_unit_ = 0;
};

/// Row-group streaming source for `parquet::read`, registered via
/// `ExternRegistry::register_chunked_table` alongside the whole-file
/// `parquet::read()` above. Each row group is decoded directly into an Ibex
/// chunk, without an intermediate Arrow RecordBatch or Table. Each row group's
/// Categorical columns keep that group's own dictionary: every consumer of an
/// extern chunked source unifies them (`CategoricalUnifyingOperator` on the
/// streamed path, `MaterializeOperator` on the materializing ones), so the
/// streaming operator contract holds above this operator without a second
/// remap here.
class ChunkedParquetSourceOperator final : public ibex::runtime::Operator {
   public:
    static auto create(std::string path) -> std::expected<ibex::runtime::OperatorPtr, std::string> {
        try {
            if (ibex::dataset::is_dataset(path)) {
                return std::make_unique<ChunkedParquetDatasetOperator>(read_parquet_dataset(path));
            }
            auto op =
                std::unique_ptr<ChunkedParquetSourceOperator>(new ChunkedParquetSourceOperator());
            op->init(std::move(path));
            return ibex::runtime::OperatorPtr(std::move(op));
        } catch (const std::exception& e) {
            return std::unexpected(std::string(e.what()));
        }
    }

    ChunkedParquetSourceOperator(const ChunkedParquetSourceOperator&) = delete;
    ChunkedParquetSourceOperator& operator=(const ChunkedParquetSourceOperator&) = delete;
    ChunkedParquetSourceOperator(ChunkedParquetSourceOperator&&) noexcept = delete;
    ChunkedParquetSourceOperator& operator=(ChunkedParquetSourceOperator&&) noexcept = delete;
    ~ChunkedParquetSourceOperator() override = default;

    [[nodiscard]] auto next()
        -> std::expected<std::optional<ibex::runtime::Chunk>, std::string> override {
        if (next_group_ >= group_count_) {
            return std::optional<ibex::runtime::Chunk>{};
        }

        try {
            const int group = next_group_++;
            const auto group_rows = static_cast<std::size_t>(
                reader_->parquet_reader()->metadata()->RowGroup(group)->num_rows());
            const DirectDecodeGroups groups{.begin = group,
                                            .end = group + 1,
                                            .source_start = next_source_row_,
                                            .rows = group_rows};
            next_source_row_ += group_rows;
            auto table = direct_decode_table(*reader_, *schema_, field_indices_, nullptr,
                                             source_rows_, groups);

            ibex::runtime::Chunk chunk;
            chunk.columns = std::move(table.columns);
            if (chunk.columns.empty()) {
                chunk.logical_rows = table.logical_rows;
            }
            claim_parquet_ordering(chunk, ordering_);
            return std::optional<ibex::runtime::Chunk>{std::move(chunk)};
        } catch (const std::exception& e) {
            return std::unexpected("parquet::read: failed to read row group from " + path_ + " (" +
                                   e.what() + ")");
        }
    }

   private:
    ChunkedParquetSourceOperator() = default;

    void init(std::string path) {
        path_ = std::move(path);
        auto input = open_parquet_input(path_);

        reader_ = make_parquet_reader(std::move(input), path_);
        auto st = reader_->GetSchema(&schema_);
        if (!st.ok()) {
            throw std::runtime_error("parquet::read: failed to read schema: " + path_ + " (" +
                                     st.ToString() + ")");
        }

        const auto& metadata = *reader_->parquet_reader()->metadata();
        group_count_ = metadata.num_row_groups();
        source_rows_ = static_cast<std::size_t>(metadata.num_rows());
        field_indices_.resize(static_cast<std::size_t>(schema_->num_fields()));
        std::iota(field_indices_.begin(), field_indices_.end(), 0);
        ordering_ = parquet_file_ordering(metadata, *schema_);
    }

    std::string path_;
    std::unique_ptr<parquet::arrow::FileReader> reader_;
    std::shared_ptr<arrow::Schema> schema_;
    std::vector<int> field_indices_;
    std::vector<ibex::ir::OrderKey> ordering_;
    std::size_t source_rows_ = 0;
    std::size_t next_source_row_ = 0;
    int next_group_ = 0;
    int group_count_ = 0;
};

namespace {

/// Bound the amount of text passed to the page encoder at one time.
inline auto string_chunk_budget() -> std::size_t {
    // Overridable only so tests can force many chunk boundaries without
    // building a multi-gigabyte column; read once, never in the append loop.
    static const std::size_t budget = [] {
        if (const char* env = std::getenv("IBEX_PARQUET_STRING_CHUNK_BYTES")) {
            const auto v = std::strtoull(env, nullptr, 10);
            if (v > 0)
                return static_cast<std::size_t>(v);
        }
        return static_cast<std::size_t>(1024ULL * 1024 * 1024);
    }();
    return budget;
}

/// Derive an Arrow field type from an ibex ColumnEntry.
inline auto column_to_arrow_field(const ibex::runtime::ColumnEntry& entry)
    -> std::shared_ptr<arrow::Field> {
    return std::visit(
        [&](const auto& col) -> std::shared_ptr<arrow::Field> {
            using ColT = std::decay_t<decltype(col)>;
            if constexpr (std::is_same_v<ColT, ibex::Column<std::int64_t>>) {
                return arrow::field(entry.name, arrow::int64());
            } else if constexpr (std::is_same_v<ColT, ibex::Column<double>>) {
                return arrow::field(entry.name, arrow::float64());
            } else if constexpr (std::is_same_v<ColT, ibex::Column<ibex::Date>>) {
                return arrow::field(entry.name, arrow::date32());
            } else if constexpr (std::is_same_v<ColT, ibex::Column<ibex::Timestamp>>) {
                const auto zone = col.meta().zone;
                return arrow::field(entry.name, arrow::timestamp(arrow::TimeUnit::NANO,
                                                                 zone ? zone_name(*zone) : "UTC"));
            } else if constexpr (std::is_same_v<ColT, ibex::Column<bool>>) {
                return arrow::field(entry.name, arrow::boolean());
            } else if constexpr (std::is_same_v<ColT, ibex::Column<ibex::Decimal>>) {
                const ibex::DecimalType t = ibex::runtime::decimal_type_of(col);
                return arrow::field(entry.name, arrow::decimal128(t.precision, t.scale));
            } else if constexpr (std::is_same_v<ColT, ibex::Column<ibex::Categorical>>) {
                // Written as what it is stored as. That includes a String column
                // a reader chose to keep as codes, which reads back Categorical:
                // accepted, since Ibex has no logical Categorical apart from the
                // storage. A caller with a declared schema supplies its own field.
                return arrow::field(entry.name, arrow::dictionary(arrow::int32(), arrow::utf8()));
            } else {
                return arrow::field(entry.name, arrow::large_utf8());
            }
        },
        *entry.column);
}

}  // namespace

// Inside this namespace a bare `parquet` names it, not Arrow's: Arrow's is
// `::parquet`.
namespace ibex::ext::parquet {

/// Encode independent column chunks and commit a bounded window in file order.
class Writer {
    class Output {
       public:
        ~Output() {
            if (!directory_.empty()) {
                std::error_code error;
                std::filesystem::remove(directory_ / "data", error);
                std::filesystem::remove(directory_, error);
            }
        }

        auto open(std::string_view path, bool create_parents)
            -> std::shared_ptr<arrow::io::FileOutputStream> {
            target_ = dataset::detail::to_path(path);
            const auto parent =
                target_.has_parent_path() ? target_.parent_path() : std::filesystem::path(".");
            if (create_parents) {
                std::filesystem::create_directories(parent);
            }
            if (std::filesystem::is_directory(target_)) {
                throw std::invalid_argument(
                    "parquet::write: output path is a directory. To divide the table over folders "
                    "in it, pass `by`");
            }
            // Stage beside the destination so the file becomes visible with a
            // complete footer, even if the input plan reads the same path.
            static std::atomic<std::uint64_t> next{0};
            const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
            for (;;) {
                auto candidate =
                    parent / (".ibex-parquet-" + std::to_string(now) + "-" +
                              std::to_string(next.fetch_add(1, std::memory_order_relaxed)));
                if (std::filesystem::create_directory(candidate)) {
                    directory_ = std::move(candidate);
                    break;
                }
            }
            return value(
                arrow::io::FileOutputStream::Open(dataset::detail::to_text(directory_ / "data")));
        }

        void publish() { std::filesystem::rename(directory_ / "data", target_); }

       private:
        std::filesystem::path directory_;
        std::filesystem::path target_;
    };

   public:
    Writer(std::string_view path, std::string_view compression, int level, int64_t group_rows,
           bool statistics, int64_t page_size = 1024 * 1024, bool create_parents = true)
        : group_rows_(static_cast<std::size_t>(group_rows)),
          workers_(runtime::on_worker_pool_thread() ? 1 : runtime::compute_thread_count()) {
        if (group_rows <= 0 || page_size <= 0) {
            throw std::invalid_argument(
                "parquet::write: row group and page sizes must be positive");
        }
        auto codec = arrow::Compression::UNCOMPRESSED;
        if (compression == "zstd") {
            codec = arrow::Compression::ZSTD;
        } else if (compression == "snappy") {
            codec = arrow::Compression::SNAPPY;
        } else if (compression != "uncompressed") {
            throw std::invalid_argument("parquet::write: unsupported compression " +
                                        std::string(compression));
        }
        ::parquet::WriterProperties::Builder builder;
        builder.compression(codec)
            ->data_pagesize(page_size)
            ->disable_write_page_index()
            ->enable_store_decimal_as_integer()
            ->created_by(std::string{kFileCreatedBy})
            ->version(::parquet::ParquetVersion::PARQUET_2_6);
        if (codec == arrow::Compression::ZSTD) {
            builder.compression_level(level);
            value(arrow::util::Codec::Create(codec, level));
        }
        if (!statistics) {
            builder.disable_statistics();
        }
        props_ = builder.build();
        plain_props_ = builder.disable_dictionary()->build();
        dictionary_props_ = builder.enable_dictionary()->disable_statistics()->build();
        arrow_props_ = ::parquet::default_arrow_writer_properties();

        sink_ = output_.open(path, create_parents);
        check(sink_->Write("PAR1", 4));
    }

    void set_schema(std::shared_ptr<arrow::Schema> schema) {
        schema_ = std::move(schema);
        check(
            ::parquet::arrow::ToParquetSchema(schema_.get(), *props_, *arrow_props_, &descriptor_));
        if (descriptor_->num_columns() != schema_->num_fields()) {
            throw std::invalid_argument("parquet::write: expected a flat schema");
        }
        footer_ = ::parquet::FileMetaDataBuilder::Make(descriptor_.get(), props_);
    }

    void push(runtime::Table table) {
        if (!schema_) {
            std::vector<std::shared_ptr<arrow::Field>> fields;
            fields.reserve(table.columns.size());
            for (const auto& column : table.columns) {
                fields.push_back(column_to_arrow_field(column));
            }
            set_schema(arrow::schema(std::move(fields)));
        }
        if (schema_->num_fields() == 0 && table.rows() != 0) {
            throw std::invalid_argument("parquet::write: cannot store rows without columns");
        }
        std::vector<const runtime::ColumnEntry*> columns;
        columns.reserve(static_cast<std::size_t>(schema_->num_fields()));
        const auto input = std::make_shared<const runtime::Table>(std::move(table));
        for (const auto& field : schema_->fields()) {
            const auto found = input->index.find(field->name());
            if (found == input->index.end()) {
                throw std::invalid_argument("parquet::write: missing column " + field->name());
            }
            columns.push_back(&input->columns[found->second]);
        }
        note_ordering(input);
        for (std::size_t start = 0; start < input->rows();) {
            const auto count = std::min(input->rows() - start, group_rows_ - pending_.rows);
            pending_.pieces.push_back({input, columns, start, count});
            pending_.rows += count;
            start += count;
            if (pending_.rows == group_rows_) {
                seal_group();
            }
        }
    }

    auto finish() -> int64_t {
        if (!schema_) {
            push({});
        }
        if (pending_.rows != 0) {
            seal_group();
        }
        while (!groups_.empty()) {
            commit_next_group();
        }
        if (tasks_) {
            tasks_->wait();
        }
        const auto serialized = value(arrow::ipc::SerializeSchema(*schema_));
        const auto metadata = arrow::key_value_metadata(
            {"ARROW:schema"}, {arrow::util::base64_encode(serialized->ToString())});
        if (!ordering_.empty()) {
            metadata->Append(std::string{kFileOrderingKey},
                             format_file_ordering(rows_, ordering_, *schema_));
        }
        ::parquet::WriteFileMetaData(*footer_->Finish(metadata), sink_.get());
        check(sink_->Close());
        output_.publish();
        return rows_;
    }

   private:
    struct Piece {
        std::shared_ptr<const runtime::Table> table;
        std::vector<const runtime::ColumnEntry*> columns;
        std::size_t start;
        std::size_t count;
    };

    struct Group {
        std::vector<Piece> pieces;
        std::size_t rows = 0;
    };

    struct Chunk {
        std::shared_ptr<arrow::Buffer> bytes;
        std::unique_ptr<::parquet::ColumnChunkMetaDataBuilder> builder;
    };

    struct EncodingGroup {
        Group input;
        std::vector<std::future<Chunk>> output;
    };

    static void check(const arrow::Status& status) {
        if (!status.ok()) {
            throw std::runtime_error("parquet::write: " + status.ToString());
        }
    }

    template <typename T>
    static auto value(arrow::Result<T> result) -> T {
        check(result.status());
        return std::move(result).ValueOrDie();
    }

    /// Keep in `ordering_` what the rows pushed so far are all ordered by. Each
    /// input claims an order for its own rows only, so the first row of one is
    /// compared with the last of the one before.
    void note_ordering(const std::shared_ptr<const runtime::Table>& input) {
        if (input->rows() == 0) {
            return;
        }
        const auto previous = std::exchange(last_input_, input);
        if (previous != nullptr && ordering_.empty()) {
            return;
        }
        std::vector<ir::OrderKey> claimed;
        if (const auto& ordering = input->ordering(); ordering.has_value()) {
            claimed = *ordering;
        }
        if (previous == nullptr) {
            // A column stored as another type may tie values that differ here,
            // and the keys after it are only in order within a tie.
            const auto stored_as_is = [&](const ir::OrderKey& key) {
                const auto* entry = input->find_entry(key.name);
                const auto field = schema_->GetFieldByName(key.name);
                return entry != nullptr && field != nullptr &&
                       field->type()->Equals(column_to_arrow_field(*entry)->type());
            };
            ordering_.assign(claimed.begin(), std::ranges::find_if_not(claimed, stored_as_is));
            return;
        }
        const auto same_key = [](const ir::OrderKey& a, const ir::OrderKey& b) {
            return a.name == b.name && a.ascending == b.ascending && a.nulls_first == b.nulls_first;
        };
        ordering_.erase(std::ranges::mismatch(ordering_, claimed, same_key).in1, ordering_.end());
        for (std::size_t i = 0; i < ordering_.size(); ++i) {
            const auto& key = ordering_[i];
            const auto order = runtime::compare_rows(
                *previous->find_entry(key.name), previous->rows() - 1, *input->find_entry(key.name),
                0, key.ascending, key.nulls_first);
            if (order < 0) {
                break;  // in order whatever the later keys say
            }
            if (order > 0) {
                ordering_.resize(i);  // still ordered by the keys that tied
                break;
            }
        }
    }

    void seal_group() {
        const auto columns = static_cast<std::size_t>(descriptor_->num_columns());
        if (workers_ == 1) {
            auto input = std::exchange(pending_, {});
            commit_group(input.rows, columns, [&](std::size_t i) { return encode(input, i); });
            return;
        }
        if (!tasks_) {
            tasks_.emplace(runtime::process_worker_pool().task_group(workers_));
        }
        auto& group =
            groups_.emplace_back(std::exchange(pending_, {}), std::vector<std::future<Chunk>>{});
        group.output.reserve(columns);
        for (std::size_t i = 0; i < columns; ++i) {
            auto ready = std::make_shared<std::promise<Chunk>>();
            group.output.push_back(ready->get_future());
            tasks_->submit([this, &input = group.input, ready, i] {
                try {
                    ready->set_value(encode(input, i));
                } catch (...) {
                    ready->set_exception(std::current_exception());
                }
            });
        }
        if (groups_.size() == workers_ * 2) {
            commit_next_group();
        }
        const auto ready = [](const std::future<Chunk>& column) {
            return column.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
        };
        while (!groups_.empty() && std::ranges::all_of(groups_.front().output, ready)) {
            commit_next_group();
        }
    }

    template <typename T, typename Builder, typename Convert>
    static auto build_values(const Group& group, std::size_t index, Builder& builder,
                             Convert convert) -> std::shared_ptr<arrow::Array> {
        if constexpr (std::is_same_v<Convert, std::identity> && !std::is_same_v<T, bool>) {
            if (group.pieces.size() == 1) {
                const auto& piece = group.pieces.front();
                const auto& entry = *piece.columns[index];
                if (const auto* input = std::get_if<ibex::Column<T>>(entry.column.get());
                    input && !entry.validity && !input->is_compact_int32()) {
                    const auto length = static_cast<int64_t>(piece.count);
                    auto values = arrow::Buffer::Wrap(input->data() + piece.start, length);
                    return arrow::MakeArray(
                        arrow::ArrayData::Make(builder.type(), length, {nullptr, values}, 0));
                }
            }
        }
        check(builder.Reserve(static_cast<int64_t>(group.rows)));
        for (const auto& piece : group.pieces) {
            const auto& entry = *piece.columns[index];
            const auto* input = std::get_if<ibex::Column<T>>(entry.column.get());
            if (!input) {
                throw std::invalid_argument("parquet::write: incompatible column " + entry.name);
            }
            if constexpr (std::is_same_v<Convert, std::identity> && !std::is_same_v<T, bool>) {
                if (!entry.validity && !input->is_compact_int32()) {
                    check(builder.AppendValues(input->data() + piece.start,
                                               static_cast<int64_t>(piece.count)));
                    continue;
                }
            }
            for (std::size_t row = piece.start; row < piece.start + piece.count; ++row) {
                if (runtime::is_null(entry, row)) {
                    builder.UnsafeAppendNull();
                } else {
                    builder.UnsafeAppend(convert((*input)[row]));
                }
            }
        }
        std::shared_ptr<arrow::Array> result;
        check(builder.Finish(&result));
        return result;
    }

    template <typename Builder>
    static auto build_integer(const Group& group, std::size_t index)
        -> std::shared_ptr<arrow::Array> {
        Builder builder;
        using Value = typename Builder::value_type;
        if constexpr (std::is_same_v<Value, int64_t>) {
            return build_values<int64_t>(group, index, builder, std::identity{});
        } else {
            if constexpr (std::is_same_v<Value, int32_t>) {
                if (group.pieces.size() == 1) {
                    const auto& piece = group.pieces.front();
                    const auto& entry = *piece.columns[index];
                    if (const auto* input = std::get_if<ibex::Column<int64_t>>(entry.column.get());
                        input && !entry.validity && input->is_compact_int32()) {
                        const auto length = static_cast<int64_t>(piece.count);
                        auto values =
                            arrow::Buffer::Wrap(input->compact_int32_data() + piece.start, length);
                        return std::make_shared<arrow::Int32Array>(length, values);
                    }
                }
            }
            return build_values<int64_t>(group, index, builder, [](int64_t val) {
                if (!std::in_range<Value>(val)) {
                    throw std::overflow_error("parquet::write: integer value out of range");
                }
                return static_cast<Value>(val);
            });
        }
    }

    static auto text_at(const runtime::ColumnEntry& entry, std::size_t row) -> std::string_view {
        if (const auto* strings = std::get_if<ibex::Column<std::string>>(entry.column.get())) {
            return (*strings)[row];
        }
        if (const auto* cats = std::get_if<ibex::Column<Categorical>>(entry.column.get())) {
            return (*cats)[row];
        }
        throw std::invalid_argument("parquet::write: incompatible text column " + entry.name);
    }

    static auto text_dictionary_pays(const Group& group, std::size_t index) -> bool {
        const auto count = std::min<std::size_t>(1024, group.rows);
        const auto stride = group.rows / count;
        robin_hood::unordered_flat_set<std::string_view> unique;
        std::size_t piece_start = 0;
        std::size_t sample = 0;
        std::size_t valid = 0;
        for (const auto& piece : group.pieces) {
            const auto& entry = *piece.columns[index];
            const auto end = piece_start + piece.count;
            for (; sample < count && sample * stride < end; ++sample) {
                const auto row = piece.start + (sample * stride - piece_start);
                if (!runtime::is_null(entry, row)) {
                    unique.insert(text_at(entry, row));
                    ++valid;
                }
            }
            piece_start = end;
        }
        return valid < 32 || unique.size() <= valid * 98 / 100;
    }

    auto build_text_dictionary(const Group& group, std::size_t index, bool categorical) const
        -> std::shared_ptr<arrow::Array> {
        if (!categorical && !text_dictionary_pays(group, index)) {
            return {};
        }
        arrow::Int32Builder indices;
        arrow::StringBuilder dictionary;
        check(indices.Reserve(static_cast<int64_t>(group.rows)));
        robin_hood::unordered_flat_map<std::string_view, int32_t> seen;
        const auto intern = [&](std::string_view label) {
            const auto [it, inserted] =
                seen.try_emplace(label, static_cast<int32_t>(dictionary.length()));
            if (inserted) {
                check(dictionary.Append(label));
            }
            return it->second;
        };
        for (const auto& piece : group.pieces) {
            const auto& entry = *piece.columns[index];
            // Translate each local code at most once. First occurrence in the
            // row group determines the file dictionary order across chunks.
            const auto* cats = std::get_if<ibex::Column<Categorical>>(entry.column.get());
            std::vector<int32_t> translated(cats ? cats->dictionary_size() : 0, -1);
            for (std::size_t row = piece.start; row < piece.start + piece.count; ++row) {
                if (runtime::is_null(entry, row)) {
                    indices.UnsafeAppendNull();
                    continue;
                }
                int32_t target = -1;
                if (cats) {
                    auto& cached = translated[static_cast<std::size_t>(cats->code_at(row))];
                    if (cached < 0) {
                        cached = intern((*cats)[row]);
                    }
                    target = cached;
                } else {
                    target = intern(text_at(entry, row));
                }
                if (!categorical && dictionary.value_data_length() + dictionary.length() * 4 >
                                        props_->dictionary_pagesize_limit()) {
                    return {};
                }
                indices.UnsafeAppend(target);
            }
        }
        std::shared_ptr<arrow::Array> codes;
        std::shared_ptr<arrow::Array> labels;
        check(indices.Finish(&codes));
        check(dictionary.Finish(&labels));
        return std::make_shared<arrow::DictionaryArray>(
            arrow::dictionary(arrow::int32(), arrow::utf8()), codes, labels);
    }

    static auto build_booleans(const Group& group, std::size_t index)
        -> std::shared_ptr<arrow::BooleanArray> {
        const auto rows = static_cast<int64_t>(group.rows);
        const auto bits = value(arrow::AllocateEmptyBitmap(rows));
        std::shared_ptr<arrow::Buffer> validity;
        int64_t output = 0;
        for (const auto& piece : group.pieces) {
            const auto& entry = *piece.columns[index];
            const auto* input = std::get_if<ibex::Column<bool>>(entry.column.get());
            if (!input) {
                throw std::invalid_argument("parquet::write: incompatible boolean column " +
                                            entry.name);
            }
            const auto count = static_cast<int64_t>(piece.count);
            arrow::internal::CopyBitmap(input->buffer_data(),
                                        static_cast<int64_t>(input->buffer_offset() + piece.start),
                                        count, bits->mutable_data(), output);
            if (entry.validity) {
                if (!validity) {
                    validity = value(arrow::AllocateEmptyBitmap(rows));
                    arrow::bit_util::SetBitsTo(validity->mutable_data(), 0, output, true);
                }
                arrow::internal::CopyBitmap(
                    entry.validity->buffer_data(),
                    static_cast<int64_t>(entry.validity->buffer_offset() + piece.start), count,
                    validity->mutable_data(), output);
            } else if (validity) {
                arrow::bit_util::SetBitsTo(validity->mutable_data(), output, count, true);
            }
            output += count;
        }
        return std::make_shared<arrow::BooleanArray>(rows, bits, validity,
                                                     validity ? arrow::kUnknownNullCount : 0);
    }

    static auto build_strings(const Group& group, std::size_t index) -> arrow::ArrayVector {
        arrow::ArrayVector arrays;
        arrow::LargeStringBuilder builder;
        std::size_t bytes = 0;
        const auto finish = [&] {
            std::shared_ptr<arrow::Array> arr;
            check(builder.Finish(&arr));
            arrays.push_back(std::move(arr));
            bytes = 0;
        };
        for (const auto& piece : group.pieces) {
            const auto& entry = *piece.columns[index];
            const auto append = [&](const auto& col) {
                for (std::size_t row = piece.start; row < piece.start + piece.count; ++row) {
                    if (runtime::is_null(entry, row)) {
                        check(builder.AppendNull());
                    } else {
                        const auto label = col[row];
                        if (label.size() >
                            static_cast<std::size_t>(std::numeric_limits<int32_t>::max())) {
                            throw std::overflow_error(
                                "parquet::write: string exceeds Parquet limit");
                        }
                        if (bytes != 0 && bytes + label.size() > string_chunk_budget()) {
                            finish();
                        }
                        check(builder.Append(label));
                        bytes += label.size();
                    }
                }
            };
            if (const auto* strings = std::get_if<ibex::Column<std::string>>(entry.column.get())) {
                append(*strings);
            } else if (const auto* cats =
                           std::get_if<ibex::Column<ibex::Categorical>>(entry.column.get())) {
                append(*cats);
            } else {
                throw std::invalid_argument("parquet::write: incompatible text column " +
                                            entry.name);
            }
        }
        finish();
        return arrays;
    }

    auto build_arrays(const Group& group, std::size_t index) const -> arrow::ArrayVector {
        const auto& type = schema_->field(static_cast<int>(index))->type();
        switch (type->id()) {
            case arrow::Type::INT8:
                return {build_integer<arrow::Int8Builder>(group, index)};
            case arrow::Type::INT16:
                return {build_integer<arrow::Int16Builder>(group, index)};
            case arrow::Type::INT32:
                return {build_integer<arrow::Int32Builder>(group, index)};
            case arrow::Type::INT64:
                return {build_integer<arrow::Int64Builder>(group, index)};
            case arrow::Type::UINT8:
                return {build_integer<arrow::UInt8Builder>(group, index)};
            case arrow::Type::UINT16:
                return {build_integer<arrow::UInt16Builder>(group, index)};
            case arrow::Type::UINT32:
                return {build_integer<arrow::UInt32Builder>(group, index)};
            case arrow::Type::UINT64:
                return {build_integer<arrow::UInt64Builder>(group, index)};
            case arrow::Type::DOUBLE: {
                arrow::DoubleBuilder builder;
                return {build_values<double>(group, index, builder, std::identity{})};
            }
            case arrow::Type::FLOAT: {
                arrow::FloatBuilder builder;
                return {build_values<double>(group, index, builder,
                                             [](double val) { return static_cast<float>(val); })};
            }
            case arrow::Type::BOOL:
                return {build_booleans(group, index)};
            case arrow::Type::DATE32: {
                arrow::Date32Builder builder;
                return {
                    build_values<Date>(group, index, builder, [](Date val) { return val.days; })};
            }
            case arrow::Type::TIME64: {
                if (static_cast<const arrow::Time64Type&>(*type).unit() != arrow::TimeUnit::NANO)
                    throw std::invalid_argument(
                        "parquet::write: Time64 output requires nanoseconds");
                arrow::Time64Builder builder(type, arrow::default_memory_pool());
                auto clock = build_values<std::int64_t>(group, index, builder, std::identity{});
                check(clock->ValidateFull());
                return {std::move(clock)};
            }
            case arrow::Type::TIMESTAMP: {
                const auto unit = static_cast<const arrow::TimestampType&>(*type).unit();
                const int64_t divisor = unit == arrow::TimeUnit::NANO    ? 1
                                        : unit == arrow::TimeUnit::MICRO ? 1000
                                        : unit == arrow::TimeUnit::MILLI ? 1000000
                                                                         : 1000000000;
                const auto ticks = [divisor](int64_t nanos) {
                    const auto truncated = nanos / divisor;
                    return truncated - static_cast<int64_t>(nanos % divisor < 0);
                };
                arrow::TimestampBuilder builder(type, arrow::default_memory_pool());
                if (std::holds_alternative<ibex::Column<Timestamp>>(
                        *group.pieces.front().columns[index]->column)) {
                    return {build_values<Timestamp>(
                        group, index, builder, [&](Timestamp val) { return ticks(val.nanos); })};
                }
                return {build_values<int64_t>(group, index, builder, ticks)};
            }
            case arrow::Type::DECIMAL128: {
                arrow::Decimal128Builder builder(type);
                return {build_values<Decimal>(group, index, builder, [](Decimal val) {
                    return arrow::Decimal128(static_cast<int64_t>(val.units >> 64),
                                             static_cast<uint64_t>(val.units));
                })};
            }
            case arrow::Type::DICTIONARY:
            case arrow::Type::STRING:
            case arrow::Type::LARGE_STRING:
                if (auto dict = build_text_dictionary(group, index,
                                                      type->id() == arrow::Type::DICTIONARY)) {
                    return {std::move(dict)};
                }
                return build_strings(group, index);
            default:
                throw std::invalid_argument("parquet::write: unsupported column type " +
                                            type->ToString());
        }
    }

    template <typename Array, typename Key>
    static auto dictionary_pays(const Array& array, Key key) -> bool {
        const auto count = std::min<int64_t>(1024, array.length());
        if (count < 32) {
            return true;
        }
        robin_hood::unordered_flat_set<decltype(key(array, 0))> unique;
        // Sampling can encounter most values only once even in a useful
        // dictionary (for example, 5,000 symbols across 120,000 rows).
        // Skip hashing the full chunk only for nearly unique samples.
        const auto stride = array.length() / count;
        std::size_t valid = 0;
        for (int64_t i = 0; i < count; ++i) {
            const auto row = i * stride;
            if (array.IsValid(row)) {
                unique.insert(key(array, row));
                ++valid;
            }
        }
        return valid < 32 || unique.size() <= valid * 98 / 100;
    }

    static auto dictionary_pays(const arrow::Array& array) -> bool {
        const auto number = [](const auto& values, int64_t row) { return values.Value(row); };
        switch (array.type_id()) {
            case arrow::Type::INT64:
                return dictionary_pays(static_cast<const arrow::Int64Array&>(array), number);
            case arrow::Type::INT32:
                return dictionary_pays(static_cast<const arrow::Int32Array&>(array), number);
            case arrow::Type::DOUBLE:
                return dictionary_pays(static_cast<const arrow::DoubleArray&>(array),
                                       [](const auto& values, int64_t row) {
                                           return std::bit_cast<uint64_t>(values.Value(row));
                                       });
            case arrow::Type::LARGE_STRING:
                return false;
            default:
                return true;
        }
    }

    static auto dictionary_statistics(const arrow::DictionaryArray& values, std::size_t max_size)
        -> ::parquet::EncodedStatistics {
        const auto& dictionary = static_cast<const arrow::StringArray&>(*values.dictionary());
        ::parquet::EncodedStatistics stats;
        stats.set_null_count(values.null_count());
        if (dictionary.length() != 0) {
            auto min = dictionary.GetView(0);
            auto max = min;
            for (int64_t i = 1; i < dictionary.length(); ++i) {
                const auto label = dictionary.GetView(i);
                min = std::min(min, label);
                max = std::max(max, label);
            }
            stats.set_min(std::string(min)).set_max(std::string(max));
            stats.ApplyStatSizeLimits(max_size);
        } else {
            stats.all_null_value = true;
        }
        return stats;
    }

    /// The definition levels of `count` present values of an optional flat
    /// column, as a V1 data page opens with them: a 4-byte length, then one RLE
    /// run of level 1. Returns the bytes and how many of them are used.
    static auto present_levels(int64_t count) -> std::pair<std::array<uint8_t, 10>, std::size_t> {
        std::array<uint8_t, 10> levels{};
        auto run = static_cast<uint32_t>(count) * 2;
        std::size_t end = sizeof(uint32_t);
        while (run >= 128) {
            levels[end++] = static_cast<uint8_t>((run & 127) | 128);
            run >>= 7;
        }
        levels[end++] = static_cast<uint8_t>(run);
        levels[end++] = 1;
        const auto level_bytes =
            arrow::bit_util::ToLittleEndian(static_cast<uint32_t>(end - sizeof(uint32_t)));
        std::memcpy(levels.data(), &level_bytes, sizeof(level_bytes));
        return {levels, end};
    }

    /// A present flat column can reach PageWriter in its PLAIN representation.
    /// The only levels needed are one RLE run for each optional data page.
    template <typename Stats>
    void write_plain_pages(int64_t rows, const uint8_t* values, int64_t bit_width,
                           ::parquet::PageWriter& pages,
                           ::parquet::ColumnChunkMetaDataBuilder& metadata, Stats stats_at) const {
        const auto* column = metadata.descr();
        const bool statistics = props_->statistics_enabled(column->path());
        const bool optional = column->max_definition_level() != 0;
        // Keep page starts byte-aligned, including for packed Boolean values.
        const auto limit =
            std::min<int64_t>(props_->data_pagesize(), std::numeric_limits<int32_t>::max() / 8);
        const auto page_rows =
            bit_width == 1 ? limit * 8 : std::max<int64_t>(1, limit / (bit_width / 8));
        std::shared_ptr<arrow::ResizableBuffer> payload;
        std::shared_ptr<arrow::ResizableBuffer> compressed;
        if (optional) {
            payload = value(arrow::AllocateResizableBuffer(0));
        }
        if (pages.has_compressor()) {
            compressed = value(arrow::AllocateResizableBuffer(0));
        }
        for (int64_t row = 0; row < rows; row += page_rows) {
            const auto count = std::min(rows - row, page_rows);
            const auto length = (count * bit_width + 7) / 8;
            const auto* data = values + row * bit_width / 8;
            int64_t size = length;
            std::shared_ptr<arrow::Buffer> page;
            if (optional) {
                const auto [levels, end] = present_levels(count);
                size += static_cast<int64_t>(end);
                check(payload->Resize(size, false));
                std::memcpy(payload->mutable_data(), levels.data(), end);
                std::memcpy(payload->mutable_data() + end, data, static_cast<std::size_t>(length));
                page = payload;
            } else {
                page = std::make_shared<arrow::Buffer>(data, length);
            }
            if (compressed) {
                pages.Compress(*page, compressed.get());
                page = compressed;
            }
            pages.WriteDataPage(::parquet::DataPageV1(
                page, static_cast<int32_t>(count), ::parquet::Encoding::PLAIN,
                ::parquet::Encoding::RLE, ::parquet::Encoding::RLE, size,
                statistics ? stats_at(row, count) : ::parquet::EncodedStatistics{}));
        }
        pages.Close(false, false);
        if (statistics) {
            metadata.SetStatistics(stats_at(0, rows));
        }
    }

    template <typename Physical, typename Array>
    void write_plain_numbers(const Array& array, ::parquet::PageWriter& pages,
                             ::parquet::ColumnChunkMetaDataBuilder& metadata) const {
        const auto* numbers = array.raw_values();
        write_plain_pages(array.length(), reinterpret_cast<const uint8_t*>(numbers),
                          8 * sizeof(*numbers), pages, metadata, [&](int64_t row, int64_t count) {
                              auto stats = ::parquet::MakeStatistics<Physical>(metadata.descr());
                              stats->Update(numbers + row, count, 0);
                              return stats->Encode();
                          });
    }

    /// Appends `indices` to `out` in Parquet's RLE / bit-packed hybrid at
    /// `bit_width` (1..32), the body of an RLE_DICTIONARY data page after its
    /// bit-width byte. A run of at least eight equal indices becomes an RLE
    /// run; the rest is bit-packed eight values at a time, the last group
    /// zero-padded. A literal run must hold whole groups, so one that ends
    /// before a long run borrows the run's first values to fill its last group.
    template <typename Index>
    static void encode_hybrid(std::span<const Index> indices, int bit_width,
                              std::vector<uint8_t>& out) {
        const std::size_t n = indices.size();
        const auto width = static_cast<std::size_t>(bit_width);
        const std::size_t value_bytes = (width + 7) / 8;
        // Worst case: every group bit-packed, plus a header for each run.
        const std::size_t start = out.size();
        out.resize(start + (((n + 7) / 8) * width) + (((n / 8) + 2) * (5 + value_bytes)));
        uint8_t* dst = out.data() + start;
        const auto varint = [&dst](uint64_t header) {
            while (header >= 128) {
                *dst++ = static_cast<uint8_t>((header & 127) | 128);
                header >>= 7;
            }
            *dst++ = static_cast<uint8_t>(header);
        };
        const auto pack = [&](std::size_t begin, std::size_t count) {
            const std::size_t groups = (count + 7) / 8;
            varint((static_cast<uint64_t>(groups) << 1) | 1);
            uint64_t acc = 0;
            std::size_t bits = 0;
            const std::size_t full = count;
            for (std::size_t k = 0; k < groups * 8; ++k) {
                const uint64_t v = k < full ? static_cast<uint64_t>(indices[begin + k]) : 0;
                acc |= v << bits;
                bits += width;
                while (bits >= 8) {
                    *dst++ = static_cast<uint8_t>(acc);
                    acc >>= 8;
                    bits -= 8;
                }
            }
        };
        const auto repeat = [&](Index index, std::size_t count) {
            varint(static_cast<uint64_t>(count) << 1);
            const auto v = static_cast<uint64_t>(index);
            for (std::size_t b = 0; b < value_bytes; ++b) {
                *dst++ = static_cast<uint8_t>(v >> (8 * b));
            }
        };
        std::size_t literal_begin = 0;
        std::size_t i = 0;
        while (i < n) {
            std::size_t j = i + 1;
            while (j < n && indices[j] == indices[i]) {
                ++j;
            }
            const std::size_t run = j - i;
            if (run >= 8) {
                const std::size_t pending = i - literal_begin;
                const std::size_t fill = (8 - (pending % 8)) % 8;
                if (run - fill >= 8) {
                    if (pending + fill != 0) {
                        pack(literal_begin, pending + fill);
                    }
                    repeat(indices[i], run - fill);
                    literal_begin = j;
                }
            }
            i = j;
        }
        if (literal_begin < n) {
            pack(literal_begin, n - literal_begin);
        }
        out.resize(static_cast<std::size_t>(dst - out.data()));
    }

    /// Dictionary-encodes a null-free numeric chunk itself: the dictionary in
    /// first-seen order, then RLE_DICTIONARY data pages of hybrid indices.
    /// Arrow's generic encoder spent most of a numeric write hashing every value
    /// and flushing its index runs. False when the dictionary would outgrow the
    /// page limit, where Arrow's writer falls back to PLAIN mid-chunk.
    template <typename Physical, typename Array>
    auto write_dictionary_numbers(const Array& array, ::parquet::PageWriter& pages,
                                  ::parquet::ColumnChunkMetaDataBuilder& metadata) const -> bool {
        using T = std::remove_cvref_t<decltype(*array.raw_values())>;
        const T* values = array.raw_values();
        const auto n = static_cast<std::size_t>(array.length());
        std::vector<T> dictionary;
        std::vector<uint32_t> indices(n);
        const auto limit = static_cast<std::size_t>(props_->dictionary_pagesize_limit());
        bool small_range = false;
        if constexpr (std::is_integral_v<T>) {
            const auto [lo, hi] = std::minmax_element(values, values + n);
            // Wrapping unsigned difference: hi - lo overflows int64_t when the
            // chunk spans more than half the Int64 range.
            const auto span = static_cast<uint64_t>(*hi) - static_cast<uint64_t>(*lo);
            if (span < (uint64_t{1} << 20) && span <= 4 * static_cast<uint64_t>(n)) {
                small_range = true;
                const T base = *lo;
                std::vector<uint32_t> slot(static_cast<std::size_t>(span) + 1,
                                           std::numeric_limits<uint32_t>::max());
                for (std::size_t row = 0; row < n; ++row) {
                    auto& entry = slot[static_cast<std::size_t>(values[row] - base)];
                    if (entry == std::numeric_limits<uint32_t>::max()) {
                        entry = static_cast<uint32_t>(dictionary.size());
                        dictionary.push_back(values[row]);
                    }
                    indices[row] = entry;
                }
            }
        }
        if (!small_range) {
            using Key = std::conditional_t<sizeof(T) == 8, uint64_t, uint32_t>;
            robin_hood::unordered_flat_map<Key, uint32_t> slots;
            for (std::size_t row = 0; row < n; ++row) {
                const auto [it, inserted] = slots.try_emplace(
                    std::bit_cast<Key>(values[row]), static_cast<uint32_t>(dictionary.size()));
                if (inserted) {
                    if ((dictionary.size() + 1) * sizeof(T) > limit) {
                        return false;
                    }
                    dictionary.push_back(values[row]);
                }
                indices[row] = it->second;
            }
        }
        if (dictionary.size() * sizeof(T) > limit) {
            return false;
        }

        const auto* column = metadata.descr();
        const bool statistics = props_->statistics_enabled(column->path());
        auto chunk_stats = ::parquet::MakeStatistics<Physical>(column);
        write_dictionary_pages(arrow::Buffer::Wrap(dictionary.data(), dictionary.size()),
                               dictionary.size(), std::span<const uint32_t>{indices}, pages,
                               metadata, [&](std::size_t row, std::size_t count) {
                                   ::parquet::EncodedStatistics page_stats;
                                   if (statistics) {
                                       auto stats = ::parquet::MakeStatistics<Physical>(column);
                                       stats->Update(values + row, static_cast<int64_t>(count), 0);
                                       chunk_stats->Merge(*stats);
                                       page_stats = stats->Encode();
                                   }
                                   return page_stats;
                               });
        if (statistics) {
            metadata.SetStatistics(chunk_stats->Encode());
        }
        return true;
    }

    /// The pages of a dictionary-encoded, null-free chunk: the PLAIN dictionary
    /// page `dictionary` of `entries` values, then RLE_DICTIONARY data pages of
    /// `indices`, each carrying `page_stats(row, count)`. Closes `pages`.
    template <typename Index, typename PageStats>
    void write_dictionary_pages(const std::shared_ptr<arrow::Buffer>& dictionary,
                                std::size_t entries, std::span<const Index> indices,
                                ::parquet::PageWriter& pages,
                                ::parquet::ColumnChunkMetaDataBuilder& metadata,
                                PageStats page_stats) const {
        const auto* column = metadata.descr();
        const bool optional = column->max_definition_level() != 0;
        pages.WriteDictionaryPage(::parquet::DictionaryPage(
            dictionary, static_cast<int32_t>(entries), ::parquet::Encoding::PLAIN));

        // Size pages by their bit-packed index bytes, in whole groups of eight,
        // at the chunk's widest index. Each page then packs at the width of its
        // own widest index, narrower in early pages of a dictionary still
        // growing through the chunk.
        const auto bit_width =
            static_cast<std::size_t>(entries <= 1 ? 1 : std::bit_width(entries - 1));
        const auto page_rows = std::max<std::size_t>(
            8,
            (static_cast<std::size_t>(props_->data_pagesize()) * 8 / bit_width) & ~std::size_t{7});
        std::shared_ptr<arrow::ResizableBuffer> compressed;
        if (pages.has_compressor()) {
            compressed = value(arrow::AllocateResizableBuffer(0));
        }
        std::vector<uint8_t> body;
        const std::size_t n = indices.size();
        for (std::size_t row = 0; row < n; row += page_rows) {
            const std::size_t count = std::min(n - row, page_rows);
            body.clear();
            if (optional) {
                const auto [levels, end] = present_levels(static_cast<int64_t>(count));
                body.insert(body.end(), levels.begin(), levels.begin() + end);
            }
            const auto page_indices = indices.subspan(row, count);
            const int page_width = std::max(
                1, static_cast<int>(
                       std::bit_width(static_cast<uint64_t>(std::ranges::max(page_indices)))));
            body.push_back(static_cast<uint8_t>(page_width));
            encode_hybrid(page_indices, page_width, body);
            const auto size = static_cast<int64_t>(body.size());
            std::shared_ptr<arrow::Buffer> page = arrow::Buffer::Wrap(body.data(), body.size());
            if (compressed) {
                pages.Compress(*page, compressed.get());
                page = compressed;
            }
            pages.WriteDataPage(::parquet::DataPageV1(
                page, static_cast<int32_t>(count), ::parquet::Encoding::RLE_DICTIONARY,
                ::parquet::Encoding::RLE, ::parquet::Encoding::RLE, size, page_stats(row, count)));
        }
        pages.Close(true, false);
    }

    /// A text chunk `build_text_dictionary` already dictionary-encoded, written
    /// through `write_dictionary_pages` rather than Arrow's column writer, which
    /// re-scanned the codes for validity and re-encoded them run by run. As
    /// that path does, no page statistics, and the chunk's come from the
    /// dictionary. False when there are nulls or the dictionary page would be
    /// over the limit: Arrow's writer then decides as before.
    auto write_dictionary_text(const arrow::DictionaryArray& values, ::parquet::PageWriter& pages,
                               ::parquet::ColumnChunkMetaDataBuilder& metadata) const -> bool {
        if (values.null_count() != 0 || values.indices()->type_id() != arrow::Type::INT32 ||
            values.dictionary()->type_id() != arrow::Type::STRING) {
            return false;
        }
        const auto& labels = static_cast<const arrow::StringArray&>(*values.dictionary());
        const auto bytes = static_cast<std::size_t>(labels.total_values_length()) +
                           (sizeof(uint32_t) * static_cast<std::size_t>(labels.length()));
        if (bytes > static_cast<std::size_t>(props_->dictionary_pagesize_limit())) {
            return false;
        }
        auto dictionary = value(arrow::AllocateBuffer(static_cast<int64_t>(bytes)));
        uint8_t* out = dictionary->mutable_data();
        for (int64_t i = 0; i < labels.length(); ++i) {
            const auto label = labels.GetView(i);
            const auto length =
                arrow::bit_util::ToLittleEndian(static_cast<uint32_t>(label.size()));
            std::memcpy(out, &length, sizeof(length));
            out += sizeof(length);
            std::memcpy(out, label.data(), label.size());
            out += label.size();
        }
        const auto& codes = static_cast<const arrow::Int32Array&>(*values.indices());
        const std::span<const int32_t> indices{codes.raw_values(),
                                               static_cast<std::size_t>(codes.length())};
        write_dictionary_pages(
            std::shared_ptr<arrow::Buffer>(std::move(dictionary)),
            static_cast<std::size_t>(labels.length()), indices, pages, metadata,
            [](std::size_t, std::size_t) { return ::parquet::EncodedStatistics{}; });
        const auto* column = metadata.descr();
        if (props_->statistics_enabled(column->path())) {
            metadata.SetStatistics(
                dictionary_statistics(values, props_->max_statistics_size(column->path())));
        }
        return true;
    }

    auto write_plain(const arrow::Array& array, bool allow_dictionary, ::parquet::PageWriter& pages,
                     ::parquet::ColumnChunkMetaDataBuilder& metadata) const -> bool {
        if (array.null_count() != 0 || std::endian::native != std::endian::little) {
            return false;
        }
        if (array.type_id() == arrow::Type::BOOL) {
            const auto* bitmap = static_cast<const arrow::BooleanArray&>(array).values()->data();
            write_plain_pages(
                array.length(), bitmap, 1, pages, metadata, [&](int64_t row, int64_t count) {
                    const auto ones = arrow::internal::CountSetBits(bitmap, row, count);
                    ::parquet::EncodedStatistics stats;
                    stats.set_null_count(0)
                        .set_min(std::string(1, static_cast<char>(ones == count)))
                        .set_max(std::string(1, static_cast<char>(ones != 0)));
                    return stats;
                });
            return true;
        }
        if (allow_dictionary) {
            switch (array.type_id()) {
                case arrow::Type::DICTIONARY:
                    return write_dictionary_text(static_cast<const arrow::DictionaryArray&>(array),
                                                 pages, metadata);
                case arrow::Type::INT32:
                    return write_dictionary_numbers<::parquet::Int32Type>(
                        static_cast<const arrow::Int32Array&>(array), pages, metadata);
                case arrow::Type::INT64:
                    return write_dictionary_numbers<::parquet::Int64Type>(
                        static_cast<const arrow::Int64Array&>(array), pages, metadata);
                case arrow::Type::DOUBLE:
                    return write_dictionary_numbers<::parquet::DoubleType>(
                        static_cast<const arrow::DoubleArray&>(array), pages, metadata);
                default:
                    return false;
            }
        }
        switch (array.type_id()) {
            case arrow::Type::INT32:
                write_plain_numbers<::parquet::Int32Type>(
                    static_cast<const arrow::Int32Array&>(array), pages, metadata);
                return true;
            case arrow::Type::INT64:
                write_plain_numbers<::parquet::Int64Type>(
                    static_cast<const arrow::Int64Array&>(array), pages, metadata);
                return true;
            case arrow::Type::DOUBLE:
                write_plain_numbers<::parquet::DoubleType>(
                    static_cast<const arrow::DoubleArray&>(array), pages, metadata);
                return true;
            default:
                return false;
        }
    }

    auto encode(const Group& group, std::size_t index) const -> Chunk {
        const auto* column = descriptor_->Column(static_cast<int>(index));
        const auto arrays = build_arrays(group, index);
        const auto* dictionary = dynamic_cast<const arrow::DictionaryArray*>(arrays.front().get());
        const bool allow_dictionary = dictionary_pays(*arrays.front());
        const auto& properties = dictionary         ? dictionary_props_
                                 : allow_dictionary ? props_
                                                    : plain_props_;
        auto metadata = ::parquet::ColumnChunkMetaDataBuilder::Make(properties, column);
        auto buffer = value(arrow::io::BufferOutputStream::Create());
        // PageWriter uses offset zero as a sentinel for a missing dictionary.
        check(buffer->Write("PAR1", 4));
        const auto& options = props_->codec_options(column->path());
        auto pages = ::parquet::PageWriter::Open(
            buffer, props_->compression(column->path()), metadata.get(), -1, -1,
            arrow::default_memory_pool(), false, nullptr, nullptr, false, nullptr, nullptr,
            options ? *options : ::parquet::CodecOptions{});
        if (arrays.size() == 1 &&
            write_plain(*arrays.front(), allow_dictionary, *pages, *metadata)) {
            return {value(buffer->Finish()), std::move(metadata)};
        }
        auto writer =
            ::parquet::ColumnWriter::Make(metadata.get(), std::move(pages), properties.get());
        ::parquet::ArrowWriteContext context(arrow::default_memory_pool(), arrow_props_.get());
        const bool nullable = column->max_definition_level() != 0;
        std::vector<int16_t> levels;
        for (const auto& array : arrays) {
            if (nullable) {
                levels.resize(static_cast<std::size_t>(array->length()));
                if (array->null_count() != 0) {
                    for (int64_t row = 0; row < array->length(); ++row) {
                        levels[static_cast<std::size_t>(row)] = array->IsValid(row) ? 1 : 0;
                    }
                } else {
                    std::ranges::fill(levels, 1);
                }
            } else if (array->null_count() != 0) {
                throw std::invalid_argument("parquet::write: null in a required column");
            }
            check(writer->WriteArrow(nullable ? levels.data() : nullptr, nullptr, array->length(),
                                     *array, &context, nullable));
        }
        writer->Close();
        if (dictionary && props_->statistics_enabled(column->path())) {
            metadata->SetStatistics(
                dictionary_statistics(*dictionary, props_->max_statistics_size(column->path())));
        }
        return {value(buffer->Finish()), std::move(metadata)};
    }

    auto append(const Chunk& chunk, int index, ::parquet::RowGroupMetaDataBuilder& group)
        -> int64_t {
        const ::parquet::ApplicationVersion version(props_->created_by());
        const auto metadata = ::parquet::ColumnChunkMetaData::Make(
            chunk.builder->contents(), descriptor_->Column(index),
            ::parquet::default_reader_properties(), &version);
        auto* target = group.NextColumnChunk();
        if (auto stats = metadata->encoded_statistics()) {
            target->SetStatistics(*stats);
        }
        if (auto stats = metadata->size_statistics()) {
            target->SetSizeStatistics(*stats);
        }
        std::map<::parquet::Encoding::type, int32_t> dictionary_pages;
        std::map<::parquet::Encoding::type, int32_t> data_pages;
        for (const auto& page : metadata->encoding_stats()) {
            auto& counts = page.page_type == ::parquet::PageType::DICTIONARY_PAGE ? dictionary_pages
                                                                                  : data_pages;
            counts[page.encoding] = page.count;
        }
        const int64_t offset = value(sink_->Tell()) - 4;
        target->Finish(
            metadata->num_values(),
            metadata->has_dictionary_page() ? metadata->dictionary_page_offset() + offset : 0, -1,
            metadata->data_page_offset() + offset, metadata->total_compressed_size(),
            metadata->total_uncompressed_size(), metadata->has_dictionary_page(), false,
            dictionary_pages, data_pages);
        check(sink_->Write(chunk.bytes->data() + 4, chunk.bytes->size() - 4));
        return metadata->total_uncompressed_size();
    }

    template <typename GetChunk>
    void commit_group(std::size_t count, std::size_t columns, GetChunk chunk) {
        auto* group = footer_->AppendRowGroup();
        const auto rows = static_cast<int64_t>(count);
        group->set_num_rows(rows);
        int64_t bytes = 0;
        for (std::size_t i = 0; i < columns; ++i) {
            bytes += append(chunk(i), static_cast<int>(i), *group);
        }
        group->Finish(bytes);
        rows_ += rows;
    }

    void commit_next_group() {
        auto& encoded = groups_.front();
        commit_group(encoded.input.rows, encoded.output.size(),
                     [&](std::size_t i) { return encoded.output[i].get(); });
        groups_.pop_front();
    }

    std::size_t group_rows_;
    std::size_t workers_;
    int64_t rows_ = 0;
    Group pending_;
    std::deque<EncodingGroup> groups_;
    std::shared_ptr<::parquet::WriterProperties> props_;
    std::shared_ptr<::parquet::WriterProperties> plain_props_;
    std::shared_ptr<::parquet::WriterProperties> dictionary_props_;
    std::shared_ptr<::parquet::ArrowWriterProperties> arrow_props_;
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<::parquet::SchemaDescriptor> descriptor_;
    std::unique_ptr<::parquet::FileMetaDataBuilder> footer_;
    std::vector<ir::OrderKey> ordering_;
    std::shared_ptr<const runtime::Table> last_input_;
    Output output_;
    std::shared_ptr<arrow::io::FileOutputStream> sink_;
    // Join encoding tasks before any member they reference is destroyed.
    std::optional<runtime::WorkerPool::TaskGroup> tasks_;
};

/// Writes a table divided over folders: the rows with 2026 in column `year` go to a
/// file below `year=2026/`, which does not hold that column.
///
/// All files are first written to a folder beside them that readers skip, and then
/// moved into place, so that an error leaves what was there.
class DividedWriter {
   public:
    struct FileOptions {
        std::string compression = "zstd";
        int level = 3;
        std::int64_t group_rows = 122880;
        bool statistics = true;
        /// Write out what is held after this many rows, so that a result larger than
        /// memory can be written. Each time gives every folder in it one more file.
        std::size_t held_rows = std::size_t{1} << 23U;
    };

    /// `replace`: take the place of the files of the same folders. Otherwise it is an
    /// error if there are any files.
    DividedWriter(std::string_view path, std::vector<std::string> by, bool replace,
                  FileOptions options)
        : by_(std::move(by)), options_(std::move(options)) {
        if (path.empty() || path.contains("://")) {
            throw std::invalid_argument(
                "parquet::write: with `by`, the path must be that of a local folder");
        }
        for (auto name = by_.begin(); name != by_.end(); ++name) {
            if (std::find(by_.begin(), name, *name) != name) {
                throw std::invalid_argument("parquet::write: `by` names '" + *name + "' twice");
            }
        }
        root_ = dataset::detail::to_path(path);
        if (std::filesystem::exists(root_)) {
            if (!std::filesystem::is_directory(root_)) {
                throw std::invalid_argument("parquet::write: '" + std::string{path} +
                                            "' is a file. With `by`, the path is a folder");
            }
            find_existing(replace);
        }
        create_stage();
    }

    DividedWriter(const DividedWriter&) = delete;
    DividedWriter(DividedWriter&&) = delete;
    auto operator=(const DividedWriter&) -> DividedWriter& = delete;
    auto operator=(DividedWriter&&) -> DividedWriter& = delete;
    ~DividedWriter() {
        std::error_code ignored;
        std::filesystem::remove_all(stage_, ignored);
        if (made_root_) {
            std::filesystem::remove(root_, ignored);  // only if nothing is in it
        }
    }

    void push(runtime::Table input) {
        const auto table = std::make_shared<const runtime::Table>(std::move(input));
        const auto keys = key_columns(*table);
        if (table->rows() == 0) {
            return;
        }
        divide(table, keys);
        rows_ += static_cast<std::int64_t>(table->rows());
        pending_rows_ += table->rows();
        if (pending_rows_ >= options_.held_rows) {
            write_pending();
        }
    }

    auto finish() -> std::int64_t {
        write_pending();
        publish();
        return rows_;
    }

   private:
    /// The values of a folder in the `by` columns, as its name has them.
    using Key = std::vector<std::optional<std::string>>;

    /// Some rows of a table.
    struct Piece {
        std::shared_ptr<const runtime::Table> table;
        runtime::Selection rows;
    };
    struct Division {
        std::vector<Piece> pending;
        std::size_t pending_rows = 0;
        std::vector<std::filesystem::path> written;
    };
    struct ExistingFile {
        std::filesystem::path path;
        Key key;
    };

    /// More folders than this are a mistake, such as a division by an identifier.
    static constexpr std::size_t kMaxDivisions = 10'000;

    void find_existing(bool replace) {
        constexpr std::array<std::string_view, 1> kAnyEnding{""};
        dataset::detail::Lister lister(replace ? std::span<const std::string_view>{kParquetEndings}
                                               : std::span<const std::string_view>{kAnyEnding});
        lister.add_folder(root_);
        auto files = lister.take();
        if (!files.has_value()) {
            throw std::runtime_error("parquet::write: " + files.error());
        }
        if (!replace && !files->empty()) {
            throw std::runtime_error(
                "parquet::write: there are files in '" + dataset::detail::to_text(root_) +
                "' already. To replace those in the folders that are written, pass "
                "existing = \"replace\"");
        }
        for (const auto& file : *files) {
            const auto folders = dataset::detail::folder_names(file.lexically_relative(root_));
            if (!std::ranges::equal(folders, by_, {}, &dataset::detail::FolderName::first)) {
                throw std::runtime_error("parquet::write: '" + dataset::detail::to_text(file) +
                                         "' is not in folders by the same columns, so the folder "
                                         "could not be read as one table");
            }
            Key key;
            key.reserve(folders.size());
            for (const auto& [name, value] : folders) {
                key.push_back(value);
            }
            existing_.push_back({.path = file, .key = std::move(key)});
        }
    }

    void create_stage() {
        made_root_ = std::filesystem::create_directories(root_);
        static std::atomic<std::uint64_t> next{0};
        const auto now = std::chrono::steady_clock::now().time_since_epoch().count();
        do {
            stage_ = root_ / (".ibex-parquet-" + std::to_string(now) + "-" +
                              std::to_string(next.fetch_add(1, std::memory_order_relaxed)));
        } while (!std::filesystem::create_directory(stage_));
    }

    /// The `by` columns of `table`.
    auto key_columns(const runtime::Table& table) -> std::vector<const runtime::ColumnEntry*> {
        std::vector<const runtime::ColumnEntry*> out;
        out.reserve(by_.size());
        for (const auto& name : by_) {
            const auto* entry = table.find_entry(name);
            if (entry == nullptr) {
                throw std::invalid_argument("parquet::write: `by` names '" + name +
                                            "', and there is no such column");
            }
            const auto& values = *entry->column;
            if (!std::holds_alternative<ibex::Column<std::int64_t>>(values) &&
                !std::holds_alternative<ibex::Column<ibex::Date>>(values) &&
                !std::holds_alternative<ibex::Column<std::string>>(values) &&
                !std::holds_alternative<ibex::Column<ibex::Categorical>>(values)) {
                throw std::invalid_argument("parquet::write: cannot divide by column '" + name +
                                            "', which is " + dataset_type_name(values) +
                                            ". Only Int64, Date and String columns can be in the "
                                            "names of folders");
            }
            out.push_back(entry);
        }
        whole_.assign(out.size(), false);
        for (std::size_t i = 0; i < out.size(); ++i) {
            whole_[i] = std::holds_alternative<ibex::Column<std::int64_t>>(*out[i]->column);
        }
        if (table.columns.size() == by_.size()) {
            throw std::invalid_argument(
                "parquet::write: `by` names every column, so none are left for the files");
        }
        return out;
    }

    static void check_divisions(std::size_t count) {
        if (count > kMaxDivisions) {
            throw std::invalid_argument("parquet::write: `by` would make more than " +
                                        std::to_string(kMaxDivisions) + " folders");
        }
    }

    /// The distinct values of `entry` as texts, and which of them each row has.
    static auto value_codes(const runtime::ColumnEntry& entry, std::vector<std::uint32_t>& codes)
        -> Key {
        Key texts;
        std::optional<std::uint32_t> null_code;
        const auto new_code = [&](std::optional<std::string> text) {
            texts.push_back(std::move(text));
            check_divisions(texts.size());
            return static_cast<std::uint32_t>(texts.size() - 1);
        };
        const auto each_row = [&](const auto& code_of) {
            for (std::size_t row = 0; row < codes.size(); ++row) {
                if (!runtime::is_null(entry, row)) {
                    codes[row] = code_of(row);
                    continue;
                }
                if (!null_code.has_value()) {
                    null_code = new_code(std::nullopt);
                }
                codes[row] = *null_code;
            }
        };
        robin_hood::unordered_flat_map<std::string, std::uint32_t> known_texts;
        const auto text_code = [&](std::string_view value) {
            if (value.empty()) {
                throw std::invalid_argument("parquet::write: column '" + entry.name +
                                            "' has an empty text, which the name of a folder "
                                            "cannot tell from null");
            }
            std::string text{value};
            if (const auto found = known_texts.find(text); found != known_texts.end()) {
                return found->second;
            }
            const auto code = new_code(text);
            known_texts.emplace(std::move(text), code);
            return code;
        };
        // Rows with the same value are often next to each other.
        const auto numbers = [&](const auto& number_at, const auto& text_of) {
            robin_hood::unordered_flat_map<std::int64_t, std::uint32_t> known;
            std::optional<std::pair<std::int64_t, std::uint32_t>> last;
            each_row([&](std::size_t row) {
                const std::int64_t value = number_at(row);
                if (!last.has_value() || last->first != value) {
                    auto found = known.find(value);
                    if (found == known.end()) {
                        found = known.emplace(value, new_code(text_of(value))).first;
                    }
                    last = {value, found->second};
                }
                return last->second;
            });
        };
        std::visit(
            [&]<typename C>(const C& values) {
                if constexpr (std::is_same_v<C, ibex::Column<std::int64_t>>) {
                    numbers([&](std::size_t row) { return values[row]; },
                            [](std::int64_t value) { return std::to_string(value); });
                } else if constexpr (std::is_same_v<C, ibex::Column<ibex::Date>>) {
                    numbers([&](std::size_t row) { return std::int64_t{values[row].days}; },
                            [&](std::int64_t value) {
                                auto text =
                                    runtime::format_date(Date{static_cast<std::int32_t>(value)});
                                if (!dataset::detail::as_date(text).has_value()) {
                                    throw std::invalid_argument(
                                        "parquet::write: column '" + entry.name +
                                        "' has a date outside the years 0 to 9999");
                                }
                                return text;
                            });
                } else if constexpr (std::is_same_v<C, ibex::Column<ibex::Categorical>>) {
                    std::vector<std::optional<std::uint32_t>> code_of(values.dictionary().size());
                    each_row([&](std::size_t row) {
                        auto& code = code_of[static_cast<std::size_t>(values.code_at(row))];
                        if (!code.has_value()) {
                            code = text_code(values[row]);
                        }
                        return *code;
                    });
                } else if constexpr (std::is_same_v<C, ibex::Column<std::string>>) {
                    std::optional<std::pair<std::string_view, std::uint32_t>> last;
                    each_row([&](std::size_t row) {
                        const std::string_view value = values[row];
                        if (!last.has_value() || last->first != value) {
                            last = {value, text_code(value)};
                        }
                        return last->second;
                    });
                }
            },
            *entry.column);
        return texts;
    }

    /// Add the rows of `table` to the divisions that they belong to.
    void divide(const std::shared_ptr<const runtime::Table>& table,
                const std::vector<const runtime::ColumnEntry*>& keys) {
        // Group the rows by one column after the other.
        std::vector<std::uint32_t> groups(table->rows(), 0);
        std::vector<Key> group_keys(1);
        std::vector<std::uint32_t> codes(table->rows());
        for (const auto* entry : keys) {
            const Key texts = value_codes(*entry, codes);
            robin_hood::unordered_flat_map<std::uint64_t, std::uint32_t> known;
            std::vector<Key> next_keys;
            for (std::size_t row = 0; row < groups.size(); ++row) {
                const std::uint64_t both = (std::uint64_t{groups[row]} << 32U) | codes[row];
                auto found = known.find(both);
                if (found == known.end()) {
                    check_divisions(next_keys.size() + 1);
                    found = known.emplace(both, static_cast<std::uint32_t>(next_keys.size())).first;
                    next_keys.push_back(group_keys[groups[row]]);
                    next_keys.back().push_back(texts[codes[row]]);
                }
                groups[row] = found->second;
            }
            group_keys = std::move(next_keys);
        }
        std::vector<std::size_t> counts(group_keys.size(), 0);
        for (const auto group : groups) {
            ++counts[group];
        }
        std::vector<runtime::Selection> rows(group_keys.size());
        for (std::size_t group = 0; group < rows.size(); ++group) {
            rows[group].reserve(counts[group]);
        }
        for (std::size_t row = 0; row < groups.size(); ++row) {
            rows[groups[row]].push_back(row);
        }
        for (std::size_t group = 0; group < rows.size(); ++group) {
            const auto [found, is_new] = divisions_.try_emplace(std::move(group_keys[group]));
            check_divisions(divisions_.size());
            auto& division = found->second;
            division.pending_rows += rows[group].size();
            division.pending.push_back({.table = table, .rows = std::move(rows[group])});
        }
    }

    /// The rows of `piece` without the `by` columns.
    [[nodiscard]] auto gather(const Piece& piece) const -> runtime::Table {
        runtime::Table out;
        const bool all = piece.rows.size() == piece.table->rows();
        for (const auto& entry : piece.table->columns) {
            if (std::ranges::find(by_, entry.name) != by_.end()) {
                continue;
            }
            if (all) {
                out.add_column_from(entry.name, entry);
                continue;
            }
            auto column = std::visit(
                [&]<typename C>(const C& values) -> runtime::ColumnValue {
                    if constexpr (std::is_same_v<C, ibex::Column<ibex::Categorical>>) {
                        ibex::Column<ibex::Categorical>::codes_storage codes;
                        codes.reserve(piece.rows.size());
                        for (const auto row : piece.rows) {
                            codes.push_back(values.code_at(row));
                        }
                        return C(values.dictionary_ptr(), values.index_ptr(), std::move(codes));
                    } else {
                        C some;
                        some.reserve(piece.rows.size());
                        for (const auto row : piece.rows) {
                            some.push_back(values[row]);
                        }
                        some.set_meta(values.meta());
                        return some;
                    }
                },
                *entry.column);
            if (!entry.validity.has_value()) {
                out.add_column(entry.name, std::move(column));
                continue;
            }
            runtime::ValidityBitmap validity(piece.rows.size(), true);
            for (std::size_t i = 0; i < piece.rows.size(); ++i) {
                if (!(*entry.validity)[piece.rows[i]]) {
                    validity.set(i, false);
                }
            }
            out.add_column(entry.name, std::move(column), std::move(validity));
        }
        // The `by` columns do not change within a folder, so the others keep the order.
        if (const auto& ordering = piece.table->ordering(); ordering.has_value()) {
            auto order = *ordering;
            std::erase_if(order, [&](const ir::OrderKey& key) {
                return std::ranges::find(by_, key.name) != by_.end();
            });
            if (!order.empty()) {
                out.set_properties(runtime::TableProperties::sorted_by(std::move(order)));
            }
        }
        return out;
    }

    void write_file(Division& division, const std::filesystem::path& file) const {
        Writer writer(dataset::detail::to_text(file), options_.compression, options_.level,
                      options_.group_rows, options_.statistics);
        for (auto& piece : division.pending) {
            writer.push(gather(piece));
            piece = {};
        }
        (void)writer.finish();
        division.written.push_back(file);
        division.pending.clear();
        division.pending_rows = 0;
    }

    /// Write one file for each division with rows.
    void write_pending() {
        std::vector<std::pair<Division*, std::filesystem::path>> small;
        // One file is encoded on all cores. Small ones are faster side by side.
        const std::size_t workers =
            runtime::on_worker_pool_thread()
                ? 1
                : std::min(runtime::compute_thread_count(), runtime::process_worker_pool().size());
        for (auto& [key, division] : divisions_) {
            if (division.pending_rows == 0) {
                continue;
            }
            auto file = stage_ / (std::to_string(files_++) + ".parquet");
            if (workers > 1 && division.pending_rows < pending_rows_ / workers) {
                small.emplace_back(&division, std::move(file));
            } else {
                write_file(division, file);
            }
        }
        if (!small.empty()) {
            std::atomic<std::size_t> next{0};
            std::vector<std::exception_ptr> errors(small.size());
            runtime::process_worker_pool()
                .submit(std::min(workers, small.size()),
                        [&](std::size_t) {
                            for (std::size_t i = next.fetch_add(1, std::memory_order_relaxed);
                                 i < small.size();
                                 i = next.fetch_add(1, std::memory_order_relaxed)) {
                                try {
                                    write_file(*small[i].first, small[i].second);
                                } catch (...) {
                                    errors[i] = std::current_exception();
                                }
                            }
                        })
                .wait();
            for (const auto& error : errors) {
                if (error != nullptr) {
                    std::rethrow_exception(error);
                }
            }
        }
        pending_rows_ = 0;
    }

    /// Move the files into place, and those they replace out of it.
    void publish() {
        std::vector<std::pair<std::filesystem::path, std::filesystem::path>> moves;
        for (std::size_t old = 0; old < existing_.size(); ++old) {
            Key key = existing_[old].key;
            for (std::size_t i = 0; i < key.size(); ++i) {
                // `month=01` holds what `month=1` does.
                if (const auto whole = key[i].has_value() && whole_[i]
                                           ? dataset::detail::as_int(*key[i])
                                           : std::nullopt;
                    whole.has_value()) {
                    key[i] = std::to_string(*whole);
                }
            }
            if (divisions_.contains(key)) {
                moves.emplace_back(existing_[old].path, stage_ / ("old-" + std::to_string(old)));
            }
        }
        std::set<std::filesystem::path> folders;
        for (const auto& [key, division] : divisions_) {
            auto folder = root_;
            for (std::size_t i = 0; i < by_.size(); ++i) {
                folder /= dataset::detail::to_path(dataset::folder_name(by_[i], key[i]));
            }
            std::filesystem::create_directories(folder);
            if (!folders.insert(std::filesystem::canonical(folder)).second) {
                throw std::runtime_error("parquet::write: '" + dataset::detail::to_text(folder) +
                                         "' is the folder of two values, because this file system "
                                         "does not tell upper from lower case");
            }
            for (std::size_t i = 0; i < division.written.size(); ++i) {
                auto number = std::to_string(i);
                number.insert(0, 4 - std::min<std::size_t>(4, number.size()), '0');
                moves.emplace_back(division.written[i], folder / ("part-" + number + ".parquet"));
            }
        }
        std::size_t moved = 0;
        try {
            for (; moved < moves.size(); ++moved) {
                std::filesystem::rename(moves[moved].first, moves[moved].second);
            }
        } catch (...) {
            while (moved > 0) {
                --moved;
                std::error_code ignored;
                std::filesystem::rename(moves[moved].second, moves[moved].first, ignored);
            }
            throw;
        }
    }

    std::vector<std::string> by_;
    std::vector<bool> whole_;  ///< which of `by_` are whole numbers
    FileOptions options_;
    std::filesystem::path root_;
    std::filesystem::path stage_;
    bool made_root_ = false;
    std::vector<ExistingFile> existing_;
    std::map<Key, Division> divisions_;
    std::size_t pending_rows_ = 0;
    std::size_t files_ = 0;
    std::int64_t rows_ = 0;
};

/// Whether `existing` asks to replace files. It only has a meaning with `by`.
inline auto replaces_existing(std::string_view existing, bool divided) -> bool {
    if (existing != "error" && existing != "replace") {
        throw std::invalid_argument("parquet::write: `existing` must be \"error\" or \"replace\"");
    }
    if (existing == "replace" && !divided) {
        throw std::invalid_argument(
            "parquet::write: `existing` is for a table divided with `by`. One file always "
            "replaces the one that is there");
    }
    return existing == "replace";
}

inline auto write(const runtime::Table& table, std::string_view path,
                  std::string_view compression = "zstd", int64_t level = 3,
                  int64_t row_group_size = 122880, bool statistics = true,
                  const ibex::Column<std::string>& by = {}, std::string_view existing = "error")
    -> int64_t {
    if (!std::in_range<int>(level)) {
        throw std::invalid_argument("parquet::write: compression level out of range");
    }
    const bool replace = replaces_existing(existing, !by.empty());
    if (!by.empty()) {
        std::vector<std::string> names;
        names.reserve(by.size());
        for (const auto name : by) {
            names.emplace_back(name);
        }
        DividedWriter writer(path, std::move(names), replace,
                             {.compression = std::string{compression},
                              .level = static_cast<int>(level),
                              .group_rows = row_group_size,
                              .statistics = statistics});
        writer.push(table);
        return writer.finish();
    }
    Writer writer(path, compression, static_cast<int>(level), row_group_size, statistics);
    writer.push(table);
    return writer.finish();
}

}  // namespace ibex::ext::parquet
