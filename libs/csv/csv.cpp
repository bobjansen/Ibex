// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

// Ibex plugin entry point for csv.hpp.
//
// Build as a shared library alongside csv.hpp and place it in a directory
// on IBEX_LIBRARY_PATH so the Ibex REPL can load it automatically when a
// script declares:
//
//   import "csv";   // csv.ibex: csv::read(path, nulls = [], ...), csv::write

#include "csv.hpp"

#include <ibex/core/time_zone.hpp>
#include <ibex/runtime/dataset_paths.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/lazy_table.hpp>
#include <ibex/runtime/operator.hpp>

#include <cstddef>
#include <cstdint>
#include <exception>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace csv_detail = ibex::csv::detail;

namespace {

/// Chunk size for the streaming csv reader. 65536 rows keeps a typical
/// column payload (a handful of int64/double/categorical columns) inside
/// L2 cache on current x86-64 parts.
constexpr std::size_t kChunkedCsvRowsPerChunk = 65536;

/// `csv::read`'s arguments, in declaration order: path, nulls, delimiter,
/// has_header, schema. A call may pass a prefix: the REPL and the interpreter
/// bind every default, but a host calling the plugin directly need not.
struct CsvReadArgs {
    std::string path;
    csv_detail::CsvReadOptions options;
    /// The call gave every argument, and `nulls` was empty.
    bool all_given = false;
    bool no_nulls = true;
    bool has_schema = false;
};

auto csv_read_args(const ibex::runtime::ExternArgs& args)
    -> std::expected<CsvReadArgs, std::string> {
    if (args.empty() || args.size() > 5) {
        return std::unexpected("csv::read() expects 1 to 5 arguments");
    }
    CsvReadArgs out;
    // NOLINTNEXTLINE(readability-container-data-pointer) // Consistency
    const auto* path = std::get_if<std::string>(&args[0]);
    if (path == nullptr) {
        return std::unexpected("csv::read() expects a string path");
    }
    out.path = *path;
    if (args.size() > 1) {
        auto nulls = args.column_as<std::string>(1);
        if (!nulls.has_value()) {
            return std::unexpected(
                "csv::read(): nulls must be a Series<String> list, such as "
                "[\"<empty>\", \"NA\"]");
        }
        out.options = csv_detail::csv_null_options(**nulls);
        out.no_nulls = (*nulls)->empty();
    }
    try {
        if (args.size() > 2) {
            const auto* delimiter = std::get_if<std::string>(&args[2]);
            if (delimiter == nullptr) {
                return std::unexpected("csv::read(): delimiter must be a string");
            }
            out.options.delimiter = csv_detail::csv_parse_delimiter(*delimiter);
        }
        if (args.size() > 3) {
            const auto* has_header = std::get_if<bool>(&args[3]);
            if (has_header == nullptr) {
                return std::unexpected("csv::read(): has_header must be a Bool");
            }
            out.options.has_header = *has_header;
        }
        if (args.size() > 4) {
            const auto* schema = std::get_if<std::string>(&args[4]);
            if (schema == nullptr) {
                return std::unexpected("csv::read(): schema must be a string");
            }
            out.options.schema = csv_detail::csv_parse_schema(*schema);
            out.has_schema = !schema->empty();
        }
    } catch (const std::exception& e) {
        return std::unexpected(std::string(e.what()));
    }
    out.all_given = args.size() == 5;
    return out;
}

/// An OperatorPtr when the call fits the chunked fast path: every argument
/// given, has_header=false, no nulls, and a schema that types every column.
/// std::nullopt otherwise, so the caller falls back to the eager reader.
auto try_make_chunked_csv_source(const CsvReadArgs& read)
    -> std::optional<std::expected<ibex::runtime::OperatorPtr, std::string>> {
    if (!read.all_given || read.options.has_header || !read.no_nulls || !read.has_schema ||
        ibex::dataset::is_dataset(read.path)) {
        return std::nullopt;
    }
    const auto& hint = read.options.schema;
    std::vector<std::string> col_names;
    std::vector<csv_detail::CsvColumnKind> col_kinds;
    std::vector<ibex::ColumnMeta> col_metas;
    col_names.reserve(hint.entries.size());
    col_kinds.reserve(hint.entries.size());
    col_metas.reserve(hint.entries.size());
    for (std::size_t i = 0; i < hint.entries.size(); ++i) {
        const auto& entry = hint.entries[i];
        if (entry.kind == csv_detail::CsvColumnKind::Infer) {
            return std::nullopt;
        }
        col_names.push_back(entry.name.value_or("col" + std::to_string(i + 1)));
        col_kinds.push_back(entry.kind);
        col_metas.push_back(entry.meta);
    }
    try {
        auto op = std::make_unique<csv_detail::ChunkedCsvSourceOperator>(
            read.path, std::move(col_names), std::move(col_kinds), read.options.delimiter,
            kChunkedCsvRowsPerChunk, std::move(col_metas));
        return std::expected<ibex::runtime::OperatorPtr, std::string>{std::move(op)};
    } catch (const std::exception& e) {
        return std::expected<ibex::runtime::OperatorPtr, std::string>{
            std::unexpected(std::string(e.what()))};
    }
}

}  // namespace

extern "C" IBEX_PLUGIN_EXPORT void ibex_register(ibex::runtime::ExternRegistry* registry) {
    registry->register_table(
        "csv::read",
        [](const ibex::runtime::ExternArgs& args)
            -> std::expected<ibex::runtime::ExternValue, std::string> {
            auto read = csv_read_args(args);
            if (!read.has_value()) {
                return std::unexpected(std::move(read.error()));
            }
            try {
                return ibex::runtime::ExternValue{
                    csv_detail::read_csv_with_options(read->path, read->options)};
            } catch (const std::exception& e) {
                return std::unexpected(std::string(e.what()));
            }
        });

    // Lazy only with a schema that declares every column; any other call
    // declines (a null handle) and the eager `csv::read` above runs. See
    // "Lazy read with a declared schema" in csv.hpp.
    registry->register_lazy_table("csv::read",
                                  [](const ibex::runtime::ExternArgs& args)
                                      -> std::expected<ibex::runtime::LazyTablePtr, std::string> {
                                      auto read = csv_read_args(args);
                                      if (!read.has_value()) {
                                          // Reported by the eager call, which runs instead.
                                          return ibex::runtime::LazyTablePtr{};
                                      }
                                      if (!read->all_given || !read->has_schema) {
                                          return ibex::runtime::LazyTablePtr{};
                                      }
                                      try {
                                          return csv_detail::csv_lazy_read(read->path,
                                                                           read->options);
                                      } catch (const std::exception& e) {
                                          return std::unexpected(std::string(e.what()));
                                      }
                                  });

    registry->register_chunked_table(
        "csv::read",
        [](const ibex::runtime::ExternArgs& args)
            -> std::expected<ibex::runtime::OperatorPtr, std::string> {
            auto read = csv_read_args(args);
            if (!read.has_value()) {
                return std::unexpected(std::move(read.error()));
            }
            auto maybe_op = try_make_chunked_csv_source(*read);
            if (!maybe_op.has_value()) {
                return std::unexpected(
                    "csv::read chunked path requires 5 args with has_header=false, no "
                    "nulls, and fully typed schema");
            }
            return std::move(*maybe_op);
        });

    registry->register_scalar_table_consumer(
        "csv::write", ibex::runtime::ScalarKind::Int,
        [](const ibex::runtime::Table& table, const ibex::runtime::ExternArgs& args)
            -> std::expected<ibex::runtime::ExternValue, std::string> {
            if (args.size() != 1) {
                return std::unexpected(
                    "csv::write(df, path) expects exactly 1 scalar argument (path)");
            }
            const auto* path = std::get_if<std::string>(&args.front());
            if (path == nullptr) {
                return std::unexpected("csv::write(df, path) expects a string path");
            }
            try {
                std::int64_t rows = ibex::ext::csv::write(table, *path);
                return ibex::runtime::ExternValue{ibex::runtime::ScalarValue{rows}};
            } catch (const std::exception& e) {
                return std::unexpected(std::string(e.what()));
            }
        });
}
