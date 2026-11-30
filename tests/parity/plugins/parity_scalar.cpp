// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (C) 2026 Bob Jansen

// The interpreter's side of parity_scalar.hpp: each header function registered
// as a scalar extern, so the parity suite compares the interpreter and a
// transpiled program calling the same C++.

#include "parity_scalar.hpp"

#include <ibex/core/scalar_value.hpp>
#include <ibex/runtime/extern_registry.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <string>

namespace {

using ibex::runtime::ExternArgs;
using ibex::runtime::ExternValue;
using Result = std::expected<ExternValue, std::string>;

}  // namespace

extern "C" IBEX_PLUGIN_EXPORT void ibex_register(ibex::runtime::ExternRegistry* registry) {
    namespace p = ibex::ext::pscalar;
    registry->register_scalar(
        "pscalar::scale", ibex::ScalarKind::Double, [](const ExternArgs& args) -> Result {
            return ExternValue{ibex::runtime::ScalarValue{
                p::scale(std::get<double>(args.at(0)), std::get<double>(args.at(1)))}};
        });
    registry->register_scalar(
        "pscalar::label", ibex::ScalarKind::String, [](const ExternArgs& args) -> Result {
            return ExternValue{ibex::runtime::ScalarValue{
                p::label(std::get<std::string>(args.at(0)), std::get<std::int64_t>(args.at(1)))}};
        });
    registry->register_scalar(
        "pscalar::is_even", ibex::ScalarKind::Bool, [](const ExternArgs& args) -> Result {
            return ExternValue{
                ibex::runtime::ScalarValue{p::is_even(std::get<std::int64_t>(args.at(0)))}};
        });
    registry->register_scalar(
        "pscalar::joined", ibex::ScalarKind::String, [](const ExternArgs& args) -> Result {
            auto parts = args.column_as<std::string>(0);
            if (!parts.has_value()) {
                return std::unexpected("pscalar::joined: " + parts.error());
            }
            return ExternValue{
                ibex::runtime::ScalarValue{p::joined(**parts, std::get<std::string>(args.at(1)))}};
        });
    registry->register_table("pscalar::table_of", [](const ExternArgs& args) -> Result {
        auto values = args.column_as<std::int64_t>(0);
        if (!values.has_value()) {
            return std::unexpected("pscalar::table_of: " + values.error());
        }
        return ExternValue{p::table_of(**values, std::get<std::int64_t>(args.at(1)))};
    });
    // Column functions: null rows of an argument are null rows of the result,
    // which is what a transpiled program's generated wrapper does too.
    registry->register_column(
        "pscalar::clip", ibex::ScalarKind::Double,
        [](const ExternArgs& args,
           std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            auto x = args.column_as<double>(0);
            if (!x.has_value()) {
                return std::unexpected("pscalar::clip: " + x.error());
            }
            return ibex::runtime::ExternColumn{
                .column = p::clip(**x, std::get<double>(args.at(1)), std::get<double>(args.at(2))),
                .validity = args.columns_validity(rows)};
        });
    registry->register_column(
        "pscalar::str_len", ibex::ScalarKind::Int,
        [](const ExternArgs& args,
           std::size_t rows) -> std::expected<ibex::runtime::ExternColumn, std::string> {
            auto s = args.column_as<std::string>(0);
            if (!s.has_value()) {
                return std::unexpected("pscalar::str_len: " + s.error());
            }
            return ibex::runtime::ExternColumn{.column = p::str_len(**s),
                                               .validity = args.columns_validity(rows)};
        });
    registry->register_scalar(
        "pscalar::half_or_null", ibex::ScalarKind::Int, [](const ExternArgs& args) -> Result {
            const auto half = p::half_or_null(std::get<std::int64_t>(args.at(0)));
            if (!half.has_value()) {
                return ExternValue{
                    ibex::runtime::ScalarValue{ibex::NullScalar{ibex::ScalarKind::Int}}};
            }
            return ExternValue{ibex::runtime::ScalarValue{*half}};
        });
}
