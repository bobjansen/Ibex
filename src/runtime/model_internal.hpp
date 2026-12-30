// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>

#include <expected>
#include <string>
#include <vector>

namespace ibex::runtime {

[[nodiscard]] auto fit_model(const Table& input, const ir::ModelFormula& written,
                             const std::string& method,
                             const std::vector<ir::ModelParamSpec>& params,
                             const std::vector<ir::ColumnRef>& group_by,
                             const ScalarRegistry* scalars, const ExternRegistry* externs,
                             const ExecutionContext& exec)
    -> std::expected<ModelResult, std::string>;

}  // namespace ibex::runtime
