// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <string_view>

namespace ibex::ir {

/// The accessors of a fitted model that give a table (`coef(m)`, `model_summary(m)`,
/// ...), under either name.
[[nodiscard]] constexpr auto is_model_table_accessor(std::string_view callee) -> bool {
    return callee == "coef" || callee == "model_coef" || callee == "summary" ||
           callee == "model_summary" || callee == "fitted" || callee == "model_fitted" ||
           callee == "residuals" || callee == "model_residuals" || callee == "importance" ||
           callee == "model_importance" || callee == "model_stats";
}

/// The accessor that gives a scalar (`r_squared(m)`), under either name.
[[nodiscard]] constexpr auto is_model_scalar_accessor(std::string_view callee) -> bool {
    return callee == "r_squared" || callee == "model_r_squared";
}

/// The scoring of new rows (`predict(m, newdata)`), under either name.
[[nodiscard]] constexpr auto is_model_predict(std::string_view callee) -> bool {
    return callee == "predict" || callee == "model_predict";
}

/// A column of the tables a fitted model gives.
[[nodiscard]] constexpr auto is_model_output_column(std::string_view name) -> bool {
    return name == "term" || name == "estimate" || name == "std_error" || name == "t_stat" ||
           name == "p_value" || name == "fitted" || name == "residual" || name == "prediction" ||
           name == "r_squared" || name == "adj_r_squared" || name == "n_obs" || name == "n_params";
}

/// Any call that reads a fitted model.
[[nodiscard]] constexpr auto is_model_call(std::string_view callee) -> bool {
    return is_model_table_accessor(callee) || is_model_scalar_accessor(callee) ||
           is_model_predict(callee);
}

}  // namespace ibex::ir
