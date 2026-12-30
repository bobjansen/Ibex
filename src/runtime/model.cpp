// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/safe_arith.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "execution_scope.hpp"
#include "interpreter_internal.hpp"
#include "model_internal.hpp"
#include "reshape_internal.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime {

namespace {

/// Continued fraction for the regularized incomplete beta function (modified
/// Lentz; converges fast for x < (a + 1) / (a + b + 2), which `incomplete_beta`
/// arranges by symmetry).
auto incomplete_beta_fraction(double a, double b, double x) -> double {
    constexpr double kTiny = 1e-300;
    constexpr double kEpsilon = 1e-15;
    constexpr int kMaxIterations = 500;
    const double qab = a + b;
    const double qap = a + 1.0;
    const double qam = a - 1.0;
    double c = 1.0;
    double d = 1.0 - ((qab * x) / qap);
    d = std::abs(d) < kTiny ? kTiny : d;
    d = 1.0 / d;
    double h = d;
    for (int m = 1; m <= kMaxIterations; ++m) {
        const auto dm = static_cast<double>(m);
        const double m2 = 2.0 * dm;
        double aa = dm * (b - dm) * x / ((qam + m2) * (a + m2));
        d = 1.0 + (aa * d);
        d = std::abs(d) < kTiny ? kTiny : d;
        c = 1.0 + (aa / c);
        c = std::abs(c) < kTiny ? kTiny : c;
        d = 1.0 / d;
        h *= d * c;
        aa = -(a + dm) * (qab + dm) * x / ((a + m2) * (qap + m2));
        d = 1.0 + (aa * d);
        d = std::abs(d) < kTiny ? kTiny : d;
        c = 1.0 + (aa / c);
        c = std::abs(c) < kTiny ? kTiny : c;
        d = 1.0 / d;
        const double delta = d * c;
        h *= delta;
        if (std::abs(delta - 1.0) < kEpsilon) {
            break;
        }
    }
    return h;
}

/// The regularized incomplete beta function I_x(a, b), for 0 <= x <= 1.
auto incomplete_beta(double a, double b, double x) -> double {
    if (x <= 0.0) {
        return 0.0;
    }
    if (x >= 1.0) {
        return 1.0;
    }
    const double log_front = std::lgamma(a + b) - std::lgamma(a) - std::lgamma(b) +
                             (a * std::log(x)) + (b * std::log1p(-x));
    const double front = std::exp(log_front);
    if (x < (a + 1.0) / (a + b + 2.0)) {
        return front * incomplete_beta_fraction(a, b, x) / a;
    }
    return 1.0 - ((front * incomplete_beta_fraction(b, a, 1.0 - x)) / b);
}

/// P(|T| > |t|) for Student's t with `df` degrees of freedom: the two-sided p-value
/// of a coefficient's t statistic. With no residual degrees of freedom there is no
/// distribution to ask, so the p-value is NaN rather than a number that looks real.
auto two_sided_t_p_value(double t, double df) -> double {
    if (!(df > 0.0)) {
        return std::numeric_limits<double>::quiet_NaN();
    }
    if (t == 0.0) {
        return 1.0;
    }
    return incomplete_beta(df / 2.0, 0.5, df / (df + (t * t)));
}

/// A column the formula reads: numbers, or the text of a String column.
struct FormulaColumn {
    std::string name;
    std::vector<double> values;
    const Column<std::string>* text = nullptr;
};

/// The columns of a formula over one table, each read once, and its terms as
/// positions in `columns`: one for a predictor, several for an interaction.
struct FormulaColumns {
    std::vector<FormulaColumn> columns;
    std::vector<std::vector<std::size_t>> terms;
    /// For each row, whether every column the fit reads has a value there.
    std::vector<bool> complete;
};

/// The design matrix over some rows, column by column.
struct Design {
    std::vector<std::string> names;
    std::vector<std::vector<double>> x;
};

/// The values of numeric column `entry`; none when it is not numeric.
auto numeric_values(const ColumnEntry& entry) -> std::optional<std::vector<double>> {
    return std::visit(
        [](const auto& column) -> std::optional<std::vector<double>> {
            using T = std::decay_t<decltype(column)>;
            if constexpr (std::is_same_v<T, Column<double>> ||
                          std::is_same_v<T, Column<std::int64_t>>) {
                std::vector<double> values(column.size());
                for (std::size_t i = 0; i < values.size(); ++i) {
                    values[i] = static_cast<double>(column[i]);
                }
                return values;
            } else {
                return std::nullopt;
            }
        },
        *entry.column);
}

void drop_null_rows(const ColumnEntry& entry, std::vector<bool>& complete) {
    if (!entry.validity.has_value()) {
        return;
    }
    for (std::size_t i = 0; i < complete.size(); ++i) {
        complete[i] = complete[i] && (*entry.validity)[i];
    }
}

/// `formula` with `.` written out: every column of `input` that is neither the
/// response, a key of `by`, nor a predictor of its own. New rows are then read by the names
/// the model was fitted on, whatever other columns they have.
auto expand_dot(const Table& input, const ir::ModelFormula& formula,
                const std::vector<ir::ColumnRef>& keys) -> ir::ModelFormula {
    ir::ModelFormula out = formula;
    out.terms.clear();
    const auto is_term = [&](const std::string& name) {
        return std::ranges::any_of(formula.terms, [&](const ir::ModelTerm& term) {
            return !term.is_dot && term.columns.size() == 1 && term.columns.front() == name;
        });
    };
    for (const auto& term : formula.terms) {
        if (!term.is_dot) {
            out.terms.push_back(term);
            continue;
        }
        for (const auto& entry : input.columns) {
            if (entry.name != formula.response && !is_term(entry.name) &&
                !std::ranges::contains(keys, entry.name, &ir::ColumnRef::name)) {
                out.terms.push_back(ir::ModelTerm{.columns = {entry.name}, .is_dot = false});
            }
        }
    }
    return out;
}

/// Read the predictors of `formula` (`expand_dot`) from `input`.
auto read_predictors(const Table& input, const ir::ModelFormula& formula)
    -> std::expected<FormulaColumns, std::string> {
    FormulaColumns out;
    out.complete.assign(input.rows(), true);
    robin_hood::unordered_map<std::string, std::size_t> seen;
    for (const auto& term : formula.terms) {
        std::vector<std::size_t> positions;
        positions.reserve(term.columns.size());
        for (const auto& name : term.columns) {
            auto it = seen.find(name);
            if (it == seen.end()) {
                const auto* entry = input.find_entry(name);
                if (entry == nullptr) {
                    return std::unexpected("model: column not found: " + name);
                }
                FormulaColumn column{.name = name, .values = {}, .text = nullptr};
                if (auto values = numeric_values(*entry)) {
                    column.values = std::move(*values);
                } else {
                    column.text = std::get_if<Column<std::string>>(entry->column.get());
                    if (column.text == nullptr && term.columns.size() == 1) {
                        return std::unexpected("model: column '" + name +
                                               "' has unsupported type for model matrix");
                    }
                }
                drop_null_rows(*entry, out.complete);
                it = seen.emplace(name, out.columns.size()).first;
                out.columns.push_back(std::move(column));
            }
            const auto& column = out.columns[it->second];
            if (term.columns.size() > 1 &&
                (column.text != nullptr || column.values.size() != input.rows())) {
                return std::unexpected("model: interaction term requires numeric columns, '" +
                                       name + "' is not numeric");
            }
            positions.push_back(it->second);
        }
        out.terms.push_back(std::move(positions));
    }
    if (out.terms.empty() && !formula.has_intercept) {
        return std::unexpected("model: design matrix has no columns");
    }
    return out;
}

/// The values of a String column over `rows`, in order of first appearance.
auto text_levels(const Column<std::string>& text, std::span<const std::size_t> rows)
    -> std::vector<std::string> {
    std::vector<std::string> levels;
    for (const std::size_t row : rows) {
        const std::string_view value = text[row];
        if (std::ranges::find(levels, value) == levels.end()) {
            levels.emplace_back(value);
        }
    }
    return levels;
}

/// The design matrix of `rows`. A String column becomes one 0/1 column per
/// level, without the first when there is an intercept. `levels` holds those a
/// model was fitted with and gets the ones it lacks: the columns of new rows
/// are those of the fit, not of whichever values the new rows happen to have.
auto build_design(const FormulaColumns& columns, bool has_intercept,
                  std::span<const std::size_t> rows, ModelLevels& levels) -> Design {
    Design out;
    const std::size_t n = rows.size();
    if (has_intercept) {
        out.names.emplace_back("(intercept)");
        out.x.emplace_back(n, 1.0);
    }
    for (const auto& term : columns.terms) {
        const auto& first = columns.columns[term.front()];
        if (first.text != nullptr) {
            auto it = levels.find(first.name);
            if (it == levels.end()) {
                it = levels.emplace(first.name, text_levels(*first.text, rows)).first;
            }
            for (std::size_t level = has_intercept ? 1 : 0; level < it->second.size(); ++level) {
                std::vector<double> dummy(n);
                for (std::size_t i = 0; i < n; ++i) {
                    dummy[i] =
                        std::string_view((*first.text)[rows[i]]) == it->second[level] ? 1.0 : 0.0;
                }
                out.names.push_back(first.name + "_" + it->second[level]);
                out.x.push_back(std::move(dummy));
            }
            continue;
        }
        std::string name;
        std::vector<double> product(n, 1.0);
        for (const std::size_t position : term) {
            const auto& column = columns.columns[position];
            name += (name.empty() ? "" : ":") + column.name;
            for (std::size_t i = 0; i < n; ++i) {
                product[i] *= column.values[rows[i]];
            }
        }
        out.names.push_back(std::move(name));
        out.x.push_back(std::move(product));
    }
    return out;
}

/// Read numeric column `name`, whose nulls leave their rows out of the fit.
auto read_numeric(const Table& input, const std::string& name, std::string_view what,
                  std::vector<bool>& complete) -> std::expected<std::vector<double>, std::string> {
    const auto* entry = input.find_entry(name);
    if (entry == nullptr) {
        return std::unexpected("model: " + std::string(what) + " column not found: " + name);
    }
    auto values = numeric_values(*entry);
    if (!values) {
        return std::unexpected("model: " + std::string(what) + " column '" + name +
                               "' must be numeric");
    }
    drop_null_rows(*entry, complete);
    return std::move(*values);
}

auto at_rows(const std::vector<double>& values, std::span<const std::size_t> rows)
    -> std::vector<double> {
    std::vector<double> out(rows.size());
    for (std::size_t i = 0; i < rows.size(); ++i) {
        out[i] = values[rows[i]];
    }
    return out;
}

auto complete_rows(const std::vector<bool>& complete) -> std::vector<std::size_t> {
    std::vector<std::size_t> rows;
    rows.reserve(complete.size());
    for (std::size_t row = 0; row < complete.size(); ++row) {
        if (complete[row]) {
            rows.push_back(row);
        }
    }
    return rows;
}

/// `table`, with a row for each of `rows`, over all `total` rows: null in the
/// others, which a null kept out of the fit.
auto spread(Table table, std::span<const std::size_t> rows, std::size_t total) -> Table {
    if (rows.size() == total || table.rows() != rows.size()) {
        return table;
    }
    constexpr auto kNone = std::numeric_limits<std::size_t>::max();
    std::vector<std::size_t> from(total, kNone);
    for (std::size_t i = 0; i < rows.size(); ++i) {
        from[rows[i]] = i;
    }
    Table out;
    for (const auto& entry : table.columns) {
        auto [column, validity] = gather_entry_with_nulls(entry, from.data(), total, kNone);
        if (validity.has_value()) {
            out.add_column(entry.name, std::move(column), std::move(*validity));
        } else {
            out.add_column(entry.name, std::move(column));
        }
    }
    return out;
}

auto solve_spd(const std::vector<std::vector<double>>& a, const std::vector<double>& b)
    -> std::expected<std::vector<double>, std::string> {
    const std::size_t p = a.size();

    std::vector<std::vector<double>> l(p, std::vector<double>(p, 0.0));
    for (std::size_t j = 0; j < p; ++j) {
        double sum = 0.0;
        for (std::size_t k = 0; k < j; ++k) {
            sum += l[j][k] * l[j][k];
        }
        const double diag = a[j][j] - sum;
        // What is left of a column once the ones before it are taken out. Rounding
        // leaves a little of a constant or repeated column, and dividing by that
        // gives an estimate made of nothing else.
        if (!(diag > a[j][j] * 1e-13)) {
            return std::unexpected(
                "model: design matrix is rank-deficient (not positive definite)");
        }
        l[j][j] = std::sqrt(diag);
        for (std::size_t i = j + 1; i < p; ++i) {
            double s = 0.0;
            for (std::size_t k = 0; k < j; ++k) {
                s += l[i][k] * l[j][k];
            }
            l[i][j] = (a[j][i] - s) / l[j][j];
        }
    }

    std::vector<double> z(p);
    for (std::size_t i = 0; i < p; ++i) {
        double s = 0.0;
        for (std::size_t k = 0; k < i; ++k) {
            s += l[i][k] * z[k];
        }
        z[i] = (b[i] - s) / l[i][i];
    }

    std::vector<double> x(p);
    for (std::size_t i = p; i-- > 0;) {
        double s = 0.0;
        for (std::size_t k = i + 1; k < p; ++k) {
            s += l[k][i] * x[k];
        }
        x[i] = (z[i] - s) / l[i][i];
    }
    return x;
}

/// X'WX and X'Wy, without weights when `w` is null.
auto normal_equations(const std::vector<std::vector<double>>& x, const std::vector<double>& y,
                      const std::vector<double>* w)
    -> std::pair<std::vector<std::vector<double>>, std::vector<double>> {
    const auto p = x.size();
    const auto n = y.size();
    std::vector<std::vector<double>> xtx(p, std::vector<double>(p, 0.0));
    std::vector<double> xty(p, 0.0);
    std::vector<double> weighted;
    for (std::size_t a = 0; a < p; ++a) {
        const std::vector<double>* left = &x[a];
        if (w != nullptr) {
            weighted.resize(n);
            for (std::size_t i = 0; i < n; ++i) {
                weighted[i] = (*w)[i] * x[a][i];
            }
            left = &weighted;
        }
        for (std::size_t b = a; b < p; ++b) {
            double s = 0.0;
            for (std::size_t i = 0; i < n; ++i) {
                s += (*left)[i] * x[b][i];
            }
            xtx[a][b] = s;
            xtx[b][a] = s;
        }
        for (std::size_t i = 0; i < n; ++i) {
            xty[a] += (*left)[i] * y[i];
        }
    }
    return {std::move(xtx), std::move(xty)};
}

struct LinearFit {
    std::vector<double> beta;
    std::vector<double> std_error;
    std::vector<double> fitted;
    double r_squared = 0.0;
    double adj_r_squared = 0.0;
    std::size_t n_obs = 0;
};

/// Least squares of `y` on the design, weighted by `w` when given, with
/// `lambda` added on the diagonal for every column but the intercept.
auto fit_linear(const Design& design, bool has_intercept, const std::vector<double>& y,
                const std::vector<double>* w, double lambda)
    -> std::expected<LinearFit, std::string> {
    const auto& x = design.x;
    const std::size_t p = x.size();
    LinearFit fit;
    // A row of weight zero is not an observation.
    fit.n_obs =
        w == nullptr ? y.size() : y.size() - static_cast<std::size_t>(std::ranges::count(*w, 0.0));
    const std::size_t n = fit.n_obs;
    if (n <= p) {
        return std::unexpected("model: need more observations (" + std::to_string(n) +
                               ") than parameters (" + std::to_string(p) + ")");
    }

    auto [xtx, xty] = normal_equations(x, y, w);
    auto penalized = xtx;
    for (std::size_t j = has_intercept ? 1 : 0; j < p; ++j) {
        penalized[j][j] += lambda;
    }
    auto beta = solve_spd(penalized, xty);
    if (!beta) {
        return std::unexpected(std::move(beta.error()));
    }
    fit.beta = std::move(*beta);

    const auto weight = [&](std::size_t i) { return w == nullptr ? 1.0 : (*w)[i]; };
    double total_weight = 0.0;
    double y_mean = 0.0;
    for (std::size_t i = 0; i < y.size(); ++i) {
        total_weight += weight(i);
        y_mean += weight(i) * y[i];
    }
    y_mean /= total_weight;
    fit.fitted.assign(y.size(), 0.0);
    double ss_tot = 0.0;
    double ss_res = 0.0;
    for (std::size_t i = 0; i < y.size(); ++i) {
        for (std::size_t j = 0; j < p; ++j) {
            fit.fitted[i] += x[j][i] * fit.beta[j];
        }
        const double residual = y[i] - fit.fitted[i];
        ss_tot += weight(i) * (y[i] - y_mean) * (y[i] - y_mean);
        ss_res += weight(i) * residual * residual;
    }
    const double sigma2 = ss_res / static_cast<double>(n - p);
    if (ss_tot > 0.0) {
        fit.r_squared = 1.0 - (ss_res / ss_tot);
        fit.adj_r_squared = 1.0 - (sigma2 / (ss_tot / static_cast<double>(n - 1)));
    }

    fit.std_error.assign(p, 0.0);
    for (std::size_t j = 0; j < p; ++j) {
        std::vector<double> unit(p, 0.0);
        unit[j] = 1.0;
        if (auto inverse_column = solve_spd(xtx, unit)) {
            fit.std_error[j] = std::sqrt(sigma2 * (*inverse_column)[j]);
        }
    }
    return fit;
}

struct CoefficientStat {
    double t = 0.0;
    double p_value = 0.0;
};

auto coefficient_stat(const LinearFit& fit, std::size_t j) -> CoefficientStat {
    const double t = (fit.std_error[j] > 0.0) ? fit.beta[j] / fit.std_error[j] : 0.0;
    // Student's t with the residual degrees of freedom, as every regression
    // summary reports it. (This was `2 * erfc(|t| / sqrt 2)`: a normal tail
    // with a spurious factor of two, so a p-value could exceed 1.)
    return {.t = t,
            .p_value = two_sided_t_p_value(t, static_cast<double>(fit.n_obs - fit.beta.size()))};
}

/// X · beta.
auto apply_estimates(const Design& design, std::span<const double> estimates)
    -> std::vector<double> {
    std::vector<double> out(design.x.empty() ? 0 : design.x.front().size(), 0.0);
    for (std::size_t j = 0; j < design.x.size(); ++j) {
        for (std::size_t i = 0; i < out.size(); ++i) {
            out[i] += design.x[j][i] * estimates[j];
        }
    }
    return out;
}

/// The text column whose value in `row` is none of the `levels` of a fit.
auto unseen_level(const FormulaColumns& columns, const ModelLevels& levels, std::size_t row)
    -> const FormulaColumn* {
    for (const auto& column : columns.columns) {
        const auto it = levels.find(column.name);
        if (column.text == nullptr || it == levels.end()) {
            continue;
        }
        const std::string_view value = (*column.text)[row];
        if (std::ranges::find(it->second, value) == it->second.end()) {
            return &column;
        }
    }
    return nullptr;
}

/// The model of a linear fit over `rows` of the `total` rows of the input.
auto linear_model(const Design& design, LinearFit fit, const std::vector<double>& y,
                  std::span<const std::size_t> rows, std::size_t total) -> ModelResult {
    const std::size_t p = design.names.size();
    Column<std::string> term;
    Column<double> t_stat;
    Column<double> p_value;
    for (std::size_t j = 0; j < p; ++j) {
        term.push_back(design.names[j]);
        const auto stat = coefficient_stat(fit, j);
        t_stat.push_back(stat.t);
        p_value.push_back(stat.p_value);
    }
    std::vector<double> residual(y.size());
    for (std::size_t i = 0; i < y.size(); ++i) {
        residual[i] = y[i] - fit.fitted[i];
    }

    ModelResult out;
    out.coefficients.add_column("term", term);
    out.coefficients.add_column("estimate", Column<double>(fit.beta));
    out.summary.add_column("term", std::move(term));
    out.summary.add_column("estimate", Column<double>(std::move(fit.beta)));
    out.summary.add_column("std_error", Column<double>(std::move(fit.std_error)));
    out.summary.add_column("t_stat", std::move(t_stat));
    out.summary.add_column("p_value", std::move(p_value));
    Table fitted;
    fitted.add_column("fitted", Column<double>(std::move(fit.fitted)));
    out.fitted_values = spread(std::move(fitted), rows, total);
    Table residuals;
    residuals.add_column("residual", Column<double>(std::move(residual)));
    out.residuals = spread(std::move(residuals), rows, total);
    out.r_squared = fit.r_squared;
    out.adj_r_squared = fit.adj_r_squared;
    out.n_obs = fit.n_obs;
    out.n_params = p;
    return out;
}

// Assembles a ModelResult from a model plugin's FittedModel. The plugin returns
// in-sample predictions, feature importances, and an opaque native handle; the
// runtime derives residuals and R² from the predictions and the response. Unlike
// a linear model there are no coefficients: predictions come straight from the
// trained model.
auto plugin_model(FittedModel fitted, std::size_t n_params, const std::vector<double>* y,
                  std::span<const std::size_t> rows, std::size_t total, const std::string& method)
    -> std::expected<ModelResult, std::string> {
    ModelResult out;
    // The fitted output may be a single column (regression/cluster id) or
    // several (e.g. a PCA projection), so size is taken from the table itself.
    out.n_obs = fitted.fitted.rows();
    out.n_params = n_params;

    // Residuals and R² only make sense for supervised methods. Unsupervised /
    // transform methods (kmeans, pca) leave them empty/zero, and may return a
    // multi-column fitted table. A supervised method must return a single
    // 'fitted' Float64 column so residuals can be computed.
    if (y != nullptr) {
        const auto* fitted_col = std::get_if<Column<double>>(fitted.fitted.find("fitted"));
        if (fitted_col == nullptr) {
            return std::unexpected(
                "model (" + method +
                "): a supervised plugin must return a single 'fitted' Float64 column");
        }
        if (fitted_col->size() != y->size()) {
            return std::unexpected("model (" + method +
                                   "): plugin returned wrong number of fitted values");
        }
        const std::size_t n = y->size();
        std::vector<double> resid(n, 0.0);
        double y_mean = 0.0;
        for (const double v : *y) {
            y_mean += v;
        }
        y_mean /= (n > 0) ? static_cast<double>(n) : 1.0;
        double ss_tot = 0.0;
        double ss_res = 0.0;
        for (std::size_t i = 0; i < n; ++i) {
            resid[i] = (*y)[i] - (*fitted_col)[i];
            ss_tot += ((*y)[i] - y_mean) * ((*y)[i] - y_mean);
            ss_res += resid[i] * resid[i];
        }
        out.r_squared = (ss_tot > 0.0) ? 1.0 - (ss_res / ss_tot) : 0.0;
        Table residuals;
        residuals.add_column("residual", Column<double>(std::move(resid)));
        out.residuals = spread(std::move(residuals), rows, total);
    }
    out.fitted_values = spread(std::move(fitted.fitted), rows, total);
    out.summary = std::move(fitted.summary);
    out.importance = std::move(fitted.importance);
    out.native = std::move(fitted.native);
    return out;
}

auto promote_numeric_scalar(const ScalarValue& value) -> std::optional<double> {
    if (const auto* dv = std::get_if<double>(&value)) {
        return *dv;
    }
    if (const auto* iv = std::get_if<std::int64_t>(&value)) {
        return static_cast<double>(*iv);
    }
    return std::nullopt;
}

auto eval_model_param_scalar(const ir::Expr& expr, const ScalarRegistry* scalars)
    -> std::expected<ScalarValue, std::string> {
    if (const auto* lit = std::get_if<ir::Literal>(&expr.node)) {
        return std::visit(
            [](const auto& value) -> std::expected<ScalarValue, std::string> {
                if constexpr (std::is_same_v<std::decay_t<decltype(value)>, ir::ValueListPtr>) {
                    return std::unexpected("a list of values is not a model parameter");
                } else {
                    return ScalarValue{value};
                }
            },
            lit->value);
    }

    if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
        if (scalars == nullptr) {
            std::string message = "unknown scalar binding '";
            message += ref->name;
            message += '\'';
            return std::unexpected(std::move(message));
        }
        const auto it = scalars->find(ref->name);
        if (it == scalars->end()) {
            std::string message = "unknown scalar binding '";
            message += ref->name;
            message += '\'';
            return std::unexpected(std::move(message));
        }
        return it->second;
    }

    if (const auto* bin = std::get_if<ir::BinaryExpr>(&expr.node)) {
        auto left = eval_model_param_scalar(*bin->left, scalars);
        if (!left.has_value()) {
            return std::unexpected(left.error());
        }
        auto right = eval_model_param_scalar(*bin->right, scalars);
        if (!right.has_value()) {
            return std::unexpected(right.error());
        }
        auto lhs = promote_numeric_scalar(*left);
        auto rhs = promote_numeric_scalar(*right);
        if (!lhs.has_value() || !rhs.has_value()) {
            return std::unexpected("model parameter arithmetic expects numeric scalar values");
        }

        const bool both_int = std::holds_alternative<std::int64_t>(*left) &&
                              std::holds_alternative<std::int64_t>(*right);
        switch (bin->op) {
            case ir::ArithmeticOp::Add:
                if (both_int) {
                    return ScalarValue{std::get<std::int64_t>(*left) +
                                       std::get<std::int64_t>(*right)};
                }
                return ScalarValue{*lhs + *rhs};
            case ir::ArithmeticOp::Sub:
                if (both_int) {
                    return ScalarValue{std::get<std::int64_t>(*left) -
                                       std::get<std::int64_t>(*right)};
                }
                return ScalarValue{*lhs - *rhs};
            case ir::ArithmeticOp::Mul:
                if (both_int) {
                    return ScalarValue{std::get<std::int64_t>(*left) *
                                       std::get<std::int64_t>(*right)};
                }
                return ScalarValue{*lhs * *rhs};
            case ir::ArithmeticOp::Div:
                return ScalarValue{*lhs / *rhs};
            case ir::ArithmeticOp::Mod:
                if (!both_int) {
                    return std::unexpected("model parameter modulo expects Int scalar values");
                }
                // A parameter needs a value, and `x % 0` has none (SPEC.md
                // §2.5): an error here rather than a null, or the SIGFPE a
                // bare `%` raised.
                if (std::get<std::int64_t>(*right) == 0) {
                    return std::unexpected("model parameter modulo by zero has no value");
                }
                return ScalarValue{
                    safe_imod(std::get<std::int64_t>(*left), std::get<std::int64_t>(*right))};
        }
    }

    return std::unexpected(
        "model parameter must be a literal, scalar binding, or numeric scalar expression");
}

/// What a built-in linear method asks of the solver.
struct LinearMethod {
    double lambda = 0.0;
    std::string weights;
};

auto linear_method(const std::string& method, const std::vector<ir::ModelParamSpec>& params,
                   const ScalarRegistry* scalars) -> std::expected<LinearMethod, std::string> {
    LinearMethod out;
    const auto param = [&](std::string_view name) -> const ir::Expr* {
        const auto it = std::ranges::find(params, name, &ir::ModelParamSpec::name);
        return it == params.end() ? nullptr : &it->value;
    };
    if (method == "ols") {
        return out;
    }
    if (method == "ridge") {
        out.lambda = 1.0;
        if (const auto* value = param("lambda")) {
            auto scalar = eval_model_param_scalar(*value, scalars);
            if (!scalar.has_value()) {
                return std::unexpected("ridge: " + scalar.error());
            }
            const auto numeric = promote_numeric_scalar(*scalar);
            if (!numeric) {
                return std::unexpected("ridge: lambda must be a numeric scalar");
            }
            out.lambda = *numeric;
        }
        return out;
    }
    if (method == "wls") {
        const auto* value = param("weights");
        const auto* ref = value == nullptr ? nullptr : ir::as_column_ref(*value);
        if (ref == nullptr || ref->name.empty()) {
            return std::unexpected("wls: requires weights parameter (e.g. weights = w)");
        }
        out.weights = ref->name;
        return out;
    }
    return std::unexpected(
        "model: unknown method '" + method +
        "' (built-ins: ols, ridge, wls; plugin methods are registered via register_model, "
        "e.g. import \"lightgbm\")");
}

auto fit_plugin(const ModelOps& ops, const Design& design, const std::vector<double>* y,
                const std::string& method, const std::vector<ir::ModelParamSpec>& params,
                const ScalarRegistry* scalars) -> std::expected<FittedModel, std::string> {
    if (!ops.fit) {
        return std::unexpected("model: plugin method '" + method + "' has no fit implementation");
    }
    Table table;
    for (std::size_t j = 0; j < design.names.size(); ++j) {
        table.add_column(design.names[j], Column<double>(design.x[j]));
    }
    if (y != nullptr) {
        table.add_column("__response", Column<double>(*y));
    }
    ModelParams model_params;
    model_params.reserve(params.size());
    for (const auto& param : params) {
        if (param.name == "method") {
            continue;
        }
        auto scalar = eval_model_param_scalar(param.value, scalars);
        if (!scalar.has_value()) {
            return std::unexpected("model (" + method + "): parameter '" + param.name +
                                   "': " + scalar.error());
        }
        model_params.emplace_back(param.name, std::move(*scalar));
    }
    auto fitted =
        ops.fit(table, y != nullptr ? std::string("__response") : std::string(), model_params);
    if (!fitted.has_value()) {
        return std::unexpected("model (" + method + "): " + fitted.error());
    }
    return fitted;
}

/// The key columns of `table`, `rows` of them.
auto key_columns(const Table& table, const std::vector<ir::ColumnRef>& keys,
                 std::span<const std::size_t> rows) -> Table {
    Table out;
    for (const auto& key : keys) {
        auto [column, validity] = gather_entry_with_nulls(*table.find_entry(key.name), rows.data(),
                                                          rows.size(), std::nullopt);
        if (validity.has_value()) {
            out.add_column(key.name, std::move(column), std::move(*validity));
        } else {
            out.add_column(key.name, std::move(column));
        }
    }
    return out;
}

/// The key columns of `table`, all rows.
auto key_columns(const Table& table, const std::vector<ir::ColumnRef>& keys) -> Table {
    Table out;
    for (const auto& key : keys) {
        out.add_column_from(key.name, *table.find_entry(key.name));
    }
    return out;
}

/// Numbers filled in from several threads, a missing one null.
struct OptionalColumn {
    std::vector<double> values;
    std::vector<std::uint8_t> present;  // not vector<bool>: neighbours are written at once

    explicit OptionalColumn(std::size_t rows) : values(rows, 0.0), present(rows, 0) {}
    void set(std::size_t row, double value) {
        values[row] = value;
        present[row] = 1;
    }
    void add_to(Table& table, const char* name) && {
        if (std::ranges::all_of(present, [](std::uint8_t p) { return p != 0; })) {
            table.add_column(name, Column<double>(std::move(values)));
            return;
        }
        ValidityBitmap validity(present.size(), true);
        for (std::size_t i = 0; i < present.size(); ++i) {
            validity.set(i, present[i] != 0);
        }
        table.add_column(name, Column<double>(std::move(values)), std::move(validity));
    }
};

/// Run `body(g)` for every group, on the workers `exec` has for `rows` rows.
template <typename Body>
void for_each_group(std::size_t groups, std::size_t rows, const ExecutionContext& exec,
                    const Body& body) {
    const std::size_t workers = std::min(group_barrier_worker_count(exec, rows), groups);
    if (workers < 2) {
        for (std::size_t g = 0; g < groups; ++g) {
            body(g);
        }
        return;
    }
    std::atomic<std::size_t> next{0};
    auto batch = process_worker_pool().submit(workers, [&](std::size_t) {
        // A few groups at a time: a group may be a handful of rows.
        constexpr std::size_t kClaim = 16;
        while (true) {
            const std::size_t begin = next.fetch_add(kClaim, std::memory_order_relaxed);
            if (begin >= groups) {
                return;
            }
            for (std::size_t g = begin; g < std::min(begin + kClaim, groups); ++g) {
                body(g);
            }
        }
    });
    batch.wait();
}

/// One linear fit per group of `group_by`, each as if its rows were the whole
/// table. A group that cannot be fitted (too few rows, a constant predictor)
/// keeps its terms, with null estimates: one bad group does not stop the rest.
auto grouped_model(const Table& input, const std::vector<ir::ColumnRef>& group_by,
                   const FormulaColumns& columns, bool has_intercept,
                   const std::vector<double>& response, const std::vector<double>& weights,
                   double lambda, const ExecutionContext& exec)
    -> std::expected<ModelResult, std::string> {
    auto scope = ExecutionScope::grouped(input, group_by, exec);
    if (!scope) {
        return std::unexpected(std::move(scope.error()));
    }
    const std::size_t groups = scope->partition_count();
    const std::size_t total = input.rows();

    struct Fit {
        std::vector<std::string> terms;
        std::optional<LinearFit> linear;
        std::size_t n_obs = 0;
    };
    std::vector<Fit> fits(groups);
    ModelResult out;
    out.groups.resize(groups);
    OptionalColumn fitted(total);
    OptionalColumn residual(total);
    for_each_group(groups, total, exec, [&](std::size_t g) {
        std::vector<std::size_t> rows;
        rows.reserve(scope->partition(g).size());
        for (const std::size_t row : scope->partition(g)) {
            if (columns.complete[row]) {
                rows.push_back(row);
            }
        }
        auto design = build_design(columns, has_intercept, rows, out.groups[g].levels);
        const auto y = at_rows(response, rows);
        const auto w = weights.empty() ? std::vector<double>{} : at_rows(weights, rows);
        auto fit = fit_linear(design, has_intercept, y, w.empty() ? nullptr : &w, lambda);
        fits[g].terms = std::move(design.names);
        fits[g].n_obs = rows.size() - static_cast<std::size_t>(std::ranges::count(w, 0.0));
        if (!fit) {
            return;
        }
        for (std::size_t i = 0; i < rows.size(); ++i) {
            fitted.set(rows[i], fit->fitted[i]);
            residual.set(rows[i], y[i] - fit->fitted[i]);
        }
        fit->fitted = {};
        out.groups[g].estimates = fit->beta;
        fits[g].linear = std::move(*fit);
    });

    std::vector<std::size_t> first_rows(groups);
    std::vector<std::size_t> term_rows;  // a row of the group, for each of its terms
    for (std::size_t g = 0; g < groups; ++g) {
        first_rows[g] = scope->partition(g).front();
        term_rows.insert(term_rows.end(), fits[g].terms.size(), first_rows[g]);
    }
    Column<std::string> term;
    OptionalColumn estimate(term_rows.size());
    OptionalColumn std_error(term_rows.size());
    OptionalColumn t_stat(term_rows.size());
    OptionalColumn p_value(term_rows.size());
    OptionalColumn r_squared(groups);
    OptionalColumn adj_r_squared(groups);
    Column<std::int64_t> n_obs;
    Column<std::int64_t> n_params;
    std::size_t at = 0;
    for (std::size_t g = 0; g < groups; ++g) {
        const auto& fit = fits[g];
        for (std::size_t j = 0; j < fit.terms.size(); ++j, ++at) {
            term.push_back(fit.terms[j]);
            if (fit.linear) {
                const auto stat = coefficient_stat(*fit.linear, j);
                estimate.set(at, fit.linear->beta[j]);
                std_error.set(at, fit.linear->std_error[j]);
                t_stat.set(at, stat.t);
                p_value.set(at, stat.p_value);
            }
        }
        if (fit.linear) {
            r_squared.set(g, fit.linear->r_squared);
            adj_r_squared.set(g, fit.linear->adj_r_squared);
        }
        n_obs.push_back(static_cast<std::int64_t>(fit.n_obs));
        n_params.push_back(static_cast<std::int64_t>(fit.terms.size()));
    }

    out.group_keys = key_columns(input, group_by, first_rows);
    out.coefficients = key_columns(input, group_by, term_rows);
    out.coefficients.add_column("term", std::move(term));
    std::move(estimate).add_to(out.coefficients, "estimate");
    out.summary = out.coefficients;
    std::move(std_error).add_to(out.summary, "std_error");
    std::move(t_stat).add_to(out.summary, "t_stat");
    std::move(p_value).add_to(out.summary, "p_value");
    out.stats = out.group_keys;
    std::move(r_squared).add_to(out.stats, "r_squared");
    std::move(adj_r_squared).add_to(out.stats, "adj_r_squared");
    out.stats.add_column("n_obs", std::move(n_obs));
    out.stats.add_column("n_params", std::move(n_params));
    out.fitted_values = key_columns(input, group_by);
    std::move(fitted).add_to(out.fitted_values, "fitted");
    out.residuals = key_columns(input, group_by);
    std::move(residual).add_to(out.residuals, "residual");
    return out;
}

/// Score `newdata` with the fits of a grouped model, each row by its group's.
/// Null where there is none to go by: a group the model was not fitted on, one
/// that could not be fitted, or a text value its group did not have.
auto predict_grouped(const ModelResult& model, const Table& newdata, const FormulaColumns& columns)
    -> std::expected<Table, std::string> {
    std::vector<ir::ColumnRef> keys;
    for (const auto& entry : model.group_keys.columns) {
        if (newdata.find(entry.name) == nullptr) {
            return std::unexpected("model_predict: the new data has no column '" + entry.name +
                                   "', a key of the model");
        }
        keys.push_back(ir::ColumnRef{.name = entry.name});
    }
    // Group the model's keys and the new ones together. The model's come first,
    // each once, so group `g` of the model is group `g` here.
    Table out = key_columns(newdata, keys);
    auto all_keys = rbind_table({&model.group_keys, &out});
    if (!all_keys) {
        return std::unexpected("model_predict: the keys of the new data and of the model differ: " +
                               all_keys.error());
    }
    const ExecutionContext exec;
    auto scope = ExecutionScope::grouped(*all_keys, keys, exec);
    if (!scope) {
        return std::unexpected(std::move(scope.error()));
    }
    OptionalColumn prediction(newdata.rows());
    for (std::size_t g = 0; g < model.groups.size(); ++g) {
        const auto& group = model.groups[g];
        std::vector<std::size_t> rows;
        for (const std::size_t at : scope->partition(g).subspan(1)) {
            const std::size_t row = at - model.groups.size();
            if (columns.complete[row] && !unseen_level(columns, group.levels, row)) {
                rows.push_back(row);
            }
        }
        if (group.estimates.empty() || rows.empty()) {
            continue;
        }
        ModelLevels levels = group.levels;
        const auto design = build_design(columns, model.formula.has_intercept, rows, levels);
        const auto values = apply_estimates(design, group.estimates);
        for (std::size_t i = 0; i < rows.size(); ++i) {
            prediction.set(rows[i], values[i]);
        }
    }
    std::move(prediction).add_to(out, "prediction");
    return out;
}

}  // namespace

auto model_r_squared(const ModelResult& model) -> std::expected<double, std::string> {
    if (!model.group_keys.columns.empty()) {
        return std::unexpected(
            "model_r_squared: a model with `by` has one for each group; model_stats(m) has them "
            "all");
    }
    return model.r_squared;
}

auto fit_model(const Table& input, const ir::ModelFormula& written, const std::string& method,
               const std::vector<ir::ModelParamSpec>& params,
               const std::vector<ir::ColumnRef>& group_by, const ScalarRegistry* scalars,
               const ExternRegistry* externs, const ExecutionContext& exec)
    -> std::expected<ModelResult, std::string> {
    const std::size_t total = input.rows();
    if (total == 0) {
        return std::unexpected("model: input table has no rows");
    }
    ir::ModelFormula formula = expand_dot(input, written, group_by);
    auto columns = read_predictors(input, formula);
    if (!columns) {
        return std::unexpected(std::move(columns.error()));
    }

    // The response is optional: unsupervised methods (e.g. kmeans) are written
    // `~ x1 + x2` with no response. The built-in methods require one.
    const bool has_response = !formula.response.empty();
    std::vector<double> response;
    if (has_response) {
        auto values = read_numeric(input, formula.response, "response", columns->complete);
        if (!values) {
            return std::unexpected(std::move(values.error()));
        }
        response = std::move(*values);
    }

    ModelLevels levels;
    const auto finish = [&](ModelResult model) {
        model.formula = std::move(formula);
        model.method = method;
        model.levels = std::move(levels);
        if (group_by.empty()) {
            model.stats.add_column("r_squared", Column<double>{model.r_squared});
            model.stats.add_column("adj_r_squared", Column<double>{model.adj_r_squared});
            model.stats.add_column("n_obs",
                                   Column<std::int64_t>{static_cast<std::int64_t>(model.n_obs)});
            model.stats.add_column("n_params",
                                   Column<std::int64_t>{static_cast<std::int64_t>(model.n_params)});
        }
        return model;
    };
    constexpr std::string_view kNoRows = "model: no row has a value in every column it reads";

    // Model plugins (e.g. lightgbm, kmeans) own their fitted model and predict on
    // new data; the linear-only checks below do not apply to them.
    if (const auto* ops = externs == nullptr ? nullptr : externs->find_model(method)) {
        if (!group_by.empty()) {
            return std::unexpected("model: method '" + method +
                                   "' comes from a plugin and does not take `by`; the built-in "
                                   "methods do (ols, ridge, wls)");
        }
        const auto rows = complete_rows(columns->complete);
        if (rows.empty()) {
            return std::unexpected(std::string(kNoRows));
        }
        const auto design = build_design(*columns, formula.has_intercept, rows, levels);
        const auto y = at_rows(response, has_response ? rows : std::vector<std::size_t>{});
        const auto* const y_or_none = has_response ? &y : nullptr;
        auto fitted = fit_plugin(*ops, design, y_or_none, method, params, scalars);
        if (!fitted) {
            return std::unexpected(std::move(fitted.error()));
        }
        return plugin_model(std::move(*fitted), design.names.size(), y_or_none, rows, total, method)
            .transform(finish);
    }

    if (!has_response) {
        return std::unexpected("model: method '" + method +
                               "' requires a response (write `y ~ ...`); only plugin methods "
                               "support the response-less `~ ...` form");
    }
    auto linear = linear_method(method, params, scalars);
    if (!linear) {
        return std::unexpected(std::move(linear.error()));
    }
    std::vector<double> weights;
    if (!linear->weights.empty()) {
        auto values = read_numeric(input, linear->weights, "weights", columns->complete);
        if (!values) {
            return std::unexpected("wls: " + values.error());
        }
        weights = std::move(*values);
    }

    const auto rows = complete_rows(columns->complete);
    if (std::ranges::any_of(at_rows(weights, weights.empty() ? std::vector<std::size_t>{} : rows),
                            [](double v) { return v < 0.0; })) {
        return std::unexpected("wls: a weight in '" + linear->weights + "' is negative");
    }
    if (!group_by.empty()) {
        return grouped_model(input, group_by, *columns, formula.has_intercept, response, weights,
                             linear->lambda, exec)
            .transform(finish);
    }
    if (rows.empty()) {
        return std::unexpected(std::string(kNoRows));
    }
    const auto w = at_rows(weights, weights.empty() ? std::vector<std::size_t>{} : rows);
    const auto design = build_design(*columns, formula.has_intercept, rows, levels);
    const auto y = at_rows(response, rows);
    auto fit =
        fit_linear(design, formula.has_intercept, y, w.empty() ? nullptr : &w, linear->lambda);
    if (!fit) {
        return std::unexpected(std::move(fit.error()));
    }
    return finish(linear_model(design, std::move(*fit), y, rows, total));
}

auto predict_model(const ModelResult& model, const Table& newdata, const ExternRegistry& externs)
    -> std::expected<Table, std::string> {
    // The design matrix of the new rows by the SAME formula and text levels, so
    // the feature columns line up with training (same order, intercept,
    // encodings). A row with a null has no prediction.
    auto columns = read_predictors(newdata, model.formula);
    if (!columns) {
        return std::unexpected(std::move(columns.error()));
    }
    if (!model.group_keys.columns.empty()) {
        return predict_grouped(model, newdata, *columns);
    }
    const std::size_t total = newdata.rows();
    const auto rows = complete_rows(columns->complete);
    for (const std::size_t row : rows) {
        if (const auto* column = unseen_level(*columns, model.levels, row)) {
            return std::unexpected("model_predict: '" + column->name + "' has the value '" +
                                   std::string((*column->text)[row]) +
                                   "', which the model was not fitted on");
        }
    }
    ModelLevels levels = model.levels;
    const auto design = build_design(*columns, model.formula.has_intercept, rows, levels);

    // Plugin path: hand the design to the plugin, which reuses its trained
    // native handle (no refit, no serialization).
    const auto* ops = externs.find_model(model.method);
    if (ops != nullptr && ops->predict) {
        if (model.native == nullptr) {
            return std::unexpected("model_predict: model has no trained handle to predict with");
        }
        Table table;
        for (std::size_t j = 0; j < design.names.size(); ++j) {
            table.add_column(design.names[j], Column<double>(design.x[j]));
        }
        return ops->predict(model.native.get(), table).transform([&](Table scored) {
            return spread(std::move(scored), rows, total);
        });
    }

    // Built-in linear path (ols / ridge / wls): prediction = X · beta.
    const auto* estimates = std::get_if<Column<double>>(model.coefficients.find("estimate"));
    if (estimates == nullptr) {
        return std::unexpected("model_predict: method '" + model.method +
                               "' does not support prediction (no fitted coefficients)");
    }
    if (estimates->size() != design.x.size()) {
        return std::unexpected("model_predict: the columns of the new data do not fit the model");
    }
    const std::span<const double> values{estimates->data(), estimates->size()};
    Table out;
    out.add_column("prediction", Column<double>(apply_estimates(design, values)));
    return spread(std::move(out), rows, total);
}

}  // namespace ibex::runtime
