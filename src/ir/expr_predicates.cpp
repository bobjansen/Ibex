// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/time_grid.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/expression_staging.hpp>
#include <ibex/ir/node.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <robin_hood.h>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

namespace {

using Info = BuiltinFunctionInfo;

// This is the IR-facing source of truth for built-in classification. It is
// intentionally small: scalar built-ins are the default, so only functions
// whose shape affects lowering/planning need an entry. `builtins()` validates
// its executable entries against this table at startup.
constexpr auto kBuiltinFunctionInfo = std::to_array<std::pair<std::string_view, Info>>({
    {"__ibex_temporal_quantile", {.kind = FnKind::Transform}},
    {"__ibex_numeric_quantile", {.kind = FnKind::Transform}},
    {"__ibex_ordered_diff", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_grouped_endpoint", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_edge", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_rank", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_rank_by", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_avg_rank", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_avg_rank_by", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_sum_by", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_mean_by", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_sum", {.kind = FnKind::Transform, .order_dependent = true}},
    {"__ibex_rolling_mean", {.kind = FnKind::Transform, .order_dependent = true}},
    {"rolling_sum", {.kind = FnKind::Transform, .rolling = true, .order_dependent = true}},
    {"rolling_mean",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::OneValue}},
    {"rolling_min",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::OneValue}},
    {"rolling_max",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::OneValue}},
    {"rolling_count", {.kind = FnKind::Transform, .rolling = true, .order_dependent = true}},
    {"rolling_median",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::OneValue}},
    {"rolling_std",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::SeveralValues}},
    {"rolling_ewma",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::OneValue}},
    {"rolling_quantile",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::OneValue}},
    {"rolling_skew",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::SeveralValues}},
    {"rolling_kurtosis",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::SeveralValues}},
    {"rolling_cov",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::SeveralValues}},
    {"rolling_corr",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::SeveralValues}},
    {"rolling_beta",
     {.kind = FnKind::Transform,
      .rolling = true,
      .order_dependent = true,
      .answer = AnswerRequirement::SeveralValues}},
    {"rolling_first", {.kind = FnKind::Transform, .rolling = true, .order_dependent = true}},
    {"rolling_last", {.kind = FnKind::Transform, .rolling = true, .order_dependent = true}},
    {"cumsum",
     {.kind = FnKind::Transform,
      .order_dependent = true,
      .ordered_poison = OrderedPoison::Cumulative}},
    {"cumprod",
     {.kind = FnKind::Transform,
      .order_dependent = true,
      .ordered_poison = OrderedPoison::Cumulative}},
    {"cummax",
     {.kind = FnKind::Transform,
      .order_dependent = true,
      .ordered_poison = OrderedPoison::Cumulative}},
    {"cummin",
     {.kind = FnKind::Transform,
      .order_dependent = true,
      .ordered_poison = OrderedPoison::Cumulative}},
    {"lag",
     {.kind = FnKind::Transform,
      .order_dependent = true,
      .answer = AnswerRequirement::RowAtOffset,
      .ordered_poison = OrderedPoison::Shift}},
    {"lead",
     {.kind = FnKind::Transform,
      .order_dependent = true,
      .answer = AnswerRequirement::RowAtOffset,
      .ordered_poison = OrderedPoison::Shift}},
    {"fill_forward",
     {.kind = FnKind::Transform, .order_dependent = true, .ordered_poison = OrderedPoison::Fill}},
    {"fill_backward",
     {.kind = FnKind::Transform, .order_dependent = true, .ordered_poison = OrderedPoison::Fill}},
    {"reverse", {.kind = FnKind::Transform, .order_dependent = true}},
    {"window_start", {.kind = FnKind::Transform}},
    {"window_end", {.kind = FnKind::Transform}},
    {"rand_uniform", {.kind = FnKind::Generator}},
    {"rand_normal", {.kind = FnKind::Generator}},
    {"rand_student_t", {.kind = FnKind::Generator}},
    {"rand_gamma", {.kind = FnKind::Generator}},
    {"rand_exponential", {.kind = FnKind::Generator}},
    {"rand_bernoulli", {.kind = FnKind::Generator}},
    {"rand_poisson", {.kind = FnKind::Generator}},
    {"rand_int", {.kind = FnKind::Generator}},
    {"rep", {.kind = FnKind::Generator, .repeatable = true}},
    {"seq", {.kind = FnKind::Generator, .repeatable = true}},
    {"sum", {.kind = FnKind::Aggregate}},
    {"sum_or_null", {.kind = FnKind::Aggregate}},
    {"mean", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::OneValue}},
    {"min", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::OneValue}},
    {"max", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::OneValue}},
    {"sql_min", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::OneValue}},
    {"sql_max", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::OneValue}},
    {"count", {.kind = FnKind::Aggregate}},
    {"count_distinct", {.kind = FnKind::Aggregate}},
    {"first",
     {.kind = FnKind::Aggregate, .reads_in_order = true, .answer = AnswerRequirement::OneValue}},
    {"last",
     {.kind = FnKind::Aggregate, .reads_in_order = true, .answer = AnswerRequirement::OneValue}},
    {"first_null", {.kind = FnKind::Aggregate, .reads_in_order = true}},
    {"last_null", {.kind = FnKind::Aggregate, .reads_in_order = true}},
    {"median", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::OneValue}},
    {"std", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::SeveralValues}},
    {"ewma",
     {.kind = FnKind::Aggregate, .reads_in_order = true, .answer = AnswerRequirement::OneValue}},
    {"quantile", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::OneValue}},
    {"skew", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::SeveralValues}},
    {"kurtosis", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::SeveralValues}},
    {"cov", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::SeveralValues}},
    {"corr", {.kind = FnKind::Aggregate, .answer = AnswerRequirement::SeveralValues}},
    {"corr_or_nan", {.kind = FnKind::Aggregate}},
    {"join_text",
     {.kind = FnKind::Aggregate, .reads_in_order = true, .answer = AnswerRequirement::OneValue}},
    {"abs", {.kind = FnKind::Scalar}},
    {"__interp", {.kind = FnKind::Scalar}},
    // `case { ... }` lowers to `__case`. Unlisted, every case expression was an
    // unknown call: never row-local, never subset-evaluable, so an update with
    // a `case` ran serially outside every map kernel. A null condition falls
    // through to the next arm, so nulls are absorbed, as for `coalesce`.
    {"__case", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Absorbs}},
    // `panic("message")` fails the query on the rows that reach it; it never
    // yields a value, so it is row-local and may run on any subset of rows.
    {"panic", {.kind = FnKind::Scalar}},
    {"acos", {.kind = FnKind::Scalar}},
    {"asin", {.kind = FnKind::Scalar}},
    {"atan", {.kind = FnKind::Scalar}},
    {"atan2", {.kind = FnKind::Scalar}},
    {"ceil", {.kind = FnKind::Scalar}},
    {"coalesce", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Absorbs}},
    {"cos", {.kind = FnKind::Scalar}},
    {"cosh", {.kind = FnKind::Scalar}},
    {"day", {.kind = FnKind::Scalar}},
    {"quarter", {.kind = FnKind::Scalar}},
    {"iso_week", {.kind = FnKind::Scalar}},
    {"iso_year", {.kind = FnKind::Scalar}},
    {"weekday", {.kind = FnKind::Scalar}},
    {"day_of_year", {.kind = FnKind::Scalar}},
    {"local_time", {.kind = FnKind::Scalar}},
    {"date_trunc", {.kind = FnKind::Scalar}},
    {"strftime", {.kind = FnKind::Scalar}},
    {"add_months", {.kind = FnKind::Scalar}},
    {"make_date", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"parse_date", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"parse_timestamp", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_r_parse_date", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_r_parse_timestamp",
     {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"exp", {.kind = FnKind::Scalar}},
    {"expm1", {.kind = FnKind::Scalar}},
    {"fill_null", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Absorbs}},
    {"with_timezone", {.kind = FnKind::Transform}},
    {"in_timezone", {.kind = FnKind::Transform}},
    {"floor", {.kind = FnKind::Scalar}},
    // Null where the divisor is 0 as well as where an argument is null.
    {"floordiv", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"floormod", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"hour", {.kind = FnKind::Scalar}},
    {"is_nan", {.kind = FnKind::Scalar}},
    {"__ibex_nan_high_eq", {.kind = FnKind::Scalar}},
    {"__ibex_nan_high_ne", {.kind = FnKind::Scalar}},
    {"__ibex_nan_high_lt", {.kind = FnKind::Scalar}},
    {"__ibex_nan_high_le", {.kind = FnKind::Scalar}},
    {"__ibex_nan_high_gt", {.kind = FnKind::Scalar}},
    {"__ibex_nan_high_ge", {.kind = FnKind::Scalar}},
    {"regex_contains", {.kind = FnKind::Scalar}},
    {"from_code_point", {.kind = FnKind::Scalar}},
    {"pad_start", {.kind = FnKind::Scalar}},
    {"pad_end", {.kind = FnKind::Scalar}},
    {"zfill", {.kind = FnKind::Scalar}},
    {"regex_escape", {.kind = FnKind::Scalar}},
    {"regex_extract", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"regex_replace", {.kind = FnKind::Scalar}},
    {"strip_chars", {.kind = FnKind::Scalar}},
    {"strip_chars_start", {.kind = FnKind::Scalar}},
    {"strip_chars_end", {.kind = FnKind::Scalar}},
    {"to_upper", {.kind = FnKind::Scalar}},
    {"to_title", {.kind = FnKind::Scalar}},
    {"replace_chars", {.kind = FnKind::Scalar}},
    {"index_in", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_list_get", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"split_get", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"repeat", {.kind = FnKind::Scalar}},
    {"regex_count", {.kind = FnKind::Scalar}},
    {"regex_find", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"format_fixed", {.kind = FnKind::Scalar}},
    {"__ibex_r_fixed", {.kind = FnKind::Scalar}},
    {"__ibex_r_number", {.kind = FnKind::Scalar}},
    {"to_lower", {.kind = FnKind::Scalar}},
    {"__ibex_simple_upper", {.kind = FnKind::Scalar}},
    {"__ibex_simple_lower", {.kind = FnKind::Scalar}},
    {"contains_fragments", {.kind = FnKind::Scalar}},
    {"like", {.kind = FnKind::Scalar}},
    {"length", {.kind = FnKind::Scalar}},
    {"byte_length", {.kind = FnKind::Scalar}},
    {"log", {.kind = FnKind::Scalar}},
    {"log10", {.kind = FnKind::Scalar}},
    {"log1p", {.kind = FnKind::Scalar}},
    {"log2", {.kind = FnKind::Scalar}},
    {"minute", {.kind = FnKind::Scalar}},
    {"month", {.kind = FnKind::Scalar}},
    {"null_if_nan", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"null_if_not_finite", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"pmax", {.kind = FnKind::Scalar}},
    {"pmin", {.kind = FnKind::Scalar}},
    {"pow", {.kind = FnKind::Scalar}},
    {"round", {.kind = FnKind::Scalar}},
    {"round_digits", {.kind = FnKind::Scalar}},
    {"round_significant", {.kind = FnKind::Scalar}},
    {"second", {.kind = FnKind::Scalar}},
    {"sin", {.kind = FnKind::Scalar}},
    {"sinh", {.kind = FnKind::Scalar}},
    {"sqrt", {.kind = FnKind::Scalar}},
    {"substring", {.kind = FnKind::Scalar}},
    {"tan", {.kind = FnKind::Scalar}},
    {"tanh", {.kind = FnKind::Scalar}},
    {"trunc", {.kind = FnKind::Scalar}},
    {"year", {.kind = FnKind::Scalar}},
    {"Date", {.kind = FnKind::Scalar}},
    {"Int", {.kind = FnKind::Scalar}},
    {"Int32", {.kind = FnKind::Scalar}},
    {"Int64", {.kind = FnKind::Scalar}},
    {"Float32", {.kind = FnKind::Scalar}},
    {"Float64", {.kind = FnKind::Scalar}},
    {"Decimal", {.kind = FnKind::Scalar}},
    // The casts, null where they fail (`Int64(s, default = ..)`).
    {"__ibex_try_Int", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_try_Int32", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_try_Int64", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_try_Float32", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_try_Float64", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_try_Decimal", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_try_Date", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
    {"__ibex_null_if_none", {.kind = FnKind::Scalar, .null_behavior = NullBehavior::Introduces}},
});

}  // namespace

auto builtin_function_info(std::string_view name) -> const BuiltinFunctionInfo* {
    const auto find = [name](const auto& entries) -> const BuiltinFunctionInfo* {
        for (const auto& [candidate, info] : entries) {
            if (candidate == name) {
                return &info;
            }
        }
        return nullptr;
    };
    return find(kBuiltinFunctionInfo);
}

auto is_rolling_func(std::string_view name) -> bool {
    const auto* info = builtin_function_info(name);
    return info != nullptr && info->rolling;
}

auto rolling_column_count(std::string_view name) -> std::size_t {
    if (name == "rolling_count") {
        return 0;
    }
    return name == "rolling_cov" || name == "rolling_corr" || name == "rolling_beta" ? 2 : 1;
}

auto is_aggregate_func(std::string_view name) -> bool {
    const auto* info = builtin_function_info(name);
    return info != nullptr && info->kind == FnKind::Aggregate;
}

auto is_order_dependent_func(std::string_view name) -> bool {
    const auto* info = builtin_function_info(name);
    return info != nullptr && info->order_dependent;
}

auto fn_kind(std::string_view name) -> std::optional<FnKind> {
    const auto* info = builtin_function_info(name);
    return info != nullptr ? std::optional{info->kind} : std::nullopt;
}

auto scalar_null_behavior(std::string_view name) -> std::optional<NullBehavior> {
    const auto* info = builtin_function_info(name);
    if (info == nullptr || info->kind != FnKind::Scalar) {
        return std::nullopt;
    }
    return info->null_behavior;
}

auto divisor_never_zero(const Expr& divisor) -> bool {
    const auto* literal = std::get_if<Literal>(&divisor.node);
    if (literal == nullptr) {
        return false;
    }
    if (const auto* integer = std::get_if<std::int64_t>(&literal->value)) {
        return *integer != 0;
    }
    return std::holds_alternative<double>(literal->value);
}

namespace {

// Walk `expr`; a call is disqualifying unless `ok(call)` accepts it. A
// `RankExpr` node is always disqualifying — see the header on
// `is_group_parallel_safe_expr` for why that is a default rather than a fact
// about rank. Every expression-class predicate below shares this walk so that
// the `ok` lambda is the ONLY thing they differ in; otherwise two predicates
// could disagree about the same expression for reasons unrelated to their
// policy. It also fixes the easy mistake in one place: `CallExpr` has two child
// lists, and a walk that visits `args` but not `named_args` silently accepts an
// expression whose disqualifying call is hidden in a named argument.
template <typename OkCall>
auto every_call(const Expr& expr, OkCall ok) -> bool {
    return std::visit(
        [&](const auto& n) -> bool {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, ColumnRef> || std::is_same_v<T, Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                return every_call(*n.left, ok) && every_call(*n.right, ok);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                // `right` is null for unary Not.
                return every_call(*n.left, ok) && (n.right == nullptr || every_call(*n.right, ok));
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return every_call(*n.operand, ok);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                if (!ok(n)) {
                    return false;
                }
                return std::ranges::all_of(n.args,
                                           [&](const auto& a) { return every_call(*a, ok); }) &&
                       std::ranges::all_of(
                           n.named_args, [&](const auto& na) { return every_call(*na.value, ok); });
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                return false;
            } else {
                return false;
            }
        },
        expr.node);
}

// A call is disqualifying when `bad(fn_kind(callee))`. An unknown callee — an
// extern or a plugin — is disqualifying for every predicate here: we cannot
// classify what we cannot look up.
template <typename BadKind>
auto no_call_of_kind(const Expr& expr, BadKind bad) -> bool {
    return every_call(expr, [&](const CallExpr& call) {
        if (call.callee == "__null" && call.args.empty()) {
            return !bad(FnKind::Scalar);  // `null`: a constant
        }
        const auto kind = fn_kind(call.callee);
        return kind.has_value() && !bad(*kind);
    });
}

}  // namespace

auto is_panic_call(const Expr& expr) -> bool {
    const auto* call = std::get_if<CallExpr>(&expr.node);
    if (call == nullptr || call->callee != "panic" || call->args.size() != 1 ||
        !call->named_args.empty()) {
        return false;
    }
    const auto* literal = std::get_if<Literal>(&call->args.front()->node);
    return literal != nullptr && std::holds_alternative<std::string>(literal->value);
}

auto panic_message(const Expr& expr) -> std::string {
    if (!is_panic_call(expr)) {
        return {};
    }
    const auto& call = std::get<CallExpr>(expr.node);
    return std::get<std::string>(std::get<Literal>(call.args.front()->node).value);
}

auto contains_panic(const Expr& expr) -> bool {
    // Not `every_call`: that walk treats a RankExpr as disqualifying, and a
    // rank holds no expression a panic could hide in.
    return std::visit(
        [](const auto& n) -> bool {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                return contains_panic(*n.left) || contains_panic(*n.right);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                return contains_panic(*n.left) || (n.right != nullptr && contains_panic(*n.right));
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return contains_panic(*n.operand);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                return n.callee == "panic" ||
                       std::ranges::any_of(n.args,
                                           [](const auto& a) { return contains_panic(*a); }) ||
                       std::ranges::any_of(
                           n.named_args, [](const auto& na) { return contains_panic(*na.value); });
            } else {
                return false;
            }
        },
        expr.node);
}

namespace {
auto expr_ptr_equal(const ExprPtr& a, const ExprPtr& b) -> bool;
}  // namespace

// NOLINTNEXTLINE(misc-no-recursion)
auto expr_equal(const Expr& a, const Expr& b) -> bool {
    if (a.node.index() != b.node.index()) {
        return false;
    }
    return std::visit(
        [&b](const auto& lhs) -> bool {
            using T = std::decay_t<decltype(lhs)>;
            const auto& rhs = std::get<T>(b.node);
            if constexpr (std::is_same_v<T, ColumnRef>) {
                return lhs.name == rhs.name && lhs.source == rhs.source &&
                       lhs.lexical == rhs.lexical && lhs.side == rhs.side;
            } else if constexpr (std::is_same_v<T, Literal>) {
                const auto* list = std::get_if<ValueListPtr>(&lhs.value);
                const auto* other = std::get_if<ValueListPtr>(&rhs.value);
                if (list != nullptr && other != nullptr) {
                    return *list == *other || **list == **other;
                }
                return lhs.value == rhs.value && lhs.duration == rhs.duration;
            } else if constexpr (std::is_same_v<T, CompareExpr>) {
                return lhs.op == rhs.op && lhs.float_comparison == rhs.float_comparison &&
                       expr_ptr_equal(lhs.left, rhs.left) && expr_ptr_equal(lhs.right, rhs.right);
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, LogicalExpr>) {
                return lhs.op == rhs.op && expr_ptr_equal(lhs.left, rhs.left) &&
                       expr_ptr_equal(lhs.right, rhs.right);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                if (lhs.callee != rhs.callee || lhs.args.size() != rhs.args.size() ||
                    lhs.named_args.size() != rhs.named_args.size()) {
                    return false;
                }
                for (std::size_t i = 0; i < lhs.args.size(); ++i) {
                    if (!expr_ptr_equal(lhs.args[i], rhs.args[i])) {
                        return false;
                    }
                }
                for (std::size_t i = 0; i < lhs.named_args.size(); ++i) {
                    if (lhs.named_args[i].name != rhs.named_args[i].name ||
                        !expr_ptr_equal(lhs.named_args[i].value, rhs.named_args[i].value)) {
                        return false;
                    }
                }
                return true;
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return lhs.negated == rhs.negated && expr_ptr_equal(lhs.operand, rhs.operand);
            } else {
                return false;  // RankExpr
            }
        },
        a.node);
}

namespace {
// NOLINTNEXTLINE(misc-no-recursion)
auto expr_ptr_equal(const ExprPtr& a, const ExprPtr& b) -> bool {
    if (a == nullptr || b == nullptr) {
        return a == nullptr && b == nullptr;
    }
    return expr_equal(*a, *b);
}
}  // namespace

auto is_subset_evaluable_expr(const Expr& expr) -> bool {
    return evaluation_needs(expr).row_local();
}

auto is_group_parallel_safe_expr(const Expr& expr) -> bool {
    // `no_call_of_kind` already refuses an unknown callee and a RankExpr, which
    // is most of what this needs; Generator is the one classified kind that is
    // unsafe to run concurrently.
    return no_call_of_kind(expr, [](FnKind k) { return k == FnKind::Generator; });
}

auto find_order_dependent_call(const Expr& expr) -> std::string {
    std::string found;
    // `every_call` short-circuits on the first `false`, so returning
    // `found.empty()` stops the walk as soon as one is named.
    every_call(expr, [&](const CallExpr& call) {
        if (is_order_dependent_func(call.callee)) {
            found = call.callee;
        }
        return found.empty();
    });
    return found;
}

auto find_duration_window_call(const Expr& expr, bool in_window) -> std::string {
    std::string found;
    every_call(expr, [&](const CallExpr& call) {
        if (is_rolling_func(call.callee)) {
            const auto has = [&](std::string_view window) {
                return std::ranges::find(call.named_args, window, &NamedArg::name) !=
                       call.named_args.end();
            };
            if (has("__window_ns") || (in_window && !has("__window_n"))) {
                found = call.callee;
            }
        }
        return found.empty();
    });
    return found;
}

auto is_bucket_local_window_expr(const Expr& expr) -> bool {
    return every_call(expr, [](const CallExpr& call) {
        const auto kind = fn_kind(call.callee);

        // Unknown callee — an extern or a plugin. Unclassifiable, so unprovable;
        // refuse, as every predicate here does. Also guards the deref below.
        if (!kind.has_value()) {
            return false;
        }
        // Row-local by definition: a scalar call reads only its own row, so it
        // cannot see across a bucket boundary.
        if (*kind == FnKind::Scalar) {
            return true;
        }
        // Classified Transform, but each is a pure function of its own row's
        // timestamp and the clause's duration — as row-local as a Scalar. They
        // are not reclassified because the other predicates that read `fn_kind`
        // have their own reasons to treat them as non-row-local.
        if (call.callee == "window_start" || call.callee == "window_end") {
            return true;
        }
        // Every other kind reads neighbours or the whole slice. Of those, only
        // the rolling family is bounded by the enclosing window: under
        // `aligned` its lower bound is the current bucket's start (see
        // `apply_rolling_func`). `lag`/`diff`/`cumsum` read across buckets
        // freely, and a bare Aggregate reduces the entire slice.
        if (!is_rolling_func(call.callee)) {
            return false;
        }
        // A per-call window overrides the enclosing clause: `__window_n` is a
        // count window, which knows nothing about the grid, and `__window_ns`
        // is a different duration and so a different grid. Either way the
        // boundaries we would split on no longer bound this call.
        return std::ranges::all_of(call.named_args, [&](const auto& na) {
            return !(na.name == "__window_n" || na.name == "__window_ns");
        });
    });
}

auto expr_window_lookback(const Expr& expr, std::int64_t clause_nanos)
    -> std::optional<WindowLookback> {
    WindowLookback bound;
    // `every_call` short-circuits on the first refusal, which is exactly the
    // behaviour wanted: one unbounded call makes the whole expression unbounded,
    // and the accumulated maxima are then discarded.
    const bool ok = every_call(expr, [&](const CallExpr& call) {
        const auto kind = fn_kind(call.callee);
        if (!kind.has_value()) {
            return false;  // extern or plugin: unclassifiable, hence unprovable
        }
        if (*kind == FnKind::Scalar || call.callee == "window_start" ||
            call.callee == "window_end") {
            return true;  // a pure function of its own row
        }
        if (!is_rolling_func(call.callee)) {
            return false;  // cumulative, lag/lead, or a whole-slice aggregate
        }
        // A per-call window overrides the clause, and the two kinds bound
        // different things — see `WindowLookback`.
        for (const auto& na : call.named_args) {
            const bool is_n = na.name == "__window_n";
            const bool is_ns = na.name == "__window_ns";
            if (!is_n && !is_ns) {
                continue;
            }
            const auto* lit = na.value == nullptr ? nullptr : std::get_if<Literal>(&na.value->node);
            const auto* value = lit == nullptr ? nullptr : std::get_if<std::int64_t>(&lit->value);
            if (value == nullptr || *value == 0 || (is_n && *value < 0)) {
                return false;  // malformed; the evaluator will report it
            }
            if (is_n) {
                // A window of n rows spans the current row and n-1 before it.
                bound.rows = std::max(bound.rows, static_cast<std::size_t>(*value) - 1);
            } else {
                bound.nanos = std::max(bound.nanos, longest_nanos(*value));
            }
            return true;
        }
        if (clause_nanos == 0) {
            return false;  // no clause to fall back on, so no bound to state
        }
        bound.nanos = std::max(bound.nanos, longest_nanos(clause_nanos));
        return true;
    });
    if (!ok) {
        return std::nullopt;
    }
    return bound;
}

void collect_expr_column_refs(const Expr& expr, robin_hood::unordered_set<std::string>& out) {
    std::visit(
        [&](const auto& n) {
            using T = std::decay_t<decltype(n)>;
            if constexpr (std::is_same_v<T, ColumnRef>) {
                if (!n.lexical) {  // `^name` is a scalar binding, not a column
                    out.insert(n.name);
                }
            } else if constexpr (std::is_same_v<T, Literal>) {
                // nothing
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                collect_expr_column_refs(*n.left, out);
                collect_expr_column_refs(*n.right, out);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                collect_expr_column_refs(*n.left, out);
                if (n.right != nullptr) {  // null for unary Not
                    collect_expr_column_refs(*n.right, out);
                }
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                collect_expr_column_refs(*n.operand, out);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                for (const auto& arg : n.args) {
                    collect_expr_column_refs(*arg, out);
                }
                for (const auto& na : n.named_args) {
                    collect_expr_column_refs(*na.value, out);
                }
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                for (const auto& key : n.order_keys) {
                    out.insert(key.name);
                }
            }
        },
        expr.node);
}

// NOLINTNEXTLINE(misc-no-recursion)
// NOLINTNEXTLINE(misc-no-recursion)
auto contains_rank(const Expr& expr) -> bool {
    const auto in = [](const ExprPtr& arg) { return arg != nullptr && contains_rank(*arg); };
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, RankExpr>) {
                return true;
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                return std::ranges::any_of(node.args, in) ||
                       std::ranges::any_of(node.named_args,
                                           [&](const NamedArg& named) { return in(named.value); });
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                return in(node.left) || in(node.right);
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return in(node.operand);
            } else {
                return false;
            }
        },
        expr.node);
}

auto contains_aggregate_call(const Expr& expr) -> bool {
    return std::visit(
        [](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, CallExpr>) {
                return is_aggregate_func(node.callee) ||
                       std::ranges::any_of(node.args,
                                           [](const ExprPtr& arg) {
                                               return arg != nullptr &&
                                                      contains_aggregate_call(*arg);
                                           }) ||
                       std::ranges::any_of(node.named_args, [](const NamedArg& named) {
                           return named.value != nullptr && contains_aggregate_call(*named.value);
                       });
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr> ||
                                 std::is_same_v<T, LogicalExpr>) {
                return (node.left != nullptr && contains_aggregate_call(*node.left)) ||
                       (node.right != nullptr && contains_aggregate_call(*node.right));
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                return node.operand != nullptr && contains_aggregate_call(*node.operand);
            } else {
                return false;
            }
        },
        expr.node);
}

namespace {

auto logical_chain_of(LogicalOp op, std::span<Expr> parts) -> Expr {
    const auto join = [op](Expr left, Expr right) {
        return Expr{.node = LogicalExpr{.op = op,
                                        .left = make_expr_ptr(std::move(left)),
                                        .right = make_expr_ptr(std::move(right))}};
    };
    if (parts.size() > kMaxLinearLogicalChain) {
        const std::size_t half = parts.size() / 2;
        Expr left = logical_chain_of(op, parts.first(half));
        return join(std::move(left), logical_chain_of(op, parts.subspan(half)));
    }
    Expr result = std::move(parts.front());
    for (Expr& part : parts.subspan(1)) {
        result = join(std::move(result), std::move(part));
    }
    return result;
}

}  // namespace

auto logical_chain(LogicalOp op, std::vector<Expr> parts) -> Expr {
    return logical_chain_of(op, parts);
}

}  // namespace ibex::ir
