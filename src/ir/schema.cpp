// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/decimal.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/column_name_map.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/index_keys.hpp>
#include <ibex/ir/join_output.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/nullability.hpp>
#include <ibex/ir/schema.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <robin_hood.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

auto ascription_type_satisfies(ColumnType have, ColumnType field) noexcept -> bool {
    if (have == field) {
        return true;
    }
    return (have == ColumnType::Categorical && field == ColumnType::String) ||
           (have == ColumnType::String && field == ColumnType::Categorical);
}

auto SchemaInfo::find(std::string_view name) const -> const SchemaField* {
    if (!known_) {
        return nullptr;
    }
    for (const auto& field : fields_) {
        if (field.name == name) {
            return &field;
        }
    }
    return nullptr;
}

namespace {

auto is_time(std::optional<ColumnType> type) -> bool {
    return type == ColumnType::Date || type == ColumnType::Timestamp;
}

// haystack/needles is self-documenting; UniqueKey is only a std::vector<std::string> alias,
// not a genuinely confusable role.
auto contains_all(const std::vector<std::string>& haystack, const UniqueKey& needles) -> bool {
    return std::ranges::all_of(needles, [&](const std::string& needle) {
        return std::ranges::find(haystack, needle) != haystack.end();
    });
}

}  // namespace

auto SchemaInfo::is_unique_within(const std::vector<std::string>& columns) const -> bool {
    return std::ranges::any_of(unique_keys_,
                               [&](const UniqueKey& key) { return contains_all(columns, key); });
}

void SchemaInfo::add_unique_key(UniqueKey key) {
    if (is_unique_within(key)) {
        return;  // already implied by a key we hold
    }
    std::ranges::sort(key);
    key.erase(std::ranges::unique(key).begin(), key.end());
    unique_keys_.push_back(std::move(key));
}

namespace {

auto literal_type(const Literal& lit) -> ColumnType {
    return std::visit(
        [](const auto& value) -> ColumnType {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, std::int64_t>) {
                return ColumnType::Int64;
            } else if constexpr (std::is_same_v<T, double>) {
                return ColumnType::Float64;
            } else if constexpr (std::is_same_v<T, bool>) {
                return ColumnType::Bool;
            } else if constexpr (std::is_same_v<T, std::string>) {
                return ColumnType::String;
            } else if constexpr (std::is_same_v<T, Date>) {
                return ColumnType::Date;
            } else if constexpr (std::is_same_v<T, DecimalValue>) {
                return ColumnType::Decimal;
            } else if constexpr (std::is_same_v<T, NullScalar>) {
                switch (value.kind) {
                    case ScalarKind::Int:
                        return ColumnType::Int64;
                    case ScalarKind::Double:
                        return ColumnType::Float64;
                    case ScalarKind::Bool:
                        return ColumnType::Bool;
                    case ScalarKind::String:
                        return ColumnType::String;
                    case ScalarKind::Date:
                        return ColumnType::Date;
                    case ScalarKind::Timestamp:
                        return ColumnType::Timestamp;
                    case ScalarKind::Decimal:
                        return ColumnType::Decimal;
                }
                return ColumnType::Int64;
            } else if constexpr (std::is_same_v<T, ValueListPtr>) {
                throw std::logic_error("a list of values has no scalar type");
            } else {
                static_assert(std::is_same_v<T, Timestamp>);
                return ColumnType::Timestamp;
            }
        },
        lit.value);
}

auto is_float(ColumnType t) -> bool {
    return t == ColumnType::Float32 || t == ColumnType::Float64;
}
auto is_int(ColumnType t) -> bool {
    return t == ColumnType::Int32 || t == ColumnType::Int64;
}
auto is_numeric(ColumnType t) -> bool {
    return is_float(t) || is_int(t);
}

/// Target type of a scalar cast call (`Int64(x)`, `Float64(x)`, ...).
auto cast_target(std::string_view callee) -> std::optional<ColumnType> {
    if (callee.starts_with("__ibex_try_")) {
        callee.remove_prefix(std::string_view("__ibex_try_").size());
    }
    if (callee == "Int" || callee == "Int64") {
        return ColumnType::Int64;
    }
    if (callee == "Int32") {
        return ColumnType::Int32;
    }
    if (callee == "Float64") {
        return ColumnType::Float64;
    }
    if (callee == "Float32") {
        return ColumnType::Float32;
    }
    if (callee == "Date") {
        return ColumnType::Date;
    }
    if (callee == "Decimal") {
        return ColumnType::Decimal;
    }
    return std::nullopt;
}

/// Best-effort result type of a computed-field expression given the input
/// schema. Only the cases that are certain are inferred; anything uncertain is
/// nullopt, which keeps the result sound. The runtime `infer_expr_type`
/// (interpreter.cpp) remains the authoritative typing; this mirrors its
/// common, unambiguous cases for the static pass.
auto expr_type(const Expr& expr, const SchemaInfo& input) -> std::optional<ColumnType> {
    if (const auto* col = std::get_if<ColumnRef>(&expr.node)) {
        // A lexical `^name` is a scalar binding whose type this pass does not
        // know; it is deliberately not looked up in the input schema.
        if (col->lexical) {
            return std::nullopt;
        }
        if (const auto* field = input.find(col->name)) {
            return field->type;
        }
        return std::nullopt;
    }
    if (const auto* lit = std::get_if<Literal>(&expr.node)) {
        return literal_type(*lit);
    }
    if (std::holds_alternative<CompareExpr>(expr.node) ||
        std::holds_alternative<LogicalExpr>(expr.node) ||
        std::holds_alternative<IsNullExpr>(expr.node)) {
        return ColumnType::Bool;  // boolean-valued expressions
    }
    if (const auto* bin = std::get_if<BinaryExpr>(&expr.node)) {
        const auto left = expr_type(*bin->left, input);
        const auto right = expr_type(*bin->right, input);
        if (!left.has_value() || !right.has_value()) {
            return std::nullopt;
        }
        if (*left == ColumnType::Decimal || *right == ColumnType::Decimal) {
            // Mirrors the runtime rule: Decimal meets Decimal or Int exactly,
            // `/` yields Float64. Anything else is a runtime type error.
            const auto other = *left == ColumnType::Decimal ? *right : *left;
            if (other != ColumnType::Decimal && !is_int(other)) {
                return std::nullopt;
            }
            return bin->op == ArithmeticOp::Div ? ColumnType::Float64 : ColumnType::Decimal;
        }
        // Date - Date counts days and Timestamp - Timestamp nanoseconds; a
        // date or timestamp moved by such a count keeps its type.
        const bool add = bin->op == ArithmeticOp::Add;
        const bool sub = bin->op == ArithmeticOp::Sub;
        const auto is_temporal = [](ColumnType type) {
            return type == ColumnType::Date || type == ColumnType::Timestamp;
        };
        if (sub && is_temporal(*left) && *left == *right) {
            return ColumnType::Int64;
        }
        if ((add || sub) && is_temporal(*left) && is_int(*right)) {
            return left;
        }
        if (add && is_int(*left) && is_temporal(*right)) {
            return right;
        }
        if (!is_numeric(*left) || !is_numeric(*right)) {
            return std::nullopt;  // non-numeric arithmetic is unsupported / uncertain
        }
        if (bin->op == ArithmeticOp::Div) {
            return ColumnType::Float64;
        }
        if (is_float(*left) || is_float(*right)) {
            return ColumnType::Float64;
        }
        return ColumnType::Int64;
    }
    if (const auto* call = std::get_if<CallExpr>(&expr.node)) {
        if (call->callee == "__case") {
            std::optional<ColumnType> result;
            // Value arms sit at odd positions; the final else, when there is
            // one (odd argument count), follows the pairs.
            std::vector<std::size_t> value_arms;
            for (std::size_t i = 1; i < call->args.size(); i += 2) {
                value_arms.push_back(i);
            }
            if (call->args.size() % 2 == 1) {
                value_arms.push_back(call->args.size() - 1);
            }
            for (const std::size_t i : value_arms) {
                const auto* null_arm = std::get_if<CallExpr>(&call->args[i]->node);
                if ((null_arm != nullptr && null_arm->callee == "__null") ||
                    is_panic_call(*call->args[i])) {
                    continue;  // NULL and panic take the type of the other arms
                }
                const auto type = expr_type(*call->args[i], input);
                if (!type.has_value()) {
                    return std::nullopt;
                }
                if (!result.has_value()) {
                    result = type;
                } else if (is_numeric(*result) && is_numeric(*type)) {
                    result = is_float(*result) || is_float(*type) ? ColumnType::Float64
                                                                  : ColumnType::Int64;
                } else if (*result != *type) {
                    return std::nullopt;
                }
            }
            return result;
        }
        if (call->callee == "__null") {
            return std::nullopt;
        }
        if (auto target = cast_target(call->callee)) {
            return target;
        }
        if ((call->callee == "__ibex_rolling_edge" || call->callee == "__ibex_grouped_endpoint") &&
            !call->args.empty())
            return expr_type(*call->args.front(), input);
        if ((call->callee == "date_trunc" || call->callee == "add_months" ||
             call->callee == "local_time") &&
            !call->args.empty()) {
            return expr_type(*call->args.front(), input);
        }
        if (call->callee == "make_date" || call->callee == "parse_date" ||
            call->callee == "__ibex_r_parse_date") {
            return ColumnType::Date;
        }
        if (call->callee == "parse_timestamp" || call->callee == "__ibex_r_parse_timestamp") {
            return ColumnType::Timestamp;
        }
        if (call->callee == "strftime") {
            return ColumnType::String;
        }
        // Functions that always return Float64.
        if (call->callee == "sqrt" || call->callee == "log" || call->callee == "exp" ||
            call->callee == "log2" || call->callee == "log10" || call->callee == "log1p" ||
            call->callee == "expm1" || call->callee == "pow" || call->callee == "atan2" ||
            call->callee == "round_digits" || call->callee == "round_significant" ||
            call->callee == "__ibex_ordered_diff" || call->callee == "__ibex_rolling_avg_rank" ||
            call->callee == "__ibex_rolling_avg_rank_by" ||
            call->callee == "__ibex_rolling_mean_by" || call->callee == "__ibex_rolling_mean" ||
            call->callee == "rolling_mean" || call->callee == "rolling_median" ||
            call->callee == "rolling_std" || call->callee == "rolling_ewma" ||
            call->callee == "rolling_quantile" || call->callee == "rolling_skew" ||
            call->callee == "rolling_kurtosis" || call->callee == "rolling_cov" ||
            call->callee == "rolling_corr" || call->callee == "rolling_beta") {
            return ColumnType::Float64;
        }
        if (call->callee == "__ibex_numeric_quantile") {
            return ColumnType::Float64;
        }
        if (call->callee == "__ibex_temporal_quantile" || call->callee == "__ibex_rolling_rank" ||
            call->callee == "__ibex_rolling_rank_by" || call->callee == "rolling_count") {
            return ColumnType::Int64;
        }
        if (call->callee == "pad_start" || call->callee == "pad_end" || call->callee == "zfill" ||
            call->callee == "regex_escape" || call->callee == "from_code_point" ||
            call->callee == "regex_extract" || call->callee == "regex_replace" ||
            call->callee == "strip_chars" || call->callee == "strip_chars_start" ||
            call->callee == "strip_chars_end" || call->callee == "to_upper" ||
            call->callee == "to_lower" || call->callee == "__ibex_simple_upper" ||
            call->callee == "__ibex_simple_lower" || call->callee == "to_title" ||
            call->callee == "replace_chars" || call->callee == "split_get" ||
            call->callee == "repeat" || call->callee == "format_fixed" ||
            call->callee == "__ibex_r_fixed" || call->callee == "__ibex_r_number") {
            return ColumnType::String;
        }
        if (call->callee == "length" || call->callee == "byte_length" ||
            call->callee == "regex_count" || call->callee == "regex_find" ||
            call->callee == "index_in") {
            return ColumnType::Int64;
        }
        if (call->callee == "__ibex_list_get") {
            const auto* list = list_argument(*call);
            if (list == nullptr) {
                return std::nullopt;
            }
            return std::visit(
                []<typename T>(const std::vector<T>&) -> ColumnType {
                    if constexpr (std::is_same_v<T, std::string>) {
                        return ColumnType::Categorical;
                    } else {
                        return literal_type(Literal{.value = T{}});
                    }
                },
                list->values);
        }
        if (call->callee == "regex_contains" || call->callee == "like" ||
            call->callee == "contains_fragments" || call->callee == "is_nan") {
            return ColumnType::Bool;
        }
        // `abs` and type-preserving columnar functions return their first
        // argument's type.
        if (call->callee == "abs" || call->callee == "cumsum" || call->callee == "cumprod" ||
            call->callee == "cummax" || call->callee == "cummin" || call->callee == "lag" ||
            call->callee == "lead" || call->callee == "rolling_sum" ||
            call->callee == "__ibex_rolling_sum_by" || call->callee == "__ibex_rolling_sum" ||
            call->callee == "rolling_min" || call->callee == "rolling_max" ||
            call->callee == "rolling_first" || call->callee == "rolling_last") {
            if (!call->args.empty()) {
                const auto arg = expr_type(*call->args.front(), input);
                if (arg.has_value() && is_numeric(*arg)) {
                    return arg;
                }
            }
            return std::nullopt;
        }
        return std::nullopt;
    }
    return std::nullopt;
}

/// Output type of an aggregate, when known with certainty.
auto agg_result_type(const AggSpec& agg, const SchemaInfo& input) -> std::optional<ColumnType> {
    switch (agg.func) {
        case AggFunc::Count:
        case AggFunc::CountDistinct:
            return ColumnType::Int64;
        case AggFunc::Mean:
        case AggFunc::Median:
        case AggFunc::Stddev:
        case AggFunc::Ewma:
        case AggFunc::Quantile:
        case AggFunc::Skew:
        case AggFunc::Kurtosis:
        case AggFunc::Cov:
        case AggFunc::Corr:
        case AggFunc::CorrOrNan:
            // Always produce a Float64 result.
            return ColumnType::Float64;
        case AggFunc::JoinText:
            return ColumnType::String;
        case AggFunc::Sum:
        case AggFunc::SumOrNull:
        case AggFunc::Min:
        case AggFunc::Max:
        case AggFunc::First:
        case AggFunc::Last:
        case AggFunc::FirstNull:
        case AggFunc::LastNull:
        case AggFunc::SqlMax:
            // These preserve the input column's type.
            if (const auto* field = input.find(agg.column.name)) {
                return field->type;
            }
            return std::nullopt;
    }
    return std::nullopt;
}

auto child_schema(const Node& node, const SourceSchemas& sources, std::size_t index = 0)
    -> SchemaInfo {
    if (index >= node.children().size()) {
        return SchemaInfo::unknown();
    }
    return infer_schema(*node.children()[index], sources);
}

/// Drop the unique constraints from a schema that is otherwise passed through,
/// for operators whose row multiplicity breaks them.
auto without_unique_keys(SchemaInfo info) -> SchemaInfo {
    if (!info.is_known()) {
        return info;
    }
    auto out = SchemaInfo::known(info.fields(), info.is_open(), info.time_index());
    out.set_row_facts(info.row_facts());
    return out;
}

/// Whether `info` may have a column `name`.
auto may_have(const SchemaInfo& info, const std::string& name) -> bool {
    return !info.is_known() || info.find(name) != nullptr;
}

auto lists(const std::vector<std::string>& names, const std::string& name) -> bool {
    return std::ranges::find(names, name) != names.end();
}

/// Carry the single-valued columns of `input` that `out` still has, for an
/// operator whose rows take their values from its rows.
void inherit_single_valued(const SchemaInfo& input, SchemaInfo& out) {
    RowFacts facts = out.row_facts();
    for (const auto& name : input.row_facts().single_valued) {
        if (may_have(out, name) && !lists(facts.single_valued, name)) {
            facts.single_valued.push_back(name);
        }
    }
    out.set_row_facts(std::move(facts));
}

/// Carry all of `input`'s row facts, for an operator that also keeps the rows
/// in their order. The time order needs every key it is stated in.
void inherit_row_facts(const SchemaInfo& input, SchemaInfo& out) {
    inherit_single_valued(input, out);
    if (input.row_facts().unnamed_time_index) {
        RowFacts facts = out.row_facts();
        facts.unnamed_time_index = true;
        out.set_row_facts(std::move(facts));
    }
    const auto& within = input.row_facts().time_within;
    if (input.time_index() == out.time_index() &&
        std::ranges::all_of(within, [&](const std::string& key) { return may_have(out, key); })) {
        RowFacts facts = out.row_facts();
        facts.time_within = within;
        out.set_row_facts(std::move(facts));
    }
}

/// `info` for an operator that may put its rows in another order, or keep so
/// few that they are in time order.
auto without_time_order(SchemaInfo info) -> SchemaInfo {
    RowFacts facts = info.row_facts();
    facts.time_within.clear();
    info.set_row_facts(std::move(facts));
    return info;
}

/// Whether `expr` may have one value for all rows of `input`. A name `input`
/// does not have is a scalar.
auto is_single_valued(const Expr& expr, const SchemaInfo& input) -> bool {
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, ColumnRef>) {
                return node.lexical || input.find(node.name) == nullptr ||
                       lists(input.row_facts().single_valued, node.name);
            } else if constexpr (std::is_same_v<T, BinaryExpr>) {
                return is_single_valued(*node.left, input) && is_single_valued(*node.right, input);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                return fn_kind(node.callee) == FnKind::Scalar &&
                       std::ranges::all_of(node.args, [&](const auto& arg) {
                           return is_single_valued(*arg, input);
                       });
            } else {
                return false;
            }
        },
        expr.node);
}

/// Add to `names` the columns that rows passing `predicate` hold one value of:
/// `column == value`, also as a part of an `&&`.
void add_fixed_columns(const Expr& predicate, const SchemaInfo& input,
                       std::vector<std::string>& names) {
    if (const auto* logical = std::get_if<LogicalExpr>(&predicate.node);
        logical != nullptr && logical->op == LogicalOp::And) {
        add_fixed_columns(*logical->left, input, names);
        add_fixed_columns(*logical->right, input, names);
        return;
    }
    const auto* compare = std::get_if<CompareExpr>(&predicate.node);
    if (compare == nullptr || compare->op != CompareOp::Eq) {
        return;
    }
    const auto add = [&](const Expr& side, const Expr& other) {
        const auto* column = std::get_if<ColumnRef>(&side.node);
        if (column != nullptr && !column->lexical && is_single_valued(other, input) &&
            !lists(names, column->name)) {
            names.push_back(column->name);
        }
    };
    add(*compare->left, *compare->right);
    add(*compare->right, *compare->left);
}

/// The row facts of `update` over `input`. Its fields run in order.
auto updated_row_facts(const UpdateNode& update, SchemaInfo input) -> RowFacts {
    // The rows of a grouped update come out group by group.
    if (!update.group_by().empty()) {
        input = without_time_order(std::move(input));
    }
    const auto assign = [&](const std::string& name, bool single_valued) {
        RowFacts facts = input.row_facts();
        std::erase(facts.single_valued, name);
        if (single_valued) {
            facts.single_valued.push_back(name);
        }
        if (lists(facts.time_within, name)) {
            facts.time_within.clear();
        }
        input.set_row_facts(std::move(facts));
    };
    for (const auto& field : update.fields()) {
        assign(field.alias, update.guard() == nullptr && is_single_valued(field.expr, input));
    }
    for (const auto& tuple : update.tuple_fields()) {
        for (const auto& alias : tuple.aliases) {
            assign(alias, false);
        }
        if (tuple.aliases.empty()) {
            input = without_time_order(std::move(input));  // merges another table's columns
        }
    }
    return input.row_facts();
}

/// Carry `input`'s unique constraints into `out` for an operator that only
/// drops or reorders rows, keeping each key whose columns all survive. Dropping
/// rows cannot make a unique tuple repeat, so every surviving key still holds.
void inherit_unique_keys(const SchemaInfo& input, SchemaInfo& out) {
    for (const auto& key : input.unique_keys()) {
        const bool survives = std::ranges::all_of(
            key, [&](const std::string& name) { return out.find(name) != nullptr; });
        if (survives) {
            out.add_unique_key(key);
        }
    }
}

/// Schema of projecting `columns` out of `input`. Shared by `Project` and the
/// fused nodes that end in a projection, so the two cannot drift apart.
///
/// Known even from an Unknown input: the projection itself fixes the output
/// column set, whatever it reads.
auto project_schema(const std::vector<ColumnRef>& columns, const SchemaInfo& input) -> SchemaInfo {
    std::vector<SchemaField> out;
    out.reserve(columns.size());
    bool open = false;
    const bool marker_first =
        input.time_index().has_value() && !columns.empty() && columns.front().name.empty();
    for (const auto& ref : columns) {
        if (ref.name.empty()) {
            // Internal Project marker: retain the runtime time index. When the
            // input does not name one, the output has a column this cannot,
            // and of an input not known at all, one a query may well name.
            if (!input.is_known()) {
                return SchemaInfo::unknown();
            }
            const auto* index =
                input.time_index().has_value() ? input.find(*input.time_index()) : nullptr;
            if (index != nullptr) {
                out.push_back(*index);
            } else {
                open = true;
            }
            continue;
        }
        if (marker_first && ref.name == *input.time_index()) {
            continue;  // the marker before it put it out
        }
        // A projection moves a column, so every proof about its values -- type
        // and nullability alike -- moves with it.
        if (const auto* field = input.find(ref.name)) {
            out.push_back(*field);
        } else {
            out.push_back(SchemaField{.name = ref.name, .type = std::nullopt});
        }
    }
    // Keep the time index only if the projection retains that column, under
    // its own name or as a copy.
    std::optional<std::string> time_index;
    if (input.time_index().has_value()) {
        const bool kept = std::ranges::any_of(columns, [&](const ColumnRef& ref) {
            return ref.name.empty() || ref.name == *input.time_index();
        });
        if (kept) {
            time_index = input.time_index();
        } else if (const auto copy =
                       std::ranges::find(columns, *input.time_index(), &ColumnRef::copy_of);
                   copy != columns.end()) {
            time_index = copy->name;
        }
    }
    SchemaInfo result = SchemaInfo::known(std::move(out), open, std::move(time_index));
    // Row-preserving, so a key survives iff the projection keeps all its columns.
    inherit_unique_keys(input, result);
    inherit_row_facts(input, result);
    if (std::ranges::none_of(columns, [](const ColumnRef& ref) { return ref.name.empty(); })) {
        // A time index without a name is dropped, or named here.
        RowFacts facts = result.row_facts();
        facts.unnamed_time_index = false;
        result.set_row_facts(std::move(facts));
    }
    return result;
}

/// Schema of adding/replacing `fields` (and `tuple_fields`) on `input`. Shared
/// by `Update` and the fused node that contains one.
///
/// Existing columns are retained, so they must be known: an Unknown input gives
/// an Unknown result.
auto update_schema(const std::vector<FieldSpec>& fields,
                   const std::vector<TupleFieldSpec>& tuple_fields, const SchemaInfo& input,
                   bool guarded) -> SchemaInfo {
    if (!input.is_known()) {
        return SchemaInfo::unknown();
    }
    std::vector<SchemaField> out = input.fields();
    const auto upsert = [&out](const std::string& name, std::optional<ColumnType> type,
                               Nullability nulls) {
        for (auto& field : out) {
            if (field.name == name) {
                field.type = type;
                // An assignment replaces the column's values outright, so any
                // proof the old column carried is gone with them -- including
                // when the new expression is the unproven one.
                field.nulls = nulls;
                return;
            }
        }
        out.push_back(SchemaField{.name = name, .type = type, .nulls = nulls});
    };
    for (const auto& field : fields) {
        // An unguarded update's fields run in order: each reads the columns
        // as the fields before it left them. A guarded update's fields all
        // read the rows as they arrived (its snapshot).
        const SchemaInfo running =
            guarded ? input : SchemaInfo::known(out, input.is_open(), input.time_index());
        auto nulls = expr_nullability(field.expr, running);
        if (guarded) {
            // Unmatched rows retain the original value.
            const auto* original = input.find(field.alias);
            nulls = original ? weaker(original->nulls, nulls) : Nullability::Maybe;
        }
        upsert(field.alias, expr_type(field.expr, running), nulls);
    }
    for (const auto& tuple : tuple_fields) {
        for (const auto& alias : tuple.aliases) {
            upsert(alias, std::nullopt, Nullability::Maybe);
        }
    }
    // Update retains every existing column, so the time index survives.
    SchemaInfo result = SchemaInfo::known(std::move(out), input.is_open(), input.time_index());
    // A key survives only if the update rewrote none of its columns: assigning a
    // column keeps its name but replaces its values, and nothing says the new
    // ones are still distinct.
    robin_hood::unordered_set<std::string> assigned;
    for (const auto& field : fields) {
        assigned.insert(field.alias);
    }
    for (const auto& tuple : tuple_fields) {
        assigned.insert(tuple.aliases.begin(), tuple.aliases.end());
    }
    for (const auto& key : input.unique_keys()) {
        const bool untouched = std::ranges::none_of(
            key, [&](const std::string& name) { return assigned.contains(name); });
        if (untouched) {
            result.add_unique_key(key);
        }
    }
    return result;
}

/// Apply a filter's proofs to the schema flowing through it.
auto filtered_schema(const Expr& predicate, SchemaInfo input) -> SchemaInfo {
    RowFacts facts = input.row_facts();
    add_fixed_columns(predicate, input, facts.single_valued);
    input.set_row_facts(std::move(facts));
    if (!input.is_known()) {
        return input;
    }
    const robin_hood::unordered_set<std::string> proved = filter_proved_non_null(predicate);
    if (proved.empty()) {
        return input;
    }
    std::vector<SchemaField> fields = input.fields();
    for (auto& field : fields) {
        if (proved.contains(field.name)) {
            field.nulls = Nullability::Never;
        }
    }
    SchemaInfo result = SchemaInfo::known(std::move(fields), input.is_open(), input.time_index());
    // Row-dropping, so every unique key survives -- the same reason
    // `inherit_unique_keys` gives.
    inherit_unique_keys(input, result);
    inherit_row_facts(input, result);
    return result;
}

/// Unique constraints a join's output inherits from its inputs. Each follows
/// from the join's definition alone -- no data, no statistics.
///
/// The pivot is the same fact the cardinality estimator turns on: when one side
/// is unique on (a subset of) the join keys, every row of the *other* side
/// matches at most one row across it, so the output rows are in bijection with
/// a subset of that side's rows and every constraint that held there still
/// holds.
void add_join_unique_keys(const JoinNode& join, const SchemaInfo& left, const SchemaInfo& right,
                          const std::vector<JoinOutputColumn>& plan, SchemaInfo& out) {
    robin_hood::unordered_map<std::string, std::string> left_out_name;
    for (const auto& column : plan) {
        if (column.side == JoinOutputSide::Left) {
            left_out_name.emplace(left.fields()[column.source_index].name, column.name);
        }
    }
    const auto left_key_in_output = [&](const UniqueKey& key) -> std::optional<UniqueKey> {
        UniqueKey renamed;
        renamed.reserve(key.size());
        for (const std::string& name : key) {
            const auto found = left_out_name.find(name);
            if (found == left_out_name.end()) {
                return std::nullopt;
            }
            renamed.push_back(found->second);
        }
        return renamed;
    };

    // Where each right column ends up in the output. The planner renames a
    // colliding right column rather than dropping it, so a right constraint
    // naming one carries over — under the planner's name. The exception is a
    // folded key, which the planner folds into the left column: the join
    // equates the two, so the constraint carries over under the left name.
    robin_hood::unordered_map<std::string, std::string> right_out_name;
    for (const auto& column : plan) {
        if (column.side == JoinOutputSide::Right) {
            right_out_name.emplace(right.fields()[column.source_index].name, column.name);
        }
    }
    for (const auto& key : join.keys()) {
        if (key.folds_output()) {
            right_out_name.emplace(key.right, key.output_name());
        }
    }
    // Restates a right-side constraint in output names, or fails if any of its
    // columns did not reach the output (semi/anti drop the right side whole).
    const auto right_key_in_output = [&](const UniqueKey& key) -> std::optional<UniqueKey> {
        UniqueKey renamed;
        renamed.reserve(key.size());
        for (const std::string& name : key) {
            const auto found = right_out_name.find(name);
            if (found == right_out_name.end()) {
                return std::nullopt;
            }
            renamed.push_back(found->second);
        }
        return renamed;
    };
    const auto keep_left = [&] {
        for (const auto& key : left.unique_keys()) {
            if (auto renamed = left_key_in_output(key)) {
                out.add_unique_key(std::move(*renamed));
            }
        }
    };
    const auto keep_right = [&] {
        for (const auto& key : right.unique_keys()) {
            if (auto renamed = right_key_in_output(key)) {
                out.add_unique_key(std::move(*renamed));
            }
        }
    };

    switch (join.kind()) {
        case JoinKind::Semi:
        case JoinKind::Anti:
            // Selects left rows; the right contributes neither rows nor columns.
            keep_left();
            return;
        case JoinKind::Inner:
            // A proof, or a declaration the executor is about to check. The
            // two are interchangeable here: `expect n:1` says each left row
            // matches at most one right row, which is exactly what makes a
            // left-side unique key still unique in the output — and a run whose
            // data disagrees fails instead of producing rows this describes
            // wrongly. Same standing as an ascription.
            if (join.expect().right_at_most_one() ||
                right.is_unique_within(right_join_key_names(join.keys()))) {
                keep_left();
            }
            if (join.expect().left_at_most_one() ||
                left.is_unique_within(left_join_key_names(join.keys()))) {
                keep_right();
            }
            return;
        case JoinKind::Cross:
            // Every (l, r) pair appears exactly once, so a left key and a right
            // key *together* identify a row -- neither does alone. The common
            // shape is a decorrelated scalar subquery, whose right side is an
            // ungrouped aggregate: its key is empty, so the pair is just the
            // left's key.
            for (const auto& left_key : left.unique_keys()) {
                auto left_renamed = left_key_in_output(left_key);
                if (!left_renamed.has_value()) {
                    continue;
                }
                for (const auto& right_key : right.unique_keys()) {
                    auto renamed = right_key_in_output(right_key);
                    if (!renamed.has_value()) {
                        continue;
                    }
                    UniqueKey combined = *left_renamed;
                    combined.insert(combined.end(), renamed->begin(), renamed->end());
                    out.add_unique_key(std::move(combined));
                }
            }
            return;
        case JoinKind::Left:
        case JoinKind::Right:
        case JoinKind::Outer:
        case JoinKind::Asof:
            // Not modelled: the outer kinds pad with null rows and Asof matches
            // on an inequality, so neither reduces to the argument above.
            return;
    }
}

}  // namespace

namespace {

auto type_name(ColumnType type) -> std::string_view {
    switch (type) {
        case ColumnType::Int32:
            return "Int32";
        case ColumnType::Int64:
            return "Int64";
        case ColumnType::Float32:
            return "Float32";
        case ColumnType::Float64:
            return "Float64";
        case ColumnType::Bool:
            return "Bool";
        case ColumnType::String:
            return "String";
        case ColumnType::Date:
            return "Date";
        case ColumnType::Timestamp:
            return "Timestamp";
        case ColumnType::Categorical:
            return "Categorical";
        case ColumnType::Decimal:
            return "Decimal";
    }
    return "?";
}

auto check_one(const AscribeNode& asc, const SchemaInfo& input)
    -> std::expected<void, std::string> {
    for (const auto& field : asc.schema()) {
        const auto* have = input.find(field.name);
        if (have == nullptr) {
            return std::unexpected("schema ascription: missing column '" + field.name + "'");
        }
        if (field.type.has_value() && have->type.has_value() &&
            !ascription_type_satisfies(*have->type, *field.type)) {
            return std::unexpected("schema ascription: column '" + field.name + "' is " +
                                   std::string(type_name(*have->type)) +
                                   " but the ascription requires " +
                                   std::string(type_name(*field.type)));
        }
    }
    return {};
}

/// Whether the input already proves every column the ascription asserts
/// non-null. If not, the data must be checked for nulls, so the ascription is
/// not settled before execution.
auto proves_declared_non_null(const AscribeNode& asc, const SchemaInfo& input) -> bool {
    return std::ranges::all_of(asc.schema(), [&](const SchemaField& field) {
        if (field.nulls != Nullability::Never) {
            return true;
        }
        const auto* have = input.find(field.name);
        return have != nullptr && have->non_null();
    });
}

}  // namespace

auto check_ascriptions(Node& root, const SourceSchemas& sources)
    -> std::expected<void, std::string> {
    for (const auto& child : root.children()) {
        if (child != nullptr) {
            if (auto below = check_ascriptions(*child, sources); !below.has_value()) {
                return below;
            }
        }
    }
    if (root.kind() != NodeKind::Ascribe || root.children().empty() ||
        root.children().front() == nullptr) {
        return {};
    }
    const SchemaInfo input = infer_schema(*root.children().front(), sources);
    if (!input.is_known() || input.is_open()) {
        // Nothing to prove it against; the interpreter checks it against data.
        return {};
    }
    auto& asc = node_cast<AscribeNode>(root);
    if (auto ok = check_one(asc, input); !ok.has_value()) {
        return ok;
    }
    if (proves_declared_non_null(asc, input)) {
        asc.set_checked();
    }
    return {};
}

auto fuse_checked_ascriptions(NodePtr root) -> NodePtr {
    if (!root) {
        return root;
    }
    auto& kids = root->mutable_children();
    for (auto& child : kids) {
        if (child != nullptr) {
            child = fuse_checked_ascriptions(std::move(child));
        }
    }
    if (root->kind() != NodeKind::Ascribe) {
        return root;
    }
    const auto& asc = node_cast<AscribeNode>(*root);
    // A proven parameter check is an identity on the data: nothing to keep.
    if (asc.checked() && !asc.narrows() && kids.size() == 1 && kids.front() != nullptr) {
        return std::move(kids.front());
    }
    if (!asc.checked() || !asc.narrows() || kids.size() != 1 || kids.front() == nullptr ||
        kids.front()->kind() != NodeKind::Scan) {
        return root;
    }
    NodePtr scan_owned = std::move(kids.front());
    auto& scan = node_cast<ScanNode>(*scan_owned);
    scan.set_ascribed_schema(asc.schema(), asc.open());
    return scan_owned;
}

namespace {

/// The granularity at which the *runtime* compares two join keys. Its column
/// variant holds one integer width and one float width, and reports a
/// dictionary-encoded column as a string, so several IR types share a kind.
/// Comparing at this granularity is what keeps the static check from rejecting
/// a join the executor would have run.
enum class KeyKind : std::uint8_t {
    Int,
    Float,
    Bool,
    String,
    Date,
    Timestamp,
    /// Kept apart from Int: a decimal key joins only a decimal key (scales
    /// are aligned at run time), never an integer one.
    Decimal,
};

auto key_kind(ColumnType type) -> KeyKind {
    switch (type) {
        case ColumnType::Int32:
        case ColumnType::Int64:
            return KeyKind::Int;
        case ColumnType::Float32:
        case ColumnType::Float64:
            return KeyKind::Float;
        case ColumnType::Bool:
            return KeyKind::Bool;
        case ColumnType::String:
        case ColumnType::Categorical:
            // A dictionary-encoded column still compares as a string join
            // key at this granularity -- see the enum's own doc comment.
            return KeyKind::String;
        case ColumnType::Date:
            return KeyKind::Date;
        case ColumnType::Timestamp:
            return KeyKind::Timestamp;
        case ColumnType::Decimal:
            return KeyKind::Decimal;
    }
    return KeyKind::String;
}

auto format_field_names(const SchemaInfo& info) -> std::string {
    std::string out;
    for (const auto& field : info.fields()) {
        if (!out.empty()) {
            out.append(", ");
        }
        out.append(field.name);
    }
    if (info.is_open()) {
        out.append(out.empty() ? "..." : ", ...");
    }
    return out;
}

auto check_one_join(const JoinNode& join, const SchemaInfo& left, const SchemaInfo& right)
    -> std::optional<std::string> {
    for (const auto& key : join.keys()) {
        const auto* left_field = left.find(key.left);
        const auto* right_field = right.find(key.right);
        // Open schemas admit extra physical columns, but those columns are not
        // addressable until an ascription names them. Every referenced join
        // key therefore has to appear in the declared portion on both sides.
        if (left_field == nullptr) {
            return "join key '" + key.left +
                   "' not found on the left side (available: " + format_field_names(left) + ")";
        }
        if (right_field == nullptr) {
            return "join key '" + key.right +
                   "' not found on the right side (available: " + format_field_names(right) + ")";
        }
        if (!left_field->type.has_value() || !right_field->type.has_value()) {
            continue;  // an untyped column is still known to exist
        }
        if (key_kind(*left_field->type) != key_kind(*right_field->type)) {
            return "join key type mismatch: left '" + key.left + "' is " +
                   std::string(type_name(*left_field->type)) + " but right '" + key.right +
                   "' is " + std::string(type_name(*right_field->type));
        }
    }

    std::vector<std::string_view> left_names;
    std::vector<std::string_view> right_names;
    left_names.reserve(left.fields().size());
    right_names.reserve(right.fields().size());
    for (const auto& field : left.fields()) {
        left_names.emplace_back(field.name);
    }
    for (const auto& field : right.fields()) {
        right_names.emplace_back(field.name);
    }
    // An open schema hides columns, so it can hide a collision -- but never
    // invent one. Reporting what the listed names prove is still sound.
    auto planned =
        plan_join_output(join.kind(), join.keys(), left_names, right_names, join.suffix());
    if (!planned.has_value()) {
        return planned.error();
    }
    return std::nullopt;
}

}  // namespace

auto check_joins(const Node& node, const SourceSchemas& sources) -> std::optional<std::string> {
    if (node.kind() == NodeKind::Program) {
        const auto& program = node_cast<ProgramNode>(node);
        for (const auto& pre : program.preamble()) {
            if (auto err = check_joins(*pre, sources)) {
                return err;
            }
        }
        return check_joins(program.main_node(), sources);
    }

    for (const auto& child : node.children()) {
        if (child != nullptr) {
            if (auto err = check_joins(*child, sources)) {
                return err;
            }
        }
    }

    if (node.kind() != NodeKind::Join) {
        return std::nullopt;
    }
    const SchemaInfo left = child_schema(node, sources, 0);
    const SchemaInfo right = child_schema(node, sources, 1);
    if (!left.is_known() || !right.is_known()) {
        return std::nullopt;  // nothing to prove it against; the runtime checks the data
    }
    return check_one_join(node_cast<JoinNode>(node), left, right);
}

auto extern_call_site_key(const std::string& callee, const std::vector<Expr>& args)
    -> std::optional<std::string> {
    std::string key = callee;
    key += '(';
    const auto append_literal = [&key](const Literal& literal) {
        std::visit(
            [&](const auto& value) {
                using T = std::decay_t<decltype(value)>;
                if constexpr (std::is_same_v<T, std::string>) {
                    key += '"';
                    key += value;
                    key += '"';
                } else if constexpr (std::is_same_v<T, std::int64_t> || std::is_same_v<T, double> ||
                                     std::is_same_v<T, bool>) {
                    key += std::to_string(value);
                } else if constexpr (std::is_same_v<T, Date>) {
                    key += "d" + std::to_string(value.days);
                } else if constexpr (std::is_same_v<T, DecimalValue>) {
                    key += "m" + decimal::to_string(value);
                } else if constexpr (std::is_same_v<T, NullScalar>) {
                    key += "n" + std::to_string(static_cast<int>(value.kind)) + "_" +
                           std::to_string(value.decimal.precision) + "_" +
                           std::to_string(value.decimal.scale);
                } else if constexpr (std::is_same_v<T, ValueListPtr>) {
                    throw std::logic_error("a list of values is not an extern argument");
                } else {
                    key += "t" + std::to_string(value.nanos);
                }
            },
            literal.value);
        key += ',';
    };
    for (const auto& arg : args) {
        // A `Series<T>` argument is its elements in order.
        if (const auto* series = as_series_arg(arg)) {
            key += "S[";
            for (const auto& element : series->args) {
                const auto* literal =
                    element == nullptr ? nullptr : std::get_if<Literal>(&element->node);
                if (literal == nullptr) {
                    return std::nullopt;
                }
                append_literal(*literal);
            }
            key += "],";
            continue;
        }
        const auto* literal = std::get_if<Literal>(&arg.node);
        if (literal == nullptr) {
            return std::nullopt;
        }
        append_literal(*literal);
    }
    key += ')';
    return key;
}

auto infer_schema(const Node& node, const SourceSchemas& sources) -> SchemaInfo {
    switch (node.kind()) {
        case NodeKind::Program:
            return infer_schema(node_cast<ProgramNode>(node).main_node(), sources);

        case NodeKind::Scan: {
            const auto& scan = node_cast<ScanNode>(node);
            if (const auto& asc = scan.ascribed_schema(); asc.has_value()) {
                // Mirrors the Ascribe case below: the ascription fixes names
                // and types, the underlying source (when known) still fixes
                // nullability -- fusion moved the node, not the reasoning.
                std::vector<SchemaField> out = asc->fields;
                if (const auto it = sources.find(scan.source_name()); it != sources.end()) {
                    for (auto& field : out) {
                        if (const auto* from_input = it->second.find(field.name)) {
                            field.nulls = from_input->nulls;
                        }
                    }
                }
                return SchemaInfo::known(std::move(out), /*open=*/false);
            }
            if (const auto it = sources.find(scan.source_name()); it != sources.end()) {
                return it->second;
            }
            return SchemaInfo::unknown();
        }
        case NodeKind::ExternCall: {
            const auto& call = node_cast<ExternCallNode>(node);
            // A call-site schema is what this specific reader call returns, and
            // beats the callee's declared one, which is per-function and so
            // cannot describe a generic reader like parquet::read.
            if (const auto key = extern_call_site_key(call.callee(), call.args())) {
                if (const auto it = sources.find(*key); it != sources.end()) {
                    return it->second;
                }
            }
            if (const auto it = sources.find(call.callee()); it != sources.end()) {
                return it->second;
            }
            return SchemaInfo::unknown();
        }

        // Pure row-shaping operators: schema, time index and unique constraints
        // all pass through. These only drop or reorder rows.
        case NodeKind::Order:
        case NodeKind::Head:
        case NodeKind::Tail:
            return without_time_order(child_schema(node, sources));
        case NodeKind::CollectPoison:
            return child_schema(node, sources);

        // Filter is row-shaping too, but the rows it drops are informative: a
        // predicate that reached `true` read a value from every column it
        // propagated null through.
        case NodeKind::Filter:
            return filtered_schema(node_cast<FilterNode>(node).predicate(),
                                   child_schema(node, sources));

        case NodeKind::Distinct: {
            // Deduplicates whole rows, so all columns together are unique by
            // construction -- but only once we know what "all columns" are. An
            // open schema may hide the column that separates two rows agreeing
            // on every listed one.
            SchemaInfo out = without_time_order(child_schema(node, sources));
            if (out.is_known() && !out.is_open()) {
                UniqueKey all;
                all.reserve(out.fields().size());
                for (const auto& field : out.fields()) {
                    all.push_back(field.name);
                }
                out.add_unique_key(std::move(all));
            }
            return out;
        }

        // Schema passes through; unique constraints do not. Rbind concatenates
        // rows (its operands share child[0]'s schema), so a tuple unique within
        // one operand can repeat across them. Window's row multiplicity is not
        // modelled here.
        case NodeKind::Window: {
            return without_unique_keys(child_schema(node, sources));
        }
        case NodeKind::Rbind: {
            // The operands share child[0]'s column set, so its names and types
            // describe the result -- but its *rows* do not. A column null-free
            // in the first operand is only null-free in the concatenation when
            // it is null-free in every operand, so each proof has to survive a
            // vote rather than ride along with the schema it was written on.
            SchemaInfo result = without_unique_keys(child_schema(node, sources));
            result.set_row_facts({});  // nor what one operand's rows have in common
            if (!result.is_known()) {
                return result;
            }
            std::vector<SchemaField> fields = result.fields();
            for (std::size_t i = 1; i < node.children().size(); ++i) {
                const SchemaInfo operand = child_schema(node, sources, i);
                for (auto& field : fields) {
                    const auto* other = operand.is_known() ? operand.find(field.name) : nullptr;
                    field.nulls =
                        weaker(field.nulls, other != nullptr ? other->nulls : Nullability::Maybe);
                }
            }
            return SchemaInfo::known(std::move(fields), result.is_open(), result.time_index());
        }

        case NodeKind::Index: {
            const SchemaInfo input = child_schema(node, sources);
            const auto& index = node_cast<IndexNode>(node);
            const auto& keys = index.keys();
            const auto type_known = [&](const std::string& name) {
                const auto* field = input.find(name);
                return field != nullptr && field->type.has_value();
            };
            // A key whose type is not known may or may not be the time index.
            const bool decided = index.time_key().has_value()
                                     ? type_known(*index.time_key())
                                     : std::ranges::all_of(keys, type_known, &OrderKey::name);
            auto time_index = std::expected<std::optional<std::string>, std::string>{};
            if (input.is_known() && decided) {
                time_index = index_time_key(keys, index.time_key(), [&](const std::string& name) {
                    return is_time(input.find(name)->type);
                });
            }
            if (!input.is_known() || !decided || !time_index.has_value()) {
                SchemaInfo unknown;
                inherit_single_valued(input, unknown);
                return unknown;
            }
            RowFacts facts;
            if (time_index->has_value()) {
                for (const auto& key : keys) {
                    if (key.name == **time_index) {
                        break;
                    }
                    // A Date may be the day of the time index, and time then
                    // ascends over all rows.
                    if (type_known(key.name) && !is_time(input.find(key.name)->type) &&
                        !lists(facts.time_within, key.name)) {
                        facts.time_within.push_back(key.name);
                    }
                }
            }
            SchemaInfo result =
                SchemaInfo::known(input.fields(), input.is_open(), std::move(*time_index));
            inherit_unique_keys(input, result);  // row-preserving
            result.set_row_facts(std::move(facts));
            inherit_single_valued(input, result);
            return result;
        }

        case NodeKind::AsTimeframe: {
            // Designates the time-index column. An integer one is converted to
            // Timestamp at run time; a Date or Timestamp keeps its type, and an
            // unknown type stays unknown, since it may be either.
            const auto& atf = node_cast<AsTimeframeNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            if (!input.is_known()) {
                return SchemaInfo::unknown();
            }
            std::vector<SchemaField> out = input.fields();
            for (auto& field : out) {
                if (field.name == atf.column() &&
                    (field.type == ColumnType::Int64 || field.type == ColumnType::Int32)) {
                    field.type = ColumnType::Timestamp;
                }
            }
            SchemaInfo result = SchemaInfo::known(std::move(out), input.is_open(), atf.column());
            inherit_unique_keys(input, result);  // row-preserving
            inherit_single_valued(input, result);
            return result;
        }

        case NodeKind::Project:
            return project_schema(node_cast<ProjectNode>(node).columns(),
                                  child_schema(node, sources));

        case NodeKind::Rename: {
            const auto& rename = node_cast<RenameNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            if (!input.is_known()) {
                return SchemaInfo::unknown();
            }
            std::vector<SchemaField> out = input.fields();
            std::optional<std::string> time_index = input.time_index();
            std::vector<UniqueKey> keys = input.unique_keys();
            const ColumnNameMap names(rename.renames());
            for (auto& field : out) {
                field.name = names.output_name(field.name);
            }
            if (time_index.has_value()) {
                *time_index = names.output_name(*time_index);
            }
            // Renaming changes what to call a constraint, never whether it
            // holds. All names are mapped from the original input schema, so a
            // braced multi-rename has the same simultaneous semantics here as
            // it does at execution.
            for (auto& key : keys) {
                for (auto& name : key) {
                    name = names.output_name(name);
                }
            }
            SchemaInfo result =
                SchemaInfo::known(std::move(out), input.is_open(), std::move(time_index));
            for (auto& key : keys) {
                result.add_unique_key(std::move(key));
            }
            RowFacts facts = input.row_facts();
            for (auto* columns : {&facts.single_valued, &facts.time_within}) {
                for (auto& name : *columns) {
                    name = names.output_name(name);
                }
            }
            result.set_row_facts(std::move(facts));
            return result;
        }

        case NodeKind::Update: {
            const auto& update = node_cast<UpdateNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            SchemaInfo result = update_schema(update.fields(), update.tuple_fields(), input,
                                              update.guard() != nullptr);
            result.set_row_facts(updated_row_facts(update, input));
            // `update = expr` merges every column of its source, under the
            // source's own names: known only when the source's schema is.
            for (const auto& tuple : update.tuple_fields()) {
                if (!tuple.aliases.empty() || !result.is_known()) {
                    continue;
                }
                const SchemaInfo merged = tuple.source != nullptr
                                              ? infer_schema(*tuple.source, sources)
                                              : SchemaInfo::unknown();
                if (!merged.is_known()) {
                    return SchemaInfo::unknown();
                }
                std::vector<SchemaField> out = result.fields();
                for (const auto& field : merged.fields()) {
                    const auto same = std::ranges::find_if(
                        out, [&](const SchemaField& f) { return f.name == field.name; });
                    if (same != out.end()) {
                        *same = field;
                    } else {
                        out.push_back(field);
                    }
                }
                SchemaInfo with = SchemaInfo::known(
                    std::move(out), result.is_open() || merged.is_open(), result.time_index());
                for (const auto& key : result.unique_keys()) {
                    if (std::ranges::none_of(key, [&](const std::string& name) {
                            return merged.find(name) != nullptr;
                        })) {
                        with.add_unique_key(key);
                    }
                }
                result = std::move(with);
            }
            return result;
        }

        case NodeKind::Map: {
            // `map` keeps only its named fields, one row per input row. Each
            // field reads the input schema (like `update`); no column survives
            // implicitly, so no time index and no unique key carries through.
            const auto& map_node = node_cast<MapNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            if (!input.is_known()) {
                return SchemaInfo::unknown();
            }
            std::vector<SchemaField> out;
            out.reserve(map_node.fields().size());
            for (const auto& field : map_node.fields()) {
                out.push_back(SchemaField{.name = field.alias,
                                          .type = expr_type(field.expr, input),
                                          .nulls = expr_nullability(field.expr, input)});
            }
            SchemaInfo result = SchemaInfo::known(std::move(out));
            RowFacts facts;
            for (const auto& field : map_node.fields()) {
                if (is_single_valued(field.expr, input)) {
                    facts.single_valued.push_back(field.alias);
                }
            }
            result.set_row_facts(std::move(facts));
            return result;
        }

        case NodeKind::Aggregate: {
            // Output: group-by key columns followed by one column per aggregate.
            // Known even from an Unknown child (the output column set is fixed),
            // though key/aggregate types may be unresolved.
            const auto& agg = node_cast<AggregateNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            std::vector<SchemaField> out;
            out.reserve(agg.group_by().size() + agg.aggregations().size());
            const bool grouped = !agg.group_by().empty();
            for (const auto& key : agg.group_by()) {
                // A key column holds one of the values it grouped, so it is
                // null-free exactly when the column it grouped was. (A null key
                // forms its own group and reaches the output as a null.)
                if (const auto* field = input.find(key.name)) {
                    out.push_back(*field);
                } else {
                    out.push_back(SchemaField{.name = key.name, .type = std::nullopt});
                }
            }
            for (const auto& spec : agg.aggregations()) {
                out.push_back(SchemaField{.name = spec.alias,
                                          .type = agg_result_type(spec, input),
                                          .nulls = agg_nullability(spec, input, grouped)});
            }
            SchemaInfo result = SchemaInfo::known(std::move(out));
            // One row per distinct group, so the group keys are unique by
            // construction -- and, like the column set above, true whatever the
            // input turns out to be. An ungrouped aggregate collapses to a
            // single row: that is the empty key, no column needed to tell its
            // rows apart.
            UniqueKey keys;
            keys.reserve(agg.group_by().size());
            for (const auto& key : agg.group_by()) {
                keys.push_back(key.name);
            }
            result.add_unique_key(std::move(keys));
            inherit_single_valued(input, result);
            return result;
        }

        case NodeKind::Join: {
            const auto& join = node_cast<JoinNode>(node);
            const SchemaInfo left = child_schema(node, sources, 0);
            const SchemaInfo right = child_schema(node, sources, 1);
            if (!left.is_known() || !right.is_known()) {
                return SchemaInfo::unknown();
            }
            // Output columns and their names come from the shared planner, so
            // inference cannot drift from what the executors materialize.
            const auto field_names = [](const SchemaInfo& info) {
                std::vector<std::string_view> names;
                names.reserve(info.fields().size());
                for (const auto& field : info.fields()) {
                    names.emplace_back(field.name);
                }
                return names;
            };
            const std::vector<std::string_view> left_names = field_names(left);
            const std::vector<std::string_view> right_names = field_names(right);
            const auto planned =
                plan_join_output(join.kind(), join.keys(), left_names, right_names, join.suffix());
            if (!planned.has_value()) {
                // An unresolved collision has no output schema to describe.
                // Inference stays total; `check_joins()` raises the diagnostic
                // where both schemas are known, and the executor where they
                // are not.
                return SchemaInfo::unknown();
            }
            const std::vector<JoinOutputColumn>& plan = *planned;

            std::vector<SchemaField> out;
            out.reserve(plan.size());
            for (const auto& column : plan) {
                const SchemaInfo& source = column.side == JoinOutputSide::Left ? left : right;
                SchemaField emitted = source.fields()[column.source_index];
                emitted.name = column.name;
                out.push_back(std::move(emitted));
            }
            apply_join_nullability(join, left, right, plan, out);

            // An asof join's result is a TimeFrame on its left time index; any
            // other join's is a DataFrame.
            std::optional<std::string> time_index;
            if (join.kind() == JoinKind::Asof && left.time_index().has_value()) {
                const auto index = std::ranges::find_if(plan, [&](const JoinOutputColumn& column) {
                    return column.side == JoinOutputSide::Left &&
                           left_names[column.source_index] == *left.time_index();
                });
                if (index != plan.end()) {
                    time_index = index->name;
                }
            }

            const bool left_only = join.kind() == JoinKind::Semi || join.kind() == JoinKind::Anti;
            SchemaInfo result = SchemaInfo::known(
                std::move(out), left_only ? left.is_open() : (left.is_open() || right.is_open()),
                std::move(time_index));
            add_join_unique_keys(join, left, right, plan, result);
            RowFacts facts;
            for (const auto& column : plan) {
                const bool from_left = column.side == JoinOutputSide::Left;
                const SchemaInfo& source = from_left ? left : right;
                const std::string& name = source.fields()[column.source_index].name;
                // A key equals the key of the other side.
                const bool by_key =
                    from_left && std::ranges::any_of(join.keys(), [&](const auto& key) {
                        return key.left == name &&
                               lists(right.row_facts().single_valued, key.right);
                    });
                if (by_key || lists(source.row_facts().single_valued, name)) {
                    facts.single_valued.push_back(column.name);
                }
            }
            result.set_row_facts(std::move(facts));
            return result;
        }

        case NodeKind::Construct: {
            const auto& construct = node_cast<ConstructNode>(node);
            std::vector<SchemaField> out;
            out.reserve(construct.columns().size());
            for (const auto& col : construct.columns()) {
                std::optional<ColumnType> type;
                Nullability nulls = Nullability::Maybe;
                if (!col.elements.empty()) {
                    // Reading the type off element 0 is safe even when element
                    // 0 is a `null`: lowering fills a null's slot with a
                    // placeholder of the column's own type, so every element
                    // answers `literal_type` the same way. That invariant lives
                    // in `lower_table_expr`; a null's slot holding a
                    // default-constructed Literal instead would silently retype
                    // a null-leading column to Int64.
                    type = literal_type(col.elements.front());
                    // A literal list is written out value by value, so it is
                    // null-free unless it was written with `null` elements —
                    // which are the cleared bits of `valid`.
                    nulls = col.valid.empty() ? Nullability::Never : Nullability::Maybe;
                } else if (col.expr_node != nullptr) {
                    const SchemaInfo sub = infer_schema(*col.expr_node, sources);
                    if (sub.is_known() && sub.fields().size() == 1) {
                        type = sub.fields().front().type;
                        nulls = sub.fields().front().nulls;
                    }
                }
                out.push_back(SchemaField{.name = col.name, .type = type, .nulls = nulls});
            }
            return SchemaInfo::known(std::move(out));
        }

        case NodeKind::Ascribe: {
            // The ascription fixes the statically visible result schema. Extra
            // physical columns pass through at run time, but are deliberately
            // hidden until a later ascription names them.
            //
            // A field written without `?` asserts the column holds no null.
            // The assertion is a proof because it is checked: statically
            // against a proof the input carries, otherwise on the data at run
            // time (a null is an error). A field that makes no assertion
            // erases nothing either: an ascription is an identity on the
            // data, so a proof the input carried is still true of the rows
            // that come out.
            const auto& asc = node_cast<AscribeNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            if (!asc.narrows()) {
                // A parameter check keeps every column: the caller can still
                // name its extras, so the input's schema is the result's.
                if (!input.is_known()) {
                    return SchemaInfo::known(asc.schema(), /*open=*/true);
                }
                std::vector<SchemaField> kept = input.fields();
                for (auto& field : kept) {
                    for (const auto& asserted : asc.schema()) {
                        if (asserted.name == field.name && asserted.nulls == Nullability::Never) {
                            field.nulls = Nullability::Never;
                        }
                    }
                }
                auto result =
                    SchemaInfo::known(std::move(kept), input.is_open(), input.time_index());
                inherit_unique_keys(input, result);
                inherit_row_facts(input, result);
                return result;
            }
            std::vector<SchemaField> out = asc.schema();
            for (auto& field : out) {
                if (field.nulls == Nullability::Never) {
                    continue;  // asserted, and checked
                }
                if (const auto* from_input = input.find(field.name)) {
                    field.nulls = from_input->nulls;
                }
            }
            SchemaInfo result = SchemaInfo::known(std::move(out), /*open=*/false);
            inherit_single_valued(input, result);
            return result;
        }

        case NodeKind::Columns:
            // Exposes child column names as a single String column named "name".
            // Every row is a column name, and a column always has one.
            return SchemaInfo::known({SchemaField{
                .name = "name", .type = ColumnType::String, .nulls = Nullability::Never}});

        case NodeKind::Melt: {
            // Output: the id columns (types from input), then `variable: String`
            // and `value` (the common type of the melted measure columns, when
            // statically determinable). The column set is fixed -> closed.
            const auto& melt = node_cast<MeltNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            std::vector<SchemaField> out;
            for (const auto& id : melt.id_columns()) {
                // An id column is repeated once per measure, values unchanged.
                if (const auto* field = input.find(id)) {
                    out.push_back(*field);
                } else {
                    out.push_back(SchemaField{.name = id, .type = std::nullopt});
                }
            }
            // Each row's `variable` is the name of the column it was melted
            // from, so it is present by construction.
            out.push_back(SchemaField{
                .name = "variable", .type = ColumnType::String, .nulls = Nullability::Never});
            std::optional<ColumnType> value_type;
            Nullability value_nulls = Nullability::Maybe;
            if (input.is_known()) {
                std::vector<std::string> measures(melt.measure_columns().begin(),
                                                  melt.measure_columns().end());
                if (measures.empty()) {  // empty list melts every non-id column
                    for (const auto& field : input.fields()) {
                        const bool is_id =
                            std::any_of(melt.id_columns().begin(), melt.id_columns().end(),
                                        [&](const std::string& n) { return n == field.name; });
                        if (!is_id) {
                            measures.push_back(field.name);
                        }
                    }
                }
                // `value` holds one measure column's value per row, so it is
                // null-free only if every melted column is.
                value_nulls = measures.empty() ? Nullability::Maybe : Nullability::Never;
                for (const auto& measure : measures) {
                    const auto* field = input.find(measure);
                    value_nulls =
                        weaker(value_nulls, field != nullptr ? field->nulls : Nullability::Maybe);
                }
                bool consistent = !measures.empty();
                for (std::size_t i = 0; i < measures.size(); ++i) {
                    const auto* field = input.find(measures[i]);
                    std::optional<ColumnType> t = std::nullopt;
                    if (field) {
                        t = field->type;
                    }
                    if (i == 0) {
                        value_type = t;
                    } else if (value_type.has_value() != t.has_value() ||
                               (value_type.has_value() && *value_type != *t)) {
                        consistent = false;
                        break;
                    }
                }
                if (!consistent) {
                    value_type = std::nullopt;
                }
            }
            out.push_back(SchemaField{.name = "value", .type = value_type, .nulls = value_nulls});
            SchemaInfo result = SchemaInfo::known(std::move(out));
            inherit_single_valued(input, result);
            return result;
        }

        case NodeKind::Cov:
        case NodeKind::Corr: {
            // Output: a leading `column: String` then one `Float64` column per
            // numeric input column. Determinable only from a fully-typed closed
            // input (we must know exactly which columns are numeric).
            const SchemaInfo input = child_schema(node, sources);
            if (!input.is_known() || input.is_open()) {
                return SchemaInfo::unknown();
            }
            std::vector<SchemaField> out;
            // One row per numeric input column, labelled with its name.
            out.push_back(SchemaField{
                .name = "column", .type = ColumnType::String, .nulls = Nullability::Never});
            for (const auto& field : input.fields()) {
                if (!field.type.has_value()) {
                    return SchemaInfo::unknown();  // can't tell if this column is numeric
                }
                if (is_numeric(*field.type)) {
                    // Left unclaimed however null-free the inputs are: a
                    // correlation with a zero-variance column divides by zero.
                    out.push_back(SchemaField{.name = field.name, .type = ColumnType::Float64});
                }
            }
            return SchemaInfo::known(std::move(out));
        }

        case NodeKind::Resample: {
            // Output: a time-bucket column (Timestamp, named after the input's
            // time index) + group keys + one column per aggregate. When the
            // input's time index is known the column set is fully pinned down
            // (closed); otherwise the bucket column cannot be named, so the
            // result is left OPEN.
            const auto& rs = node_cast<ResampleNode>(node);
            const SchemaInfo input = child_schema(node, sources);
            const std::optional<std::string>& bucket = input.time_index();
            std::vector<SchemaField> out;
            if (bucket.has_value()) {
                // A generated bucket boundary, so never absent.
                out.push_back(SchemaField{
                    .name = *bucket, .type = ColumnType::Timestamp, .nulls = Nullability::Never});
            }
            for (const auto& key : rs.group_by()) {
                if (const auto* field = input.find(key.name)) {
                    out.push_back(*field);
                } else {
                    out.push_back(SchemaField{.name = key.name, .type = std::nullopt});
                }
            }
            for (const auto& spec : rs.aggregations()) {
                // A bucket exists only for the rows in it, so its aggregates
                // never summarize an empty set (SPEC.md: "a group is never
                // empty under `by` and `resample`").
                out.push_back(SchemaField{.name = spec.alias,
                                          .type = agg_result_type(spec, input),
                                          .nulls = agg_nullability(spec, input, /*grouped=*/true)});
            }
            SchemaInfo result =
                SchemaInfo::known(std::move(out), /*open=*/!bucket.has_value(), bucket);
            // One row per (bucket, group), by the same construction as
            // Aggregate -- but only claimable once the bucket column has a name.
            if (bucket.has_value()) {
                UniqueKey keys{*bucket};
                keys.reserve(rs.group_by().size() + 1);
                for (const auto& key : rs.group_by()) {
                    keys.push_back(key.name);
                }
                result.add_unique_key(std::move(keys));
            }
            inherit_single_valued(input, result);
            if (!bucket.has_value()) {
                RowFacts facts = result.row_facts();
                facts.unnamed_time_index = true;
                result.set_row_facts(std::move(facts));
            }
            return result;
        }

        // The fused nodes canonicalize produces are exactly the operators above
        // run back to back, so their schemas are those operators' schemas. They
        // are not a detail: canonicalize fuses `Project(Filter(scan))` -- the
        // shape of every hand-written scan leaf -- so leaving these Unknown
        // meant no real plan's leaf had a schema, and anything gated on a Known
        // input (the join-order cost model, ambiguity checks) silently declined
        // on every query. R5/R6/R7/R8/R16 in canonicalize.cpp define the
        // equivalences these mirror.
        // Head(Filter(x)) / Tail(Filter(x)): row-subsetting only, so schema,
        // time index and unique constraints pass through -- and the filter's
        // proofs come through with them, as they do for the unfused shapes.
        case NodeKind::FilterHead:
            return without_time_order(filtered_schema(node_cast<FilterHeadNode>(node).predicate(),
                                                      child_schema(node, sources)));
        case NodeKind::FilterTail:
            return without_time_order(filtered_schema(node_cast<FilterTailNode>(node).predicate(),
                                                      child_schema(node, sources)));
        // Head(Order(x)): no predicate, so nothing to prove.
        case NodeKind::TopK:
            return without_time_order(child_schema(node, sources));

        // Data-dependent output columns or not yet modelled: Unknown is sound.
        case NodeKind::Dcast:
        case NodeKind::Transpose:
        case NodeKind::Matmul:
        case NodeKind::Model:
        case NodeKind::Stream:
            return SchemaInfo::unknown();
    }
    return SchemaInfo::unknown();
}

void collect_expr_columns(const Expr& expr, std::vector<ColumnRef>& out) {
    std::visit(
        [&](const auto& node) {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ColumnRef>) {
                out.push_back(node);
            } else if constexpr (std::is_same_v<T, BinaryExpr> || std::is_same_v<T, CompareExpr>) {
                collect_expr_columns(*node.left, out);
                collect_expr_columns(*node.right, out);
            } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                collect_expr_columns(*node.left, out);
                if (node.right) {  // null for unary Not
                    collect_expr_columns(*node.right, out);
                }
            } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                collect_expr_columns(*node.operand, out);
            } else if constexpr (std::is_same_v<T, CallExpr>) {
                // round's mode arrives as a `RoundMode::Member` literal, so it
                // names no column.
                for (const auto& arg : node.args) {
                    collect_expr_columns(*arg, out);
                }
                for (const auto& named : node.named_args) {
                    collect_expr_columns(*named.value, out);
                }
            } else if constexpr (std::is_same_v<T, RankExpr>) {
                for (const auto& key : node.order_keys) {
                    out.push_back(ColumnRef{.name = key.name});
                }
            }
        },
        expr.node);
}

namespace {

auto missing_column(std::string_view clause, const std::string& name) -> std::string {
    return std::string(clause) + ": column '" + name + "' not found in input";
}

/// The error for a duration window over all rows of `input` when an `index` put
/// them in time order only within each combination of other keys. With a `by`
/// whether the rows of a group are in time order is for the data to say.
/// `in_window`: a call without a window of its own takes a clause's duration.
auto check_time_order(const UpdateNode& update, const SchemaInfo& input, bool in_window)
    -> std::optional<std::string> {
    const RowFacts& facts = input.row_facts();
    if (!update.group_by().empty() || !input.time_index().has_value()) {
        return std::nullopt;
    }
    std::string keys;
    std::size_t count = 0;
    for (const auto& key : facts.time_within) {
        if (!lists(facts.single_valued, key)) {
            keys.append(count == 0 ? "" : ", ").append(key);
            ++count;
        }
    }
    if (count == 0) {
        return std::nullopt;
    }
    for (const auto& field : update.fields()) {
        std::string error = find_duration_window_call(field.expr, in_window);
        if (!error.empty()) {
            const std::string& index = *input.time_index();
            error.append(": a duration window needs its rows in time order, and `index` put '")
                .append(index)
                .append("' in order only within each ")
                .append(keys)
                .append("\n  hint: add `by ")
                .append(count == 1 ? keys : "{ " + keys + " }")
                .append("`, or `order ")
                .append(index)
                .append("` first");
            return error;
        }
    }
    return std::nullopt;
}

}  // namespace

auto check_column_refs(const Node& node, const SourceSchemas& sources,
                       const robin_hood::unordered_set<std::string>& lexical_names,
                       bool check_expressions) -> std::optional<std::string> {
    if (node.kind() == NodeKind::Program) {
        const auto& program = node_cast<ProgramNode>(node);
        for (const auto& pre : program.preamble()) {
            if (auto err = check_column_refs(*pre, sources, lexical_names, check_expressions)) {
                return err;
            }
        }
        return check_column_refs(program.main_node(), sources, lexical_names, check_expressions);
    }

    for (const auto& child : node.children()) {
        if (auto err = check_column_refs(*child, sources, lexical_names, check_expressions)) {
            return err;
        }
    }

    // A Known schema contains every column that may be referenced statically.
    // An open schema may carry extra physical columns, but those are anonymous
    // until a later ascription names them.
    const SchemaInfo input = node.children().empty()
                                 ? SchemaInfo::unknown()
                                 : infer_schema(*node.children().front(), sources);
    if (!input.is_known()) {
        return std::nullopt;
    }

    // The one name the schema lacks may be that of a time index it cannot name.
    std::optional<std::string> unnamed_index;
    const auto has_column = [&](const std::string& name) {
        if (input.find(name) != nullptr) {
            return true;
        }
        if (!input.row_facts().unnamed_time_index) {
            return false;
        }
        if (!unnamed_index.has_value()) {
            unnamed_index = name;
        }
        return *unnamed_index == name;
    };

    // A name in an expression position is valid if it is a column of the input
    // or any in-scope lexical binding (scalar etc.).
    auto resolvable = [&](const std::string& name) {
        return lexical_names.contains(name) || has_column(name);
    };

    // `^name` skips column scope entirely, so it must name a lexical binding.
    const auto check_refs = [&](std::string_view clause,
                                const std::vector<ColumnRef>& refs) -> std::optional<std::string> {
        for (const auto& ref : refs) {
            if (ref.lexical) {
                if (!lexical_names.contains(ref.name)) {
                    return std::string(clause) + ": '^" + ref.name +
                           "' does not resolve to a lexical binding";
                }
                continue;
            }
            if (!resolvable(ref.name)) {
                return missing_column(clause, ref.name);
            }
        }
        return std::nullopt;
    };

    if (check_expressions && node.kind() == NodeKind::Filter) {
        std::vector<ColumnRef> refs;
        collect_expr_columns(node_cast<FilterNode>(node).predicate(), refs);
        if (auto err = check_refs("filter", refs)) {
            return err;
        }
    }
    if (check_expressions && node.kind() == NodeKind::Update) {
        // An unguarded update's fields run in order, so a field may read a
        // column a field before it adds; a guarded update's read its input.
        const auto& update = node_cast<UpdateNode>(node);
        robin_hood::unordered_set<std::string> added;
        for (const auto& field : update.fields()) {
            std::vector<ColumnRef> refs;
            collect_expr_columns(field.expr, refs);
            std::erase_if(refs, [&](const ColumnRef& ref) {
                return !ref.lexical && added.contains(ref.name);
            });
            if (auto err = check_refs("update", refs)) {
                return err;
            }
            if (update.guard() == nullptr) {
                added.insert(field.alias);
            }
        }
    }
    if (check_expressions && node.kind() == NodeKind::Map) {
        std::vector<ColumnRef> refs;
        for (const auto& field : node_cast<MapNode>(node).fields()) {
            collect_expr_columns(field.expr, refs);
        }
        if (auto err = check_refs("map", refs)) {
            return err;
        }
    }

    switch (node.kind()) {
        case NodeKind::Project:
            for (const auto& ref : node_cast<ProjectNode>(node).columns()) {
                if (ref.name.empty()) {
                    continue;  // internal runtime-time-index projection marker
                }
                if (!has_column(ref.name)) {
                    return missing_column("select", ref.name);
                }
            }
            break;
        case NodeKind::Order:
            for (const auto& key : node_cast<OrderNode>(node).keys()) {
                if (!has_column(key.name)) {
                    return missing_column("order", key.name);
                }
            }
            break;
        case NodeKind::Index: {
            const auto& index = node_cast<IndexNode>(node);
            const auto& keys = index.keys();
            for (const auto& key : keys) {
                if (!has_column(key.name)) {
                    return missing_column("index", key.name);
                }
            }
            // A named key of unknown type is checked when the rows are there.
            const auto time_key =
                index_time_key(keys, index.time_key(), [&](const std::string& name) {
                    const auto* field = input.find(name);
                    const auto type = field != nullptr ? field->type : std::nullopt;
                    return is_time(type) || (index.time_key().has_value() && !type.has_value());
                });
            if (!time_key.has_value()) {
                return time_key.error();
            }
            break;
        }
        case NodeKind::Rename: {
            std::vector<std::string_view> input_names;
            input_names.reserve(input.fields().size());
            for (const auto& field : input.fields()) {
                input_names.push_back(field.name);
            }
            const auto& renames = node_cast<RenameNode>(node).renames();
            for (const auto& rename : renames) {
                if (input.find(rename.old_name) == nullptr && has_column(rename.old_name)) {
                    input_names.push_back(rename.old_name);
                }
            }
            const ColumnNameMap names(renames);
            if (auto valid = names.validate_input(input_names); !valid.has_value()) {
                return valid.error();
            }
            break;
        }
        case NodeKind::Aggregate: {
            const auto& agg = node_cast<AggregateNode>(node);
            for (const auto& key : agg.group_by()) {
                if (!has_column(key.name)) {
                    return missing_column("by", key.name);
                }
            }
            for (const auto& spec : agg.aggregations()) {
                // Count takes no source column; computed inputs are materialised
                // upstream and may legitimately be absent from this input.
                if (spec.func == AggFunc::Count || spec.column.name.empty()) {
                    continue;
                }
                if (!has_column(spec.column.name)) {
                    return missing_column("aggregate", spec.column.name);
                }
            }
            break;
        }
        case NodeKind::Head:
            for (const auto& ref : node_cast<HeadNode>(node).group_by()) {
                if (!has_column(ref.name)) {
                    return missing_column("by", ref.name);
                }
            }
            break;
        case NodeKind::Tail:
            for (const auto& ref : node_cast<TailNode>(node).group_by()) {
                if (!has_column(ref.name)) {
                    return missing_column("by", ref.name);
                }
            }
            break;
        case NodeKind::Update:
            for (const auto& ref : node_cast<UpdateNode>(node).group_by()) {
                if (!has_column(ref.name)) {
                    return missing_column("by", ref.name);
                }
            }
            return check_time_order(node_cast<UpdateNode>(node), input, false);
        case NodeKind::Window:
            if (const Node& below = *node.children().front(); below.kind() == NodeKind::Update) {
                return check_time_order(node_cast<UpdateNode>(below), child_schema(below, sources),
                                        true);
            }
            break;
        default:
            break;
    }
    return std::nullopt;
}

}  // namespace ibex::ir
