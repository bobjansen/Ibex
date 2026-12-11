// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/no_answer.hpp>
#include <ibex/ir/nullability.hpp>

#include <algorithm>
#include <array>
#include <optional>
#include <string_view>

namespace ibex::ir {

namespace {

constexpr std::string_view kFix =
    "add `default = <value>`, `default = null` or `default = panic(\"...\")`";

/// What a partial function needs to have an answer.
enum class Needs : std::uint8_t {
    Nothing,        ///< total
    OneValue,       ///< one present value: proved by Never-null and a non-empty group
    SeveralValues,  ///< two or more values (std, cov, ...): never proved
    RowAtOffset,    ///< lag/lead: never proved
};

auto agg_needs(const AggSpec& agg) -> Needs {
    if (agg.is_count) {
        return Needs::Nothing;
    }
    switch (agg.func) {
        case AggFunc::Sum:
        case AggFunc::Min:
        case AggFunc::Max:
        case AggFunc::SqlMax:
        case AggFunc::First:
        case AggFunc::Last:
        case AggFunc::Mean:
        case AggFunc::Median:
        case AggFunc::Quantile:
        case AggFunc::Ewma:
            return Needs::OneValue;
        case AggFunc::Stddev:
        case AggFunc::Skew:
        case AggFunc::Kurtosis:
        case AggFunc::Cov:
        case AggFunc::Corr:
            return Needs::SeveralValues;
        case AggFunc::FirstNull:
        case AggFunc::LastNull:
            // A null first element is an answer, so only an empty input has
            // none, and these take no `default` yet: nothing to suggest.
        case AggFunc::CorrOrNan:
        case AggFunc::Count:
        case AggFunc::CountDistinct:
            return Needs::Nothing;
    }
    return Needs::Nothing;
}

auto agg_name(const AggSpec& agg) -> std::string_view {
    switch (agg.func) {
        case AggFunc::Sum:
            return "sum";
        case AggFunc::Min:
            return "min";
        case AggFunc::Max:
            return "max";
        case AggFunc::SqlMax:
            return "sql_max";
        case AggFunc::First:
            return "first";
        case AggFunc::Last:
            return "last";
        case AggFunc::Mean:
            return "mean";
        case AggFunc::Median:
            return "median";
        case AggFunc::Quantile:
            return "quantile";
        case AggFunc::Ewma:
            return "ewma";
        case AggFunc::Stddev:
            return "std";
        case AggFunc::Skew:
            return "skew";
        case AggFunc::Kurtosis:
            return "kurtosis";
        case AggFunc::Cov:
            return "cov";
        case AggFunc::Corr:
            return "corr";
        default:
            return "aggregate";
    }
}

/// A call in an expression that may have no answer, by name.
auto call_needs(const CallExpr& call) -> Needs {
    static constexpr std::array<std::string_view, 18> kOneValue{"sum",
                                                                "mean",
                                                                "min",
                                                                "max",
                                                                "sql_min",
                                                                "sql_max",
                                                                "first",
                                                                "last",
                                                                "median",
                                                                "quantile",
                                                                "ewma",
                                                                "rolling_sum",
                                                                "rolling_mean",
                                                                "rolling_min",
                                                                "rolling_max",
                                                                "rolling_median",
                                                                "rolling_quantile",
                                                                "rolling_ewma"};
    static constexpr std::array<std::string_view, 8> kSeveral{
        "std",  "skew",        "kurtosis",     "cov",
        "corr", "rolling_std", "rolling_skew", "rolling_kurtosis"};
    if (call.callee == "lag" || call.callee == "lead") {
        const bool defaulted = std::ranges::any_of(
            call.named_args, [](const NamedArg& named) { return named.name == "default"; });
        return defaulted ? Needs::Nothing : Needs::RowAtOffset;
    }
    if (std::ranges::find(kOneValue, call.callee) != kOneValue.end()) {
        return Needs::OneValue;
    }
    if (std::ranges::find(kSeveral, call.callee) != kSeveral.end()) {
        return Needs::SeveralValues;
    }
    return Needs::Nothing;
}

/// `name` as the user wrote it, where a generated column stands in for an
/// expression argument.
auto shown(const std::string& name) -> std::string {
    return name.starts_with("_") ? std::string("..") : name;
}

auto argument_text(const CallExpr& call) -> std::string {
    if (call.args.empty() || call.args.front() == nullptr) {
        return "";
    }
    if (const auto* ref = std::get_if<ColumnRef>(&call.args.front()->node)) {
        return (ref->lexical ? "^" : "") + shown(ref->name);
    }
    return "..";
}

auto message(std::string_view what, std::string_view why, std::string_view column) -> std::string {
    std::string out =
        std::string(what) + " may have no answer: " + std::string(why) + "; " + std::string(kFix);
    if (!column.empty() && column != ".." && !column.starts_with("^")) {
        out += ", or filter first: `filter !is_null(" + std::string(column) + ")`";
    }
    return out;
}

auto several_reason(std::string_view name) -> std::string {
    if (name.ends_with("cov") || name.ends_with("corr")) {
        return "it needs at least 2 rows where both arguments are present";
    }
    if (name.ends_with("skew")) {
        return "it needs at least 3 values";
    }
    if (name.ends_with("kurtosis")) {
        return "it needs at least 4 values";
    }
    return "it needs at least 2 values";
}

/// Whether a `filter` below `node` proved column `name` present, through
/// operators that neither make nor rename it: what an unknown source schema
/// cannot say (a file read with no declared schema).
auto filtered_present(const Node& node, const std::string& name) -> bool {
    const Node* at = &node;
    while (at != nullptr) {
        switch (at->kind()) {
            case NodeKind::Filter:
                if (filter_proved_non_null(static_cast<const FilterNode*>(at)->predicate())
                        .contains(name)) {
                    return true;
                }
                break;
            case NodeKind::Update: {
                const auto& fields = static_cast<const UpdateNode*>(at)->fields();
                if (std::ranges::any_of(fields,
                                        [&](const FieldSpec& f) { return f.alias == name; })) {
                    return false;  // made here
                }
                break;
            }
            case NodeKind::Order:
            case NodeKind::Head:
            case NodeKind::Tail:
            case NodeKind::Project:
            case NodeKind::Distinct:
            case NodeKind::AsTimeframe:
            case NodeKind::Window:
            case NodeKind::Ascribe:
                break;
            default:
                return false;
        }
        at = at->children().empty() ? nullptr : at->children().front().get();
    }
    return false;
}

class Checker {
   public:
    explicit Checker(const SourceSchemas& sources) : sources_(sources) {}

    void visit(const Node& node, const Node* parent) {
        for (const auto& child : node.children()) {
            if (child != nullptr) {
                visit(*child, &node);
            }
        }
        switch (node.kind()) {
            case NodeKind::Aggregate: {
                const auto& agg = static_cast<const AggregateNode&>(node);
                check_aggregations(agg.aggregations(), !agg.group_by().empty(), node, parent);
                break;
            }
            case NodeKind::Resample: {
                const auto& resample = static_cast<const ResampleNode&>(node);
                // A bucket exists only for the rows in it.
                check_aggregations(resample.aggregations(), true, node, parent);
                break;
            }
            case NodeKind::Update: {
                const auto& update = static_cast<const UpdateNode&>(node);
                if (node.children().empty() || node.children().front() == nullptr) {
                    break;
                }
                const auto input = infer_schema(*node.children().front(), sources_);
                input_node_ = node.children().front().get();
                for (const auto& field : update.fields()) {
                    check_expr(field.expr, input, false);
                }
                break;
            }
            case NodeKind::Filter: {
                const auto& filter = static_cast<const FilterNode&>(node);
                if (node.children().empty() || node.children().front() == nullptr) {
                    break;
                }
                const auto input = infer_schema(*node.children().front(), sources_);
                input_node_ = node.children().front().get();
                check_predicate(filter.predicate(), input);
                break;
            }
            default:
                break;
        }
    }

    [[nodiscard]] auto take() -> std::vector<std::string> { return std::move(found_); }

   private:
    /// Whether the node above reads `alias` only inside a `coalesce` that
    /// gives it a fallback: how `f(.., default = d)` reaches an aggregate.
    static auto covered_above(const Node* parent, const std::string& alias) -> bool {
        if (parent == nullptr || parent->kind() != NodeKind::Update) {
            return false;
        }
        const auto& update = static_cast<const UpdateNode&>(*parent);
        bool covered = false;
        const auto scan = [&](const auto& self, const Expr& expr) -> void {
            std::visit(
                [&](const auto& n) {
                    using T = std::decay_t<decltype(n)>;
                    if constexpr (std::is_same_v<T, CallExpr>) {
                        if (n.callee == "coalesce") {
                            const std::size_t covers = n.args.size() == 1 ? 1 : n.args.size() - 1;
                            for (std::size_t i = 0; i < covers; ++i) {
                                const auto* ref =
                                    n.args[i] ? std::get_if<ColumnRef>(&n.args[i]->node) : nullptr;
                                if (ref != nullptr && !ref->lexical && ref->name == alias) {
                                    covered = true;
                                }
                            }
                        }
                        for (const auto& arg : n.args) {
                            if (arg) {
                                self(self, *arg);
                            }
                        }
                    } else if constexpr (std::is_same_v<T, BinaryExpr> ||
                                         std::is_same_v<T, CompareExpr>) {
                        self(self, *n.left);
                        self(self, *n.right);
                    } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                        self(self, *n.left);
                        if (n.right) {
                            self(self, *n.right);
                        }
                    } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                        self(self, *n.operand);
                    }
                },
                expr.node);
        };
        for (const auto& field : update.fields()) {
            scan(scan, field.expr);
        }
        return covered;
    }

    void check_aggregations(const std::vector<AggSpec>& aggregations, bool grouped,
                            const Node& node, const Node* parent) {
        if (node.children().empty() || node.children().front() == nullptr) {
            return;
        }
        const Node& child = *node.children().front();
        const auto input = infer_schema(child, sources_);
        const bool non_empty = grouped || min_row_count(child) >= 1;
        for (const auto& agg : aggregations) {
            const Needs needs = agg_needs(agg);
            if (needs == Needs::Nothing || covered_above(parent, agg.alias)) {
                continue;
            }
            const std::string column = shown(agg.column.name);
            std::string what = std::string(agg_name(agg)) + "(" + column;
            if (!agg.paired.name.empty()) {
                what += ", " + shown(agg.paired.name);
            }
            what += ")";
            if (needs == Needs::SeveralValues) {
                found_.push_back(message(what, several_reason(agg_name(agg)), ""));
                continue;
            }
            const auto* field = input.find(agg.column.name);
            const bool present =
                field != nullptr ? field->non_null() : filtered_present(child, agg.column.name);
            if (present && non_empty) {
                continue;  // proved
            }
            const std::string why = !non_empty ? "its input may have no rows"
                                               : column + " may be null in every row of a group";
            // Filtering out nulls cannot give an empty input a row.
            found_.push_back(message(what, why, present || !non_empty ? "" : column));
        }
    }

    /// `covered`: the call stands where a fallback follows it (a `coalesce`
    /// argument other than the last).
    void check_expr(const Expr& expr, const SchemaInfo& input, bool covered) {
        std::visit(
            [&](const auto& n) {
                using T = std::decay_t<decltype(n)>;
                if constexpr (std::is_same_v<T, CallExpr>) {
                    check_call(n, input, covered);
                    const bool fallback = n.callee == "coalesce";
                    const std::size_t covers =
                        !fallback ? 0 : (n.args.size() == 1 ? 1 : n.args.size() - 1);
                    for (std::size_t i = 0; i < n.args.size(); ++i) {
                        if (n.args[i]) {
                            check_expr(*n.args[i], input, i < covers);
                        }
                    }
                } else if constexpr (std::is_same_v<T, BinaryExpr> ||
                                     std::is_same_v<T, CompareExpr>) {
                    check_expr(*n.left, input, false);
                    check_expr(*n.right, input, false);
                } else if constexpr (std::is_same_v<T, LogicalExpr>) {
                    check_expr(*n.left, input, false);
                    if (n.right) {
                        check_expr(*n.right, input, false);
                    }
                } else if constexpr (std::is_same_v<T, IsNullExpr>) {
                    check_expr(*n.operand, input, false);
                }
            },
            expr.node);
    }

    void check_call(const CallExpr& call, const SchemaInfo& input, bool covered) {
        const Needs needs = call_needs(call);
        if (needs == Needs::Nothing || covered) {
            return;
        }
        const std::string column = argument_text(call);
        const std::string what =
            call.callee + "(" + column + (call.args.size() > 1 ? ", ..)" : ")");
        if (needs == Needs::RowAtOffset) {
            found_.push_back(message(what,
                                     call.callee == "lag" ? "the first rows have no previous row"
                                                          : "the last rows have no next row",
                                     ""));
            return;
        }
        if (needs == Needs::SeveralValues) {
            found_.push_back(message(what, several_reason(call.callee), ""));
            return;
        }
        // Its group holds the row it is computed for (an update's group, a
        // window around its own row), so it is never empty.
        if (!call.args.empty() && call.args.front() != nullptr) {
            const Expr& arg = *call.args.front();
            if (expr_nullability(arg, input) == Nullability::Never) {
                return;
            }
            const auto* ref = std::get_if<ColumnRef>(&arg.node);
            if (ref != nullptr && !ref->lexical && input.find(ref->name) == nullptr &&
                input_node_ != nullptr && filtered_present(*input_node_, ref->name)) {
                return;
            }
        }
        const bool rolling = call.callee.starts_with("rolling_");
        found_.push_back(message(what,
                                 column + (rolling ? " may be null in every row of a window"
                                                   : " may be null in every row of a group"),
                                 column));
    }

    /// A top-level conjunct that compares: its direct operands need no
    /// answer (none is null, and the row does not match).
    void check_predicate(const Expr& predicate, const SchemaInfo& input) {
        if (const auto* logical = std::get_if<LogicalExpr>(&predicate.node);
            logical != nullptr && logical->op == LogicalOp::And && logical->right) {
            check_predicate(*logical->left, input);
            check_predicate(*logical->right, input);
            return;
        }
        if (const auto* compare = std::get_if<CompareExpr>(&predicate.node)) {
            for (const auto* side : {compare->left.get(), compare->right.get()}) {
                if (side == nullptr) {
                    continue;
                }
                if (const auto* call = std::get_if<CallExpr>(&side->node)) {
                    for (const auto& arg : call->args) {
                        if (arg) {
                            check_expr(*arg, input, false);
                        }
                    }
                    continue;
                }
                check_expr(*side, input, false);
            }
            return;
        }
        check_expr(predicate, input, false);
    }

    const SourceSchemas& sources_;
    const Node* input_node_ = nullptr;  // the input of the fields being checked
    std::vector<std::string> found_;
};

}  // namespace

auto min_row_count(const Node& node) -> std::size_t {
    const auto child = [&](std::size_t i) -> std::size_t {
        return i < node.children().size() && node.children()[i] != nullptr
                   ? min_row_count(*node.children()[i])
                   : 0;
    };
    switch (node.kind()) {
        case NodeKind::Construct: {
            const auto& construct = static_cast<const ConstructNode&>(node);
            if (construct.row_count().has_value()) {
                const auto* literal = std::get_if<Literal>(&construct.row_count()->node);
                const auto* count =
                    literal != nullptr ? std::get_if<std::int64_t>(&literal->value) : nullptr;
                return count != nullptr && *count > 0 ? static_cast<std::size_t>(*count) : 0;
            }
            const auto& columns = construct.columns();
            if (columns.empty() || columns.front().expr_node != nullptr) {
                return 0;
            }
            return columns.front().elements.size();
        }
        case NodeKind::Aggregate:
            // One row ungrouped (over no rows too); one per group otherwise.
            return static_cast<const AggregateNode&>(node).group_by().empty()
                       ? 1
                       : std::min<std::size_t>(1, child(0));
        case NodeKind::Resample:
        case NodeKind::Distinct:
            return std::min<std::size_t>(1, child(0));
        case NodeKind::Head:
        case NodeKind::Tail: {
            const auto bound = [&](const auto& taken) -> std::size_t {
                const auto count = taken.count_literal();
                if (!count.has_value()) {
                    return 0;
                }
                // Per group, at least the one group's first rows.
                return taken.group_by().empty()
                           ? std::min(*count, child(0))
                           : std::min<std::size_t>(*count == 0 ? 0 : 1, child(0));
            };
            return node.kind() == NodeKind::Head ? bound(static_cast<const HeadNode&>(node))
                                                 : bound(static_cast<const TailNode&>(node));
        }
        case NodeKind::Project:
        case NodeKind::Order:
        case NodeKind::Update:
        case NodeKind::Rename:
        case NodeKind::Window:
        case NodeKind::AsTimeframe:
        case NodeKind::Ascribe:
        case NodeKind::Map:
            return child(0);  // a row in, a row out
        case NodeKind::Join: {
            const auto& join = static_cast<const JoinNode&>(node);
            switch (join.kind()) {
                case JoinKind::Left:
                case JoinKind::Asof:
                    return child(0);  // every left row is kept
                case JoinKind::Cross:
                    return child(0) * child(1);
                default:
                    return 0;
            }
        }
        case NodeKind::Rbind: {
            std::size_t total = 0;
            for (std::size_t i = 0; i < node.children().size(); ++i) {
                total += child(i);
            }
            return total;
        }
        default:
            return 0;  // a scan, a filter, an extern: no bound
    }
}

auto calls_without_answer(const Node& root, const SourceSchemas& sources)
    -> std::vector<std::string> {
    Checker checker(sources);
    checker.visit(root, nullptr);
    return checker.take();
}

}  // namespace ibex::ir
