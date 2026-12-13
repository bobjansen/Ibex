// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/no_answer.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/nullability.hpp>
#include <ibex/ir/schema.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace ibex::ir {

namespace {

constexpr std::string_view kFix =
    "add `default = <value>`, `default = null` or `default = panic(\"...\")`";

using Needs = AnswerRequirement;

auto requirement(std::string_view name) -> Needs {
    const auto* info = builtin_function_info(name);
    return info == nullptr ? Needs::None : info->answer;
}

/// A call in an expression that may have no answer, by name.
auto call_needs(const CallExpr& call) -> Needs {
    const auto needs = requirement(call.callee);
    if (needs == Needs::RowAtOffset &&
        std::ranges::any_of(call.named_args,
                            [](const NamedArg& named) { return named.name == "default"; })) {
        return Needs::None;
    }
    return needs;
}

/// `name` as the user wrote it, where a generated column stands in for an
/// expression argument.
auto shown(const std::string& name) -> std::string {
    return name.starts_with('_') ? std::string("..") : name;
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
    if (!column.empty() && column != ".." && !column.starts_with('^')) {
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
                if (filter_proved_non_null(node_cast<FilterNode>(at)->predicate()).contains(name)) {
                    return true;
                }
                break;
            case NodeKind::Update: {
                const auto& fields = node_cast<UpdateNode>(at)->fields();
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

/// How many rows an aggregate that needs several values asks for, or 0 when
/// no row count can prove it: `corr` also has no answer for a constant column,
/// which no fact here rules out.
auto values_needed(std::string_view name) -> std::size_t {
    if (name == "std" || name == "cov") {
        return 2;
    }
    if (name == "skew") {
        return 3;
    }
    return name == "kurtosis" ? 4 : 0;
}

/// Whether an ungrouped aggregate over `rows` input rows (at least) has its
/// several values: every column it reads is never null, so each row counts.
auto several_proved(const AggSpec& agg, const SchemaInfo& input, std::size_t rows) -> bool {
    const std::size_t needed = values_needed(aggregate_name(agg.func));
    const auto present = [&](const std::string& column) {
        const auto* field = input.find(column);
        return field != nullptr && field->non_null();
    };
    return needed != 0 && rows >= needed && present(agg.column.name) &&
           (agg.paired.name.empty() || present(agg.paired.name));
}

class Checker {
   public:
    Checker(const SourceSchemas& sources, bool assume_unknown_present)
        : sources_(&sources), assume_unknown_present_(assume_unknown_present) {}

    void visit(const Node& node, const Node* parent) {
        for (const auto& child : node.children()) {
            if (child != nullptr) {
                visit(*child, &node);
            }
        }
        switch (node.kind()) {
            case NodeKind::Aggregate: {
                const auto& agg = node_cast<AggregateNode>(node);
                check_aggregations(agg.aggregations(), !agg.group_by().empty(), node, parent);
                break;
            }
            case NodeKind::Resample: {
                const auto& resample = node_cast<ResampleNode>(node);
                // A bucket exists only for the rows in it.
                check_aggregations(resample.aggregations(), true, node, parent);
                break;
            }
            case NodeKind::Update: {
                const auto& update = node_cast<UpdateNode>(node);
                if (node.children().empty() || node.children().front() == nullptr) {
                    break;
                }
                const auto input = infer_schema(*node.children().front(), *sources_);
                input_node_ = node.children().front().get();
                for (const auto& field : update.fields()) {
                    check_expr(field.expr, input, false);
                }
                // A guard picks the rows to change: it reads values as a
                // filter's predicate does, so the same rule applies to it.
                if (const auto* guard = update.guard(); guard != nullptr) {
                    check_predicate(*guard, input);
                }
                break;
            }
            case NodeKind::Filter: {
                const auto& filter = node_cast<FilterNode>(node);
                if (node.children().empty() || node.children().front() == nullptr) {
                    break;
                }
                const auto input = infer_schema(*node.children().front(), *sources_);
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
        const auto& update = node_cast<UpdateNode>(*parent);
        // Every read of the alias must sit where a fallback follows it, and
        // the alias itself must not stay visible: the lowering's own temporary
        // (`_agg<n>`, which `default =` reads), or a column the update
        // overwrites. Otherwise a protected copy excuses a bare one that the
        // result still returns.
        std::size_t covered = 0;
        std::size_t reads = 0;
        const auto scan = [&](const auto& self, const Expr& expr) -> void {
            std::visit(
                [&](const auto& n) {
                    using T = std::decay_t<decltype(n)>;
                    if constexpr (std::is_same_v<T, ColumnRef>) {
                        if (!n.lexical && n.name == alias) {
                            ++reads;
                        }
                    } else if constexpr (std::is_same_v<T, CallExpr>) {
                        if (n.callee == "coalesce") {
                            const std::size_t covers = n.args.size() - 1;
                            for (std::size_t i = 0; i < covers; ++i) {
                                const auto* ref =
                                    n.args[i] ? std::get_if<ColumnRef>(&n.args[i]->node) : nullptr;
                                if (ref != nullptr && !ref->lexical && ref->name == alias) {
                                    ++covered;
                                }
                            }
                        }
                        for (const auto& arg : n.args) {
                            if (arg) {
                                self(self, *arg);
                            }
                        }
                        for (const auto& named : n.named_args) {
                            if (named.value) {
                                self(self, *named.value);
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
        // The lowering's temporaries are `_agg` and a number; a column the
        // user named `_aggregate` is theirs. A guarded update overwrites only
        // the rows it selects.
        const bool temporary =
            alias.size() > 4 && alias.starts_with("_agg") &&
            std::ranges::all_of(alias.substr(4), [](char c) { return c >= '0' && c <= '9'; });
        bool hidden = temporary;
        for (const auto& field : update.fields()) {
            scan(scan, field.expr);
            hidden = hidden || (field.alias == alias && update.guard() == nullptr);
        }
        return hidden && covered > 0 && covered == reads;
    }

    void check_aggregations(const std::vector<AggSpec>& aggregations, bool grouped,
                            const Node& node, const Node* parent) {
        if (node.children().empty() || node.children().front() == nullptr) {
            return;
        }
        const Node& child = *node.children().front();
        const auto input = infer_schema(child, *sources_);
        const bool non_empty = grouped || min_row_count(child, *sources_) >= 1;
        for (const auto& agg : aggregations) {
            const Needs needs = requirement(aggregate_name(agg.func));
            if (needs == Needs::None || covered_above(parent, agg.alias)) {
                continue;
            }
            const std::string column = shown(agg.column.name);
            std::string what = std::string(aggregate_name(agg.func)) + "(" + column;
            if (!agg.paired.name.empty()) {
                what += ", " + shown(agg.paired.name);
            }
            what += ')';
            if (needs == Needs::SeveralValues) {
                if (!grouped && several_proved(agg, input, min_row_count(child, *sources_))) {
                    continue;
                }
                found_.push_back(message(what, several_reason(aggregate_name(agg.func)), ""));
                continue;
            }
            const auto* field = input.find(agg.column.name);
            const bool present = field != nullptr ? field->non_null()
                                                  : assume_unknown_present_ ||
                                                        filtered_present(child, agg.column.name);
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
                    const std::size_t covers = !fallback || n.args.empty() ? 0 : n.args.size() - 1;
                    for (std::size_t i = 0; i < n.args.size(); ++i) {
                        if (n.args[i]) {
                            check_expr(*n.args[i], input, i < covers);
                        }
                    }
                    for (const auto& named : n.named_args) {
                        if (named.value) {
                            check_expr(*named.value, input, false);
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
        if (needs == Needs::None || covered) {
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
                (assume_unknown_present_ ||
                 (input_node_ != nullptr && filtered_present(*input_node_, ref->name)))) {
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
                // Only the direct operand is exempt. Let check_expr handle
                // coverage of nested arguments, including coalesce fallbacks.
                check_expr(*side, input, true);
            }
            return;
        }
        check_expr(predicate, input, false);
    }

    const SourceSchemas* sources_;
    bool assume_unknown_present_ = false;
    const Node* input_node_ = nullptr;  // the input of the fields being checked
    std::vector<std::string> found_;
};

}  // namespace

auto min_row_count(const Node& node, const SourceSchemas& sources) -> std::size_t {
    const auto child = [&](std::size_t i) -> std::size_t {
        return i < node.children().size() && node.children()[i] != nullptr
                   ? min_row_count(*node.children()[i], sources)
                   : 0;
    };
    switch (node.kind()) {
        case NodeKind::Scan: {
            const auto found = sources.find(node_cast<ScanNode>(node).source_name());
            return found == sources.end() ? 0 : found->second.min_rows();
        }
        case NodeKind::Construct: {
            const auto& construct = node_cast<ConstructNode>(node);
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
            return node_cast<AggregateNode>(node).group_by().empty()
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
            return node.kind() == NodeKind::Head ? bound(node_cast<HeadNode>(node))
                                                 : bound(node_cast<TailNode>(node));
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
            const auto& join = node_cast<JoinNode>(node);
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

auto declared_facts(SourceSchemas sources) -> SourceSchemas {
    for (auto& [name, schema] : sources) {
        if (!schema.observed() || !schema.is_known()) {
            continue;  // an Unknown schema states no fact to erase
        }
        // Never null, or this many rows, only where the program says so and
        // the data agrees.
        const SchemaInfo* stated = schema.declared().get();
        if (stated != nullptr && !stated->is_known()) {
            stated = nullptr;
        }
        std::vector<SchemaField> fields = schema.fields();
        for (auto& field : fields) {
            const auto* said = stated != nullptr ? stated->find(field.name) : nullptr;
            if (said == nullptr || !said->non_null()) {
                field.nulls = Nullability::Maybe;
            }
        }
        auto declared = SchemaInfo::known(std::move(fields), schema.is_open(), schema.time_index());
        for (const auto& key : schema.unique_keys()) {
            declared.add_unique_key(key);
        }
        if (stated != nullptr) {
            declared.set_min_rows(std::min(stated->min_rows(), schema.min_rows()));
        }
        schema = std::move(declared);  // not observed
    }
    return sources;
}

auto calls_without_answer(const Node& root, const SourceSchemas& sources,
                          bool assume_unknown_present) -> std::vector<std::string> {
    const auto declared = declared_facts(sources);
    Checker checker(declared, assume_unknown_present);
    checker.visit(root, nullptr);
    return checker.take();
}

}  // namespace ibex::ir
