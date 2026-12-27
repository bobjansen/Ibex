// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "kernel_update.hpp"

#include <ibex/core/column.hpp>
#include <ibex/core/scalar_value.hpp>
#include <ibex/core/time.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/like.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/regex.hpp>
#include <ibex/runtime/safe_arith.hpp>
#include <ibex/runtime/table_format.hpp>
#include <ibex/runtime/table_properties.hpp>
#include <ibex/runtime/worker_pool.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "chunk_conversion_internal.hpp"
#include "interpreter_internal.hpp"
#include "kernel_filter.hpp"
#include "kernel_gather.hpp"
#include "kernel_types.hpp"
#include "numeric_math.hpp"
#include "runtime_internal.hpp"

namespace ibex::runtime::kernel {

namespace {

auto predicate_input(const ChunkView& view) -> PredicateInput {
    return PredicateInput{
        &view,
        [](const void* state) noexcept { return static_cast<const ChunkView*>(state)->rows(); },
        [](const void* state, const std::string& name) noexcept -> const ColumnEntry* {
            const auto& input = *static_cast<const ChunkView*>(state);
            const auto position = input.find_column(name);
            return position.has_value() ? &input.entry(*position) : nullptr;
        }};
}

/// Land a direct row-local write without letting representation-specific
/// kernels make metadata claims.  In particular, an alias copy is allowed to
/// share its source's ColumnValue, while every newly produced validity bitmap
/// remains owned by the output ColumnEntry.
auto write_direct_update(const Chunk& input, std::string alias, std::shared_ptr<ColumnValue> column,
                         std::optional<ValidityBitmap> validity) -> std::optional<Chunk> {
    const ChunkView view(input);
    const auto time_index = view.properties().time_index();
    if (time_index.has_value() && alias == time_index.value()) {
        return std::nullopt;
    }

    Chunk output = input;
    const ColumnEntry entry{.name = std::move(alias),
                            .column = std::move(column),
                            .validity = Nullness::fresh(std::move(validity))};
    if (const auto existing = view.find_column(entry.name); existing.has_value()) {
        output.columns[*existing] = entry;
    } else {
        output.columns.push_back(entry);
    }
    output.set_properties(TableProperties::derive(
        view.properties(),
        [&](const std::string& name) -> KeyFate {
            return name == entry.name ? KeyFate::overwritten() : KeyFate::kept(name);
        },
        RowTransform::Preserve));
    return output;
}

struct NumericOperand {
    bool is_column = false;
    const ColumnValue* column = nullptr;
    /// Set exactly when !is_column.
    std::optional<ScalarValue> scalar;
    ExprType kind = ExprType::Int;
    /// An Int operand under an explicit `Float64(...)`: read as Int and widened
    /// to Double per row, which makes its binary expression a Double one.
    bool widened = false;
};

auto resolve_numeric_operand(const ir::Expr& expr, const PredicateInput& input,
                             const ScalarRegistry* scalars) -> std::optional<NumericOperand> {
    if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
        if (!ref->lexical) {
            if (const auto* entry = input.find(ref->name); entry != nullptr) {
                const ExprType kind = expr_type_for_column(*entry->column);
                if (kind == ExprType::Int || kind == ExprType::Double) {
                    return NumericOperand{.is_column = true,
                                          .column = entry->column.get(),
                                          .scalar = std::nullopt,
                                          .kind = kind};
                }
                return std::nullopt;
            }
        }
        if (scalars != nullptr) {
            if (const auto it = scalars->find(ref->name); it != scalars->end()) {
                const ExprType kind = scalar_kind_from_value(it->second);
                if (kind == ExprType::Int || kind == ExprType::Double) {
                    return NumericOperand{
                        .is_column = false, .column = nullptr, .scalar = it->second, .kind = kind};
                }
            }
        }
        return std::nullopt;
    }
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        if (std::holds_alternative<NullScalar>(literal->value)) {
            return std::nullopt;  // a typed NULL takes the general, validity-aware path
        }
        const ScalarValue scalar = scalar_from_literal(*literal);
        const ExprType kind = scalar_kind_from_value(scalar);
        if (kind == ExprType::Int || kind == ExprType::Double) {
            return NumericOperand{
                .is_column = false, .column = nullptr, .scalar = scalar, .kind = kind};
        }
    }
    return std::nullopt;
}

auto numeric_binary_operands(const ir::Expr& expr, const PredicateInput& input,
                             const ScalarRegistry* scalars)
    -> std::optional<std::pair<NumericOperand, NumericOperand>> {
    const auto* binary = std::get_if<ir::BinaryExpr>(&expr.node);
    if (binary == nullptr) {
        return std::nullopt;
    }
    // `Float64(x)` over a numeric operand is that operand read as Double: the
    // Double kernel below widens an Int column per row, so the cast need not
    // become a column of its own. The adapter writes `price * Float64(qty)`
    // for every mixed product; materializing the cast was 14% of a 10M-row
    // grouped aggregate's CPU.
    const auto resolve = [&](const ir::Expr& side) -> std::optional<NumericOperand> {
        const auto* call = std::get_if<ir::CallExpr>(&side.node);
        if (call == nullptr || call->callee != "Float64" || call->args.size() != 1 ||
            !call->named_args.empty()) {
            return resolve_numeric_operand(side, input, scalars);
        }
        auto inner = resolve_numeric_operand(*call->args.front(), input, scalars);
        if (!inner.has_value() || inner->kind == ExprType::Double) {
            return inner;
        }
        if (!inner->is_column) {
            return NumericOperand{
                .is_column = false,
                .column = nullptr,
                .scalar = ScalarValue{static_cast<double>(std::get<std::int64_t>(*inner->scalar))},
                .kind = ExprType::Double};
        }
        inner->widened = true;
        return inner;
    };
    auto left = resolve(*binary->left);
    auto right = resolve(*binary->right);
    if (!left.has_value() || !right.has_value()) {
        return std::nullopt;
    }
    return std::pair{std::move(*left), std::move(*right)};
}

auto numeric_int_value(const NumericOperand& operand) -> std::int64_t {
    if (!operand.scalar.has_value()) {
        invariant_violation("numeric_int_value: column operand");
    }
    return operand.kind == ExprType::Int
               ? std::get<std::int64_t>(*operand.scalar)
               : static_cast<std::int64_t>(std::get<double>(*operand.scalar));
}

auto numeric_double_value(const NumericOperand& operand) -> double {
    if (!operand.scalar.has_value()) {
        invariant_violation("numeric_double_value: column operand");
    }
    return operand.kind == ExprType::Int
               ? static_cast<double>(std::get<std::int64_t>(*operand.scalar))
               : std::get<double>(*operand.scalar);
}

/// `lag(col, k)` / `lead(col, k)` over an Int or Double column with a
/// non-negative literal offset, as a shift node; nullopt for any other shape,
/// which then evaluates through the general `lag` kernel.
auto compile_shift_node(const ir::CallExpr& call, const PredicateInput& input,
                        const ScalarRegistry* scalars) -> std::optional<NumericTreeNode> {
    if ((call.callee != "lag" && call.callee != "lead") || call.args.size() != 2 ||
        !call.named_args.empty()) {
        return std::nullopt;
    }
    const auto* literal = std::get_if<ir::Literal>(&call.args[1]->node);
    const auto* offset = literal != nullptr ? std::get_if<std::int64_t>(&literal->value) : nullptr;
    if (offset == nullptr || *offset < 0) {
        return std::nullopt;
    }
    const auto operand = resolve_numeric_operand(*call.args[0], input, scalars);
    if (!operand.has_value() || !operand->is_column) {
        return std::nullopt;
    }
    NumericTreeNode node{.type = operand->kind};
    node.shift = call.callee == "lag" ? -*offset : *offset;
    node.source_rows = input.rows();
    if (operand->kind == ExprType::Int) {
        node.kind = NumericTreeNode::Kind::IntShift;
        node.ints = std::get<Column<std::int64_t>>(*operand->column).integer_view();
    } else {
        node.kind = NumericTreeNode::Kind::DoubleShift;
        node.doubles = std::get<Column<double>>(*operand->column).data();
    }
    return node;
}

auto compile_numeric_tree(const ir::Expr& expr, const PredicateInput& input,
                          const ScalarRegistry* scalars, std::vector<NumericTreeNode>& nodes,
                          ShiftedReads shifted) -> std::optional<std::uint32_t> {
    if (const auto* binary = std::get_if<ir::BinaryExpr>(&expr.node)) {
        const auto left = compile_numeric_tree(*binary->left, input, scalars, nodes, shifted);
        const auto right = compile_numeric_tree(*binary->right, input, scalars, nodes, shifted);
        if (!left.has_value() || !right.has_value()) {
            return std::nullopt;
        }
        const ExprType type = binary->op == ir::ArithmeticOp::Div ||
                                      nodes[*left].type == ExprType::Double ||
                                      nodes[*right].type == ExprType::Double
                                  ? ExprType::Double
                                  : ExprType::Int;
        nodes.push_back({.kind = NumericTreeNode::Kind::Binary,
                         .type = type,
                         .op = binary->op,
                         .left = *left,
                         .right = *right});
        return static_cast<std::uint32_t>(nodes.size() - 1);
    }
    if (const auto* call = std::get_if<ir::CallExpr>(&expr.node)) {
        if (shifted == ShiftedReads::Allow) {
            if (auto node = compile_shift_node(*call, input, scalars); node.has_value()) {
                nodes.push_back(*node);
                return static_cast<std::uint32_t>(nodes.size() - 1);
            }
        }
        if ((call->callee == "pmin" || call->callee == "pmax") && call->args.size() >= 2 &&
            call->named_args.empty()) {
            auto accumulated =
                compile_numeric_tree(*call->args.front(), input, scalars, nodes, shifted);
            if (!accumulated.has_value()) {
                return std::nullopt;
            }
            for (std::size_t arg = 1; arg < call->args.size(); ++arg) {
                const auto next =
                    compile_numeric_tree(*call->args[arg], input, scalars, nodes, shifted);
                if (!next.has_value()) {
                    return std::nullopt;
                }
                const ExprType type = nodes[*accumulated].type == ExprType::Double ||
                                              nodes[*next].type == ExprType::Double
                                          ? ExprType::Double
                                          : ExprType::Int;
                nodes.push_back({.kind = call->callee == "pmin" ? NumericTreeNode::Kind::Min
                                                                : NumericTreeNode::Kind::Max,
                                 .type = type,
                                 .left = *accumulated,
                                 .right = *next});
                accumulated = static_cast<std::uint32_t>(nodes.size() - 1);
            }
            return accumulated;
        }
        if (call->args.size() == 1 && call->named_args.empty()) {
            if (const auto unary = lookup_unary_math(call->callee); unary.has_value()) {
                const auto child =
                    compile_numeric_tree(*call->args.front(), input, scalars, nodes, shifted);
                if (!child.has_value()) {
                    return std::nullopt;
                }
                if (unary_math_is_type_preserving(*unary) && nodes[*child].type == ExprType::Int) {
                    // floor/ceil/trunc of an Int is the Int itself: no node.
                    if (*unary != UnaryMath::Abs) {
                        return child;
                    }
                    nodes.push_back({.kind = NumericTreeNode::Kind::IntAbs,
                                     .type = ExprType::Int,
                                     .left = *child});
                    return static_cast<std::uint32_t>(nodes.size() - 1);
                }
                nodes.push_back({.kind = NumericTreeNode::Kind::Unary,
                                 .type = ExprType::Double,
                                 .left = *child,
                                 .unary = *unary});
                return static_cast<std::uint32_t>(nodes.size() - 1);
            }
        }
    }
    const auto operand = resolve_numeric_operand(expr, input, scalars);
    if (!operand.has_value()) {
        return std::nullopt;
    }
    NumericTreeNode node{.type = operand->kind};
    if (operand->is_column) {
        if (operand->kind == ExprType::Int) {
            node.kind = NumericTreeNode::Kind::IntColumn;
            node.ints = std::get<Column<std::int64_t>>(*operand->column).integer_view();
        } else {
            node.kind = NumericTreeNode::Kind::DoubleColumn;
            node.doubles = std::get<Column<double>>(*operand->column).data();
        }
    } else if (operand->kind == ExprType::Int) {
        node.kind = NumericTreeNode::Kind::IntScalar;
        node.int_scalar = numeric_int_value(*operand);
    } else {
        node.kind = NumericTreeNode::Kind::DoubleScalar;
        node.double_scalar = numeric_double_value(*operand);
    }
    nodes.push_back(node);
    return static_cast<std::uint32_t>(nodes.size() - 1);
}

// Numeric trees are evaluated a block of rows at a time: each node fills one
// block from its children's blocks with a loop chosen outside it, so the
// arithmetic vectorizes and the math builtins run their column kernels, where a
// per-row walk of the tree paid a switch and an indirect call per node per row.
// A Double tree evaluates every node as double, Int subtrees included (an Int
// `%` under a Double parent is fmod), exactly as the row walk did.
constexpr std::size_t kNumericTreeBlockRows = 1024;

/// One node's value over the current block: `data` points at `count` values
/// (a column slice or the node's scratch), or is null and `scalar` holds a
/// value every row shares.
template <typename T>
struct NumericTreeBlock {
    const T* data = nullptr;
    T scalar{};
};

template <typename T, typename Op>
auto combine_tree_blocks(const NumericTreeBlock<T>& left, const NumericTreeBlock<T>& right, T* dst,
                         std::size_t count, Op op) -> NumericTreeBlock<T> {
    if (left.data == nullptr && right.data == nullptr) {
        return {.data = nullptr, .scalar = op(left.scalar, right.scalar)};
    }
    if (left.data != nullptr && right.data != nullptr) {
        for (std::size_t i = 0; i < count; ++i) {
            dst[i] = op(left.data[i], right.data[i]);
        }
    } else if (left.data != nullptr) {
        const T value = right.scalar;
        for (std::size_t i = 0; i < count; ++i) {
            dst[i] = op(left.data[i], value);
        }
    } else {
        const T value = left.scalar;
        for (std::size_t i = 0; i < count; ++i) {
            dst[i] = op(value, right.data[i]);
        }
    }
    return {.data = dst, .scalar = T{}};
}

/// A shift node's values for block rows [row, row + count): the source slice
/// itself when every row's source is in bounds, else a copy with 0 at the rows
/// that fall off either end (they are null).
template <typename T, typename Value>
auto shift_tree_block(const NumericTreeNode& node, const Value* source, std::size_t row,
                      std::size_t count, T* dst) -> NumericTreeBlock<T> {
    const std::int64_t first = static_cast<std::int64_t>(row) + node.shift;
    const auto rows = static_cast<std::int64_t>(node.source_rows);
    if (first >= 0 && first + static_cast<std::int64_t>(count) <= rows) {
        if constexpr (std::is_same_v<Value, T>) {
            return {.data = source + first, .scalar = T{}};
        } else {
            // A narrower or other-typed source in bounds: one converting copy.
            std::transform(source + first, source + first + static_cast<std::int64_t>(count), dst,
                           [](Value value) { return static_cast<T>(value); });
            return {.data = dst, .scalar = T{}};
        }
    }
    for (std::size_t i = 0; i < count; ++i) {
        const std::int64_t at = first + static_cast<std::int64_t>(i);
        dst[i] = at >= 0 && at < rows ? static_cast<T>(source[at]) : T{};
    }
    return {.data = dst, .scalar = T{}};
}

/// An Int column's block as `T`: the width is tested once per block, not per
/// element (IntegerView's per-element test cost compact `a * 3 + b` +34%).
template <typename T>
void int_column_block(IntegerView ints, std::size_t row, std::size_t count, T* dst) {
    with_physical_values(ints, [&](const auto* values) {
        std::transform(values + row, values + row + count, dst,
                       [](auto value) { return static_cast<T>(value); });
    });
}

template <typename T>
auto int_shift_block(const NumericTreeNode& node, std::size_t row, std::size_t count, T* dst)
    -> NumericTreeBlock<T> {
    return with_physical_values(node.ints, [&](const auto* values) {
        return shift_tree_block(node, values, row, count, dst);
    });
}

auto eval_double_tree_node(const NumericTreeNode& node,
                           const std::vector<NumericTreeBlock<double>>& values, std::size_t row,
                           std::size_t count, double* dst) -> NumericTreeBlock<double> {
    using Block = NumericTreeBlock<double>;
    switch (node.kind) {
        case NumericTreeNode::Kind::IntColumn:
            int_column_block(node.ints, row, count, dst);
            return {.data = dst, .scalar = 0.0};
        case NumericTreeNode::Kind::DoubleColumn:
            return {.data = node.doubles + row, .scalar = 0.0};
        case NumericTreeNode::Kind::IntShift:
            return int_shift_block(node, row, count, dst);
        case NumericTreeNode::Kind::DoubleShift:
            return shift_tree_block(node, node.doubles, row, count, dst);
        case NumericTreeNode::Kind::IntScalar:
            return {.data = nullptr, .scalar = static_cast<double>(node.int_scalar)};
        case NumericTreeNode::Kind::DoubleScalar:
            return {.data = nullptr, .scalar = node.double_scalar};
        case NumericTreeNode::Kind::Min:
            return combine_tree_blocks(values[node.left], values[node.right], dst, count,
                                       [](double a, double b) { return row_min(a, b); });
        case NumericTreeNode::Kind::Max:
            return combine_tree_blocks(values[node.left], values[node.right], dst, count,
                                       [](double a, double b) { return row_max(a, b); });
        case NumericTreeNode::Kind::Unary: {
            const Block& child = values[node.left];
            if (child.data == nullptr) {
                return {.data = nullptr, .scalar = apply_unary_math(node.unary, child.scalar)};
            }
            apply_unary_math(node.unary, child.data, dst, count);
            return {.data = dst, .scalar = 0.0};
        }
        case NumericTreeNode::Kind::IntAbs: {
            // An Int `abs` read as a double: the child's values are already
            // widened, so the double `abs` gives the same result.
            const Block& child = values[node.left];
            if (child.data == nullptr) {
                return {.data = nullptr, .scalar = std::fabs(child.scalar)};
            }
            apply_unary_math(UnaryMath::Abs, child.data, dst, count);
            return {.data = dst, .scalar = 0.0};
        }
        case NumericTreeNode::Kind::Binary: {
            const Block& left = values[node.left];
            const Block& right = values[node.right];
            switch (node.op) {
                case ir::ArithmeticOp::Add:
                    return combine_tree_blocks(left, right, dst, count,
                                               [](double a, double b) { return a + b; });
                case ir::ArithmeticOp::Sub:
                    return combine_tree_blocks(left, right, dst, count,
                                               [](double a, double b) { return a - b; });
                case ir::ArithmeticOp::Mul:
                    return combine_tree_blocks(left, right, dst, count,
                                               [](double a, double b) { return a * b; });
                case ir::ArithmeticOp::Div:
                    return combine_tree_blocks(left, right, dst, count,
                                               [](double a, double b) { return a / b; });
                case ir::ArithmeticOp::Mod:
                    return combine_tree_blocks(left, right, dst, count,
                                               [](double a, double b) { return std::fmod(a, b); });
            }
        }
    }
    invariant_violation("numeric tree: unhandled double node");
}

auto eval_int_tree_node(const NumericTreeNode& node,
                        const std::vector<NumericTreeBlock<std::int64_t>>& values, std::size_t row,
                        std::size_t count, std::int64_t* dst) -> NumericTreeBlock<std::int64_t> {
    using Block = NumericTreeBlock<std::int64_t>;
    switch (node.kind) {
        case NumericTreeNode::Kind::IntColumn:
            if (const auto* wide = node.ints.wide_data())
                return {.data = wide + row, .scalar = 0};
            int_column_block(node.ints, row, count, dst);
            return {.data = dst, .scalar = 0};
        case NumericTreeNode::Kind::IntShift:
            return int_shift_block(node, row, count, dst);
        case NumericTreeNode::Kind::IntScalar:
            return {.data = nullptr, .scalar = node.int_scalar};
        case NumericTreeNode::Kind::IntAbs: {
            const Block& child = values[node.left];
            if (child.data == nullptr) {
                return {.data = nullptr, .scalar = safe_iabs(child.scalar)};
            }
            for (std::size_t i = 0; i < count; ++i) {
                dst[i] = safe_iabs(child.data[i]);
            }
            return {.data = dst, .scalar = 0};
        }
        case NumericTreeNode::Kind::Min:
            return combine_tree_blocks(
                values[node.left], values[node.right], dst, count,
                [](std::int64_t a, std::int64_t b) { return std::min(a, b); });
        case NumericTreeNode::Kind::Max:
            return combine_tree_blocks(
                values[node.left], values[node.right], dst, count,
                [](std::int64_t a, std::int64_t b) { return std::max(a, b); });
        case NumericTreeNode::Kind::Binary: {
            const Block& left = values[node.left];
            const Block& right = values[node.right];
            switch (node.op) {
                case ir::ArithmeticOp::Add:
                    return combine_tree_blocks(
                        left, right, dst, count,
                        [](std::int64_t a, std::int64_t b) { return a + b; });
                case ir::ArithmeticOp::Sub:
                    return combine_tree_blocks(
                        left, right, dst, count,
                        [](std::int64_t a, std::int64_t b) { return a - b; });
                case ir::ArithmeticOp::Mul:
                    return combine_tree_blocks(
                        left, right, dst, count,
                        [](std::int64_t a, std::int64_t b) { return a * b; });
                case ir::ArithmeticOp::Div:
                    invariant_violation("numeric tree: Int division widens to Double");
                case ir::ArithmeticOp::Mod:
                    if (left.data != nullptr && right.data == nullptr && right.scalar > 0 &&
                        std::has_single_bit(static_cast<std::uint64_t>(right.scalar))) {
                        const auto mask = right.scalar - 1;
                        for (std::size_t i = 0; i < count; ++i) {
                            const auto value = left.data[i];
                            // Bias negative dividends so the remainder rounds toward zero.
                            const auto bias = value < 0 ? mask : 0;
                            dst[i] = ((value + bias) & mask) - bias;
                        }
                        return {.data = dst, .scalar = 0};
                    }
                    return combine_tree_blocks(
                        left, right, dst, count,
                        [](std::int64_t a, std::int64_t b) { return safe_imod(a, b); });
            }
            invariant_violation("numeric tree: unhandled Int operator");
        }
        case NumericTreeNode::Kind::DoubleColumn:
        case NumericTreeNode::Kind::DoubleShift:
        case NumericTreeNode::Kind::DoubleScalar:
        case NumericTreeNode::Kind::Unary:
            invariant_violation("numeric tree: Double node in Int expression");
    }
    invariant_violation("numeric tree: unhandled Int node");
}

/// Evaluate `plan` (nodes in post-order, the root last) over `count` rows from
/// absolute row `begin` into `out`. The root writes straight into `out`.
template <typename T, typename EvalNode>
void eval_numeric_tree_blocks(const DirectNumericTreePlan& plan, std::size_t begin,
                              std::size_t count, T* out, EvalNode eval_node) {
    const std::size_t width = static_cast<std::size_t>(plan.root) + 1;
    // One block of scratch per node; a range shorter than a block needs less.
    const std::size_t stride = std::min(count, kNumericTreeBlockRows);
    ::ibex::detail::NoInitVector<T> scratch(width * stride);
    std::vector<NumericTreeBlock<T>> values(width);
    for (std::size_t offset = 0; offset < count; offset += kNumericTreeBlockRows) {
        const std::size_t rows = std::min(kNumericTreeBlockRows, count - offset);
        for (std::uint32_t idx = 0; idx <= plan.root; ++idx) {
            T* dst = idx == plan.root ? out + offset
                                      : scratch.data() + (static_cast<std::size_t>(idx) * stride);
            values[idx] = eval_node(plan.nodes[idx], values, begin + offset, rows, dst);
        }
        const NumericTreeBlock<T>& root = values[plan.root];
        if (root.data == nullptr) {
            std::fill_n(out + offset, rows, root.scalar);
        } else if (root.data != out + offset) {
            std::copy_n(root.data, rows, out + offset);
        }
    }
}

auto try_numeric_tree_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                             const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const ChunkView view(input);
    const auto source = predicate_input(view);
    const auto plan = try_plan_direct_numeric_tree(fields.front().expr, source, scalars);
    if (!plan.has_value()) {
        return std::nullopt;
    }
    const auto range = ::ibex::runtime::RowRange::whole(view.rows());
    ColumnValue values;
    NumericOutputSpan window;
    if (plan->type == ExprType::Int) {
        Column<std::int64_t> output;
        output.resize_for_overwrite(view.rows());
        values = std::move(output);
        window.ints = std::get<Column<std::int64_t>>(values).data();
    } else {
        Column<double> output;
        output.resize_for_overwrite(view.rows());
        values = std::move(output);
        window.doubles = std::get<Column<double>>(values).data();
    }
    bool zero_divisor = false;
    if (!write_direct_numeric_tree_range(*plan, range, window, &zero_divisor)) {
        return std::nullopt;
    }
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(std::move(values)),
                               collect_expr_validity(fields.front().expr, source, range, scalars,
                                                     {.remainder = zero_divisor}));
}

auto try_metadata_alias_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields)
    -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const auto* source_ref = std::get_if<ir::ColumnRef>(&fields.front().expr.node);
    if (source_ref == nullptr || source_ref->lexical) {
        return std::nullopt;
    }

    const ChunkView view(input);
    const auto source_position = view.find_column(source_ref->name);
    if (!source_position.has_value()) {
        return std::nullopt;
    }

    const auto& source = view.entry(*source_position);
    source.validity.expect_unpoisoned();
    return write_direct_update(input, fields.front().alias, source.column,
                               source.validity.validity());
}

auto try_literal_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields)
    -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const auto* literal = std::get_if<ir::Literal>(&fields.front().expr.node);
    // A typed NULL needs a validity bitmap: the general path writes one.
    if (literal == nullptr || std::holds_alternative<NullScalar>(literal->value)) {
        return std::nullopt;
    }

    const ChunkView view(input);
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(broadcast_scalar_column(
                                   scalar_from_literal(*literal), view.rows())),
                               std::nullopt);
}

template <typename T>
auto direct_literal_value(const ir::Literal& literal) -> std::optional<T> {
    if constexpr (std::is_same_v<T, std::int64_t>) {
        if (const auto* value = std::get_if<std::int64_t>(&literal.value))
            return *value;
        if (const auto* value = std::get_if<double>(&literal.value))
            return static_cast<std::int64_t>(*value);
    } else if constexpr (std::is_same_v<T, double>) {
        if (const auto* value = std::get_if<double>(&literal.value))
            return *value;
        if (const auto* value = std::get_if<std::int64_t>(&literal.value))
            return static_cast<double>(*value);
    } else if constexpr (std::is_same_v<T, bool>) {
        if (const auto* value = std::get_if<bool>(&literal.value))
            return *value;
    } else if constexpr (std::is_same_v<T, std::string_view>) {
        if (const auto* value = std::get_if<std::string>(&literal.value))
            return std::string_view(*value);
    } else if constexpr (std::is_same_v<T, Date>) {
        if (const auto* value = std::get_if<Date>(&literal.value))
            return *value;
    } else if constexpr (std::is_same_v<T, Timestamp>) {
        if (const auto* value = std::get_if<Timestamp>(&literal.value))
            return *value;
    }
    return std::nullopt;
}

/// `fill_null` is deliberately a direct writer's first validity-changing
/// family: it preserves every valid payload, replaces only null payloads, and
/// clears validity because its literal fallback makes every result row valid.
auto try_fill_null_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields)
    -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const auto* call = std::get_if<ir::CallExpr>(&fields.front().expr.node);
    if (call == nullptr || call->callee != "fill_null" || call->args.size() != 2 ||
        !call->named_args.empty()) {
        return std::nullopt;
    }
    const auto* source_ref = std::get_if<ir::ColumnRef>(&call->args[0]->node);
    const auto* literal = std::get_if<ir::Literal>(&call->args[1]->node);
    if (source_ref == nullptr || source_ref->lexical || literal == nullptr) {
        return std::nullopt;
    }
    const ChunkView view(input);
    const auto source_position = view.find_column(source_ref->name);
    if (!source_position.has_value()) {
        return std::nullopt;
    }
    const auto& source = view.entry(*source_position);

    return std::visit(
        [&](const auto& values) -> std::optional<Chunk> {
            using Col = std::decay_t<decltype(values)>;
            const auto fill = direct_literal_value<typename Col::value_type>(*literal);
            if (!fill.has_value()) {
                return std::nullopt;
            }
            if (!source.validity.has_value()) {
                return write_direct_update(input, fields.front().alias, source.column,
                                           std::nullopt);
            }
            Col output;
            ColumnAppender<Col> writer(output, view.rows());
            for (std::size_t row = 0; row < view.rows(); ++row) {
                writer.push(source.validity->operator[](row) ? values[row] : *fill);
            }
            return write_direct_update(input, fields.front().alias,
                                       std::make_shared<ColumnValue>(std::move(output)),
                                       std::nullopt);
        },
        *source.column);
}

struct DirectCoalesceOperand {
    const ColumnEntry* column = nullptr;
    const ir::Literal* literal = nullptr;
};

/// Coalesce raw column and literal leaves without invoking the Table evaluator.
/// More elaborate arguments retain the established evaluator, whose arbitrary
/// expression support is the semantic authority for those shapes.
auto try_coalesce_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields)
    -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const auto* call = std::get_if<ir::CallExpr>(&fields.front().expr.node);
    if (call == nullptr || call->callee != "coalesce" || call->args.size() < 2 ||
        !call->named_args.empty()) {
        return std::nullopt;
    }
    const ChunkView view(input);
    std::vector<DirectCoalesceOperand> operands;
    operands.reserve(call->args.size());
    const ColumnEntry* type_source = nullptr;
    for (const auto& arg : call->args) {
        if (const auto* ref = std::get_if<ir::ColumnRef>(&arg->node)) {
            if (ref->lexical) {
                return std::nullopt;
            }
            const auto position = view.find_column(ref->name);
            if (!position.has_value()) {
                return std::nullopt;
            }
            const auto& column = view.entry(*position);
            if (type_source == nullptr) {
                type_source = &column;
            } else if (column.column->index() != type_source->column->index()) {
                return std::nullopt;
            }
            operands.push_back({.column = &column, .literal = nullptr});
        } else if (const auto* literal = std::get_if<ir::Literal>(&arg->node)) {
            operands.push_back({.column = nullptr, .literal = literal});
        } else {
            return std::nullopt;
        }
    }
    if (type_source == nullptr) {
        return std::nullopt;
    }

    return std::visit(
        [&](const auto& first) -> std::optional<Chunk> {
            using Col = std::decay_t<decltype(first)>;
            using Value = Col::value_type;
            std::vector<std::optional<Value>> literals;
            literals.reserve(operands.size());
            for (const auto& operand : operands) {
                if (operand.literal != nullptr) {
                    auto value = direct_literal_value<Value>(*operand.literal);
                    if (!value.has_value()) {
                        return std::nullopt;
                    }
                    literals.push_back(std::move(value));
                } else {
                    literals.push_back(std::nullopt);
                }
            }

            Col output;
            ColumnAppender<Col> writer(output, view.rows());
            ValidityBitmap validity(view.rows(), true);
            bool any_invalid = false;
            for (std::size_t row = 0; row < view.rows(); ++row) {
                bool found = false;
                for (std::size_t index = 0; index < operands.size(); ++index) {
                    const auto& operand = operands[index];
                    if (operand.column == nullptr) {
                        writer.push(*literals[index]);
                        found = true;
                        break;
                    }
                    if (operand.column->validity.has_value() && !(*operand.column->validity)[row]) {
                        continue;
                    }
                    const auto* values = std::get_if<Col>(operand.column->column.get());
                    if (values == nullptr) {
                        return std::nullopt;
                    }
                    writer.push((*values)[row]);
                    found = true;
                    break;
                }
                if (!found) {
                    if constexpr (std::is_same_v<Col, Column<Categorical>>) {
                        writer.push(std::string_view{});
                    } else {
                        writer.push(Value{});
                    }
                    validity.set(row, false);
                    any_invalid = true;
                }
            }
            return write_direct_update(
                input, fields.front().alias, std::make_shared<ColumnValue>(std::move(output)),
                any_invalid ? std::optional<ValidityBitmap>{std::move(validity)} : std::nullopt);
        },
        *type_source->column);
}

/// The arms of a text case are bytes per row, and its short labels fixed copies.
constexpr std::size_t kMaxCaseArms = 256;
constexpr std::size_t kShortText = 16;

struct DirectCaseValue {
    const ColumnEntry* column = nullptr;
    const ir::Literal* literal = nullptr;
    bool null = false;
};

struct DirectCasePlan {
    std::vector<Mask> conditions;
    std::vector<DirectCaseValue> values;
    const ColumnEntry* type_column = nullptr;
    std::optional<ColumnValue> literal_type;

    [[nodiscard]] auto type_source() const -> const ColumnValue& {
        if (type_column != nullptr) {
            return *type_column->column;
        }
        if (literal_type.has_value()) {
            return literal_type.value();
        }
        std::terminate();
    }

    [[nodiscard]] auto selected_arm(std::size_t row) const noexcept -> std::size_t {
        for (std::size_t arm = 0; arm < conditions.size(); ++arm) {
            const auto& condition = conditions[arm];
            if (condition.value[row] != 0 &&
                (!condition.valid.has_value() || (*condition.valid)[row] != 0)) {
                return arm;
            }
        }
        return conditions.size();  // else arm
    }
};

/// Whether `null_if_nan` is an operand somewhere in a condition.
auto compares_nan_as_null(const ir::Expr& expr) -> bool {
    if (const auto* compare = std::get_if<ir::CompareExpr>(&expr.node)) {
        return compares_nan_as_null(*compare->left) || compares_nan_as_null(*compare->right);
    }
    if (const auto* logical = std::get_if<ir::LogicalExpr>(&expr.node)) {
        return compares_nan_as_null(*logical->left) ||
               (logical->right != nullptr && compares_nan_as_null(*logical->right));
    }
    if (const auto* missing = std::get_if<ir::IsNullExpr>(&expr.node)) {
        return compares_nan_as_null(*missing->operand);
    }
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    return call != nullptr && call->callee == "null_if_nan";
}

/// Validate and prepare raw CASE arms once. Representation-specific writers
/// share this 3VL selection plan but keep their own output ownership contract.
auto make_direct_case_plan(const ChunkView& view, const ir::CallExpr& call,
                           const ScalarRegistry* scalars) -> std::optional<DirectCasePlan> {
    if (call.callee != "__case" || call.args.empty() || call.args.size() % 2 == 0 ||
        !call.named_args.empty()) {
        return std::nullopt;
    }
    DirectCasePlan plan;
    plan.values.reserve((call.args.size() + 1) / 2);
    const auto add_value = [&](const ir::Expr& expr) -> bool {
        if (const auto* ref = std::get_if<ir::ColumnRef>(&expr.node)) {
            if (ref->lexical) {
                return false;
            }
            const auto position = view.find_column(ref->name);
            if (!position.has_value()) {
                return false;
            }
            const auto& column = view.entry(*position);
            if (plan.type_column == nullptr && !plan.literal_type.has_value()) {
                plan.type_column = &column;
            } else if (column.column->index() != plan.type_source().index()) {
                return false;
            }
            plan.values.push_back({.column = &column, .literal = nullptr, .null = false});
            return true;
        }
        if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
            if (std::holds_alternative<NullScalar>(literal->value)) {
                return false;  // a typed NULL arm takes the general path
            }
            if (plan.type_column == nullptr && !plan.literal_type.has_value()) {
                plan.literal_type = broadcast_scalar_column(scalar_from_literal(*literal), 1);
            }
            plan.values.push_back({.column = nullptr, .literal = literal, .null = false});
            return true;
        }
        if (const auto* null_call = std::get_if<ir::CallExpr>(&expr.node);
            null_call != nullptr && null_call->callee == "__null" && null_call->args.empty()) {
            plan.values.push_back({.column = nullptr, .literal = nullptr, .null = true});
            return true;
        }
        return false;
    };
    for (std::size_t index = 1; index < call.args.size(); index += 2) {
        if (!add_value(*call.args[index])) {
            return std::nullopt;
        }
    }
    if (!add_value(*call.args.back()) ||
        (plan.type_column == nullptr && !plan.literal_type.has_value())) {
        return std::nullopt;
    }

    // `try_numeric_case` blends the arms of these many times faster than
    // `write_fixed_width_case` picks them row by row.
    const bool numeric = std::holds_alternative<Column<double>>(plan.type_source()) ||
                         std::holds_alternative<Column<std::int64_t>>(plan.type_source());
    for (std::size_t index = 0; numeric && index + 1 < call.args.size(); index += 2) {
        if (compares_nan_as_null(*call.args[index])) {
            return std::nullopt;
        }
    }

    // Last, for they cost a pass over the rows each.
    const auto source = predicate_input(view);
    plan.conditions.reserve((call.args.size() - 1) / 2);
    for (std::size_t index = 0; index + 1 < call.args.size(); index += 2) {
        // Direct kernels run without externs: a condition that calls one fails
        // here and the case takes the general path, which has them.
        auto mask = compute_mask(*call.args[index], source, scalars,
                                 ::ibex::runtime::RowRange::whole(view.rows()), nullptr);
        if (!mask.has_value()) {
            return std::nullopt;
        }
        plan.conditions.push_back(std::move(*mask));
    }
    return plan;
}

auto write_fixed_width_case(const Chunk& input, const ir::FieldSpec& field,
                            const DirectCasePlan& plan) -> std::optional<Chunk> {
    const ChunkView view(input);

    return std::visit(
        [&](const auto& type_values) -> std::optional<Chunk> {
            using Col = std::decay_t<decltype(type_values)>;
            using Value = Col::value_type;
            if constexpr (std::is_same_v<Col, Column<std::string>> ||
                          std::is_same_v<Col, Column<Categorical>>) {
                return std::nullopt;
            } else {
                std::vector<std::optional<Value>> literals;
                literals.reserve(plan.values.size());
                for (const auto& value : plan.values) {
                    if (value.literal != nullptr) {
                        auto literal = direct_literal_value<Value>(*value.literal);
                        if (!literal.has_value()) {
                            return std::nullopt;
                        }
                        literals.push_back(std::move(literal));
                    } else {
                        literals.push_back(std::nullopt);
                    }
                }

                Col output;
                ColumnAppender<Col> writer(output, view.rows());
                ValidityBitmap validity(view.rows(), true);
                bool any_invalid = false;
                for (std::size_t row = 0; row < view.rows(); ++row) {
                    const std::size_t selected = plan.selected_arm(row);
                    const auto& value = plan.values[selected];
                    bool valid = !value.null;
                    if (value.column != nullptr) {
                        const auto* column = std::get_if<Col>(value.column->column.get());
                        if (column == nullptr) {
                            return std::nullopt;
                        }
                        writer.push((*column)[row]);
                        valid =
                            !value.column->validity.has_value() || (*value.column->validity)[row];
                    } else if (value.literal != nullptr) {
                        writer.push(*literals[selected]);
                    } else {
                        writer.push(Value{});
                    }
                    validity.set(row, valid);
                    any_invalid = any_invalid || !valid;
                }
                return write_direct_update(
                    input, field.alias, std::make_shared<ColumnValue>(std::move(output)),
                    any_invalid ? std::optional<ValidityBitmap>{std::move(validity)}
                                : std::nullopt);
            }
        },
        plan.type_source());
}

/// Give the rows of `mask` that hold to `arm`. Called from the last arm to the
/// first, so that the first condition to hold decides.
void take_case_arm(const Mask& mask, std::size_t arm, std::span<std::uint8_t> arm_of) {
    const auto code = static_cast<std::uint8_t>(arm);
    const std::uint8_t* holds = mask.value.data();
    std::uint8_t* out = arm_of.data();
    const std::size_t rows = arm_of.size();
    if (mask.valid.has_value()) {
        const std::uint8_t* known = mask.valid->data();
        for (std::size_t row = 0; row < rows; ++row) {
            out[row] = (holds[row] != 0) && (known[row] != 0) ? code : out[row];
        }
    } else {
        for (std::size_t row = 0; row < rows; ++row) {
            out[row] = holds[row] != 0 ? code : out[row];
        }
    }
}

auto direct_string_value(const DirectStringOperand& operand, std::size_t row) -> std::string_view {
    if (operand.column.has_value()) {
        const auto begin = operand.column->offsets[row];
        return {operand.column->chars + begin, operand.column->row_len(row)};
    }
    if (operand.categorical.dictionary != nullptr) {
        return operand.categorical.value(row);
    }
    return operand.literal;
}

auto is_constant_text(const DirectStringOperand& operand) -> bool {
    return !operand.column.has_value() && operand.categorical.dictionary == nullptr &&
           operand.dates == nullptr && operand.timestamps == nullptr && !operand.integers;
}

auto is_constant(const DirectStringPlan::CaseArm& arm) -> bool {
    return is_constant_text(arm.text);
}

/// The nulls and the bytes of a `case` whose arms are chosen. False when its
/// text is too long for the offsets.
auto measure_case_window(const DirectStringPlan& plan, ::ibex::runtime::RowRange range,
                         DirectStringWindow& window) -> bool {
    std::array<std::size_t, kMaxCaseArms> rows_of{};
    for (const std::uint8_t arm : window.arm_of) {
        ++rows_of[arm];
    }
    std::size_t total = 0;
    bool nulls = false;
    bool columns = false;
    for (std::size_t arm = 0; arm < plan.arms.size(); ++arm) {
        const auto& taken = plan.arms[arm];
        if (rows_of[arm] == 0) {
            continue;
        }
        nulls = nulls || taken.null || taken.validity != nullptr;
        if (is_constant(taken)) {
            total += taken.null ? 0 : rows_of[arm] * taken.text.literal.size();
        } else {
            columns = true;
        }
    }
    if (nulls || columns) {
        ValidityBitmap validity(nulls ? range.count : 0, true);
        bool any_null = false;
        for (std::size_t offset = 0; offset < range.count; ++offset) {
            const auto& taken = plan.arms[window.arm_of[offset]];
            const std::size_t row = range.begin + offset;
            if (taken.null || (taken.validity != nullptr && !(*taken.validity)[row])) {
                validity.set(offset, false);
                any_null = true;
            } else if (!is_constant(taken)) {
                total += direct_string_value(taken.text, row).size();
            }
        }
        if (any_null) {
            window.validity = std::move(validity);
        }
    }
    if (total > std::numeric_limits<std::uint32_t>::max()) {
        return false;
    }
    window.bytes = static_cast<std::uint32_t>(total);
    return true;
}

void write_case_window(const DirectStringPlan& plan, ::ibex::runtime::RowRange range,
                       const DirectStringWindow& window, StringOutputSpan output) {
    std::uint32_t cursor = output.char_base;
    std::size_t offset = 0;
    const bool short_constants = std::ranges::all_of(plan.arms, [](const auto& arm) {
        return is_constant(arm) && arm.text.literal.size() <= kShortText;
    });
    if (short_constants) {
        // Labels, as most are: a copy of a fixed length is one load and store. It
        // writes past the label, so the window's last rows are left to the loop
        // below, whose copies end where the text does.
        std::array<std::array<char, kShortText>, kMaxCaseArms> labels{};
        std::array<std::uint32_t, kMaxCaseArms> lengths{};
        for (std::size_t arm = 0; arm < plan.arms.size(); ++arm) {
            const auto label = plan.arms[arm].text.literal;
            std::ranges::copy(label, labels[arm].begin());
            lengths[arm] = plan.arms[arm].null ? 0 : static_cast<std::uint32_t>(label.size());
        }
        const std::size_t end = std::size_t{output.char_base} + window.bytes;
        for (; offset < range.count && cursor + kShortText <= end; ++offset) {
            const std::uint8_t arm = window.arm_of[offset];
            std::memcpy(output.chars + cursor, labels[arm].data(), kShortText);
            cursor += lengths[arm];
            output.offsets[output.begin + offset + 1] = cursor;
        }
    }
    const ValidityBitmap* validity = window.validity.has_value() ? &*window.validity : nullptr;
    for (; offset < range.count; ++offset) {
        if (validity == nullptr || (*validity)[offset]) {
            const auto value =
                direct_string_value(plan.arms[window.arm_of[offset]].text, range.begin + offset);
            if (!value.empty()) {
                std::memcpy(output.chars + cursor, value.data(), value.size());
            }
            cursor += static_cast<std::uint32_t>(value.size());
        }
        output.offsets[output.begin + offset + 1] = cursor;
    }
}

/// A case of text whose conditions are evaluated already: over a whole chunk, any
/// expression can be one.
auto write_text_case(const Chunk& input, const ir::FieldSpec& field, const DirectCasePlan& plan)
    -> std::optional<Chunk> {
    const auto range = ::ibex::runtime::RowRange::whole(ChunkView(input).rows());
    if (plan.values.size() > kMaxCaseArms) {
        return std::nullopt;
    }
    DirectStringPlan text;
    text.kind = DirectStringPlan::Kind::Case;
    text.arms.reserve(plan.values.size());
    for (const auto& value : plan.values) {
        DirectStringPlan::CaseArm arm{.null = value.null};
        if (value.literal != nullptr) {
            const auto literal = direct_literal_value<std::string_view>(*value.literal);
            if (!literal.has_value()) {
                return std::nullopt;
            }
            arm.text.literal = *literal;
        } else if (value.column != nullptr) {
            if (const auto* strings =
                    std::get_if<Column<std::string>>(value.column->column.get())) {
                arm.text.column = StringView{.offsets = strings->offsets_data(),
                                             .chars = strings->chars_data(),
                                             .rows = strings->size()};
            } else {
                const auto& labels = std::get<Column<Categorical>>(*value.column->column);
                arm.text.categorical = {.codes = labels.codes_data(),
                                        .dictionary = &labels.dictionary(),
                                        .rows = labels.size()};
            }
            const auto& validity = value.column->validity;
            arm.validity = validity.has_value() ? &*validity : nullptr;
        }
        text.arms.push_back(arm);
    }

    DirectStringWindow window;
    window.arm_of.resize(range.count);
    std::ranges::fill(window.arm_of, static_cast<std::uint8_t>(plan.conditions.size()));
    for (std::size_t arm = plan.conditions.size(); arm-- > 0;) {
        take_case_arm(plan.conditions[arm], arm, window.arm_of);
    }
    if (!measure_case_window(text, range, window)) {
        return std::nullopt;
    }
    Column<std::string> output;
    output.resize_for_gather(range.count, window.bytes);
    output.offsets_data()[0] = 0;
    write_case_window(text, range, window,
                      {.offsets = output.offsets_data(),
                       .chars = output.chars_data(),
                       .begin = 0,
                       .count = range.count,
                       .char_base = 0});
    return write_direct_update(input, field.alias, std::make_shared<ColumnValue>(std::move(output)),
                               std::move(window.validity));
}

auto try_case_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                     const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const auto* call = std::get_if<ir::CallExpr>(&fields.front().expr.node);
    if (call == nullptr) {
        return std::nullopt;
    }
    const ChunkView view(input);
    auto plan = make_direct_case_plan(view, *call, scalars);
    if (!plan.has_value()) {
        return std::nullopt;
    }
    if (std::holds_alternative<Column<std::string>>(plan->type_source()) ||
        std::holds_alternative<Column<Categorical>>(plan->type_source())) {
        return write_text_case(input, fields.front(), *plan);
    }
    return write_fixed_width_case(input, fields.front(), *plan);
}

/// Whole-column unary Double transforms are a useful next step beyond binary
/// arithmetic: they are common in row-local map pipelines and have the same
/// simple null contract as their source.  Keep the accepted shape deliberately
/// narrow.  In particular, the type-preserving Int forms (abs/floor/ceil/trunc)
/// remain with the evaluator, whose overflow and inferred-type rules are the
/// authority for those calls.
auto utf8_codepoint_count(std::string_view text) noexcept -> std::int64_t {
    std::int64_t count = 0;
    for (std::size_t offset = 0; offset < text.size();) {
        const auto lead = static_cast<unsigned char>(text[offset]);
        std::size_t advance = 1;
        if (lead >= 0xF0U) {
            advance = 4;
        } else if (lead >= 0xE0U) {
            advance = 3;
        } else if (lead >= 0xC0U) {
            advance = 2;
        }
        offset += std::min(advance, text.size() - offset);
        ++count;
    }
    return count;
}

auto try_native_bool_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                            const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const auto plan = try_plan_direct_predicate_field(fields.front().expr);
    if (!plan.has_value()) {
        return std::nullopt;
    }
    const ChunkView view(input);
    Column<bool> values;
    values.resize(view.rows());
    auto validity = write_direct_predicate_range(
        *plan, predicate_input(view), ::ibex::runtime::RowRange::whole(view.rows()), scalars,
        BoolOutputSpan{.words = values.words_data(), .begin = 0, .count = view.rows()});
    if (!validity.has_value()) {
        return std::nullopt;
    }
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(std::move(values)),
                               std::move(*validity));
}

/// A template string is the first computed variable-width update that can use
/// the same presized offsets/chars shape as string gather.  Keep the accepted
/// leaves deliberately narrow: string/categorical/temporal columns, string
/// scalars, and literal segments. Numeric display formatting remains with the
/// reference evaluator; temporal formatting calls the same canonical runtime
/// formatters in both passes.
auto resolve_string_interpolation_operand(const ir::Expr& expr, const PredicateInput& input,
                                          const ScalarRegistry* scalars)
    -> std::optional<DirectStringOperand> {
    DirectStringOperand operand;
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        if (const auto* value = std::get_if<std::string>(&literal->value)) {
            operand.literal = *value;
            return operand;
        }
        return std::nullopt;
    }
    const auto* ref = std::get_if<ir::ColumnRef>(&expr.node);
    if (ref == nullptr) {
        return std::nullopt;
    }
    if (const auto* entry = ref->lexical ? nullptr : input.find(ref->name); entry != nullptr) {
        if (entry->validity.poison != nullptr) {
            return std::nullopt;  // stays on its rows, which the evaluator sees to
        }
        operand.validity = entry->validity.has_value() ? &*entry->validity : nullptr;
        if (const auto* strings = std::get_if<Column<std::string>>(entry->column.get())) {
            operand.column = StringView{.offsets = strings->offsets_data(),
                                        .chars = strings->chars_data(),
                                        .rows = strings->size()};
        } else if (const auto* labels = std::get_if<Column<Categorical>>(entry->column.get())) {
            operand.categorical = {.codes = labels->codes_data(),
                                   .dictionary = &labels->dictionary(),
                                   .rows = labels->size()};
        } else if (const auto* dates = std::get_if<Column<Date>>(entry->column.get())) {
            operand.dates = dates->data();
        } else if (const auto* stamps = std::get_if<Column<Timestamp>>(entry->column.get())) {
            operand.timestamps = stamps->data();
        } else {
            return std::nullopt;
        }
        return operand;
    }
    if (scalars != nullptr) {
        if (const auto it = scalars->find(ref->name); it != scalars->end()) {
            if (const auto* value = std::get_if<std::string>(&it->second)) {
                operand.literal = *value;
                return operand;
            }
        }
    }
    return std::nullopt;
}

/// Add the pieces of `__interp(...)` to `operands`. An argument may be another
/// one, which is what `String(x)` is, or `coalesce(<one value>, "text")`.
// NOLINTNEXTLINE(misc-no-recursion)
auto resolve_interpolation(const ir::CallExpr& call, const PredicateInput& input,
                           const ScalarRegistry* scalars,
                           std::vector<DirectStringOperand>& operands) -> bool {
    // NOLINTNEXTLINE(misc-no-recursion)
    return std::ranges::all_of(call.args, [&](const ir::ExprPtr& arg) {
        if (const auto* inner = std::get_if<ir::CallExpr>(&arg->node)) {
            if (!inner->named_args.empty()) {
                return false;
            }
            if (inner->callee == "__interp") {
                return resolve_interpolation(*inner, input, scalars, operands);
            }
            if (inner->callee != "coalesce" || inner->args.size() != 2) {
                return false;
            }
            const auto fill = resolve_string_interpolation_operand(*inner->args[1], input, scalars);
            if (!fill.has_value() || !is_constant_text(*fill)) {
                return false;
            }
            std::vector<DirectStringOperand> value;
            const auto* text = std::get_if<ir::CallExpr>(&inner->args[0]->node);
            if (text != nullptr) {
                if (text->callee != "__interp" ||
                    !resolve_interpolation(*text, input, scalars, value)) {
                    return false;
                }
            } else if (auto leaf =
                           resolve_string_interpolation_operand(*inner->args[0], input, scalars)) {
                value.push_back(*leaf);
            }
            if (value.size() != 1 || value.front().null_text.has_value()) {
                return false;
            }
            value.front().null_text = fill->literal;
            operands.push_back(value.front());
            return true;
        }
        if (const auto* ref = std::get_if<ir::ColumnRef>(&arg->node);
            ref != nullptr && !ref->lexical) {
            const auto* entry = input.find(ref->name);
            const auto* values =
                entry == nullptr ? nullptr : std::get_if<Column<std::int64_t>>(entry->column.get());
            if (values != nullptr) {
                if (entry->validity.poison != nullptr) {
                    return false;
                }
                DirectStringOperand operand;
                operand.integers = values->is_compact_int32()
                                       ? IntegerView{values->compact_int32_data()}
                                       : IntegerView{values->data()};
                operand.validity = entry->validity.has_value() ? &*entry->validity : nullptr;
                operands.push_back(operand);
                return true;
            }
        }
        auto operand = resolve_string_interpolation_operand(*arg, input, scalars);
        if (!operand.has_value()) {
            return false;
        }
        if (!is_constant_text(*operand) || !operand->literal.empty()) {
            operands.push_back(*operand);
        }
        return true;
    });
}

/// An Int literal or a bound Int scalar (`^name`), e.g. substring bounds the
/// Polars adapter passes as parameters. Columns of the same name shadow
/// non-lexical refs, matching resolve_string_interpolation_operand.
auto resolve_int_constant_operand(const ir::Expr& expr, const PredicateInput& input,
                                  const ScalarRegistry* scalars) -> std::optional<std::int64_t> {
    if (const auto* literal = std::get_if<ir::Literal>(&expr.node)) {
        if (const auto* value = std::get_if<std::int64_t>(&literal->value)) {
            return *value;
        }
        return std::nullopt;
    }
    const auto* ref = std::get_if<ir::ColumnRef>(&expr.node);
    if (ref == nullptr || scalars == nullptr ||
        (!ref->lexical && input.find(ref->name) != nullptr)) {
        return std::nullopt;
    }
    if (const auto it = scalars->find(ref->name); it != scalars->end()) {
        if (const auto* value = std::get_if<std::int64_t>(&it->second)) {
            return *value;
        }
    }
    return std::nullopt;
}

auto try_shared_string_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                              const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const ChunkView view(input);
    const auto source = predicate_input(view);
    auto plan = make_direct_string_plan(fields.front().expr, source, scalars);
    if (!plan.has_value()) {
        return std::nullopt;
    }
    auto values = evaluate_direct_string(*plan, fields.front().expr, source,
                                         ::ibex::runtime::RowRange::whole(view.rows()), scalars);
    if (!values.has_value()) {
        return std::nullopt;
    }
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(std::move(values->column)),
                               std::move(values->validity));
}

/// Serial ChunkView execution uses the same caller-owned output window as the
/// table splitter, just for one whole-range assignment. This makes the
/// plan/write boundary real before parallel dispatch starts selecting it.
auto try_planned_fixed_width_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                                    const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const ChunkView view(input);
    const auto source = predicate_input(view);
    const auto plan = try_plan_direct_fixed_width_field(fields.front().expr, source, scalars);
    if (!plan.has_value()) {
        return std::nullopt;
    }
    const auto range = ::ibex::runtime::RowRange::whole(view.rows());
    std::optional<ValidityBitmap> validity;
    bool zero_divisor = true;
    // The validity is collected after the write, which says whether an integer
    // `%` met a zero divisor that it must make null.
    const auto collected = [&] -> std::optional<ValidityBitmap> {
        if (direct_field_owns_validity(*plan)) {
            return std::move(validity);
        }
        return collect_expr_validity(fields.front().expr, source, range, scalars,
                                     {.remainder = zero_divisor});
    };
    if (plan->numeric_kind == FixedWidthNumericKind::Int) {
        Column<std::int64_t> values;
        values.resize_for_overwrite(view.rows());
        if (!write_direct_field_range(*plan, source, range, scalars,
                                      {.numeric = {.ints = values.data(), .doubles = nullptr}},
                                      &validity, &zero_divisor)) {
            return std::nullopt;
        }
        return write_direct_update(input, fields.front().alias,
                                   std::make_shared<ColumnValue>(std::move(values)), collected());
    }

    Column<double> values;
    values.resize_for_overwrite(view.rows());
    if (!write_direct_field_range(*plan, source, range, scalars,
                                  {.numeric = {.ints = nullptr, .doubles = values.data()}},
                                  &validity, &zero_divisor)) {
        return std::nullopt;
    }
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(std::move(values)), collected());
}

/// Nullable numeric direct families use the same output ownership contract as
/// the table splitter: the writer fills values and returns a fresh validity
/// bitmap, while this wrapper alone installs the resulting ColumnEntry.
auto try_planned_validity_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                                 const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const ChunkView view(input);
    const auto source = predicate_input(view);
    const auto plan = try_plan_direct_validity_field(fields.front().expr, source, scalars);
    if (!plan.has_value()) {
        return std::nullopt;
    }
    const auto range = ::ibex::runtime::RowRange::whole(view.rows());
    if (plan->numeric_kind == FixedWidthNumericKind::Int) {
        Column<std::int64_t> values;
        values.resize_for_overwrite(view.rows());
        auto validity = write_direct_validity_field_range(
            *plan, source, range, scalars,
            {.numeric = {.ints = values.data(), .doubles = nullptr}});
        if (!validity.has_value()) {
            return std::nullopt;
        }
        return write_direct_update(input, fields.front().alias,
                                   std::make_shared<ColumnValue>(std::move(values)),
                                   std::move(*validity));
    }
    Column<double> values;
    values.resize_for_overwrite(view.rows());
    auto validity = write_direct_validity_field_range(
        *plan, source, range, scalars, {.numeric = {.ints = nullptr, .doubles = values.data()}});
    if (!validity.has_value()) {
        return std::nullopt;
    }
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(std::move(values)),
                               std::move(*validity));
}

auto try_planned_categorical_update(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                                    const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (fields.size() != 1) {
        return std::nullopt;
    }
    const ChunkView view(input);
    const auto source = predicate_input(view);
    const auto plan = try_plan_direct_categorical_field(fields.front().expr, source, scalars);
    if (!plan.has_value()) {
        return std::nullopt;
    }
    Column<Categorical>::codes_storage codes(view.rows(), 0);
    auto validity = write_direct_categorical_field_range(
        *plan, source, ::ibex::runtime::RowRange::whole(view.rows()), scalars,
        {.codes = codes.data(), .begin = 0, .count = view.rows()});
    if (!validity.has_value()) {
        return std::nullopt;
    }
    Column<Categorical> values(plan->dictionary, plan->index, std::move(codes));
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(std::move(values)),
                               std::move(*validity));
}

/// Try exactly one field on every direct ChunkView family.  Multi-field
/// updates call this in declaration order; if any field declines, their caller
/// discards the tentative chunks and delegates the original update intact.
auto try_direct_update_field(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                             const ScalarRegistry* scalars) -> std::optional<Chunk> {
    if (auto output = try_metadata_alias_update(input, fields); output.has_value()) {
        return output;
    }
    if (auto output = try_literal_update(input, fields); output.has_value()) {
        return output;
    }
    if (auto output = try_planned_categorical_update(input, fields, scalars); output.has_value()) {
        return output;
    }
    if (auto output = try_planned_validity_update(input, fields, scalars); output.has_value()) {
        return output;
    }
    if (auto output = try_fill_null_update(input, fields); output.has_value()) {
        return output;
    }
    if (auto output = try_coalesce_update(input, fields); output.has_value()) {
        return output;
    }
    if (auto output = try_case_update(input, fields, scalars); output.has_value()) {
        return output;
    }
    if (auto output = try_planned_fixed_width_update(input, fields, scalars); output.has_value()) {
        return output;
    }
    if (auto output = try_numeric_tree_update(input, fields, scalars); output.has_value()) {
        return output;
    }
    if (auto output = try_native_bool_update(input, fields, scalars); output.has_value()) {
        return output;
    }
    return try_shared_string_update(input, fields, scalars);
}

}  // namespace

namespace {

/// The Float64 column `call` is over, when it is `name(column)`.
auto float_column_of_call(const ir::CallExpr& call, std::string_view name,
                          const PredicateInput& input) -> const ColumnEntry* {
    if (call.callee != name || call.args.size() != 1 || !call.named_args.empty()) {
        return nullptr;
    }
    const auto* ref = ir::as_column_ref(*call.args.front());
    const auto* entry = ref == nullptr ? nullptr : input.find(ref->name);
    return entry != nullptr && std::holds_alternative<Column<double>>(*entry->column) ? entry
                                                                                      : nullptr;
}

/// Whether `compute_mask` can evaluate `expr`, a condition of a `case` or part of
/// one, for a range of rows and without a Table. Poison has to stay on the rows
/// that read it, which the general evaluator sees to.
auto is_case_condition(const ir::Expr& expr, const PredicateInput& input) -> bool {
    return std::visit(
        [&](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, ir::ColumnRef>) {
                const auto* entry = node.lexical ? nullptr : input.find(node.name);
                return entry == nullptr || entry->validity.poison == nullptr;
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return is_case_condition(*node.left, input) &&
                       is_case_condition(*node.right, input);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return is_case_condition(*node.left, input) &&
                       (node.right == nullptr || is_case_condition(*node.right, input));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return is_case_condition(*node.operand, input);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                const auto* entry = float_column_of_call(node, "null_if_nan", input);
                if (entry == nullptr) {
                    entry = float_column_of_call(node, "is_nan", input);
                }
                return entry != nullptr && entry->validity.poison == nullptr;
            } else {
                return false;
            }
        },
        expr.node);
}

/// The text of one arm, or nullopt when it is not a String that can be copied.
auto plan_case_arm(const ir::Expr& value, const PredicateInput& input,
                   const ScalarRegistry* scalars) -> std::optional<DirectStringPlan::CaseArm> {
    if (const auto* call = std::get_if<ir::CallExpr>(&value.node)) {
        const bool null =
            call->callee == "__null" && call->args.empty() && call->named_args.empty();
        return null ? std::optional{DirectStringPlan::CaseArm{.null = true}} : std::nullopt;
    }
    const auto text = resolve_string_interpolation_operand(value, input, scalars);
    // A case with a Categorical arm is one itself.
    if (!text.has_value() || text->categorical.dictionary != nullptr || text->dates != nullptr ||
        text->timestamps != nullptr) {
        return std::nullopt;
    }
    DirectStringPlan::CaseArm arm{.text = *text};
    if (text->column.has_value()) {
        const auto& validity = input.find(std::get<ir::ColumnRef>(value.node).name)->validity;
        if (validity.poison != nullptr) {
            return std::nullopt;
        }
        arm.validity = validity.has_value() ? &*validity : nullptr;
    }
    return arm;
}

auto make_direct_case_string_plan(const ir::CallExpr& call, const PredicateInput& input,
                                  const ScalarRegistry* scalars)
    -> std::optional<DirectStringPlan> {
    DirectStringPlan plan;
    plan.kind = DirectStringPlan::Kind::Case;
    const auto add_arm = [&](const ir::Expr& value) {
        auto arm = plan_case_arm(value, input, scalars);
        if (arm.has_value()) {
            plan.arms.push_back(*arm);
        }
        return arm.has_value();
    };
    // `else => case { ... }` continues the arms of the case around it.
    const ir::CallExpr* current = &call;
    while (true) {
        const auto& args = current->args;
        if (args.size() % 2 == 0 || !current->named_args.empty()) {
            return std::nullopt;
        }
        for (std::size_t index = 0; index + 1 < args.size(); index += 2) {
            if (!is_case_condition(*args[index], input) || !add_arm(*args[index + 1])) {
                return std::nullopt;
            }
            plan.conditions.push_back(args[index].get());
        }
        const auto* nested = std::get_if<ir::CallExpr>(&args.back()->node);
        if (nested == nullptr || nested->callee != "__case") {
            break;
        }
        current = nested;
    }
    if (!add_arm(*current->args.back()) || plan.arms.size() > kMaxCaseArms ||
        std::ranges::all_of(plan.arms, [](const auto& arm) { return arm.null; })) {
        return std::nullopt;
    }
    return plan;
}

}  // namespace

auto make_direct_string_plan(const ir::Expr& expr, const PredicateInput& input,
                             const ScalarRegistry* scalars) -> std::optional<DirectStringPlan> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || !call->named_args.empty()) {
        return std::nullopt;
    }
    if (call->callee == "__case") {
        return make_direct_case_string_plan(*call, input, scalars);
    }
    DirectStringPlan plan;
    if (call->callee == "substring") {
        if (call->args.size() < 2 || call->args.size() > 3) {
            return std::nullopt;
        }
        auto source = resolve_string_interpolation_operand(*call->args[0], input, scalars);
        const auto start = resolve_int_constant_operand(*call->args[1], input, scalars);
        if (!source.has_value() || !start.has_value() || source->dates != nullptr ||
            source->timestamps != nullptr) {
            return std::nullopt;
        }
        std::optional<std::int64_t> length;
        if (call->args.size() == 3) {
            length = resolve_int_constant_operand(*call->args[2], input, scalars);
            if (!length.has_value()) {
                return std::nullopt;
            }
        }
        plan.kind = DirectStringPlan::Kind::Substring;
        plan.substring_source = *source;
        plan.substring_start = *start;
        plan.substring_length = length;
        return plan;
    }
    if (call->callee != "__interp") {
        return std::nullopt;
    }
    plan.operands.reserve(call->args.size());
    if (!resolve_interpolation(*call, input, scalars, plan.operands)) {
        return std::nullopt;
    }
    return plan;
}

namespace {

auto utf8_advance(std::string_view text, std::size_t offset) noexcept -> std::size_t {
    const auto lead = static_cast<unsigned char>(text[offset]);
    std::size_t advance = 1;
    if (lead >= 0xF0U) {
        advance = 4;
    } else if (lead >= 0xE0U) {
        advance = 3;
    } else if (lead >= 0xC0U) {
        advance = 2;
    }
    return std::min(advance, text.size() - offset);
}

/// Byte bounds for the scalar evaluator's codepoint-indexed substring rules,
/// without allocating its temporary offset vector for every row.
auto substring_byte_bounds(std::string_view text, std::int64_t start,
                           std::optional<std::int64_t> length)
    -> std::pair<std::size_t, std::size_t> {
    std::int64_t count = 0;
    for (std::size_t offset = 0; offset < text.size(); offset += utf8_advance(text, offset)) {
        ++count;
    }
    std::int64_t begin_index = start < 0 ? start + count : start;
    begin_index = std::clamp<std::int64_t>(begin_index, 0, count);
    std::int64_t end_index = count;
    if (length.has_value()) {
        if (*length <= 0) {
            end_index = begin_index;
        } else if (*length < count - begin_index) {
            end_index = begin_index + *length;
        }
    }

    std::size_t begin = text.size();
    std::size_t end = text.size();
    std::int64_t index = 0;
    for (std::size_t offset = 0; offset < text.size(); offset += utf8_advance(text, offset)) {
        if (index == begin_index) {
            begin = offset;
        }
        if (index == end_index) {
            end = offset;
            break;
        }
        ++index;
    }
    if (begin_index == count) {
        begin = text.size();
    }
    if (end_index == count) {
        end = text.size();
    }
    return {begin, end};
}

constexpr std::size_t kDateText = 10;       // 2026-01-05
constexpr std::size_t kTimestampText = 29;  // 2026-01-05 09:30:00.000000000

/// Whether the year of `date` has four digits, and its text so the usual length.
auto is_usual_date(Date date) -> bool {
    constexpr std::int32_t kYear0 = -719528;
    constexpr std::int32_t kYear10000 = 2932897;
    return date.days >= kYear0 && date.days < kYear10000;
}

auto decimal_length(std::int64_t value) -> std::size_t {
    auto rest = value < 0 ? std::uint64_t{0} - static_cast<std::uint64_t>(value)
                          : static_cast<std::uint64_t>(value);
    std::size_t length = value < 0 ? 2 : 1;
    for (; rest >= 10000; rest /= 10000) {
        length += 4;
    }
    return length + static_cast<std::size_t>(rest >= 10) + static_cast<std::size_t>(rest >= 100) +
           static_cast<std::size_t>(rest >= 1000);
}

/// Whether `operand` is a String column or a constant whose text is copied as it
/// is. Asked first, for these are most operands and take the least work.
auto is_copied(const DirectStringOperand& operand) -> bool {
    return (operand.column.has_value() || !operand.literal.empty()) &&
           !operand.null_text.has_value();
}

auto copied_text(const DirectStringOperand& operand, std::size_t row) -> std::string_view {
    if (!operand.column.has_value()) {
        return operand.literal;
    }
    return {operand.column->chars + operand.column->offsets[row], operand.column->row_len(row)};
}

/// Whether `operand` is null at `row` and has a text to write for that.
auto writes_null_text(const DirectStringOperand& operand, std::size_t row) -> bool {
    return operand.null_text.has_value() && operand.validity != nullptr &&
           !(*operand.validity)[row];
}

auto operand_length(const DirectStringOperand& operand, std::size_t row) -> std::size_t {
    if (operand.null_text.has_value() && writes_null_text(operand, row)) {
        return operand.null_text->size();
    }
    if (operand.column.has_value()) {
        return operand.column->row_len(row);
    }
    if (operand.integers) {
        return decimal_length(operand.integers[row]);
    }
    if (operand.dates != nullptr) {
        const Date date = operand.dates[row];
        return is_usual_date(date) ? kDateText : format_date(date).size();
    }
    // The years an Int64 of nanoseconds can hold all have four digits.
    return operand.timestamps != nullptr ? kTimestampText
                                         : direct_string_value(operand, row).size();
}

/// Write the text of `operand` at `row`, and return its length.
auto write_operand(const DirectStringOperand& operand, std::size_t row, char* out) -> std::size_t {
    const auto copy = [out](std::string_view text) {
        if (!text.empty()) {
            std::memcpy(out, text.data(), text.size());
        }
        return text.size();
    };
    if (operand.null_text.has_value() && writes_null_text(operand, row)) {
        return copy(*operand.null_text);
    }
    if (operand.integers) {
        const std::int64_t value = operand.integers[row];
        const std::size_t length = decimal_length(value);
        std::to_chars(out, out + length, value);
        return length;
    }
    if (operand.dates != nullptr) {
        const Date date = operand.dates[row];
        if (!is_usual_date(date)) {
            return copy(format_date(date));
        }
        const std::chrono::year_month_day day{std::chrono::sys_days{std::chrono::days{date.days}}};
        const auto digits = [out](std::size_t at, std::size_t count, unsigned value) {
            for (std::size_t digit = at + count; digit-- > at; value /= 10) {
                out[digit] = static_cast<char>('0' + (value % 10));
            }
        };
        digits(0, 4, static_cast<unsigned>(static_cast<int>(day.year())));
        out[4] = '-';
        digits(5, 2, static_cast<unsigned>(day.month()));
        out[7] = '-';
        digits(8, 2, static_cast<unsigned>(day.day()));
        return kDateText;
    }
    if (operand.timestamps != nullptr) {
        return copy(format_timestamp(operand.timestamps[row]));
    }
    return copy(direct_string_value(operand, row));
}

/// The rows where an operand is null that has no text for it.
auto interpolation_validity(const DirectStringPlan& plan, ::ibex::runtime::RowRange range)
    -> std::optional<ValidityBitmap> {
    std::optional<ValidityBitmap> result;
    for (const auto& operand : plan.operands) {
        if (operand.validity != nullptr && !operand.null_text.has_value()) {
            result = merge_validity(result.has_value() ? &*result : nullptr, 0, operand.validity,
                                    range.begin, range.count);
        }
    }
    return result;
}

auto direct_string_bytes(const DirectStringPlan& plan, ::ibex::runtime::RowRange range,
                         const ValidityBitmap* validity) -> std::optional<std::uint32_t> {
    std::size_t total = 0;
    for (std::size_t offset = 0; offset < range.count; ++offset) {
        if (validity != nullptr && !(*validity)[offset]) {
            continue;
        }
        const std::size_t row = range.begin + offset;
        std::size_t row_bytes = 0;
        if (plan.kind == DirectStringPlan::Kind::Substring) {
            const auto value = direct_string_value(plan.substring_source, row);
            const auto [begin, end] =
                substring_byte_bounds(value, plan.substring_start, plan.substring_length);
            row_bytes = end - begin;
        } else {
            for (const auto& operand : plan.operands) {
                row_bytes += is_copied(operand) ? copied_text(operand, row).size()
                                                : operand_length(operand, row);
            }
        }
        if (row_bytes > std::numeric_limits<std::uint32_t>::max() - total) {
            return std::nullopt;
        }
        total += row_bytes;
    }
    return static_cast<std::uint32_t>(total);
}

}  // namespace

auto measure_direct_string(const DirectStringPlan& plan, const ir::Expr& expr,
                           const PredicateInput& input, ::ibex::runtime::RowRange range,
                           const ScalarRegistry* scalars) -> std::optional<DirectStringWindow> {
    DirectStringWindow window;
    if (plan.kind == DirectStringPlan::Kind::Case) {
        window.arm_of.resize(range.count);
        std::ranges::fill(window.arm_of, static_cast<std::uint8_t>(plan.conditions.size()));
        for (std::size_t arm = plan.conditions.size(); arm-- > 0;) {
            const auto mask = compute_mask(*plan.conditions[arm], input, scalars, range, nullptr);
            if (!mask.has_value()) {
                return std::nullopt;
            }
            take_case_arm(*mask, arm, window.arm_of);
        }
        return measure_case_window(plan, range, window) ? std::optional{std::move(window)}
                                                        : std::nullopt;
    }
    window.validity = plan.kind == DirectStringPlan::Kind::Interpolation
                          ? interpolation_validity(plan, range)
                          : collect_expr_validity(expr, input, range, scalars);
    const auto bytes =
        direct_string_bytes(plan, range, window.validity.has_value() ? &*window.validity : nullptr);
    if (!bytes.has_value()) {
        return std::nullopt;
    }
    window.bytes = *bytes;
    return window;
}

auto evaluate_direct_string(const DirectStringPlan& plan, const ir::Expr& expr,
                            const PredicateInput& input, ::ibex::runtime::RowRange range,
                            const ScalarRegistry* scalars) -> std::optional<ComputedColumn> {
    auto window = measure_direct_string(plan, expr, input, range, scalars);
    if (!window.has_value()) {
        return std::nullopt;
    }
    Column<std::string> values;
    values.resize_for_gather(range.count, window->bytes);
    values.offsets_data()[0] = 0;
    if (!write_direct_string(plan, range, *window,
                             {.offsets = values.offsets_data(),
                              .chars = values.chars_data(),
                              .begin = 0,
                              .count = range.count,
                              .char_base = 0})) {
        return std::nullopt;
    }
    return ComputedColumn{.column = ColumnValue{std::move(values)},
                          .validity = Nullness::fresh(std::move(window->validity))};
}

auto write_direct_string(const DirectStringPlan& plan, ::ibex::runtime::RowRange range,
                         const DirectStringWindow& window, StringOutputSpan output) -> bool {
    if (range.count != output.count) {
        return false;
    }
    if (plan.kind == DirectStringPlan::Kind::Case) {
        write_case_window(plan, range, window, output);
        return true;
    }
    const ValidityBitmap* validity = window.validity.has_value() ? &*window.validity : nullptr;
    std::uint32_t cursor = output.char_base;
    for (std::size_t offset = 0; offset < range.count; ++offset) {
        if (validity != nullptr && !(*validity)[offset]) {
            output.offsets[output.begin + offset + 1] = cursor;
            continue;
        }
        const std::size_t row = range.begin + offset;
        if (plan.kind == DirectStringPlan::Kind::Substring) {
            const auto value = direct_string_value(plan.substring_source, row);
            const auto [begin, end] =
                substring_byte_bounds(value, plan.substring_start, plan.substring_length);
            const std::size_t length = end - begin;
            if (length != 0) {
                std::memcpy(output.chars + cursor, value.data() + begin, length);
            }
            cursor += static_cast<std::uint32_t>(length);
            output.offsets[output.begin + offset + 1] = cursor;
            continue;
        }
        for (const auto& operand : plan.operands) {
            if (is_copied(operand)) {
                const auto text = copied_text(operand, row);
                if (!text.empty()) {
                    std::memcpy(output.chars + cursor, text.data(), text.size());
                }
                cursor += static_cast<std::uint32_t>(text.size());
                continue;
            }
            cursor +=
                static_cast<std::uint32_t>(write_operand(operand, row, output.chars + cursor));
        }
        output.offsets[output.begin + offset + 1] = cursor;
    }
    return true;
}

auto fixed_width_numeric_binary_kind(const ir::Expr& expr, const PredicateInput& input,
                                     const ScalarRegistry* scalars)
    -> std::optional<FixedWidthNumericKind> {
    const auto* binary = std::get_if<ir::BinaryExpr>(&expr.node);
    const auto operands = numeric_binary_operands(expr, input, scalars);
    if (binary == nullptr || !operands.has_value()) {
        return std::nullopt;
    }
    return binary->op == ir::ArithmeticOp::Div || operands->first.kind == ExprType::Double ||
                   operands->second.kind == ExprType::Double || operands->first.widened ||
                   operands->second.widened
               ? FixedWidthNumericKind::Double
               : FixedWidthNumericKind::Int;
}

auto try_plan_direct_numeric_field(const ir::Expr& expr, const PredicateInput& input,
                                   const ScalarRegistry* scalars)
    -> std::optional<DirectFieldPlan> {
    const auto kind = fixed_width_numeric_binary_kind(expr, input, scalars);
    if (!kind.has_value()) {
        return std::nullopt;
    }
    return DirectFieldPlan{.kind = DirectFieldKind::NumericBinary,
                           .expression = &expr,
                           .numeric_kind = *kind,
                           .categorical_lengths = nullptr,
                           .like_pattern = nullptr,
                           .categorical_matches = nullptr};
}

auto try_plan_direct_temporal_field(const ir::Expr& expr, const PredicateInput& input)
    -> std::optional<DirectFieldPlan> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || call->args.size() != 1 || !call->named_args.empty()) {
        return std::nullopt;
    }
    const auto* source = std::get_if<ir::ColumnRef>(&call->args.front()->node);
    if (source == nullptr || source->lexical) {
        return std::nullopt;
    }
    // NOLINTBEGIN(readability-avoid-nested-conditional-operator)
    const auto part = call->callee == "year"     ? std::optional{TemporalPart::Year}
                      : call->callee == "month"  ? std::optional{TemporalPart::Month}
                      : call->callee == "day"    ? std::optional{TemporalPart::Day}
                      : call->callee == "hour"   ? std::optional{TemporalPart::Hour}
                      : call->callee == "minute" ? std::optional{TemporalPart::Minute}
                      : call->callee == "second" ? std::optional{TemporalPart::Second}
                                                 : std::nullopt;
    // NOLINTEND(readability-avoid-nested-conditional-operator)
    if (!part.has_value()) {
        return std::nullopt;
    }
    const auto* entry = input.find(source->name);
    if (entry == nullptr) {
        return std::nullopt;
    }
    if (const auto* dates = std::get_if<Column<Date>>(entry->column.get())) {
        if (*part == TemporalPart::Hour || *part == TemporalPart::Minute ||
            *part == TemporalPart::Second) {
            return std::nullopt;
        }
        return DirectFieldPlan{.kind = DirectFieldKind::TemporalPart,
                               .expression = &expr,
                               .numeric_kind = FixedWidthNumericKind::Int,
                               .temporal_part = *part,
                               .dates = dates->data(),
                               .categorical_lengths = nullptr,
                               .like_pattern = nullptr,
                               .categorical_matches = nullptr};
    }
    if (const auto* timestamps = std::get_if<Column<Timestamp>>(entry->column.get())) {
        return DirectFieldPlan{.kind = DirectFieldKind::TemporalPart,
                               .expression = &expr,
                               .numeric_kind = FixedWidthNumericKind::Int,
                               .temporal_part = *part,
                               .timestamps = timestamps->data(),
                               .categorical_lengths = nullptr,
                               .like_pattern = nullptr,
                               .categorical_matches = nullptr};
    }
    return std::nullopt;
}

auto try_plan_direct_string_length_field(const ir::Expr& expr, const PredicateInput& input)
    -> std::optional<DirectFieldPlan> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || call->args.size() != 1 || !call->named_args.empty() ||
        (call->callee != "length" && call->callee != "byte_length")) {
        return std::nullopt;
    }
    const auto* source = std::get_if<ir::ColumnRef>(&call->args.front()->node);
    if (source == nullptr || source->lexical) {
        return std::nullopt;
    }
    const auto* entry = input.find(source->name);
    if (entry == nullptr) {
        return std::nullopt;
    }
    const bool bytes = call->callee == "byte_length";
    if (const auto* strings = std::get_if<Column<std::string>>(entry->column.get())) {
        return DirectFieldPlan{.kind = DirectFieldKind::StringLength,
                               .expression = &expr,
                               .numeric_kind = FixedWidthNumericKind::Int,
                               .byte_length = bytes,
                               .strings = strings,
                               .categorical_lengths = nullptr,
                               .like_pattern = nullptr,
                               .categorical_matches = nullptr};
    }
    if (const auto* categorical = std::get_if<Column<Categorical>>(entry->column.get())) {
        auto lengths = std::make_shared<std::vector<std::int64_t>>();
        lengths->reserve(categorical->dictionary_size());
        for (const auto& label : categorical->dictionary()) {
            lengths->push_back(bytes ? static_cast<std::int64_t>(label.size())
                                     : utf8_codepoint_count(label));
        }
        return DirectFieldPlan{.kind = DirectFieldKind::StringLength,
                               .expression = &expr,
                               .numeric_kind = FixedWidthNumericKind::Int,
                               .byte_length = bytes,
                               .categoricals = categorical,
                               .categorical_lengths = std::move(lengths),
                               .like_pattern = nullptr,
                               .categorical_matches = nullptr};
    }
    return std::nullopt;
}

/// `Int64(<predicate>)` / `Int32(<predicate>)`: plan the predicate and write its
/// 0/1 result into the integer output.
///
/// The inner predicate has to clear the same bar a standalone boolean field
/// does -- `try_plan_direct_predicate_field` is the single authority on that --
/// so this adds an output representation, not a new vocabulary. The cast itself
/// is the identity on 0/1, and validity is not this plan's concern: the
/// fixed-width path collects it from the whole field expression, cast included.
auto try_plan_direct_predicate_int_field(const ir::Expr& expr) -> std::optional<DirectFieldPlan> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || call->args.size() != 1 || !call->named_args.empty() ||
        (call->callee != "Int64" && call->callee != "Int32") || call->args.front() == nullptr) {
        return std::nullopt;
    }
    const ir::Expr& inner = *call->args.front();
    // The inner predicate has to clear the same bar a standalone boolean field
    // does -- `try_plan_direct_predicate_field` is the single authority -- so
    // this adds an output representation, not a new vocabulary. That authority
    // admits no CallExpr at all, which is why `like` needs the separate plan
    // below rather than a widening here: `compute_mask` can only walk a row
    // range for expressions `is_range_native_expr` admits, and a whole-column
    // string kernel is not one.
    if (!try_plan_direct_predicate_field(inner).has_value()) {
        return std::nullopt;
    }
    return DirectFieldPlan{.kind = DirectFieldKind::PredicateInt,
                           .expression = &inner,
                           .numeric_kind = FixedWidthNumericKind::Int,
                           .categorical_lengths = nullptr,
                           .like_pattern = nullptr,
                           .categorical_matches = nullptr};
}

/// `Int64(like(<column>, "<pattern>"))` -> 0/1 integers, by range.
///
/// `like` is evaluated by a whole-column kernel, so the general evaluator
/// refuses a partial row range and `compute_mask` cannot serve a morsel. The way
/// out is the one `try_plan_direct_string_length_field` already takes for
/// `length`: borrow the source column, keep the per-row rule in the plan, and
/// let the range writer run its own loop. No evaluator contract moves.
///
/// This is the shape TPC-H q14 is built on -- `rev * Int64(like(p_type,
/// "PROMO%"))` is how `case when p_type like 'PROMO%'` is spelled -- and without
/// it that field leaves the direct route and the whole update runs serially,
/// which on a join's build side is serial time the query cannot get back.
///
/// **Rule for the next whole-column kernel that wants a range plan: do NOT
/// widen `is_chunk_predicate_native` or `is_range_native_expr` to admit calls.**
/// The first decides how every FILTER routes; the second is exactly what the
/// "evaluators cannot evaluate by range" invariant guards. A whole-column kernel
/// earns a range-native plan of its own, as this one does, or it stays on the
/// evaluator.
auto try_plan_direct_like_int_field(const ir::Expr& expr, const PredicateInput& input)
    -> std::optional<DirectFieldPlan> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || call->args.size() != 1 || !call->named_args.empty() ||
        (call->callee != "Int64" && call->callee != "Int32") || call->args.front() == nullptr) {
        return std::nullopt;
    }
    const auto* like = std::get_if<ir::CallExpr>(&call->args.front()->node);
    if (like == nullptr ||
        (like->callee != "like" && like->callee != "contains_fragments" &&
         like->callee != "regex_contains") ||
        like->args.size() != 2 || !like->named_args.empty() || like->args[0] == nullptr ||
        like->args[1] == nullptr) {
        return std::nullopt;
    }
    // Column and literal pattern only: a computed pattern would have to be
    // compiled per row, which is the evaluator's job, not a plan's.
    const auto* source = std::get_if<ir::ColumnRef>(&like->args[0]->node);
    const auto* pattern_literal = std::get_if<ir::Literal>(&like->args[1]->node);
    if (source == nullptr || source->lexical || pattern_literal == nullptr) {
        return std::nullopt;
    }
    const auto* pattern_text = std::get_if<std::string>(&pattern_literal->value);
    if (pattern_text == nullptr ||
        (like->callee == "regex_contains" && !is_fragment_regex(*pattern_text))) {
        return std::nullopt;
    }
    const auto* entry = input.find(source->name);
    if (entry == nullptr) {
        return std::nullopt;
    }
    auto compiled = compile_string_pattern(like->callee, *pattern_text);
    if (!compiled.has_value()) {
        return std::nullopt;  // the evaluator owns this diagnostic
    }
    auto shared_pattern = std::make_shared<const LikePattern>(std::move(*compiled));

    if (const auto* strings = std::get_if<Column<std::string>>(entry->column.get())) {
        return DirectFieldPlan{.kind = DirectFieldKind::LikeInt,
                               .expression = &expr,
                               .numeric_kind = FixedWidthNumericKind::Int,
                               .strings = strings,
                               .categorical_lengths = nullptr,
                               .like_pattern = std::move(shared_pattern),
                               .categorical_matches = nullptr};
    }
    if (const auto* categorical = std::get_if<Column<Categorical>>(entry->column.get())) {
        // One match per dictionary entry, not per row -- the same trade
        // `try_plan_direct_string_length_field` makes for categorical lengths.
        auto matches = std::make_shared<std::vector<char>>();
        matches->reserve(categorical->dictionary_size());
        for (const auto& label : categorical->dictionary()) {
            matches->push_back(static_cast<char>(like_match(*shared_pattern, label)));
        }
        return DirectFieldPlan{.kind = DirectFieldKind::LikeInt,
                               .expression = &expr,
                               .numeric_kind = FixedWidthNumericKind::Int,
                               .categoricals = categorical,
                               .categorical_lengths = nullptr,
                               .like_pattern = std::move(shared_pattern),
                               .categorical_matches = std::move(matches)};
    }
    return std::nullopt;
}

auto try_plan_direct_fixed_width_field(const ir::Expr& expr, const PredicateInput& input,
                                       const ScalarRegistry* scalars)
    -> std::optional<DirectFieldPlan> {
    if (auto plan = try_plan_direct_numeric_field(expr, input, scalars); plan.has_value()) {
        return plan;
    }
    if (auto plan = try_plan_direct_temporal_field(expr, input); plan.has_value()) {
        return plan;
    }
    if (auto plan = try_plan_direct_predicate_int_field(expr); plan.has_value()) {
        return plan;
    }
    if (auto plan = try_plan_direct_like_int_field(expr, input); plan.has_value()) {
        return plan;
    }
    return try_plan_direct_string_length_field(expr, input);
}

auto direct_field_owns_validity(const DirectFieldPlan& plan) -> bool {
    return plan.kind == DirectFieldKind::PredicateInt;
}

auto write_direct_field_range(const DirectFieldPlan& plan, const PredicateInput& input,
                              ::ibex::runtime::RowRange range, const ScalarRegistry* scalars,
                              DirectOutputWindow output,
                              std::optional<ValidityBitmap>* own_validity, bool* zero_divisor)
    -> bool {
    if (zero_divisor != nullptr) {
        *zero_divisor = true;  // unless the writer says otherwise
    }
    if (plan.kind == DirectFieldKind::NumericBinary) {
        return plan.expression != nullptr &&
               write_fixed_width_numeric_binary(*plan.expression, input, range, scalars,
                                                plan.numeric_kind, output.numeric, zero_divisor);
    }
    if (plan.kind == DirectFieldKind::PredicateInt) {
        if (output.numeric.ints == nullptr || plan.expression == nullptr) {
            return false;
        }
        auto mask = compute_mask(*plan.expression, input, scalars, range, nullptr);
        if (!mask.has_value()) {
            return false;  // decline the range; the caller's fallback owns the diagnostic
        }
        // The predicate's own 3VL validity, not its inputs': `Int64(i != 1)`
        // is null where `i` is, and `Int64(false && null)` is 0. Collecting it
        // from the input columns saw no column under a comparison at all and
        // wrote every null row as its placeholder's 0 or 1.
        std::optional<ValidityBitmap> validity;
        if (mask->valid.has_value()) {
            if (own_validity == nullptr) {
                return false;  // nowhere to put the nulls: the evaluator keeps them
            }
            ValidityBitmap bits(range.count, true);
            for (std::size_t offset = 0; offset < range.count; ++offset) {
                if ((*mask->valid)[offset] == 0) {
                    bits.set(offset, false);
                }
            }
            validity = std::move(bits);
        }
        for (std::size_t offset = 0; offset < range.count; ++offset) {
            output.numeric.ints[offset] = mask->value[offset] != 0 ? 1 : 0;
        }
        if (own_validity != nullptr) {
            *own_validity = std::move(validity);
        }
        return true;
    }
    if (plan.kind == DirectFieldKind::LikeInt) {
        if (output.numeric.ints == nullptr || plan.like_pattern == nullptr) {
            return false;
        }
        for (std::size_t offset = 0; offset < range.count; ++offset) {
            const std::size_t row = range.begin + offset;
            if (plan.strings != nullptr) {
                output.numeric.ints[offset] =
                    like_match(*plan.like_pattern, (*plan.strings)[row]) ? 1 : 0;
            } else if (plan.categoricals != nullptr && plan.categorical_matches != nullptr) {
                const auto code = static_cast<std::size_t>(plan.categoricals->code_at(row));
                output.numeric.ints[offset] = (*plan.categorical_matches)[code] != 0 ? 1 : 0;
            } else {
                return false;
            }
        }
        return true;
    }
    if (plan.kind == DirectFieldKind::StringLength) {
        if (output.numeric.ints == nullptr ||
            (plan.strings == nullptr && plan.categoricals == nullptr)) {
            return false;
        }
        for (std::size_t offset = 0; offset < range.count; ++offset) {
            const std::size_t row = range.begin + offset;
            if (plan.strings != nullptr) {
                const auto value = (*plan.strings)[row];
                output.numeric.ints[offset] = plan.byte_length
                                                  ? static_cast<std::int64_t>(value.size())
                                                  : utf8_codepoint_count(value);
            } else {
                const auto code = static_cast<std::size_t>(plan.categoricals->code_at(row));
                output.numeric.ints[offset] = (*plan.categorical_lengths)[code];
            }
        }
        return true;
    }
    if (output.numeric.ints == nullptr || (plan.dates == nullptr && plan.timestamps == nullptr)) {
        return false;
    }
    using namespace std::chrono;
    for (std::size_t offset = 0; offset < range.count; ++offset) {
        const std::size_t row = range.begin + offset;
        if (plan.dates != nullptr) {
            // NOLINTBEGIN(readability-avoid-nested-conditional-operator)
            const year_month_day ymd{sys_days{days{plan.dates[row].days}}};
            output.numeric.ints[offset] =
                plan.temporal_part == TemporalPart::Year    ? static_cast<int>(ymd.year())
                : plan.temporal_part == TemporalPart::Month ? static_cast<unsigned>(ymd.month())
                                                            : static_cast<unsigned>(ymd.day());
            continue;
            // NOLINTEND(readability-avoid-nested-conditional-operator)
        }
        const sys_time<nanoseconds> time{nanoseconds{plan.timestamps[row].nanos}};
        const auto day_point = floor<days>(time);
        const year_month_day ymd{day_point};
        const hh_mm_ss<nanoseconds> hms{time - day_point};
        // NOLINTBEGIN(readability-avoid-nested-conditional-operator)
        output.numeric.ints[offset] =
            plan.temporal_part == TemporalPart::Year     ? static_cast<int>(ymd.year())
            : plan.temporal_part == TemporalPart::Month  ? static_cast<unsigned>(ymd.month())
            : plan.temporal_part == TemporalPart::Day    ? static_cast<unsigned>(ymd.day())
            : plan.temporal_part == TemporalPart::Hour   ? hms.hours().count()
            : plan.temporal_part == TemporalPart::Minute ? hms.minutes().count()
                                                         : hms.seconds().count();
        // NOLINTEND(readability-avoid-nested-conditional-operator)
    }
    return true;
}

auto try_plan_direct_predicate_field(const ir::Expr& expr) -> std::optional<DirectPredicatePlan> {
    if (!supports_native_chunk_predicate(expr)) {
        return std::nullopt;
    }
    const bool is_boolean = std::holds_alternative<ir::CompareExpr>(expr.node) ||
                            std::holds_alternative<ir::LogicalExpr>(expr.node) ||
                            std::holds_alternative<ir::IsNullExpr>(expr.node);
    return is_boolean ? std::optional<DirectPredicatePlan>{{.expression = &expr}} : std::nullopt;
}

auto write_direct_predicate_range(const DirectPredicatePlan& plan, const PredicateInput& input,
                                  ::ibex::runtime::RowRange range, const ScalarRegistry* scalars,
                                  BoolOutputSpan output)
    -> std::expected<std::optional<ValidityBitmap>, std::string> {
    // An empty window may have no buffer: an empty vector's data() can be null.
    if (plan.expression == nullptr || (output.words == nullptr && range.count != 0) ||
        output.begin != range.begin || output.count != range.count) {
        return std::unexpected("write_direct_predicate_range: output window shape mismatch");
    }
    auto mask = compute_mask(*plan.expression, input, scalars, range, nullptr);
    if (!mask.has_value()) {
        return std::unexpected(std::move(mask.error()));
    }
    const SharedBitWords shared = SharedBitWords::of_run(output.begin, output.count);
    std::size_t out_bit = output.begin;
    for (std::size_t offset = 0; offset < output.count; offset += 64) {
        const std::size_t lim = std::min<std::size_t>(64, output.count - offset);
        append_packed_bool_bits(pack_nonzero_bytes(mask->value.data() + offset, lim), lim,
                                output.words, out_bit, shared);
    }
    if (!mask->valid.has_value()) {
        return std::optional<ValidityBitmap>{};
    }
    ValidityBitmap validity(output.count, false);
    pack_nonzero_bytes_into(mask->valid->data(), output.count, validity.words_data());
    return std::optional<ValidityBitmap>{std::move(validity)};
}

auto try_plan_direct_validity_field(const ir::Expr& expr, const PredicateInput& input,
                                    const ScalarRegistry* /*scalars*/)
    -> std::optional<DirectValidityPlan> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || !call->named_args.empty()) {
        return std::nullopt;
    }

    DirectValidityPlan plan;
    if (call->callee == "fill_null" && call->args.size() == 2) {
        plan.kind = DirectValidityKind::FillNull;
    } else if (call->callee == "coalesce" && call->args.size() >= 2) {
        plan.kind = DirectValidityKind::Coalesce;
    } else if (call->callee == "__case" && !call->args.empty() && call->args.size() % 2 == 1) {
        plan.kind = DirectValidityKind::Case;
        plan.conditions.reserve((call->args.size() - 1) / 2);
        for (std::size_t index = 0; index + 1 < call->args.size(); index += 2) {
            if (!supports_native_chunk_predicate(*call->args[index])) {
                return std::nullopt;
            }
            plan.conditions.push_back(call->args[index].get());
        }
    } else {
        return std::nullopt;
    }

    std::optional<FixedWidthNumericKind> kind;
    const auto add_value = [&](const ir::Expr& value) -> bool {
        if (const auto* ref = std::get_if<ir::ColumnRef>(&value.node)) {
            if (ref->lexical) {
                return false;
            }
            const auto* entry = input.find(ref->name);
            if (entry == nullptr) {
                return false;
            }
            const auto source_kind = std::holds_alternative<Column<std::int64_t>>(*entry->column)
                                         ? std::optional{FixedWidthNumericKind::Int}
                                     : std::holds_alternative<Column<double>>(*entry->column)
                                         ? std::optional{FixedWidthNumericKind::Double}
                                         : std::nullopt;
            if (!source_kind.has_value() || (kind.has_value() && *kind != *source_kind)) {
                return false;
            }
            kind = source_kind;
            plan.values.push_back(
                {.column = entry, .literal = std::nullopt, .is_literal = false, .is_null = false});
            return true;
        }
        if (const auto* literal = std::get_if<ir::Literal>(&value.node)) {
            const auto literal_kind = std::holds_alternative<std::int64_t>(literal->value)
                                          ? std::optional{FixedWidthNumericKind::Int}
                                      : std::holds_alternative<double>(literal->value)
                                          ? std::optional{FixedWidthNumericKind::Double}
                                          : std::nullopt;
            if (!literal_kind.has_value() || (kind.has_value() && *kind != *literal_kind)) {
                return false;
            }
            kind = literal_kind;
            plan.values.push_back({.column = nullptr,
                                   .literal = scalar_from_literal(*literal),
                                   .is_literal = true,
                                   .is_null = false});
            return true;
        }
        if (const auto* null_call = std::get_if<ir::CallExpr>(&value.node);
            null_call != nullptr && null_call->callee == "__null" && null_call->args.empty() &&
            null_call->named_args.empty()) {
            plan.values.push_back(
                {.column = nullptr, .literal = std::nullopt, .is_literal = false, .is_null = true});
            return true;
        }
        return false;
    };

    if (plan.kind == DirectValidityKind::Case) {
        for (std::size_t index = 1; index + 1 < call->args.size(); index += 2) {
            if (!add_value(*call->args[index])) {
                return std::nullopt;
            }
        }
        if (!add_value(*call->args.back())) {
            return std::nullopt;
        }
    } else {
        for (const auto& arg : call->args) {
            if (!add_value(*arg)) {
                return std::nullopt;
            }
        }
    }
    if (!kind.has_value() || plan.values.empty()) {
        return std::nullopt;
    }
    plan.numeric_kind = *kind;
    return plan;
}

namespace {

/// One FillNull / Coalesce operand with its storage resolved: the typed data
/// pointer and the validity bitmap's base and bit offset, both advanced to the
/// range's first row so the loop indexes by output offset.
///
/// The generic loop below asks, per row, "is this operand available?" through
/// `ColumnEntry`: an optional bitmap that tests for adopted Arrow storage on
/// every `operator[]`, and a `std::get<Column<T>>` on the type-erased column
/// whose result is then indexed through another adopted-storage test. None of
/// that can be hoisted -- the stores to the output may alias what it reads --
/// so it ran at ~2 ns per row where the work is a bit test and a load.
template <typename T>
struct ResolvedOperand {
    std::conditional_t<std::is_same_v<T, std::int64_t>, IntegerView, const T*> data =
        nullptr;                         // null for a literal
    const std::uint8_t* bits = nullptr;  // null: every row valid
    std::size_t bit_base = 0;
    T literal{};
    bool is_null = false;

    [[nodiscard]] auto available(std::size_t offset) const noexcept -> bool {
        if (is_null) {
            return false;
        }
        if (data == nullptr || bits == nullptr) {
            return true;
        }
        const std::size_t bit = bit_base + offset;
        return ((bits[bit >> 3] >> (bit & 7U)) & 1U) != 0U;
    }
    [[nodiscard]] auto value(std::size_t offset) const noexcept -> T {
        return data != nullptr ? data[offset] : literal;
    }
};

/// Resolve every operand of a FillNull / Coalesce plan for `T`, or nullopt when
/// one does not have the expected shape (the generic loop then decides, and
/// reports whatever error it always did).
template <typename T>
auto resolve_validity_operands(const DirectValidityPlan& plan, std::size_t range_begin)
    -> std::optional<std::vector<ResolvedOperand<T>>> {
    std::vector<ResolvedOperand<T>> operands;
    operands.reserve(plan.values.size());
    for (const auto& value : plan.values) {
        ResolvedOperand<T> operand;
        operand.is_null = value.is_null;
        if (value.is_null) {
            // Never available; nothing to resolve.
        } else if (value.literal.has_value()) {
            const auto* literal = std::get_if<T>(&*value.literal);
            if (literal == nullptr) {
                return std::nullopt;
            }
            operand.literal = *literal;
        } else {
            if (value.column == nullptr) {
                return std::nullopt;
            }
            const auto* column = std::get_if<Column<T>>(value.column->column.get());
            if (column == nullptr) {
                return std::nullopt;
            }
            operand.data = value_reader(*column) + range_begin;
            if (const auto& validity = value.column->validity; validity.has_value()) {
                operand.bits = validity->buffer_data();
                operand.bit_base = validity->buffer_offset() + range_begin;
            }
        }
        operands.push_back(operand);
    }
    return operands;
}

/// FillNull and Coalesce over resolved operands: the first available operand
/// wins, and a row none of them covers is null (written as zero). `fill_null(a,
/// b)` is `coalesce(a, b)` -- the generic loop picks `values[0]` when it is
/// available and otherwise `values[1]`, then checks that one is available too.
template <typename T>
auto write_resolved_validity_range(const std::vector<ResolvedOperand<T>>& operands,
                                   std::size_t count, T* out) -> std::optional<ValidityBitmap> {
    // `fill_null(column, literal)`, the common shape: a literal always covers a
    // row, so nothing is ever null and no bitmap is built. A byte of the
    // column's bitmap selects eight rows at once, which the compiler turns into
    // blends; the head and tail rows that do not fill a byte go one by one.
    if (operands.size() == 2 && operands[0].data != nullptr && !operands[0].is_null &&
        operands[1].data == nullptr && !operands[1].is_null) {
        const auto& in = operands[0].data;
        const T fill = operands[1].literal;
        const std::uint8_t* const bits = operands[0].bits;
        if (bits == nullptr) {
            std::copy(in, in + count, out);
            return std::nullopt;
        }
        const std::size_t base = operands[0].bit_base;
        const auto bit = [bits, base](std::size_t offset) {
            const std::size_t at = base + offset;
            return ((bits[at >> 3] >> (at & 7U)) & 1U) != 0U;
        };
        std::size_t offset = 0;
        for (; offset < count && ((base + offset) & 7U) != 0; ++offset) {
            out[offset] = bit(offset) ? in[offset] : fill;
        }
        for (; offset + 8 <= count; offset += 8) {
            const unsigned byte = bits[(base + offset) >> 3];
            for (unsigned lane = 0; lane < 8; ++lane) {
                out[offset + lane] = ((byte >> lane) & 1U) != 0U ? in[offset + lane] : fill;
            }
        }
        for (; offset < count; ++offset) {
            out[offset] = bit(offset) ? in[offset] : fill;
        }
        return std::nullopt;
    }
    ValidityBitmap validity(count, true);
    auto* const words = validity.words_data();
    bool any_invalid = false;
    const ResolvedOperand<T>* const first = operands.data();
    const std::size_t n = operands.size();
    for (std::size_t offset = 0; offset < count; ++offset) {
        const ResolvedOperand<T>* selected = nullptr;
        for (std::size_t index = 0; index < n; ++index) {
            if (first[index].available(offset)) {
                selected = first + index;
                break;
            }
        }
        if (selected != nullptr) {
            out[offset] = selected->value(offset);
        } else {
            out[offset] = T{};
            words[offset >> 6] &= ~(std::uint64_t{1} << (offset & 63U));
            any_invalid = true;
        }
    }
    return any_invalid ? std::optional<ValidityBitmap>{std::move(validity)}
                       : std::optional<ValidityBitmap>{};
}

}  // namespace

auto write_direct_validity_field_range(const DirectValidityPlan& plan, const PredicateInput& input,
                                       ::ibex::runtime::RowRange range,
                                       const ScalarRegistry* scalars, DirectOutputWindow output)
    -> std::expected<std::optional<ValidityBitmap>, std::string> {
    // An empty window may have no buffer: an empty vector's data() can be null.
    if (range.count != 0 &&
        ((plan.numeric_kind == FixedWidthNumericKind::Int && output.numeric.ints == nullptr) ||
         (plan.numeric_kind == FixedWidthNumericKind::Double &&
          output.numeric.doubles == nullptr))) {
        return std::unexpected("write_direct_validity_field_range: output window shape mismatch");
    }
    if (plan.kind != DirectValidityKind::Case &&
        (plan.kind != DirectValidityKind::FillNull || plan.values.size() == 2)) {
        if (plan.numeric_kind == FixedWidthNumericKind::Int) {
            if (auto operands = resolve_validity_operands<std::int64_t>(plan, range.begin)) {
                return write_resolved_validity_range(*operands, range.count, output.numeric.ints);
            }
        } else if (auto operands = resolve_validity_operands<double>(plan, range.begin)) {
            return write_resolved_validity_range(*operands, range.count, output.numeric.doubles);
        }
    }
    std::vector<Mask> conditions;
    conditions.reserve(plan.conditions.size());
    for (const ir::Expr* condition : plan.conditions) {
        if (condition == nullptr) {
            return std::unexpected("write_direct_validity_field_range: missing CASE condition");
        }
        auto mask = compute_mask(*condition, input, scalars, range, nullptr);
        if (!mask.has_value()) {
            return std::unexpected(std::move(mask.error()));
        }
        conditions.push_back(std::move(*mask));
    }

    const auto available = [](const DirectValidityValue& value, std::size_t row) {
        return !value.is_null && (value.is_literal || !value.column->validity.has_value() ||
                                  (*value.column->validity)[row]);
    };
    ValidityBitmap validity(range.count, true);
    bool any_invalid = false;
    for (std::size_t offset = 0; offset < range.count; ++offset) {
        const std::size_t row = range.begin + offset;
        const DirectValidityValue* selected = nullptr;
        if (plan.kind == DirectValidityKind::FillNull) {
            if (plan.values.size() != 2) {
                return std::unexpected(
                    "write_direct_validity_field_range: malformed fill_null plan");
            }
            // NOLINTNEXTLINE(readability-container-data-pointer)
            selected = available(plan.values[0], row) ? &plan.values[0] : &plan.values[1];
        } else if (plan.kind == DirectValidityKind::Coalesce) {
            for (const auto& value : plan.values) {
                if (available(value, row)) {
                    selected = &value;
                    break;
                }
            }
        } else {
            std::size_t arm = conditions.size();
            for (std::size_t index = 0; index < conditions.size(); ++index) {
                const auto& condition_valid = conditions[index].valid;
                if (conditions[index].value[offset] != 0 &&
                    (!condition_valid.has_value() || condition_valid.value()[offset])) {
                    arm = index;
                    break;
                }
            }
            if (arm >= plan.values.size()) {
                return std::unexpected("write_direct_validity_field_range: malformed CASE plan");
            }
            selected = &plan.values[arm];
        }

        const bool is_valid = selected != nullptr && available(*selected, row);
        if (!is_valid) {
            validity.set(offset, false);
            any_invalid = true;
        }
        if (plan.numeric_kind == FixedWidthNumericKind::Int) {
            output.numeric.ints[offset] =
                is_valid ? selected->literal.has_value()
                               ? std::get<std::int64_t>(*selected->literal)
                               : std::get<Column<std::int64_t>>(*selected->column->column)[row]
                         : 0;
        } else {
            output.numeric.doubles[offset] =
                is_valid ? selected->literal.has_value()
                               ? std::get<double>(*selected->literal)
                               : std::get<Column<double>>(*selected->column->column)[row]
                         : 0.0;
        }
    }
    return any_invalid ? std::optional<ValidityBitmap>{std::move(validity)}
                       : std::optional<ValidityBitmap>{};
}

auto try_plan_direct_categorical_field(const ir::Expr& expr, const PredicateInput& input,
                                       const ScalarRegistry* /*scalars*/)
    -> std::optional<DirectCategoricalPlan> {
    const auto* call = std::get_if<ir::CallExpr>(&expr.node);
    if (call == nullptr || !call->named_args.empty()) {
        return std::nullopt;
    }
    DirectCategoricalPlan plan;
    bool has_categorical_source = false;
    if (call->callee == "coalesce" && call->args.size() >= 2) {
        plan.kind = DirectValidityKind::Coalesce;
    } else if (call->callee == "__case" && !call->args.empty() && call->args.size() % 2 == 1) {
        plan.kind = DirectValidityKind::Case;
        for (std::size_t index = 0; index + 1 < call->args.size(); index += 2) {
            if (!supports_native_chunk_predicate(*call->args[index])) {
                return std::nullopt;
            }
            plan.conditions.push_back(call->args[index].get());
        }
    } else {
        return std::nullopt;
    }

    const auto add_value = [&](const ir::Expr& value) -> bool {
        if (const auto* ref = std::get_if<ir::ColumnRef>(&value.node)) {
            if (ref->lexical) {
                return false;
            }
            const auto* entry = input.find(ref->name);
            if (entry == nullptr || !std::holds_alternative<Column<Categorical>>(*entry->column)) {
                return false;
            }
            has_categorical_source = true;
            plan.values.push_back(
                {.column = entry, .literal = std::nullopt, .is_literal = false, .is_null = false});
            return true;
        }
        if (const auto* literal = std::get_if<ir::Literal>(&value.node)) {
            const auto* label = std::get_if<std::string>(&literal->value);
            if (label == nullptr) {
                return false;
            }
            plan.values.push_back({.column = nullptr,
                                   .literal = scalar_from_literal(*literal),
                                   .is_literal = true,
                                   .is_null = false});
            return true;
        }
        if (const auto* null_call = std::get_if<ir::CallExpr>(&value.node);
            null_call != nullptr && null_call->callee == "__null" && null_call->args.empty() &&
            null_call->named_args.empty()) {
            plan.values.push_back(
                {.column = nullptr, .literal = std::nullopt, .is_literal = false, .is_null = true});
            return true;
        }
        return false;
    };
    if (plan.kind == DirectValidityKind::Case) {
        for (std::size_t index = 1; index + 1 < call->args.size(); index += 2) {
            if (!add_value(*call->args[index])) {
                return std::nullopt;
            }
        }
        if (!add_value(*call->args.back())) {
            return std::nullopt;
        }
    } else {
        for (const auto& arg : call->args) {
            if (!add_value(*arg)) {
                return std::nullopt;
            }
        }
    }

    if (!has_categorical_source) {
        return std::nullopt;
    }
    plan.dictionary = std::make_shared<std::vector<std::string>>();
    plan.index = std::make_shared<Column<Categorical>::index_map>();
    const auto intern = [&](std::string_view label) {
        if (const auto it = plan.index->find(label); it != plan.index->end()) {
            return it->second;
        }
        const auto code = static_cast<Column<Categorical>::code_type>(plan.dictionary->size());
        plan.dictionary->emplace_back(label);
        plan.index->emplace(plan.dictionary->back(), code);
        return code;
    };
    plan.remaps.resize(plan.values.size());
    plan.literal_codes.assign(plan.values.size(), 0);
    for (std::size_t index = 0; index < plan.values.size(); ++index) {
        const auto& value = plan.values[index];
        if (value.column != nullptr) {
            const auto& source = std::get<Column<Categorical>>(*value.column->column);
            auto& remap = plan.remaps[index];
            remap.reserve(source.dictionary_size());
            for (const auto& label : source.dictionary()) {
                remap.push_back(intern(label));
            }
        } else if (value.is_literal) {
            plan.literal_codes[index] = intern(std::get<std::string>(*value.literal));
        }
    }
    return plan;
}

auto write_direct_categorical_field_range(const DirectCategoricalPlan& plan,
                                          const PredicateInput& input,
                                          ::ibex::runtime::RowRange range,
                                          const ScalarRegistry* scalars,
                                          CategoricalOutputSpan output)
    -> std::expected<std::optional<ValidityBitmap>, std::string> {
    // An empty window may have no buffer: an empty vector's data() can be null.
    if ((output.codes == nullptr && range.count != 0) || output.begin != range.begin ||
        output.count != range.count) {
        return std::unexpected(
            "write_direct_categorical_field_range: output window shape mismatch");
    }
    std::vector<Mask> conditions;
    for (const ir::Expr* condition : plan.conditions) {
        auto mask = compute_mask(*condition, input, scalars, range, nullptr);
        if (!mask.has_value()) {
            return std::unexpected(std::move(mask.error()));
        }
        conditions.push_back(std::move(*mask));
    }
    ValidityBitmap validity(range.count, true);
    bool any_invalid = false;
    for (std::size_t offset = 0; offset < range.count; ++offset) {
        const std::size_t row = range.begin + offset;
        std::size_t selected = plan.values.size();
        if (plan.kind == DirectValidityKind::Coalesce) {
            for (std::size_t index = 0; index < plan.values.size(); ++index) {
                const auto& value = plan.values[index];
                if (!value.is_null && (value.is_literal || !value.column->validity.has_value() ||
                                       (*value.column->validity)[row])) {
                    selected = index;
                    break;
                }
            }
        } else {
            selected = conditions.size();
            for (std::size_t index = 0; index < conditions.size(); ++index) {
                const auto& condition_valid = conditions[index].valid;
                if (conditions[index].value[offset] != 0 &&
                    (!condition_valid.has_value() || condition_valid.value()[offset])) {
                    selected = index;
                    break;
                }
            }
        }
        if (selected >= plan.values.size()) {
            output.codes[offset] = 0;
            validity.set(offset, false);
            any_invalid = true;
            continue;
        }
        const auto& selected_value = plan.values[selected];
        const auto* selected_validity =
            selected_value.column != nullptr ? &selected_value.column->validity : nullptr;
        if (selected_value.is_null ||
            (!selected_value.is_literal && selected_validity != nullptr &&
             selected_validity->has_value() && !selected_validity->value()[row])) {
            output.codes[offset] = 0;
            validity.set(offset, false);
            any_invalid = true;
            continue;
        }
        const auto& value = plan.values[selected];
        output.codes[offset] =
            value.is_literal
                ? plan.literal_codes[selected]
                : plan.remaps[selected][static_cast<std::size_t>(
                      std::get<Column<Categorical>>(*value.column->column).code_at(row))];
    }
    return any_invalid ? std::optional<ValidityBitmap>{std::move(validity)}
                       : std::optional<ValidityBitmap>{};
}

auto write_fixed_width_numeric_binary(const ir::Expr& expr, const PredicateInput& input,
                                      ::ibex::runtime::RowRange range,
                                      const ScalarRegistry* scalars,
                                      FixedWidthNumericKind output_kind, NumericOutputSpan output,
                                      bool* zero_divisor) -> bool {
    // Only an integer `%` meets a zero divisor that makes a row null; it says
    // so below. A float `%` is `fmod`.
    if (zero_divisor != nullptr) {
        *zero_divisor = false;
    }
    const auto* binary = std::get_if<ir::BinaryExpr>(&expr.node);
    const auto operands = numeric_binary_operands(expr, input, scalars);
    if (binary == nullptr || !operands.has_value() ||
        fixed_width_numeric_binary_kind(expr, input, scalars) != output_kind) {
        return false;
    }
    const auto& left = operands->first;
    const auto& right = operands->second;
    const std::size_t rows = range.count;
    const std::size_t begin = range.begin;
    if (output_kind == FixedWidthNumericKind::Double && output.doubles != nullptr) {
        // Each operand resolves once to a per-row reader, so every column/scalar
        // mix (Int columns widened to Double included) runs a branch-free loop.
        const auto with_reader = [begin](const NumericOperand& operand, auto&& body) {
            if (!operand.is_column) {
                const double value = numeric_double_value(operand);
                return body([value](std::size_t) { return value; });
            }
            if (operand.kind == ExprType::Int) {
                // A raw pointer per physical width: `IntegerView` tests the
                // width on every element, which kept this loop scalar -- 22% of
                // a 10M-row grouped aggregate's CPU for `price * Float64(qty)`.
                return with_physical_values(
                    std::get<Column<std::int64_t>>(*operand.column), [&](const auto* values) {
                        const auto* p = values + begin;
                        return body([p](std::size_t i) { return static_cast<double>(p[i]); });
                    });
            }
            const double* p = std::get<Column<double>>(*operand.column).data() + begin;
            return body([p](std::size_t i) { return p[i]; });
        };
        const auto write = [&](auto op) {
            if (!left.is_column && !right.is_column) {
                std::fill_n(output.doubles, rows,
                            op(numeric_double_value(left), numeric_double_value(right)));
                return;
            }
            with_reader(left, [&](auto lhs) {
                with_reader(right, [&](auto rhs) {
                    for (std::size_t i = 0; i < rows; ++i)
                        output.doubles[i] = op(lhs(i), rhs(i));
                });
            });
        };
        switch (binary->op) {
            case ir::ArithmeticOp::Add:
                write([](double a, double b) { return a + b; });
                break;
            case ir::ArithmeticOp::Sub:
                write([](double a, double b) { return a - b; });
                break;
            case ir::ArithmeticOp::Mul:
                write([](double a, double b) { return a * b; });
                break;
            case ir::ArithmeticOp::Div:
                write([](double a, double b) { return a / b; });
                break;
            case ir::ArithmeticOp::Mod:
                write([](double a, double b) { return std::fmod(a, b); });
                break;
        }
        return true;
    }
    if (output_kind == FixedWidthNumericKind::Int && output.ints != nullptr) {
        const IntegerView lp =
            left.is_column ? std::get<Column<std::int64_t>>(*left.column).integer_view() + begin
                           : nullptr;
        const IntegerView rp =
            right.is_column ? std::get<Column<std::int64_t>>(*right.column).integer_view() + begin
                            : nullptr;
        const std::int64_t ls = left.is_column ? 0 : numeric_int_value(left);
        const std::int64_t rs = right.is_column ? 0 : numeric_int_value(right);
        const auto write = [&](auto op) {
            // Locals, not captures: write is not inlined, and an int64_t store may
            // alias the closure's size_t/int64_t fields, so a captured trip count
            // or scalar is reloaded every row and the loop never vectorizes.
            const std::size_t n = rows;
            const std::int64_t l = ls;
            const std::int64_t r = rs;
            std::int64_t* const out = output.ints;
            if (lp != nullptr && rp != nullptr) {
                for (std::size_t i = 0; i < n; ++i)
                    out[i] = op(lp[i], rp[i]);
            } else if (lp != nullptr) {
                for (std::size_t i = 0; i < n; ++i)
                    out[i] = op(lp[i], r);
            } else if (rp != nullptr) {
                for (std::size_t i = 0; i < n; ++i)
                    out[i] = op(l, rp[i]);
            } else {
                std::fill_n(out, n, op(l, r));
            }
        };
        switch (binary->op) {
            case ir::ArithmeticOp::Add:
                write([](std::int64_t a, std::int64_t b) { return a + b; });
                break;
            case ir::ArithmeticOp::Sub:
                write([](std::int64_t a, std::int64_t b) { return a - b; });
                break;
            case ir::ArithmeticOp::Mul:
                write([](std::int64_t a, std::int64_t b) { return a * b; });
                break;
            case ir::ArithmeticOp::Div:
                return false;
            case ir::ArithmeticOp::Mod: {
                // A zero divisor's row is null (SPEC.md §3, Arithmetic Type
                // Rules). Integer division does not vectorize, so noting a
                // zero in the same loop costs next to nothing.
                bool zero = rp == nullptr && rs == 0;
                if (rp != nullptr) {
                    const std::size_t n = rows;
                    std::int64_t* const out = output.ints;
                    std::uint8_t any = 0;
                    for (std::size_t i = 0; i < n; ++i) {
                        const std::int64_t divisor = rp[i];
                        any |= static_cast<std::uint8_t>(divisor == 0);
                        out[i] = safe_imod(lp != nullptr ? lp[i] : ls, divisor);
                    }
                    zero = any != 0;
                } else {
                    write([](std::int64_t a, std::int64_t b) { return safe_imod(a, b); });
                }
                if (zero_divisor != nullptr) {
                    *zero_divisor = zero;
                }
                break;
            }
        }
        return true;
    }
    return false;
}

auto try_plan_direct_numeric_tree(const ir::Expr& expr, const PredicateInput& input,
                                  const ScalarRegistry* scalars, ShiftedReads shifted)
    -> std::optional<DirectNumericTreePlan> {
    DirectNumericTreePlan plan;
    plan.nodes.reserve(8);
    const auto root = compile_numeric_tree(expr, input, scalars, plan.nodes, shifted);
    if (!root.has_value()) {
        return std::nullopt;
    }
    plan.root = *root;
    plan.type = plan.nodes[*root].type;
    return plan;
}

namespace {

/// `eval_node`, noting in `zero` when a `%` node's divisor block holds a 0: a
/// row the caller must make null (SPEC.md §3, Arithmetic Type Rules). The
/// divisor block was just computed, so the check reads it from cache.
template <typename T, typename EvalNode>
auto noting_zero_divisors(EvalNode eval_node, bool& zero) {
    return [eval_node, &zero](const NumericTreeNode& node,
                              const std::vector<NumericTreeBlock<T>>& values, std::size_t row,
                              std::size_t count, T* dst) -> NumericTreeBlock<T> {
        if (node.kind == NumericTreeNode::Kind::Binary && node.op == ir::ArithmeticOp::Mod) {
            const NumericTreeBlock<T>& divisor = values[node.right];
            if (divisor.data == nullptr) {
                zero = zero || divisor.scalar == T{0};
            } else {
                std::uint8_t any = 0;
                for (std::size_t i = 0; i < count; ++i) {
                    any |= static_cast<std::uint8_t>(divisor.data[i] == T{0});
                }
                zero = zero || any != 0;
            }
        }
        return eval_node(node, values, row, count, dst);
    };
}

}  // namespace

auto write_direct_numeric_tree_range(const DirectNumericTreePlan& plan,
                                     ::ibex::runtime::RowRange range, NumericOutputSpan output,
                                     bool* zero_divisor) -> bool {
    // Node column pointers are absolute-row, so a range reads its own rows and
    // writes the window the caller positioned at `range.begin`.
    const bool has_mod = std::ranges::any_of(plan.nodes, [](const NumericTreeNode& node) {
        return node.kind == NumericTreeNode::Kind::Binary && node.op == ir::ArithmeticOp::Mod;
    });
    bool zero = false;
    if (zero_divisor != nullptr) {
        *zero_divisor = false;
    }
    if (plan.type == ExprType::Int) {
        if (output.ints == nullptr) {
            return false;
        }
        if (zero_divisor != nullptr && has_mod) {
            eval_numeric_tree_blocks(plan, range.begin, range.count, output.ints,
                                     noting_zero_divisors<std::int64_t>(eval_int_tree_node, zero));
            *zero_divisor = zero;
        } else {
            eval_numeric_tree_blocks(plan, range.begin, range.count, output.ints,
                                     eval_int_tree_node);
        }
        return true;
    }
    if (output.doubles == nullptr) {
        return false;
    }
    if (zero_divisor != nullptr && has_mod) {
        eval_numeric_tree_blocks(plan, range.begin, range.count, output.doubles,
                                 noting_zero_divisors<double>(eval_double_tree_node, zero));
        *zero_divisor = zero;
    } else {
        eval_numeric_tree_blocks(plan, range.begin, range.count, output.doubles,
                                 eval_double_tree_node);
    }
    return true;
}

auto plan_direct_field(const ir::Expr& expr, const PredicateInput& input,
                       const ScalarRegistry* scalars, ShiftedReads shifted) -> DirectFieldRoute {
    DirectFieldRoute route;
    route.string = make_direct_string_plan(expr, input, scalars);
    if (route.string.has_value()) {
        return route;
    }
    route.categorical = try_plan_direct_categorical_field(expr, input, scalars);
    if (route.categorical.has_value()) {
        return route;
    }
    route.predicate = try_plan_direct_predicate_field(expr);
    if (route.predicate.has_value()) {
        return route;
    }
    route.validity = try_plan_direct_validity_field(expr, input, scalars);
    if (route.validity.has_value()) {
        return route;
    }
    route.fixed_width = try_plan_direct_fixed_width_field(expr, input, scalars);
    if (route.fixed_width.has_value()) {
        return route;
    }
    // General arithmetic and math builtins: the compiled numeric tree, written a
    // range at a time inside the chunk kernel. It was withheld (8ec84a5f) while
    // the tree was interpreted per row, which cost q01 +34-79% at 2/4/8 cores
    // against declining the split and crossing to `update_table`; the tree is
    // now evaluated in blocks (`eval_numeric_tree_blocks`).
    route.numeric_tree = try_plan_direct_numeric_tree(expr, input, scalars, shifted);
    return route;
}

namespace {

/// Merge the per-range validity bitmaps a split field produced. Range `index`
/// covers rows `[index * grain, ..)` and owns a dense bitmap of them; a range
/// that produced none was wholly valid. The ranges come in row order, so the
/// merge appends them a word at a time (it runs serially, after the workers:
/// a bit at a time it cost ~20 ms for 10M rows).
auto merge_range_validity(
    std::span<const std::expected<std::optional<ValidityBitmap>, std::string>> pieces,
    std::size_t rows, std::size_t grain) -> std::optional<ValidityBitmap> {
    if (!std::ranges::any_of(pieces, [](const auto& piece) { return piece->has_value(); })) {
        return std::nullopt;
    }
    ValidityBitmap merged;
    merged.reserve(rows);
    for (std::size_t index = 0; index < pieces.size(); ++index) {
        const std::size_t begin = std::min(index * grain, rows);
        const std::size_t count = std::min(grain, rows - begin);
        const auto& piece = pieces[index].value();
        if (piece.has_value() && piece->size() >= count) {
            merged.append(*piece, count);
        } else {
            merged.resize(begin + count, true);
            if (piece.has_value()) {
                for (std::size_t offset = 0; offset < piece->size(); ++offset) {
                    merged.set(begin + offset, (*piece)[offset]);
                }
            }
        }
    }
    merged.resize(rows, true);
    return merged;
}

}  // namespace

namespace {

/// Copy an evaluated range into its window of the output.
void copy_text_window(const Column<std::string>& text, StringOutputSpan output) {
    const auto* offsets = text.offsets_data();
    const std::uint32_t first = offsets[0];
    for (std::size_t row = 1; row <= output.count; ++row) {
        output.offsets[output.begin + row] = output.char_base + (offsets[row] - first);
    }
    if (const std::size_t bytes = offsets[output.count] - first; bytes != 0) {
        std::memcpy(output.chars + output.char_base, text.chars_data() + first, bytes);
    }
}

}  // namespace

auto evaluate_field_windows(const ir::Expr& expr, const DirectFieldRoute& route,
                            const PredicateInput& input, std::optional<ExprType> inferred,
                            const ScalarRegistry* scalars, const ExecutionContext& exec,
                            const DirectFieldRangeWriter* fallback,
                            std::atomic<bool>* direct_numeric_writer,
                            const TextRangeEvaluator* text_fallback)
    -> std::expected<std::optional<ComputedColumn>, std::string> {
    if (!route.has_plan() && fallback == nullptr && text_fallback == nullptr) {
        return std::optional<ComputedColumn>{};
    }
    // Nesting: a fused pipeline operator calls its update from a worker
    // thread. A nested submit is safe (a waiting worker runs queued tasks),
    // but that morsel is already one worker's share -- splitting it again
    // would only add dispatch and merge overhead.
    if (!exec.can_fan_out() || on_worker_pool_thread()) {
        return std::optional<ComputedColumn>{};
    }
    const std::size_t rows = input.rows();
    if (rows < exec.parallel_min_rows) {
        return std::optional<ComputedColumn>{};
    }
    // Same derivation as an pipeline's, so the two parallel paths partition
    // alike. Note a zero `parallel_grain` now means "derive", not "one row per
    // morsel" — reading it directly here would have split a 20M-row update into
    // 20M tasks.
    const std::size_t grain = morsel_grain(exec, rows);
    if (grain == 0) {
        return std::optional<ComputedColumn>{};
    }
    const std::size_t morsels = (rows + grain - 1) / grain;
    auto& pool = process_worker_pool();
    const std::size_t threads = std::min(morsels, exec.compute_budget());
    if (threads < 2 || morsels < 2) {
        return std::optional<ComputedColumn>{};
    }
    const auto range_of = [&](std::size_t index) {
        const std::size_t begin = index * grain;
        return ::ibex::runtime::RowRange{.begin = begin, .count = std::min(grain, rows - begin)};
    };

    if (exec.parallel_stats != nullptr) {
        exec.parallel_stats->parallel_fields.fetch_add(1, std::memory_order_relaxed);
    }

    if (route.string.has_value() || text_fallback != nullptr) {
        // The first pass supplies the byte prefix for each window and the dense
        // validity each writer must honour. Null rows deliberately contribute no
        // bytes, matching the reference evaluator's empty payload and avoiding
        // reads of their undefined source payloads.
        std::vector<std::optional<DirectStringWindow>> measured(morsels);
        std::vector<std::string> errors(route.string.has_value() ? 0 : morsels);
        std::atomic<std::size_t> cursor{0};
        auto count_batch = pool.submit(threads, [&](std::size_t) {
            while (true) {
                const std::size_t index = cursor.fetch_add(1, std::memory_order_relaxed);
                if (index >= morsels) {
                    return;
                }
                if (route.string.has_value()) {
                    measured[index] =
                        measure_direct_string(*route.string, expr, input, range_of(index), scalars);
                    continue;
                }
                auto piece = (*text_fallback)(range_of(index));
                auto* text =
                    piece.has_value() ? std::get_if<Column<std::string>>(&piece->column) : nullptr;
                if (text == nullptr) {
                    errors[index] = piece.has_value() ? "evaluate_field_windows: expected a String"
                                                      : std::move(piece.error());
                    continue;
                }
                DirectStringWindow window;
                const auto* offsets = text->offsets_data();
                window.bytes = offsets[text->size()] - offsets[0];
                window.validity = std::move(piece->validity);
                window.text = std::move(*text);
                measured[index] = std::move(window);
            }
        });
        count_batch.wait();
        for (std::size_t index = 0; index < errors.size(); ++index) {
            if (!measured[index].has_value()) {
                return std::unexpected(std::move(errors[index]));  // of the first rows
            }
        }
        std::vector<DirectStringWindow> windows;
        windows.reserve(morsels);
        for (auto& window : measured) {
            if (!window.has_value()) {
                // The whole-range evaluation has the diagnostic, if it is one: a
                // condition may fail here on rows an earlier arm takes.
                return std::optional<ComputedColumn>{};
            }
            windows.push_back(std::move(*window));
        }

        std::vector<std::uint32_t> char_prefix(morsels + 1, 0);
        for (std::size_t index = 0; index < morsels; ++index) {
            if (windows[index].bytes >
                std::numeric_limits<std::uint32_t>::max() - char_prefix[index]) {
                return std::unexpected(
                    "evaluate_field_windows: string output exceeds uint32 offsets");
            }
            char_prefix[index + 1] = char_prefix[index] + windows[index].bytes;
        }
        Column<std::string> strings;
        strings.resize_for_gather(rows, char_prefix.back());
        auto* offsets = strings.offsets_data();
        for (std::size_t index = 0; index < morsels; ++index) {
            offsets[index * grain] = char_prefix[index];
        }
        offsets[rows] = char_prefix.back();

        std::atomic<bool> write_failed{false};
        cursor.store(0, std::memory_order_relaxed);
        auto write_batch = pool.submit(threads, [&](std::size_t) {
            while (true) {
                const std::size_t index = cursor.fetch_add(1, std::memory_order_relaxed);
                if (index >= morsels) {
                    return;
                }
                const auto range = range_of(index);
                const StringOutputSpan output{.offsets = offsets,
                                              .chars = strings.chars_data(),
                                              .begin = range.begin,
                                              .count = range.count,
                                              .char_base = char_prefix[index]};
                if (windows[index].text.has_value()) {
                    copy_text_window(*windows[index].text, output);
                    windows[index].text.reset();
                } else if (!write_direct_string(*route.string, range, windows[index], output)) {
                    write_failed.store(true, std::memory_order_relaxed);
                }
            }
        });
        write_batch.wait();
        if (write_failed.load(std::memory_order_relaxed)) {
            return std::unexpected("evaluate_field_windows: string window shape mismatch");
        }
        std::vector<std::expected<std::optional<ValidityBitmap>, std::string>> pieces;
        pieces.reserve(morsels);
        for (auto& window : windows) {
            pieces.emplace_back(std::move(window.validity));
        }
        return std::optional<ComputedColumn>{
            ComputedColumn{.column = ColumnValue{std::move(strings)},
                           .validity = Nullness::fresh(merge_range_validity(pieces, rows, grain))}};
    }

    if (route.categorical.has_value()) {
        Column<Categorical>::codes_storage codes(rows, 0);
        std::vector<std::expected<std::optional<ValidityBitmap>, std::string>> pieces(morsels);
        std::atomic<std::size_t> cursor{0};
        auto batch = pool.submit(threads, [&](std::size_t) {
            while (true) {
                const std::size_t index = cursor.fetch_add(1, std::memory_order_relaxed);
                if (index >= morsels) {
                    return;
                }
                const auto range = range_of(index);
                auto validity =
                    write_direct_categorical_field_range(*route.categorical, input, range, scalars,
                                                         {.codes = codes.data() + range.begin,
                                                          .begin = range.begin,
                                                          .count = range.count});
                if (!validity.has_value()) {
                    pieces[index] = std::unexpected(std::move(validity.error()));
                    continue;
                }
                pieces[index] = std::move(*validity);
            }
        });
        batch.wait();
        for (auto& piece : pieces) {
            if (!piece.has_value()) {
                return std::unexpected(piece.error());
            }
        }
        Column<Categorical> categorical(route.categorical->dictionary, route.categorical->index,
                                        std::move(codes));
        return std::optional<ComputedColumn>{
            ComputedColumn{.column = ColumnValue{std::move(categorical)},
                           .validity = Nullness::fresh(merge_range_validity(pieces, rows, grain))}};
    }

    // The output representation: the update's inferred type when the caller has
    // one, else the selected plan's own output kind. They agree wherever both
    // exist — a plan is only selected for an expression whose result it can
    // name — and the plan is the only answer a chunk caller has.
    const auto plan_kind = [&] -> std::optional<ExprType> {
        if (route.predicate.has_value()) {
            return ExprType::Bool;
        }
        if (route.validity.has_value()) {
            return route.validity->numeric_kind == FixedWidthNumericKind::Int ? ExprType::Int
                                                                              : ExprType::Double;
        }
        if (route.fixed_width.has_value()) {
            return route.fixed_width->numeric_kind == FixedWidthNumericKind::Int ? ExprType::Int
                                                                                 : ExprType::Double;
        }
        if (route.numeric_tree.has_value()) {
            return route.numeric_tree->type;
        }
        return std::nullopt;
    }();
    const auto destination = inferred.has_value() ? inferred : plan_kind;
    if (!destination.has_value() ||
        (*destination != ExprType::Int && *destination != ExprType::Double &&
         *destination != ExprType::Bool)) {
        return std::optional<ComputedColumn>{};
    }

    // Allocate the destination up front and let each worker copy its own morsel
    // into it. Merging the pieces serially after the barrier was a second full
    // pass over the result — at 8M rows, 64MB read plus 64MB write — and a
    // memory-bound kernel like `abs(price)` only moves ~128MB in total, so the
    // merge cost what the threads saved and then some (measured: 8.8ms
    // parallel vs 5.8ms serial). Copying inside the task does it while the
    // piece is still hot in that worker's cache, and does it in parallel.
    ColumnValue out = *destination == ExprType::Int      ? ColumnValue{Column<std::int64_t>{}}
                      : *destination == ExprType::Double ? ColumnValue{Column<double>{}}
                                                         : ColumnValue{Column<bool>{}};
    std::int64_t* dst_int = nullptr;
    double* dst_double = nullptr;
    std::uint64_t* dst_bool_words = nullptr;
    if (auto* ints = std::get_if<Column<std::int64_t>>(&out)) {
        ints->resize_for_overwrite(rows);
        dst_int = ints->data();
    } else if (auto* doubles = std::get_if<Column<double>>(&out)) {
        doubles->resize_for_overwrite(rows);
        dst_double = doubles->data();
    } else {
        auto& bools = std::get<Column<bool>>(out);
        bools.resize(rows);
        dst_bool_words = bools.words_data();
    }

    std::atomic<bool> local_direct_numeric{false};
    std::atomic<bool>& used_direct_numeric =
        direct_numeric_writer != nullptr ? *direct_numeric_writer : local_direct_numeric;

    // One slot per morsel, each written by exactly one worker — no lock, and
    // the result order is positional rather than dependent on completion order.
    // Only the validity survives the task; the values are already in `out`.
    std::vector<std::expected<std::optional<ValidityBitmap>, std::string>> pieces(morsels);
    std::atomic<std::size_t> cursor{0};
    auto batch = pool.submit(threads, [&](std::size_t) {
        while (true) {
            const std::size_t index = cursor.fetch_add(1, std::memory_order_relaxed);
            if (index >= morsels) {
                return;
            }
            const auto range = range_of(index);
            const std::size_t begin = range.begin;
            if (dst_bool_words != nullptr) {
                if (!route.predicate.has_value()) {
                    pieces[index] =
                        std::unexpected("evaluate_field_windows: missing native predicate plan");
                    continue;
                }
                auto validity = write_direct_predicate_range(
                    *route.predicate, input, range, scalars,
                    BoolOutputSpan{.words = dst_bool_words, .begin = begin, .count = range.count});
                if (!validity.has_value()) {
                    pieces[index] = std::unexpected(std::move(validity.error()));
                    continue;
                }
                pieces[index] = std::move(*validity);
                continue;
            }
            const NumericOutputSpan window{
                .ints = dst_int != nullptr ? dst_int + begin : nullptr,
                .doubles = dst_double != nullptr ? dst_double + begin : nullptr};
            const bool validity_destination =
                route.validity.has_value() &&
                ((route.validity->numeric_kind == FixedWidthNumericKind::Int &&
                  dst_int != nullptr) ||
                 (route.validity->numeric_kind == FixedWidthNumericKind::Double &&
                  dst_double != nullptr));
            if (validity_destination) {
                auto validity = write_direct_validity_field_range(*route.validity, input, range,
                                                                  scalars, {.numeric = window});
                if (!validity.has_value()) {
                    pieces[index] = std::unexpected(std::move(validity.error()));
                    continue;
                }
                pieces[index] = std::move(*validity);
                continue;
            }
            const bool fixed_width_destination =
                route.fixed_width.has_value() &&
                ((route.fixed_width->numeric_kind == FixedWidthNumericKind::Int &&
                  dst_int != nullptr) ||
                 (route.fixed_width->numeric_kind == FixedWidthNumericKind::Double &&
                  dst_double != nullptr));
            std::optional<ValidityBitmap> own_validity;
            bool fixed_zero_divisor = true;
            if (fixed_width_destination &&
                write_direct_field_range(*route.fixed_width, input, range, scalars,
                                         {.numeric = window}, &own_validity, &fixed_zero_divisor)) {
                pieces[index] = direct_field_owns_validity(*route.fixed_width)
                                    ? std::move(own_validity)
                                    : collect_expr_validity(expr, input, range, scalars,
                                                            {.remainder = fixed_zero_divisor});
                if (route.fixed_width->kind == DirectFieldKind::NumericBinary) {
                    used_direct_numeric.store(true, std::memory_order_relaxed);
                }
                continue;
            }
            const bool tree_destination =
                route.numeric_tree.has_value() &&
                ((route.numeric_tree->type == ExprType::Int && dst_int != nullptr) ||
                 (route.numeric_tree->type == ExprType::Double && dst_double != nullptr));
            bool zero_divisor = false;
            if (tree_destination && write_direct_numeric_tree_range(*route.numeric_tree, range,
                                                                    window, &zero_divisor)) {
                pieces[index] =
                    collect_expr_validity(expr, input, range, scalars, {.remainder = zero_divisor});
                used_direct_numeric.store(true, std::memory_order_relaxed);
                continue;
            }
            if (fallback == nullptr) {
                pieces[index] = std::unexpected(
                    "evaluate_field_windows: no direct plan covers this range and the caller "
                    "supplied no writer");
                continue;
            }
            pieces[index] = (*fallback)(range, window);
        }
    });
    batch.wait();

    if (used_direct_numeric.load(std::memory_order_relaxed) && exec.parallel_stats != nullptr) {
        exec.parallel_stats->parallel_direct_numeric_fields.fetch_add(1, std::memory_order_relaxed);
    }
    for (auto& piece : pieces) {
        if (!piece.has_value()) {
            return std::unexpected(piece.error());
        }
    }
    return std::optional<ComputedColumn>{
        ComputedColumn{.column = std::move(out),
                       .validity = Nullness::fresh(merge_range_validity(pieces, rows, grain))}};
}

namespace {

/// One field through the direct vocabulary in parallel mode: split across
/// worker ranges when `evaluate_field_windows` accepts the split, else the same
/// whole-chunk write the serial route uses. Declines by returning nullopt,
/// which leaves the original update to the table evaluator.
///
/// The route is required rather than optional here, unlike in serial mode. A
/// field the route does not name (the legacy null-handling arms, an expression
/// only the general evaluator reaches) has no range writer on this side of the
/// seam, and the
/// table evaluator can still split it through its own fallback hook -- so
/// declining is how such a field keeps its parallelism, not how it loses it.
auto try_direct_update_field_parallel(const Chunk& input, const std::vector<ir::FieldSpec>& fields,
                                      const ScalarRegistry* scalars, const ExecutionContext& exec)
    -> std::optional<Chunk> {
    if (auto output = try_metadata_alias_update(input, fields); output.has_value()) {
        return output;
    }
    if (fields.size() != 1) {
        return std::nullopt;
    }
    if (auto output = try_literal_update(input, fields); output.has_value()) {
        return output;  // a broadcast has no ranges worth splitting
    }
    const ChunkView view(input);
    const auto source = predicate_input(view);
    const auto& expr = fields.front().expr;
    const auto route = plan_direct_field(expr, source, scalars);
    if (!route.has_plan()) {
        return std::nullopt;
    }
    auto windows =
        evaluate_field_windows(expr, route, source, std::nullopt, scalars, exec, nullptr);
    if (!windows.has_value()) {
        // The established evaluator owns this diagnostic: it reaches the same
        // expression and has the error contract the tests pin.
        return std::nullopt;
    }
    if (!windows->has_value()) {
        // The split was declined (too few rows, one morsel, a worker thread),
        // not attempted. The chunk is still ours to write directly.
        return try_direct_update_field(input, fields, scalars);
    }
    return write_direct_update(input, fields.front().alias,
                               std::make_shared<ColumnValue>(std::move((*windows)->column)),
                               std::move((*windows)->validity));
}

}  // namespace

auto update_row_local_chunk(Chunk input, const std::vector<ir::FieldSpec>& fields,
                            const ScalarRegistry* scalars, const ExternRegistry* externs,
                            const ExecutionContext& exec) -> std::expected<Chunk, std::string> {
    // An update's fields are ordered: a later field reads the chunk produced by
    // every earlier one.  Keep the direct route all-or-nothing, though.  If a
    // field is outside its narrow vocabulary, discard this tentative chunk and
    // let update_table evaluate the original complete update.
    // Counted where the chunk kernel keeps the work, so the bridge below is
    // observable by its absence -- see `chunk_direct_updates`.
    //
    // All-or-nothing is why a family `plan_direct_field` does not recognise is a
    // CLIFF and not a slowdown: the bridge does not parallelise at all, so one
    // unplannable field costs every OTHER field in the node its parallelism.
    // Measured 2026-09-02 -- `Int64(p_partkey > 5)` planned nowhere and the node
    // ran `tasks=0 pool_work=0.000` over 1.6M rows at eight cores, whatever the
    // core count. Two consequences when adding the next family:
    //
    //   * rank candidates by what SHARES their update node and by whether that
    //     node sits somewhere serial time is unrecoverable (a join's build side
    //     most of all), not by how hot the expression itself looks; and
    //   * the cliff is invisible in query timings until it lands somewhere
    //     serial -- `PredicateInt`/`LikeInt` cost a q14 build-side experiment
    //     10% while moving no query on their own.
    const auto direct = [&](Chunk output, std::size_t field_count) {
        if (exec.parallel_stats != nullptr) {
            exec.parallel_stats->chunk_direct_updates.fetch_add(field_count,
                                                                std::memory_order_relaxed);
        }
        return output;
    };
    // Fold the fields one at a time, each planned against the chunk the
    // previous one produced. `attempt` is the per-field route, so serial and
    // parallel mode differ only in which one they fold with -- the ordering and
    // the all-or-nothing rule are the same in both.
    const auto fold_fields = [&](auto&& attempt) -> std::optional<Chunk> {
        Chunk current = input;
        for (const auto& field : fields) {
            const std::vector<ir::FieldSpec> one_field{field};
            auto next = attempt(current, one_field);
            if (!next.has_value()) {
                return std::nullopt;
            }
            current = std::move(*next);
        }
        return current;
    };
    // The fold is only worth its per-field barriers when there is more than one
    // thread to spread them over. At a budget of one it is pure overhead: q01 at
    // SF-2 measures 673ms with the fold and 361ms without, and the two are within
    // noise at 2 and 4 cores (392/390 and 212/208). Below that budget the
    // fall-through to the `update_table` bridge is the faster route, which is
    // where this landed before `63d7f8a1` relaxed the gate from `!exec.parallel`.
    // The direct kernels neither carry poison nor see it: a chunk that holds
    // some, or a field that carries it, takes the `update_table` bridge.
    const bool poisoned =
        std::ranges::any_of(fields,
                            [](const ir::FieldSpec& field) { return field.carry_poison; }) ||
        std::ranges::any_of(input.columns,
                            [](const ColumnEntry& entry) { return entry.validity.poisoned(); });
    if (poisoned) {
        // fall through to the bridge below
    } else if (exec.can_fan_out() && fields.size() > 1) {
        auto folded =
            exec.can_fan_out()
                ? fold_fields([&](const Chunk& current, const std::vector<ir::FieldSpec>& one) {
                      return try_direct_update_field_parallel(current, one, scalars, exec);
                  })
                : fold_fields([&](const Chunk& current, const std::vector<ir::FieldSpec>& one) {
                      return try_direct_update_field(current, one, scalars);
                  });
        if (folded.has_value()) {
            return direct(std::move(*folded), fields.size());
        }
    }
    if (poisoned) {
        // the bridge
    } else if (!exec.can_fan_out()) {
        if (auto output = try_direct_update_field(input, fields, scalars); output.has_value()) {
            return direct(std::move(*output), 1);
        }
    } else if (auto output = try_direct_update_field_parallel(input, fields, scalars, exec);
               output.has_value()) {
        return direct(std::move(*output), 1);
    }
    const std::uint64_t sequence = input.sequence;
    const std::size_t row_offset = input.row_offset;
    auto output = update_table(chunk_to_table(std::move(input)), fields, scalars, externs, exec);
    if (!output.has_value()) {
        return std::unexpected(std::move(output.error()));
    }
    Chunk chunk = table_to_chunk(std::move(output.value()));
    chunk.sequence = sequence;
    chunk.row_offset = row_offset;
    return chunk;
}

}  // namespace ibex::runtime::kernel
