// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "kernel_filter.hpp"

#include <ibex/core/column.hpp>
#include <ibex/ir/expr_predicates.hpp>
#include <ibex/ir/node.hpp>
#include <ibex/ir/poison_carrying.hpp>
#include <ibex/runtime/extern_registry.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/operator.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/table_properties.hpp>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <robin_hood.h>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "chunk_conversion_internal.hpp"
#include "interpreter_internal.hpp"
#include "kernel_gather.hpp"
#include "kernel_types.hpp"
#include "kernel_update.hpp"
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
        },
        &view.properties()};
}

// A Chunk enables the Float64 is_nan mask path. The shape-only query is also
// used by update kernels, where calls nested in value expressions need the
// general evaluator. Only logical operators recurse through mask evaluation.
auto is_chunk_predicate_native(const ir::Expr& expr, const Chunk* chunk = nullptr) -> bool {
    return std::visit(
        [chunk](const auto& node) -> bool {
            using T = std::decay_t<decltype(node)>;
            if constexpr (std::is_same_v<T, ir::ColumnRef> || std::is_same_v<T, ir::Literal>) {
                return true;
            } else if constexpr (std::is_same_v<T, ir::BinaryExpr> ||
                                 std::is_same_v<T, ir::CompareExpr>) {
                return is_chunk_predicate_native(*node.left) &&
                       is_chunk_predicate_native(*node.right);
            } else if constexpr (std::is_same_v<T, ir::LogicalExpr>) {
                return is_chunk_predicate_native(*node.left, chunk) &&
                       (node.right == nullptr || is_chunk_predicate_native(*node.right, chunk));
            } else if constexpr (std::is_same_v<T, ir::IsNullExpr>) {
                return is_chunk_predicate_native(*node.operand);
            } else if constexpr (std::is_same_v<T, ir::CallExpr>) {
                if (chunk == nullptr || node.callee != "is_nan" || node.args.size() != 1) {
                    return false;
                }
                const auto* ref = ir::as_column_ref(*node.args.front());
                if (ref == nullptr) {
                    return false;
                }
                for (const auto& entry : chunk->columns) {
                    if (entry.name == ref->name) {
                        return std::holds_alternative<Column<double>>(*entry.column) &&
                               entry.validity.poison == nullptr;
                    }
                }
                return false;
            } else {
                return false;
            }
        },
        expr.node);
}

struct FilterChunkOutputLayout {
    Chunk output;
    std::vector<std::size_t> src_of_dst;
};

auto build_filter_chunk_output_layout(const ChunkView& input,
                                      const std::vector<ir::ColumnRef>* project)
    -> std::expected<FilterChunkOutputLayout, std::string> {
    FilterChunkOutputLayout layout;
    if (project == nullptr) {
        layout.output.columns.reserve(input.columns());
        layout.src_of_dst.reserve(input.columns());
        for (std::size_t i = 0; i < input.columns(); ++i) {
            const auto& entry = input.entry(i);
            layout.output.add_column(entry.name, make_empty_like(*entry.column));
            layout.src_of_dst.push_back(i);
        }
        return layout;
    }
    layout.output.columns.reserve(project->size());
    layout.src_of_dst.reserve(project->size());
    for (const auto& col : *project) {
        const auto position = input.find_column(col.name);
        if (!position.has_value() && ir::is_optional_hidden_column(col.name)) {
            continue;
        }
        if (!position.has_value()) {
            return std::unexpected("select column not found: " + col.name);
        }
        const auto& entry = input.entry(*position);
        layout.output.add_column(entry.name, make_empty_like(*entry.column));
        layout.src_of_dst.push_back(*position);
    }
    return layout;
}

auto chunk_filter_selection(const FilterSelection& selection, std::size_t row_base) -> Selection {
    return Selection{RowWordBlocks{.words = selection.keep_words.data(),
                                   .word_count = selection.keep_words.size(),
                                   .row_base = row_base}};
}

void count_selected_chunk_chars(const ChunkView& input, const std::vector<std::size_t>& src_of_dst,
                                const FilterSelection& selection, std::size_t row_base,
                                std::vector<std::size_t>& chars) {
    for (std::size_t d = 0; d < src_of_dst.size(); ++d) {
        const auto* src = std::get_if<Column<std::string>>(input.entry(src_of_dst[d]).column.get());
        if (src == nullptr) {
            continue;
        }
        const auto* offsets = src->offsets_data();
        for (std::size_t w = 0; w < selection.keep_words.size(); ++w) {
            std::uint64_t bits = selection.keep_words[w];
            const std::size_t word_base = row_base + (w * 64);
            while (bits != 0) {
                const auto bit = static_cast<std::size_t>(std::countr_zero(bits));
                const std::size_t row = word_base + bit;
                chars[d] += offsets[row + 1] - offsets[row];
                bits &= bits - 1;
            }
        }
    }
}

void presize_filter_chunk_output(Chunk& output, const ChunkView& input,
                                 const std::vector<std::size_t>& src_of_dst, std::size_t rows_total,
                                 const std::vector<std::size_t>& chars_total) {
    for (std::size_t d = 0; d < output.columns.size(); ++d) {
        std::visit(
            [&](auto& dst) {
                using ColT = std::decay_t<decltype(dst)>;
                if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                    dst.resize_for_gather(rows_total, chars_total[d]);
                    dst.offsets_data()[0] = 0;
                } else if constexpr (std::is_same_v<ColT, Column<Categorical>> ||
                                     (!std::is_same_v<ColT, Column<bool>> &&
                                      ::ibex::detail::overwrite_safe_v<
                                          typename ColT::value_type>)) {
                    // Every code or fixed-width value is written by the gather.
                    presize_fixed_width_gather(
                        dst, std::get<ColT>(*input.entry(src_of_dst[d]).column), rows_total);
                } else {
                    // Bool must be zero-filled: the bit appender ORs into its
                    // destination word rather than assigning it.
                    dst.resize(rows_total);
                }
            },
            *output.columns[d].column);
        if (input.entry(src_of_dst[d]).validity.has_value()) {
            output.columns[d].validity.emplace(rows_total, false);
        }
    }
}

void gather_chunk_selection_into(Chunk& output, const ChunkView& input,
                                 const std::vector<std::size_t>& src_of_dst,
                                 const FilterSelection& selection, std::size_t row_base) {
    const Selection selected = chunk_filter_selection(selection, row_base);
    for (std::size_t d = 0; d < output.columns.size(); ++d) {
        const auto& src_entry = input.entry(src_of_dst[d]);
        auto& dst_entry = output.columns[d];
        std::visit(
            [&](const auto& src) {
                using ColT = std::decay_t<decltype(src)>;
                auto* out = std::get_if<ColT>(dst_entry.column.get());
                if (out == nullptr) {
                    invariant_violation(
                        "filter_chunk: source/destination gather column type mismatch");
                }
                if constexpr (std::is_same_v<ColT, Column<Categorical>>) {
                    using Code = Column<Categorical>::code_type;
                    gather_selected(
                        ColumnView<Code>(src.codes_data(), src.size(), nullptr), selected,
                        OutputSpan<Code>{
                            .data = out->codes_data(), .begin = 0, .count = selection.kept});
                } else if constexpr (std::is_same_v<ColT, Column<std::string>>) {
                    gather_selected_strings(StringView{.offsets = src.offsets_data(),
                                                       .chars = src.chars_data(),
                                                       .rows = src.size()},
                                            selected,
                                            StringOutputSpan{.offsets = out->offsets_data(),
                                                             .chars = out->chars_data(),
                                                             .begin = 0,
                                                             .count = selection.kept,
                                                             .char_base = 0});
                } else if constexpr (std::is_same_v<ColT, Column<bool>>) {
                    gather_selected_bool(
                        BoolView(src), selected,
                        BoolOutputSpan{
                            .words = out->words_data(), .begin = 0, .count = selection.kept});
                } else {
                    gather_selected_column(src, *out, selected, 0, selection.kept);
                }
            },
            *src_entry.column);
        if (src_entry.validity.has_value()) {
            if (!dst_entry.validity.has_value()) {
                // presize_filter_chunk_output emplaces the destination validity
                // under the same src-has-validity condition, so this cannot fire
                // once presize has run -- but the compiler cannot see that.
                invariant_violation(
                    "filter_chunk: destination validity missing where source has it");
            }
            gather_selected_validity(ValidityView(*src_entry.validity), selected,
                                     BoolOutputSpan{.words = dst_entry.validity->words_data(),
                                                    .begin = 0,
                                                    .count = selection.kept});
        }
        // Poison travels with the same rows. Disjoint writers add theirs in
        // any order; a parallel gather is serial when a source is poisoned
        // (filter_gather_is_thread_safe).
        poison::add(dst_entry.validity.poison,
                    poison::select_words(src_entry.validity.poison, selection.keep_words.data(),
                                         selection.keep_words.size(), row_base, 0));
    }
}

auto filter_chunk_selection(const ChunkView& input, const FilterSelection& selection,
                            const std::vector<ir::ColumnRef>* project, std::size_t row_base)
    -> std::expected<Chunk, std::string> {
    auto layout = build_filter_chunk_output_layout(input, project);
    if (!layout) {
        return std::unexpected(std::move(layout.error()));
    }
    std::vector<std::size_t> chars(layout->output.columns.size(), 0);
    count_selected_chunk_chars(input, layout->src_of_dst, selection, row_base, chars);
    presize_filter_chunk_output(layout->output, input, layout->src_of_dst, selection.kept, chars);
    gather_chunk_selection_into(layout->output, input, layout->src_of_dst, selection, row_base);
    layout->output.row_state = row_state::select_words(
        input.row_state(), selection.keep_words.data(), selection.keep_words.size(), row_base, 0);
    if (layout->output.columns.empty()) {
        layout->output.logical_rows = selection.kept;
    }
    layout->output.set_properties(TableProperties::derive(
        input.properties(),
        [&](const std::string& name) -> KeyFate {
            return project == nullptr || std::ranges::any_of(layout->output.columns,
                                                             [&](const ColumnEntry& entry) {
                                                                 return entry.name == name;
                                                             })
                       ? KeyFate::kept(name)
                       : projected_key_fate(*project, name);
        },
        RowTransform::Subset));
    return std::move(layout->output);
}

auto chunk_from_filtered(std::expected<Table, std::string> filtered, std::uint64_t sequence,
                         std::size_t row_offset) -> std::expected<Chunk, std::string> {
    if (!filtered.has_value()) {
        return std::unexpected(std::move(filtered.error()));
    }
    Chunk output = table_to_chunk(std::move(filtered.value()));
    output.sequence = sequence;
    output.row_offset = row_offset;
    return output;
}

auto filter_chunk_range_native(const Chunk& input, const ir::Expr& predicate,
                               const std::vector<ir::ColumnRef>* project, std::size_t row_limit,
                               const ScalarRegistry* scalars) -> std::expected<Chunk, std::string> {
    const std::uint64_t sequence = input.sequence;
    const std::size_t row_offset = input.row_offset;
    const ChunkView view(input);
    const std::size_t rows = view.rows();
    // Chunk-native predicates call no extern (is_chunk_predicate_native refuses one).
    auto selection =
        compute_filter_selection(predicate_input(view), predicate, scalars,
                                 ::ibex::runtime::RowRange::whole(rows), row_limit, nullptr);
    if (!selection) {
        return std::unexpected(std::move(selection.error()));
    }
    auto output = filter_chunk_selection(view, *selection, project, 0);
    if (!output) {
        return std::unexpected(std::move(output.error()));
    }
    output->sequence = sequence;
    output->row_offset = row_offset;
    return output;
}

}  // namespace

auto supports_native_chunk_predicate(const ir::Expr& predicate) -> bool {
    return is_chunk_predicate_native(predicate);
}

auto filter_chunk(Chunk input, const ir::Expr& predicate, const ScalarRegistry* scalars,
                  const ExternRegistry* externs, FilterChunkRoute route)
    -> std::expected<Chunk, std::string> {
    const std::uint64_t sequence = input.sequence;
    const std::size_t row_offset = input.row_offset;
    if ((route == FilterChunkRoute::NativePredicate &&
         supports_native_chunk_predicate(predicate)) ||
        is_chunk_predicate_native(predicate, &input)) {
        return filter_chunk_range_native(input, predicate, nullptr, 0, scalars);
    }
    return chunk_from_filtered(
        filter_table(chunk_to_table(std::move(input)), predicate, scalars, externs), sequence,
        row_offset);
}

auto filter_project_chunk(Chunk input, const ir::Expr& predicate,
                          const std::vector<ir::ColumnRef>& columns, const ScalarRegistry* scalars,
                          const ExternRegistry* externs, FilterChunkRoute route)
    -> std::expected<Chunk, std::string> {
    const std::uint64_t sequence = input.sequence;
    const std::size_t row_offset = input.row_offset;
    if ((route == FilterChunkRoute::NativePredicate &&
         supports_native_chunk_predicate(predicate)) ||
        is_chunk_predicate_native(predicate, &input)) {
        return filter_chunk_range_native(input, predicate, &columns, 0, scalars);
    }
    return chunk_from_filtered(filter_project_table(chunk_to_table(std::move(input)), predicate,
                                                    columns, scalars, externs),
                               sequence, row_offset);
}

auto filter_limit_chunk(Chunk input, const ir::Expr& predicate, std::size_t row_limit,
                        const ScalarRegistry* scalars, const ExternRegistry* externs)
    -> std::expected<Chunk, std::string> {
    const std::uint64_t sequence = input.sequence;
    const std::size_t row_offset = input.row_offset;
    if (is_chunk_predicate_native(predicate, &input)) {
        return filter_chunk_range_native(input, predicate, nullptr, row_limit, scalars);
    }
    return chunk_from_filtered(filter_table_limit(chunk_to_table(std::move(input)), predicate,
                                                  row_limit, scalars, externs),
                               sequence, row_offset);
}

auto project_chunk(const Chunk& input, const std::vector<ir::ColumnRef>& columns)
    -> std::expected<Chunk, std::string> {
    const ChunkView view(input);
    std::vector<MappedChunkColumn> map;
    map.reserve(columns.size());
    for (const auto& column : columns) {
        if (column.name.empty()) {
            if (const auto& time_index = view.properties().time_index();
                time_index.has_value() && std::ranges::none_of(map, [&](const auto& mapped) {
                    return mapped.name == *time_index;
                })) {
                const auto position = view.find_column(*time_index);
                if (!position.has_value())
                    return std::unexpected("select column not found: " + *time_index);
                map.push_back({.source_position = *position, .name = *time_index});
            }
            continue;
        }
        if (std::ranges::find(map, column.name, &MappedChunkColumn::name) != map.end()) {
            continue;  // the time index, which the marker before it put out
        }
        const auto position = view.find_column(column.name);
        if (!position.has_value() && ir::is_optional_hidden_column(column.name)) {
            continue;
        }
        if (!position.has_value())
            return std::unexpected("select column not found: " + column.name);
        map.push_back({.source_position = *position, .name = column.name});
    }
    const auto properties = TableProperties::derive(
        view.properties(),
        [&](const std::string& name) -> KeyFate {
            return std::ranges::any_of(map, [&](const auto& mapped) { return mapped.name == name; })
                       ? KeyFate::kept(name)
                       : projected_key_fate(columns, name);
        },
        RowTransform::Preserve);
    return map_chunk(view, map, properties);
}

auto filter_update_project_chunk(Chunk input, const ir::Expr& predicate,
                                 const std::vector<ir::FieldSpec>& fields,
                                 const std::vector<ir::ColumnRef>& project_columns,
                                 const std::vector<ir::ColumnRef>& gather_columns,
                                 const ScalarRegistry* scalars, const ExternRegistry* externs,
                                 const ExecutionContext& exec, FilterChunkRoute route)
    -> std::expected<Chunk, std::string> {
    auto filtered =
        filter_project_chunk(std::move(input), predicate, gather_columns, scalars, externs, route);
    if (!filtered.has_value())
        return std::unexpected(std::move(filtered.error()));
    return update_project_chunk(std::move(filtered.value()), fields, project_columns, scalars,
                                externs, exec);
}

auto update_project_chunk(Chunk input, const std::vector<ir::FieldSpec>& fields,
                          const std::vector<ir::ColumnRef>& project_columns,
                          const ScalarRegistry* scalars, const ExternRegistry* externs,
                          const ExecutionContext& exec) -> std::expected<Chunk, std::string> {
    auto updated = update_row_local_chunk(std::move(input), fields, scalars, externs, exec);
    if (!updated.has_value())
        return std::unexpected(std::move(updated.error()));
    return project_chunk(updated.value(), project_columns);
}

auto update_project_input_columns(const std::vector<ir::FieldSpec>& fields,
                                  const std::vector<ir::ColumnRef>& project_columns)
    -> std::vector<ir::ColumnRef> {
    robin_hood::unordered_set<std::string> update_outputs;
    robin_hood::unordered_set<std::string> needed;
    for (const auto& field : fields) {
        // A column an earlier field wrote is that field's, not the input's.
        robin_hood::unordered_set<std::string> reads;
        ir::collect_expr_column_refs(field.expr, reads);
        for (const auto& name : reads) {
            if (!update_outputs.contains(name)) {
                needed.insert(name);
            }
        }
        update_outputs.insert(field.alias);
    }
    for (const auto& column : project_columns) {
        if (!update_outputs.contains(column.name)) {
            needed.insert(column.name);
        }
    }
    std::vector<ir::ColumnRef> columns;
    columns.reserve(needed.size());
    for (const auto& name : needed) {
        columns.push_back(ir::ColumnRef{.name = name});
    }
    return columns;
}

}  // namespace ibex::runtime::kernel
