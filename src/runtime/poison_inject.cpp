// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include <ibex/core/column.hpp>
#include <ibex/runtime/interpreter.hpp>
#include <ibex/runtime/poison.hpp>
#include <ibex/runtime/poison_inject.hpp>

#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

namespace ibex::runtime {

namespace {

auto mix(std::uint64_t x) -> std::uint64_t {  // splitmix64's finalizer
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27U)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31U);
}

auto hash_name(std::string_view name) -> std::uint64_t {  // FNV-1a
    std::uint64_t h = 0xcbf29ce484222325ULL;
    for (const char c : name) {
        h = (h ^ static_cast<unsigned char>(c)) * 0x100000001b3ULL;
    }
    return h;
}

auto injection_slot() -> std::optional<PoisonInjection>& {
    static std::optional<PoisonInjection> slot = [] -> std::optional<PoisonInjection> {
        const char* env = std::getenv("IBEX_POISON_INJECT");
        if (env == nullptr || *env == '\0') {
            return std::nullopt;
        }
        return parse_poison_injection(env);
    }();
    return slot;
}

/// `column` with each picked row given another value of its type, from
/// `value_hash(row)`.
template <typename Col, typename Picked, typename Hash>
void substitute(Col& column, const Picked& picked, const Hash& value_hash) {
    Col out;
    out.reserve(column.size());
    for (std::size_t i = 0; i < column.size(); ++i) {
        if (!picked(i)) {
            out.push_back(column[i]);
            continue;
        }
        const std::uint64_t h = value_hash(i);
        if constexpr (std::is_same_v<Col, Column<std::int64_t>>) {
            out.push_back(static_cast<std::int64_t>(h % 2001) - 1000);
        } else if constexpr (std::is_same_v<Col, Column<double>>) {
            out.push_back((static_cast<double>(h % 20001) - 10000.0) / 100.0);
        } else {
            out.push_back((h & 1U) != 0U);
        }
    }
    column = std::move(out);
}

}  // namespace

auto parse_poison_injection(std::string_view text) -> std::optional<PoisonInjection> {
    PoisonInjection injection;
    std::size_t part = 0;
    while (!text.empty()) {
        const auto comma = text.find(',');
        const std::string_view token = text.substr(0, comma);
        text = comma == std::string_view::npos ? std::string_view{} : text.substr(comma + 1);
        if (part++ == 0) {
            const auto [end, error] =
                std::from_chars(token.data(), token.data() + token.size(), injection.seed);
            if (error != std::errc{} || end != token.data() + token.size()) {
                return std::nullopt;
            }
        } else if (token == "cells") {
            injection.scope = PoisonInjection::Scope::Cells;
        } else if (token == "columns") {
            injection.scope = PoisonInjection::Scope::Columns;
        } else if (token == "poison") {
            injection.mode = PoisonInjection::Mode::Poison;
        } else if (token == "null") {
            injection.mode = PoisonInjection::Mode::Null;
        } else if (token == "value") {
            injection.mode = PoisonInjection::Mode::Value;
        } else {
            return std::nullopt;
        }
    }
    return part == 0 ? std::nullopt : std::optional{injection};
}

auto poison_injection() -> const std::optional<PoisonInjection>& {
    return injection_slot();
}

void set_poison_injection(std::optional<PoisonInjection> injection) {
    injection_slot() = injection;
}

auto inject_source_poison(Table& table, std::string_view column, bool may_carry)
    -> std::optional<std::string> {
    const auto& injection = poison_injection();
    if (!injection.has_value()) {
        return std::nullopt;
    }
    const auto it = table.index.find(std::string(column));
    if (it == table.index.end()) {
        return std::nullopt;
    }
    const std::uint64_t base = mix(injection->seed ^ hash_name(column));
    if (injection->scope == PoisonInjection::Scope::Columns && base % 2 != 0) {
        return std::nullopt;  // half the columns, whole
    }
    ColumnEntry& entry = table.columns[it->second];
    const std::size_t rows = table.rows();
    const auto picked = [&](std::size_t row) {
        return injection->scope == PoisonInjection::Scope::Columns ||
               mix(base + row) % 5 == 0;  // a fifth of the cells
    };
    const bool has_substitute = std::holds_alternative<Column<std::int64_t>>(*entry.column) ||
                                std::holds_alternative<Column<double>>(*entry.column) ||
                                std::holds_alternative<Column<bool>>(*entry.column);
    PoisonSet poisoned;
    ValidityBitmap validity =
        entry.validity.has_value() ? *entry.validity : ValidityBitmap(rows, true);
    bool changed = false;
    for (std::size_t row = 0; row < rows; ++row) {
        if (!picked(row)) {
            continue;
        }
        changed = true;
        switch (injection->mode) {
            case PoisonInjection::Mode::Poison:
                validity.set(row, false);
                poisoned.rows.push_back(static_cast<std::uint32_t>(row));
                poisoned.sites.push_back(intern_panic_site("injected " + std::string(column) + "[" +
                                                           std::to_string(row) + "]"));
                break;
            case PoisonInjection::Mode::Null:
                validity.set(row, false);
                break;
            case PoisonInjection::Mode::Value:
                if (has_substitute) {
                    validity.set(row, true);
                }
                break;
        }
    }
    if (changed && injection->mode == PoisonInjection::Mode::Value) {
        // Another value where the column's type has one; its own elsewhere.
        std::visit(
            [&](auto& col) {
                using Col = std::decay_t<decltype(col)>;
                if constexpr (std::is_same_v<Col, Column<std::int64_t>> ||
                              std::is_same_v<Col, Column<double>> ||
                              std::is_same_v<Col, Column<bool>>) {
                    substitute(col, picked,
                               [&](std::size_t row) { return mix(base ^ (row * 0x9e37ULL)); });
                }
            },
            table.mutable_column(it->second));
    }
    if (!changed) {
        return std::nullopt;
    }
    if (!may_carry && !poisoned.rows.empty()) {
        return panic_error(panic_site(poisoned.sites.front()).message);
    }
    table.columns[it->second].validity =
        Nullness(std::move(validity), poison::make(std::move(poisoned)));
    return std::nullopt;
}

}  // namespace ibex::runtime
