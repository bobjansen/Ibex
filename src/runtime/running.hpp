// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <type_traits>

namespace ibex::runtime {

/// The running reductions: each row's value reduces the rows up to it.
enum class Running : std::uint8_t { Sum, Product, Max, Min };

[[nodiscard]] constexpr auto running_reduction(std::string_view callee) -> std::optional<Running> {
    if (callee == "cumsum") {
        return Running::Sum;
    }
    if (callee == "cumprod") {
        return Running::Product;
    }
    if (callee == "cummax") {
        return Running::Max;
    }
    if (callee == "cummin") {
        return Running::Min;
    }
    return std::nullopt;
}

/// The reduction of the values taken so far. As in the aggregates of the same
/// name, a maximum or minimum is NaN only while there has been nothing else.
template <Running Kind, typename T>
class RunningValue {
   public:
    auto take(T next) noexcept -> T {
        if constexpr (Kind == Running::Sum) {
            value_ += next;
        } else if constexpr (Kind == Running::Product) {
            value_ *= next;
        } else {
            bool replace = !any_ || (Kind == Running::Max ? value_ < next : next < value_);
            if constexpr (std::is_floating_point_v<T>) {
                replace = replace || value_ != value_;
            }
            value_ = replace ? next : value_;
            any_ = true;
        }
        return value_;
    }

   private:
    T value_ = [] {
        if constexpr (Kind == Running::Product) {
            return T{1};
        } else {
            return T{};
        }
    }();
    bool any_ = false;
};

/// Writes the running reduction of `in` over the rows `row_at(0)` up to
/// `row_at(count - 1)`. A row for which `valid` is false, a null, takes no part,
/// and its own output is T{}.
template <Running Kind, typename T, typename In, typename RowAt, typename Valid>
void run_reduction(const In& in, T* out, std::size_t count, const RowAt& row_at,
                   const Valid& valid) {
    RunningValue<Kind, T> running;
    for (std::size_t i = 0; i < count; ++i) {
        const std::size_t row = row_at(i);
        out[row] = valid(row) ? running.take(in[row]) : T{};
    }
}

}  // namespace ibex::runtime
