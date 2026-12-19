// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#pragma once

#include <cstdint>
#include <limits>
#include <optional>
#include <type_traits>

namespace ibex::runtime {

// Integer division / modulo guarded against the two cases that are undefined
// behaviour in C++ (and trap with SIGFPE on x86): division by zero, and the
// INT_MIN / -1 overflow that a bare `b == 0` check misses: `INT_MIN / -1 ==
// INT_MIN` (the two's-complement wrap) and `INT_MIN % -1 == 0`. A zero divisor
// gives 0 here only as the placeholder under a null: Ibex's `x % 0` is null
// (SPEC.md Section 3, Arithmetic Type Rules), and each evaluator clears the row's
// validity itself, which a value-returning helper cannot.
//
// Single source of truth for guarded integer division: the vectorized
// (`arith_into`), scalar-broadcast (`apply_int_op`), and fused numeric
// evaluators all route through here so they cannot disagree. Float
// division is total (IEEE inf/nan, no trap) and is never routed through these.
template <typename T>
constexpr auto safe_idiv(T a, T b) noexcept -> T {
    static_assert(std::is_integral_v<T>, "safe_idiv is for integer types only");
    if (b == 0) {
        return T{0};
    }
    if constexpr (std::is_signed_v<T>) {
        if (b == T{-1} && a == std::numeric_limits<T>::min()) {
            return std::numeric_limits<T>::min();
        }
    }
    return a / b;
}

template <typename T>
constexpr auto safe_imod(T a, T b) noexcept -> T {
    static_assert(std::is_integral_v<T>, "safe_imod is for integer types only");
    if (b == 0) {
        return T{0};
    }
    if constexpr (std::is_signed_v<T>) {
        if (b == T{-1} && a == std::numeric_limits<T>::min()) {
            return T{0};
        }
    }
    return a % b;
}

/// Floor division and remainder: Python's and Polars' `//` and `%`, where the
/// quotient rounds toward minus infinity and a remainder takes the divisor's
/// sign. Derived from the truncated pair, which one hardware division yields
/// together: when the remainder is non-zero and its sign differs from the
/// divisor's (`(r ^ b) < 0`), the quotient steps down by one and the remainder
/// over by `b`. The two then have opposite signs, so `r + b` cannot overflow.
/// Zero divisors and INT_MIN / -1 follow `safe_idiv` / `safe_imod`.
template <typename T>
constexpr auto safe_ifloordiv(T a, T b) noexcept -> T {
    static_assert(std::is_integral_v<T> && std::is_signed_v<T>,
                  "safe_ifloordiv is for signed integers");
    if (b == 0) {
        return T{0};
    }
    if (b == T{-1} && a == std::numeric_limits<T>::min()) {
        return std::numeric_limits<T>::min();
    }
    const T q = a / b;
    const T r = a % b;
    return static_cast<T>(q - static_cast<T>((r != 0) & ((r ^ b) < 0)));
}

template <typename T>
constexpr auto safe_ifloormod(T a, T b) noexcept -> T {
    static_assert(std::is_integral_v<T> && std::is_signed_v<T>,
                  "safe_ifloormod is for signed integers");
    if (b == 0 || (b == T{-1} && a == std::numeric_limits<T>::min())) {
        return T{0};
    }
    const T r = a % b;
    const T adjust = static_cast<T>(-static_cast<T>((r != 0) & ((r ^ b) < 0)));
    return static_cast<T>(r + (b & adjust));
}

/// |a|, total: the minimum of a signed type, which has no positive
/// counterpart, wraps to itself rather than being undefined (`std::abs`).
template <typename T>
constexpr auto safe_iabs(T a) noexcept -> T {
    static_assert(std::is_integral_v<T>, "safe_iabs is for integer types only");
    if constexpr (std::is_signed_v<T>) {
        using U = std::make_unsigned_t<T>;
        return a < 0 ? static_cast<T>(U{0} - static_cast<U>(a)) : a;
    } else {
        return a;
    }
}

// Int64 arithmetic that wraps in two's complement instead of overflowing, and a
// multiplication that reports overflow. Used in place of the GCC/Clang overflow
// builtins, which MSVC does not have.
constexpr auto wrapping_iadd(std::int64_t a, std::int64_t b) noexcept -> std::int64_t {
    return static_cast<std::int64_t>(static_cast<std::uint64_t>(a) + static_cast<std::uint64_t>(b));
}

constexpr auto wrapping_isub(std::int64_t a, std::int64_t b) noexcept -> std::int64_t {
    return static_cast<std::int64_t>(static_cast<std::uint64_t>(a) - static_cast<std::uint64_t>(b));
}

constexpr auto wrapping_imul(std::int64_t a, std::int64_t b) noexcept -> std::int64_t {
    return static_cast<std::int64_t>(static_cast<std::uint64_t>(a) * static_cast<std::uint64_t>(b));
}

/// `value * scale` for a positive `scale`, or nothing if it does not fit.
constexpr auto checked_scale(std::int64_t value, std::int64_t scale) noexcept
    -> std::optional<std::int64_t> {
    if (value > std::numeric_limits<std::int64_t>::max() / scale ||
        value < std::numeric_limits<std::int64_t>::min() / scale) {
        return std::nullopt;
    }
    return value * scale;
}

}  // namespace ibex::runtime
