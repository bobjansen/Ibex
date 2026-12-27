// SPDX-License-Identifier: Apache-2.0
// Copyright (C) 2026 Bob Jansen

#include "numeric_math.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>

#ifdef __AVX2__
#include <immintrin.h>
#endif

namespace ibex::runtime {

namespace {

constexpr std::array<std::pair<std::string_view, UnaryMath>, 20> kUnaryMathNames = {{
    {"sqrt", UnaryMath::Sqrt},   {"log", UnaryMath::Log},     {"exp", UnaryMath::Exp},
    {"log2", UnaryMath::Log2},   {"log10", UnaryMath::Log10}, {"log1p", UnaryMath::Log1p},
    {"expm1", UnaryMath::Expm1}, {"sin", UnaryMath::Sin},     {"cos", UnaryMath::Cos},
    {"tan", UnaryMath::Tan},     {"asin", UnaryMath::Asin},   {"acos", UnaryMath::Acos},
    {"atan", UnaryMath::Atan},   {"sinh", UnaryMath::Sinh},   {"cosh", UnaryMath::Cosh},
    {"tanh", UnaryMath::Tanh},   {"abs", UnaryMath::Abs},     {"floor", UnaryMath::Floor},
    {"ceil", UnaryMath::Ceil},   {"trunc", UnaryMath::Trunc},
}};

// The scalar libm function: the whole kernel on a build without libmvec, and
// the exact kernels (sqrt is correctly rounded; abs/floor/ceil/trunc are exact)
// everywhere.
auto scalar_unary_math(UnaryMath fn, double x) -> double {
    switch (fn) {
        case UnaryMath::Sqrt:
            return std::sqrt(x);
        case UnaryMath::Log:
            return std::log(x);
        case UnaryMath::Exp:
            return std::exp(x);
        case UnaryMath::Log2:
            return std::log2(x);
        case UnaryMath::Log10:
            return std::log10(x);
        case UnaryMath::Log1p:
            return std::log1p(x);
        case UnaryMath::Expm1:
            return std::expm1(x);
        case UnaryMath::Sin:
            return std::sin(x);
        case UnaryMath::Cos:
            return std::cos(x);
        case UnaryMath::Tan:
            return std::tan(x);
        case UnaryMath::Asin:
            return std::asin(x);
        case UnaryMath::Acos:
            return std::acos(x);
        case UnaryMath::Atan:
            return std::atan(x);
        case UnaryMath::Sinh:
            return std::sinh(x);
        case UnaryMath::Cosh:
            return std::cosh(x);
        case UnaryMath::Tanh:
            return std::tanh(x);
        case UnaryMath::Abs:
            return std::fabs(x);
        case UnaryMath::Floor:
            return std::floor(x);
        case UnaryMath::Ceil:
            return std::ceil(x);
        case UnaryMath::Trunc:
            return std::trunc(x);
    }
    return x;  // exhaustive switch; keeps strict compilers aware.
}

// One loop per kernel, chosen outside it: a lambda the compiler can inline,
// so floor/ceil/trunc become vroundpd and abs a mask.
template <typename Kernel>
void map_rows(const double* src, double* dst, std::size_t n, Kernel kernel) {
    for (std::size_t i = 0; i < n; ++i) {
        dst[i] = kernel(src[i]);
    }
}

}  // namespace

// Vectorised transcendentals via libmvec, the same mechanism zorro uses for the
// RNG normal/exponential paths: 4-wide AVX2, ~5-10x scalar libm.
#if defined(__AVX2__) && defined(ZORRO_USE_LIBMVEC)
// glibc AVX2 packed-double symbols (one arg).
// NOLINTBEGIN(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp) — these
// are glibc's fixed vector-ABI symbol names; the spelling is not ours to choose.
extern "C" {
__m256d _ZGVdN4v_log(__m256d) noexcept;
__m256d _ZGVdN4v_exp(__m256d) noexcept;
__m256d _ZGVdN4v_sin(__m256d) noexcept;
__m256d _ZGVdN4v_cos(__m256d) noexcept;
// Added in glibc 2.35 (src/runtime/CMakeLists.txt probes for them).
#ifdef IBEX_LIBMVEC_GLIBC_2_35
__m256d _ZGVdN4v_log2(__m256d) noexcept;
__m256d _ZGVdN4v_log10(__m256d) noexcept;
__m256d _ZGVdN4v_tan(__m256d) noexcept;
__m256d _ZGVdN4v_asin(__m256d) noexcept;
__m256d _ZGVdN4v_acos(__m256d) noexcept;
__m256d _ZGVdN4v_atan(__m256d) noexcept;
__m256d _ZGVdN4v_sinh(__m256d) noexcept;
__m256d _ZGVdN4v_cosh(__m256d) noexcept;
__m256d _ZGVdN4v_tanh(__m256d) noexcept;
#endif
}
// NOLINTEND(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)

namespace {

using VectorKernel = __m256d (*)(__m256d) noexcept;

auto vector_kernel(UnaryMath fn) -> VectorKernel {
    switch (fn) {
        case UnaryMath::Log:
            return _ZGVdN4v_log;
        case UnaryMath::Exp:
            return _ZGVdN4v_exp;
        case UnaryMath::Sin:
            return _ZGVdN4v_sin;
        case UnaryMath::Cos:
            return _ZGVdN4v_cos;
#ifdef IBEX_LIBMVEC_GLIBC_2_35
        case UnaryMath::Log2:
            return _ZGVdN4v_log2;
        case UnaryMath::Log10:
            return _ZGVdN4v_log10;
        case UnaryMath::Tan:
            return _ZGVdN4v_tan;
        case UnaryMath::Asin:
            return _ZGVdN4v_asin;
        case UnaryMath::Acos:
            return _ZGVdN4v_acos;
        case UnaryMath::Atan:
            return _ZGVdN4v_atan;
        case UnaryMath::Sinh:
            return _ZGVdN4v_sinh;
        case UnaryMath::Cosh:
            return _ZGVdN4v_cosh;
        case UnaryMath::Tanh:
            return _ZGVdN4v_tanh;
#endif
        default:
            return nullptr;
    }
}

// libmvec is not bit-identical to scalar libm, so the tail is padded into one
// more vector call rather than finished with the scalar function: every row
// gets the vector kernel's answer wherever it sits in a range.
void apply_vector_kernel(VectorKernel kernel, const double* src, double* dst, std::size_t n) {
    std::size_t i = 0;
    for (; i + 4 <= n; i += 4) {
        _mm256_storeu_pd(dst + i, kernel(_mm256_loadu_pd(src + i)));
    }
    if (i < n) {
        alignas(32) std::array<double, 4> lanes{};
        for (std::size_t j = i; j < n; ++j) {
            lanes[j - i] = src[j];
        }
        _mm256_store_pd(lanes.data(), kernel(_mm256_load_pd(lanes.data())));
        for (std::size_t j = i; j < n; ++j) {
            dst[j] = lanes[j - i];
        }
    }
}

}  // namespace

auto apply_unary_math(UnaryMath fn, double value) -> double {
    if (const VectorKernel kernel = vector_kernel(fn); kernel != nullptr) {
        double out = 0.0;
        apply_vector_kernel(kernel, &value, &out, 1);
        return out;
    }
    return scalar_unary_math(fn, value);
}
#else
namespace {

using VectorKernel = void*;

auto vector_kernel(UnaryMath /*fn*/) -> VectorKernel {
    return nullptr;
}

void apply_vector_kernel(VectorKernel /*kernel*/, const double* /*src*/, double* /*dst*/,
                         std::size_t /*n*/) {}

}  // namespace

auto apply_unary_math(UnaryMath fn, double value) -> double {
    return scalar_unary_math(fn, value);
}
#endif

auto lookup_unary_math(std::string_view name) -> std::optional<UnaryMath> {
    for (const auto& [spelling, fn] : kUnaryMathNames) {
        if (spelling == name) {
            return fn;
        }
    }
    return std::nullopt;
}

auto unary_math_is_type_preserving(UnaryMath fn) -> bool {
    return fn == UnaryMath::Abs || fn == UnaryMath::Floor || fn == UnaryMath::Ceil ||
           fn == UnaryMath::Trunc;
}

void apply_unary_math(UnaryMath fn, const double* src, double* dst, std::size_t n) {
    switch (fn) {
        case UnaryMath::Abs:
            map_rows(src, dst, n, [](double x) { return std::fabs(x); });
            return;
        case UnaryMath::Floor:
            map_rows(src, dst, n, [](double x) { return std::floor(x); });
            return;
        case UnaryMath::Ceil:
            map_rows(src, dst, n, [](double x) { return std::ceil(x); });
            return;
        case UnaryMath::Trunc:
            map_rows(src, dst, n, [](double x) { return std::trunc(x); });
            return;
        case UnaryMath::Sqrt: {
            // std::sqrt sets errno on a negative argument, so without
            // -fno-math-errno the auto-vectorizer keeps the loop on scalar
            // vsqrtsd plus an errno branch. The packed form is bit-identical
            // for every input; only errno differs, which ibex never reads.
            std::size_t i = 0;
#ifdef __AVX2__
            for (; i + 4 <= n; i += 4) {
                _mm256_storeu_pd(dst + i, _mm256_sqrt_pd(_mm256_loadu_pd(src + i)));
            }
#endif
            for (; i < n; ++i) {
                dst[i] = std::sqrt(src[i]);
            }
            return;
        }
        default:
            break;
    }
    if (const VectorKernel kernel = vector_kernel(fn); kernel != nullptr) {
        apply_vector_kernel(kernel, src, dst, n);
        return;
    }
    for (std::size_t i = 0; i < n; ++i) {
        dst[i] = scalar_unary_math(fn, src[i]);
    }
}

namespace {

/// 10^exponent for a whole exponent >= 0. The first 23 are exact.
auto power_of_ten(int exponent) -> double {
    constexpr std::array<double, 23> kExact{1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
                                            1e8,  1e9,  1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
                                            1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
    return static_cast<std::size_t>(exponent) < kExact.size()
               ? kExact[static_cast<std::size_t>(exponent)]
               : std::pow(10.0, exponent);
}

/// `x` with `digits` decimals, or for a negative count rounded to tens and up.
/// Of the two such numbers around `x`, as doubles, it is the nearer one, so
/// 0.15 gives 0.1: it lies below the middle. A tie goes to the even digit.
auto round_digits(double x, double digits) -> double {
    if (std::isnan(digits)) {
        return digits;
    }
    if (!std::isfinite(x) || x == 0.0 || digits > 323.0) {
        return x;
    }
    if (digits < -308.0) {
        return std::copysign(0.0, x);
    }
    const int places = static_cast<int>(std::floor(digits + 0.5));
    if (places == 0) {
        return std::nearbyint(x);
    }
    const double size = std::fabs(x);
    // A double holds 15 digits, so with that many asked for `x` is rounded.
    constexpr double kLog10Of2 = 0.301029995663981195;
    if (places > 0 && places + ((std::logb(size) + 0.5) * kLog10Of2) > 15.0) {
        return x;
    }
    const double power = power_of_ten(std::abs(places));
    const double scaled = places > 0 ? size * power : size / power;
    const double below = std::floor(scaled);
    const double above = std::ceil(scaled);
    const double low = places > 0 ? below / power : below * power;
    const double high = places > 0 ? above / power : above * power;
    const double to_low = size - low;
    const double to_high = high - size;
    const bool down = to_low < to_high || (to_low == to_high && std::fmod(below, 2.0) == 0.0);
    return std::copysign(down ? low : high, x);
}

/// `x` with `digits` significant digits, at least one. More than 22 change
/// nothing.
auto round_significant(double x, double digits) -> double {
    if (std::isnan(digits)) {
        return digits;
    }
    if (!std::isfinite(x) || x == 0.0 || digits > 22.0) {
        return x;
    }
    const int kept = digits < 1.0 ? 1 : static_cast<int>(std::nearbyint(digits));
    const double size = std::fabs(x);
    const int places = kept - 1 - static_cast<int>(std::floor(std::log10(size)));
    double out = 0.0;
    if (places > 0) {
        // In two steps where the power itself would not fit.
        constexpr int kMaxPower = 308;
        const double power = power_of_ten(std::min(places, kMaxPower));
        const double rest = power_of_ten(std::max(places - kMaxPower, 0));
        out = std::nearbyint(size * power * rest) / power / rest;
    } else {
        const double power = power_of_ten(-places);
        out = std::nearbyint(size / power) * power;
    }
    return std::copysign(out, x);
}

}  // namespace

auto lookup_binary_math(std::string_view name) -> std::optional<BinaryMath> {
    if (name == "pow") {
        return BinaryMath::Pow;
    }
    if (name == "atan2") {
        return BinaryMath::Atan2;
    }
    if (name == "round_digits") {
        return BinaryMath::RoundDigits;
    }
    if (name == "round_significant") {
        return BinaryMath::RoundSignificant;
    }
    return std::nullopt;
}

auto apply_binary_math(BinaryMath fn, double x, double y) -> double {
    switch (fn) {
        case BinaryMath::Pow:
            if (y == 2.0) {
                return x * x;
            }
            // The sign of a zero does not count, and an infinite base is no
            // exception to the rule for negative ones.
            if (x == 0.0) {
                return std::pow(0.0, y);
            }
            if (x < 0.0 && (!std::isfinite(y) || y != std::floor(y))) {
                return std::numeric_limits<double>::quiet_NaN();
            }
            return std::pow(x, y);
        case BinaryMath::Atan2:
            return std::atan2(x, y);
        case BinaryMath::RoundDigits:
            return round_digits(x, y);
        case BinaryMath::RoundSignificant:
            return round_significant(x, y);
    }
    return x;  // exhaustive switch; keeps strict compilers aware.
}

void apply_binary_math(BinaryMath fn, const double* x, const double* y, double* dst,
                       std::size_t n) {
    for (std::size_t i = 0; i < n; ++i) {
        dst[i] = apply_binary_math(fn, x[i], y[i]);
    }
}

}  // namespace ibex::runtime
