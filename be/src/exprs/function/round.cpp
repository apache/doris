// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exprs/function/round.h"

#include <fast_float/fast_float.h>

#include <boost/multiprecision/cpp_int.hpp>
#include <charconv>

#include "exprs/function/simple_function_factory.h"

namespace doris {

namespace {

using RoundingInteger = boost::multiprecision::number<boost::multiprecision::cpp_int_backend<
        4096, 4096, boost::multiprecision::unsigned_magnitude, boost::multiprecision::unchecked,
        void>>;

const auto& rounding_powers_of_five() {
    // 5^323 needs 751 bits. Fixed storage avoids allocations in the row loop.
    static const auto powers = [] {
        std::array<boost::multiprecision::uint1024_t, 324> result;
        result[0] = 1;
        for (size_t i = 1; i < result.size(); ++i) {
            result[i] = result[i - 1] * 5;
        }
        return result;
    }();
    return powers;
}

void throw_floating_rounding_overflow() {
    throw Exception(ErrorCode::ARITHMETIC_OVERFLOW_ERRROR,
                    "Arithmetic overflow in floating rounding result");
}

template <typename T, typename Integer>
T round_floating_ratio(T value, Int32 precision, RoundingMode mode, TieBreakingMode ties,
                       const Integer& numerator, const Integer& denominator) {
    const Integer quotient = numerator / denominator;
    // Beyond this quotient, a decimal unit is smaller than half the inward ULP.
    // For example, rounding 47.5 to 20 places must preserve its exact bits.
    if (quotient >= (uint64_t(1) << (std::numeric_limits<T>::digits + 1))) {
        return value;
    }
    auto rounded = static_cast<uint64_t>(quotient);
    const Integer remainder = numerator - quotient * denominator;
    if (mode == RoundingMode::Round) {
        const Integer twice_remainder = remainder * 2;
        // Compare integers so scaling cannot turn a near tie into a tie.
        // round(3.051757812500016e-05, 20) has fraction .263..., not .5.
        rounded +=
                twice_remainder > denominator || (twice_remainder == denominator &&
                                                  (ties == TieBreakingMode::Auto || (rounded & 1)));
    } else if (remainder != 0) {
        rounded += (mode == RoundingMode::Ceil && value > 0) ||
                   (mode == RoundingMode::Floor && value < 0);
    }

    // Convert the exact decimal multiple once. fast_float supports both FLOAT
    // and DOUBLE and rounds directly to the target type, including subnormals.
    char buffer[32];
    auto* end = std::to_chars(buffer, buffer + sizeof(buffer), rounded).ptr;
    *end++ = 'e';
    end = std::to_chars(end, buffer + sizeof(buffer), -precision).ptr;
    T result;
    const auto parsed = fast_float::from_chars(buffer, end, result);
    DCHECK(parsed.ptr == end);
    // A true overflow, e.g. ceil(1.7e308, -308), must still fail.
    if (!std::isfinite(result)) {
        throw_floating_rounding_overflow();
    }
    return std::copysign(result, value);
}

template <typename T>
T round_floating_impl(T value, Int32 precision, RoundingMode mode, TieBreakingMode ties) {
    constexpr int unchanged_precision =
            std::numeric_limits<T>::max_digits10 - std::numeric_limits<T>::min_exponent10;
    // At 324 DOUBLE places (46 FLOAT places), even the smallest input is unchanged.
    // Preserve nonfinite inputs and the sign of zero without forming a ratio.
    if (precision >= unchanged_precision || !std::isfinite(value) || value == 0) {
        return value;
    }
    // 10^309 exceeds twice DOUBLE_MAX (10^39 likewise exceeds twice FLOAT_MAX).
    // Nearest/truncation returns zero; rounding away from zero cannot be represented.
    if (precision < -std::numeric_limits<T>::max_exponent10) {
        if ((mode == RoundingMode::Ceil && value > 0) ||
            (mode == RoundingMode::Floor && value < 0)) {
            throw_floating_rounding_overflow();
        }
        return std::copysign(T(0), value);
    }

    int exponent;
    const auto fraction = std::frexp(std::abs(value), &exponent);
    // 10^-p < 2^(-3p) for p > 0; 10^-p < 2^(-4p) for p < 0.
    // This conservative integer bound skips exact arithmetic when the unit is
    // below half the inward spacing, without first rounding a decimal factor.
    const int unit_exponent = precision > 0 ? -3 * precision : -4 * precision;
    if (unit_exponent <= exponent - std::numeric_limits<T>::digits - 2) {
        return value;
    }
    const auto significand =
            static_cast<uint64_t>(std::ldexp(fraction, std::numeric_limits<T>::digits));
    exponent += precision - std::numeric_limits<T>::digits;
    // value * 10^precision = significand * 5^precision * 2^exponent.
    // The full DOUBLE range needs fewer than 2200 bits, including 10^308
    // divided by the smallest subnormal. This path is independent of long double.
    RoundingInteger numerator = significand;
    RoundingInteger denominator = 1;
    (precision >= 0 ? numerator : denominator) *= rounding_powers_of_five()[std::abs(precision)];
    (exponent >= 0 ? numerator : denominator) <<= std::abs(exponent);
    return round_floating_ratio(value, precision, mode, ties, numerator, denominator);
}

} // namespace

float round_floating(float value, Int32 precision, RoundingMode mode, TieBreakingMode ties) {
    return round_floating_impl(value, precision, mode, ties);
}

double round_floating(double value, Int32 precision, RoundingMode mode, TieBreakingMode ties) {
    return round_floating_impl(value, precision, mode, ties);
}

// We split round funcs from register_function_math() in math.cpp to here,
// so that to speed up compile time and make code more readable.
void register_function_round(SimpleFunctionFactory& factory) {
#define REGISTER_ROUND_FUNCTIONS(IMPL)                                                           \
    factory.register_function<                                                                   \
            FunctionRounding<IMPL<TruncateName>, RoundingMode::Trunc, TieBreakingMode::Auto>>(); \
    factory.register_function<                                                                   \
            FunctionRounding<IMPL<FloorName>, RoundingMode::Floor, TieBreakingMode::Auto>>();    \
    factory.register_function<                                                                   \
            FunctionRounding<IMPL<RoundName>, RoundingMode::Round, TieBreakingMode::Auto>>();    \
    factory.register_function<                                                                   \
            FunctionRounding<IMPL<CeilName>, RoundingMode::Ceil, TieBreakingMode::Auto>>();      \
    factory.register_function<FunctionRounding<IMPL<RoundBankersName>, RoundingMode::Round,      \
                                               TieBreakingMode::Bankers>>();
    REGISTER_ROUND_FUNCTIONS(DoubleRoundOneImpl)
    REGISTER_ROUND_FUNCTIONS(DoubleRoundTwoImpl)
#undef REGISTER_ROUND_FUNCTIONS

#define REGISTER_ROUND_FUNCTIONS_IMPL(IMPL, TYPE)                                                 \
    factory.register_function<FunctionRounding<IMPL<TruncateName, TYPE>, RoundingMode::Trunc,     \
                                               TieBreakingMode::Auto>>();                         \
    factory.register_function<FunctionRounding<IMPL<FloorName, TYPE>, RoundingMode::Floor,        \
                                               TieBreakingMode::Auto>>();                         \
    factory.register_function<FunctionRounding<IMPL<RoundName, TYPE>, RoundingMode::Round,        \
                                               TieBreakingMode::Auto>>();                         \
    factory.register_function<                                                                    \
            FunctionRounding<IMPL<CeilName, TYPE>, RoundingMode::Ceil, TieBreakingMode::Auto>>(); \
    factory.register_function<FunctionRounding<IMPL<RoundBankersName, TYPE>, RoundingMode::Round, \
                                               TieBreakingMode::Bankers>>();

#define REGISTER_ROUND_FUNCTIONS(IMPL)                    \
    REGISTER_ROUND_FUNCTIONS_IMPL(IMPL, TYPE_DECIMAL32)   \
    REGISTER_ROUND_FUNCTIONS_IMPL(IMPL, TYPE_DECIMAL64)   \
    REGISTER_ROUND_FUNCTIONS_IMPL(IMPL, TYPE_DECIMAL128I) \
    REGISTER_ROUND_FUNCTIONS_IMPL(IMPL, TYPE_DECIMAL256)
    REGISTER_ROUND_FUNCTIONS(DecimalRoundOneImpl)
    REGISTER_ROUND_FUNCTIONS(DecimalRoundTwoImpl)
#undef REGISTER_ROUND_FUNCTIONS
#undef REGISTER_ROUND_FUNCTIONS_IMPL

    factory.register_alias("ceil", "dceil");
    factory.register_alias("ceil", "ceiling");
    factory.register_alias("floor", "dfloor");
    factory.register_alias("round", "dround");
}

} // namespace doris
