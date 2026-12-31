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

#include <array>
#include <bit>
#include <cfenv>
#include <climits>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <numbers>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/types.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"
#include "testutil/any_type.h"
#include "testutil/column_helper.h"
#include "util/defer_op.h"

namespace doris {

using namespace ut_type;

// These functions call libm. Its results other than sqrt's are within about one ulp of the exact
// value, and the last bit differs between implementations (glibc on x86_64 and on aarch64,
// Apple's libm; none of them rounds correctly everywhere): accept one ulp from the expected value.
// Exact operations (sqrt, abs, floor, the squares in pow_square_*) keep the exact comparison.
constexpr int kLibmMaxUlps = 1;

Status check_libm_function(const std::string& func_name, const InputTypeSet& input_types,
                           const DataSet& data_set) {
    return check_function<DataTypeFloat64, true>(func_name, input_types, data_set, -1, -1, false,
                                                 false, false, kLibmMaxUlps);
}

TEST(MathFunctionTest, acos_test) {
    std::string func_name = "acos"; //[-1,1] -->[0,pi]

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {
            {{-1.0}, std::numbers::pi},
            {{0.0}, M_PI / 2},
            {{0.5}, 1.0471975511965979},
            {{3.14}, Null()},
            {{Null()}, Null()},
            {{std::numeric_limits<double>::quiet_NaN()}, std::numeric_limits<double>::quiet_NaN()},
            {{1.0}, 0.0}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, acosh_test) {
    std::string func_name = "acosh"; // acosh(x) = ln(x + sqrt(x^2 - 1)), x ∈ [1, +∞)

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{1.0}, 0.0},
                        {{2.0}, 1.3169578969248166},
                        {{3.0}, 1.7627471740390861},
                        {{10.0}, 2.9932228461263808},
                        {{100.0}, 5.298292365610484}};

    static_cast<void>(check_function_all_arg_comb<DataTypeFloat64, true>(func_name, input_types,
                                                                         data_set, kLibmMaxUlps));
}

TEST(MathFunctionTest, asin_test) {
    std::string func_name = "asin"; //[-1,1] -->[-pi_2, pi_2]

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {
            {{-1.0}, -M_PI / 2}, {{0.0}, 0.0}, {{0.5}, 0.52359877559829893}, {{1.0}, M_PI / 2}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, asinh_test) {
    std::string func_name = "asinh"; // asinh(x) = ln(x + sqrt(x^2 + 1)), x ∈ (-∞, +∞)

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{0.0}, 0.0},
                        {{1.0}, 0.8813735870195430},
                        {{-1.0}, -0.8813735870195430},
                        {{2.0}, 1.4436354751788103},
                        {{-2.0}, -1.4436354751788103}};

    static_cast<void>(check_function_all_arg_comb<DataTypeFloat64, true>(func_name, input_types,
                                                                         data_set, kLibmMaxUlps));
}

TEST(MathFunctionTest, atan_test) {
    std::string func_name = "atan"; //[-,+] -->(pi_2,pi_2)

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{-1.0}, -0.78539816339744828},
                        {{0.0}, 0.0},
                        {{0.5}, 0.46364760900080609},
                        {{1.0}, 0.78539816339744828}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, atan_null_payload_test) {
    auto type = make_nullable(std::make_shared<DataTypeFloat64>());
    auto values = ColumnHelper::create_nullable_column<DataTypeFloat64>({1.0, -7.0}, {0, 1});
    Block block;
    block.insert({values, type, "y"});
    auto func = SimpleFunctionFactory::instance().get_function(
            "atan", block.get_columns_with_type_and_name(), type);
    ASSERT_NE(func, nullptr);
    block.insert({nullptr, type, "result"});
    ASSERT_TRUE(func->execute(nullptr, block, {0}, 1, block.rows()).ok());
    const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& out = assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
    EXPECT_FALSE(res.is_null_at(0));
    EXPECT_NEAR(out[0], std::atan(1.0), 1e-15);
    EXPECT_TRUE(res.is_null_at(1));
    EXPECT_DOUBLE_EQ(out[1], 0.0);
    EXPECT_EQ(res.get_null_map_column_ptr().get(),
              block.get_by_position(0).get_nullable_null_map_column().get());
}

TEST(MathFunctionTest, atanh_test) {
    std::string func_name = "atanh"; // atanh(x) = 0.5 * ln((1 + x) / (1 - x)), x ∈ (-1, 1)

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{0.0}, 0.0},
                        {{0.5}, 0.5493061443340548},
                        {{-0.5}, -0.5493061443340548},
                        {{0.9}, 1.4722194895832204},
                        {{-0.9}, -1.4722194895832204}};

    static_cast<void>(check_function_all_arg_comb<DataTypeFloat64, true>(func_name, input_types,
                                                                         data_set, kLibmMaxUlps));
}

TEST(MathFunctionTest, cos_test) {
    std::string func_name = "cos";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{-1.0}, 0.54030230586813977},
                        {{0.0}, 1.0},
                        {{0.5}, 0.87758256189037276},
                        {{M_PI}, -1.0},
                        {{1.0}, 0.54030230586813977}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, sin_test) {
    std::string func_name = "sin";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{-1.0}, -0.8414709848078965},
                        {{0.0}, 0.0},
                        {{0.5}, 0.479425538604203},
                        {{M_PI / 2}, 1.0},
                        {{1.0}, 0.8414709848078965}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, sinh_test) {
    std::string func_name = "sinh"; // sinh(x) = (e^x - e^(-x)) / 2, x ∈ (-∞, +∞)

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{0.0}, 0.0},
                        {{1.0}, 1.1752011936438014},
                        {{-1.0}, -1.1752011936438014},
                        {{2.0}, 3.626860407847019},
                        {{-2.0}, -3.626860407847019}};

    static_cast<void>(check_function_all_arg_comb<DataTypeFloat64, true>(func_name, input_types,
                                                                         data_set, kLibmMaxUlps));
}

TEST(MathFunctionTest, sqrt_test) {
    std::string func_name = "sqrt"; //sqrt(x) x>=0

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {
            {{-1.0}, Null()},
            {{Null()}, Null()},
            {{std::numeric_limits<double>::quiet_NaN()}, std::numeric_limits<double>::quiet_NaN()},
            {{0.0}, 0.0},
            {{2.0}, std::numbers::sqrt2},
            {{9.0}, 3.0},
            {{1000.0}, 31.622776601683793}};

    static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, cbrt_test) {
    std::string func_name = "cbrt";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {
            {{0.0}, 0.0}, {{2.0}, 1.2599210498948734}, {{8.0}, 2.0}, {{-1000.0}, -10.0}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, gamma_test) {
    std::string func_name = "gamma"; // gamma(x): x > 0, and a negative non-integer x

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};
    // Gamma(n) is (n - 1)! for a positive integer n, but std::tgamma does not return every
    // factorial exactly: 5 comes back as 24.000000000000004, so the expectation carries the ulp
    // the implementation actually produces rather than the mathematical integer. Gamma(0.5) is
    // sqrt(pi) and the half-integer rows are its multiples (sqrt(pi)/2 at 1.5, 3*sqrt(pi)/4 at
    // 2.5); the values at -0.5, -1.5 and -2.5 come from the reflection formula. 0 (negative
    // zero included) and the negative integers are poles, so they are domain errors and come
    // back as NULL, and a NULL input stays NULL.
    DataSet data_set = {{{1.0}, 1.0},
                        {{2.0}, 1.0},
                        {{3.0}, 2.0},
                        {{4.0}, 6.0},
                        {{5.0}, 24.000000000000004},
                        {{10.0}, 362880.00000000047},
                        {{0.5}, 1.7724538509055161},
                        {{1.5}, 0.88622692545275805},
                        {{2.5}, 1.329340388179137},
                        {{-0.5}, -3.5449077018110318},
                        {{-1.5}, 2.3632718012073544},
                        {{-2.5}, -0.94530872048294179},
                        {{0.0}, Null()},
                        {{-0.0}, Null()},
                        {{-1.0}, Null()},
                        {{-2.0}, Null()},
                        {{-3.0}, Null()},
                        {{-10.0}, Null()},
                        {{Null()}, Null()}};

    static_cast<void>(
            check_function_all_arg_comb<DataTypeFloat64, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, cot_test) {
    std::string func_name = "cot";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{1.0}, 0.6420926159343306}, {{M_PI / 4}, 1.0000000000000002}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, sec_test) {
    std::string func_name = "sec";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{1.0}, 1.8508157176809255}, {{1000.0}, 1.7781600385912715}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, cosec_test) {
    std::string func_name = "csc";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {
            {{1.0}, 1.1883951057781212}, {{2.0}, 1.0997501702946164}, {{1000.0}, 1.20936599707935}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, tan_test) {
    std::string func_name = "tan"; //tan(x)

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{0.0}, 0.0},
                        {{2.0}, -2.1850398632615189},
                        {{-1.0}, -1.5574077246549023},
                        {{1000.0}, 1.4703241557027185}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, exp_test) {
    std::string func_name = "exp";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{-1.0}, 0.36787944117144233},
                        {{0.0}, 1.0},
                        {{0.5}, 1.6487212707001282},
                        {{-800.0}, 0.0},
                        {{1.0}, 2.7182818284590451}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, ln_test) {
    std::string func_name = "ln"; // ln(x) x>0

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{1.0}, 0.0},
                        {{0.5}, -0.69314718055994529},
                        {{-2.0}, Null()},
                        {{100.0}, 4.6051701859880918},
                        {{1000.0}, 6.9077552789821368}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, log2_test) {
    std::string func_name = "log2"; // log2(x) x>0

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{1.0}, 0.0},
                        {{0.5}, -1.0},
                        {{100.0}, 6.6438561897747244},
                        {{1000.0}, 9.965784284662087},
                        {{-1.0}, Null()}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, log10_test) {
    std::string func_name = "log10"; // log10(x) x>0

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{1.0}, 0.0},
                        {{0.5}, -0.3010299956639812},
                        {{100.0}, 2.0},
                        {{-1.0}, Null()},
                        {{1000.0}, 3.0}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, log_test) {
    std::string func_name = "log"; // log(x,y) x>0 y>0

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {
            {{10.0, 1.0}, 0.0},    {{10.0, 100.0}, 2.0},  {{0.1, 5.0}, -0.69897000433601886},
            {{-2.0, 5.0}, Null()}, {{2.0, -5.0}, Null()}, {{2.0, 0.5}, -1.0}};

    static_cast<void>(check_libm_function(func_name, input_types, data_set));
}

TEST(MathFunctionTest, pow_test) {
    const InputTypeSet input_types = {TYPE_DOUBLE, TYPE_DOUBLE};
    const double inf = std::numeric_limits<double>::infinity();
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const DataSet data_set = {{{10.0, 1.0}, 10.0},     {{10.0, 10.0}, 10000000000.0},
                              {{100.0, -2.0}, 0.0001}, {{2.0, 0.5}, std::numbers::sqrt2},
                              {{-2.0, 3.0}, -8.0},     {{-2.0, 0.5}, nan},
                              {{nan, 0.0}, 1.0},       {{1.0, nan}, 1.0},
                              {{0.0, -2.0}, inf},      {{-0.0, -3.0}, -inf},
                              {{Null(), 2.0}, Null()}, {{2.0, Null()}, Null()}};
    check_function_all_arg_comb<DataTypeFloat64, true>("pow", input_types, data_set, kLibmMaxUlps);
}

static void check_pow_square_result(const IColumn& result, std::span<const double> values,
                                    bool nullable, bool const_base) {
    ASSERT_EQ(result.size(), values.size());
    const auto& nested =
            nullable ? assert_cast<const ColumnNullable&>(result).get_nested_column() : result;
    const auto& data = assert_cast<const ColumnFloat64&>(nested).get_data();
    // Keep the reference call on libm rather than letting the compiler turn pow(x, 2) into x * x.
    volatile double exponent = 2.0;
    for (size_t i = 0; i < values.size(); ++i) {
        const bool expect_null = nullable && !const_base && i == values.size() - 1;
        if (nullable) {
            EXPECT_EQ(result.is_null_at(i), expect_null);
        }
        if (expect_null) {
            continue;
        }
        const double base = values[const_base ? 0 : i];
        const double expected = std::pow(base, exponent);
        if (std::isnan(expected)) {
            EXPECT_TRUE(std::isnan(data[i]));
        } else {
            EXPECT_EQ(std::bit_cast<uint64_t>(data[i]), std::bit_cast<uint64_t>(expected))
                    << "row=" << i << " base=" << base;
        }
    }
}

static void check_pow_square_column_shapes(const std::string& name, bool nullable, int const_mask,
                                           std::span<const double> values) {
    SCOPED_TRACE(testing::Message()
                 << name << " nullable=" << nullable << " const_mask=" << const_mask);
    const size_t rows = values.size();
    DataTypePtr type = std::make_shared<DataTypeFloat64>();
    if (nullable) {
        type = make_nullable(type);
    }
    auto bases = type->create_column();
    for (double value : values) {
        bases->insert(Field::create_field<TYPE_DOUBLE>(value));
    }
    if (nullable) {
        bases->pop_back(1);
        bases->insert_default();
    }
    auto exponents = type->create_column();
    exponents->insert(Field::create_field<TYPE_DOUBLE>(2.0));
    ColumnPtr left = std::move(bases);
    if (const_mask & 1) {
        left = ColumnConst::create(left->clone_resized(1), rows);
    }
    ColumnPtr right = ColumnConst::create(exponents->get_ptr(), rows);
    if (!(const_mask & 2)) {
        right = right->convert_to_full_column_if_const();
    }
    Block block({{left, type, "base"}, {right, type, "exponent"}});
    auto function = SimpleFunctionFactory::instance().get_function(
            name, block.get_columns_with_type_and_name(), type);
    ASSERT_NE(function, nullptr);
    block.insert({nullptr, type, "result"});
    FunctionUtils fn_utils(type, {type, type}, false);
    auto* context = fn_utils.get_fn_ctx();
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    const auto status = function->execute(context, block, {0, 1}, 2, rows);
    EXPECT_TRUE(function->close(context, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    EXPECT_TRUE(function->close(context, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(status.ok()) << status.to_string();
    auto result = block.get_by_position(2).column->convert_to_full_column_if_const();
    check_pow_square_result(*result, values, nullable, const_mask & 1);
}

static void check_pow_square_all_shapes(std::span<const double> values) {
    for (const auto* name : {"pow", "power", "dpow", "fpow"}) {
        for (int const_mask = 0; const_mask < 4; ++const_mask) {
            check_pow_square_column_shapes(name, false, const_mask, values);
            check_pow_square_column_shapes(name, true, const_mask, values);
        }
    }
}

TEST(MathFunctionTest, pow_square_column_shapes) {
    const double inf = std::numeric_limits<double>::infinity();
    // The first value differs by one ULP between libm pow(x, 2) and x * x. Keep it first
    // so that the constant-base cases also exercise it; approximate equality would miss this.
    const std::array values = {1.1500729535343723e-17,
                               -1.5,
                               0.0,
                               -0.0,
                               1.0,
                               -2.0,
                               0.5,
                               12345.125,
                               1e154,
                               1e-154,
                               std::numeric_limits<double>::max(),
                               std::numeric_limits<double>::min(),
                               std::numeric_limits<double>::denorm_min(),
                               inf,
                               -inf,
                               std::numeric_limits<double>::quiet_NaN(),
                               3.0};
    check_pow_square_all_shapes(values);
}

TEST(MathFunctionTest, pow_square_exact_integers) {
    std::vector<double> values = {3.0, -3.0, 0x1p26, -0x1p26};
    for (int value = -4096; value <= 4096; ++value) {
        values.push_back(value);
    }
    std::mt19937_64 random(0);
    for (size_t i = 0; i < 4096; ++i) {
        values.push_back(static_cast<double>(random() % ((1ULL << 27) + 1)) - 0x1p26);
    }
    check_pow_square_all_shapes(values);
}

TEST(MathFunctionTest, pow_square_integer_boundaries) {
    // A safe prefix followed by out-of-range integers and fractional neighbours.
    // 94906297 has a one-ULP square difference between libm and multiplication on some platforms.
    std::vector<double> values = {3.0,     -3.0,       0x1p26,
                                  -0x1p26, 94906297.0, -94906297.0,
                                  0x1p27,  -0x1p27,    1.1500729535343723e-17};
    for (int offset = -32; offset <= 32; ++offset) {
        const double value = 0x1p26 + offset;
        values.insert(values.end(),
                      {value, -value, std::nextafter(value, 0.0),
                       std::nextafter(value, std::numeric_limits<double>::infinity())});
    }
    check_pow_square_all_shapes(values);
}

TEST(MathFunctionTest, pow_square_empty_block) {
    for (const auto* name : {"pow", "power", "dpow", "fpow"}) {
        for (int const_mask = 0; const_mask < 4; ++const_mask) {
            check_pow_square_column_shapes(name, false, const_mask, {});
        }
    }
}

TEST(MathFunctionTest, pow_square_random_bits) {
    std::mt19937_64 random(1);
    std::vector<double> values;
    values.reserve(4096);
    for (size_t i = 0; i < 4096; ++i) {
        values.push_back(std::bit_cast<double>(random()));
    }
    check_pow_square_all_shapes(values);
}

TEST(MathFunctionTest, pow_square_rounding_modes) {
    std::fenv_t environment;
    ASSERT_EQ(std::fegetenv(&environment), 0);
    Defer restore_environment([&] { EXPECT_EQ(std::fesetenv(&environment), 0); });
    // All values are in the fast domain, so only the rounding-mode guard can disable it.
    const std::array values = {3.0, -3.0, 0.0, -0.0, 0x1p26, -0x1p26, 0x1p26 - 1};
    for (int mode : {FE_TONEAREST, FE_UPWARD, FE_DOWNWARD, FE_TOWARDZERO}) {
        SCOPED_TRACE(testing::Message() << "rounding_mode=" << mode);
        ASSERT_EQ(std::fesetround(mode), 0);
        check_pow_square_all_shapes(values);
    }
}

TEST(MathFunctionTest, ceil_test) {
    std::string func_name = "ceil";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{2.3}, 3.0}, {{2.8}, 3.0}, {{-2.3}, -2.0}, {{2.8}, 3.0}};

    static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, floor_test) {
    std::string func_name = "floor";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{2.3}, 2.0}, {{2.8}, 2.0}, {{-2.3}, -3.0}, {{-2.8}, -3.0}};

    static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, degrees_test) {
    std::string func_name = "degrees"; // degrees(x) rad-->C

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{1.0}, 57.295779513082323},
                        {{M_PI / 2}, 90.0},
                        {{0.0}, 0.0},
                        {{-2.0}, -114.59155902616465}};

    static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, radians_test) {
    std::string func_name = "radians"; // radians(x) C--->rad

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{30.0}, 0.52359877559829882},
                        {{90.0}, M_PI / 2},
                        {{0.0}, 0.0},
                        {{-60.0}, -1.0471975511965976}};

    static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, abs_test) {
    std::string func_name = "abs";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

        DataSet data_set = {{{Null()}, Null()},
                            {{-0.0123}, 0.0123},
                            {{90.45}, 90.45},
                            {{0.0}, 0.0},
                            {{-60.0}, 60.0}};

        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT};

        DataSet data_set = {{{Null()}, Null()},
                            {{INT(3)}, BIGINT(3)},
                            {{INT(-3)}, BIGINT(3)},
                            {{INT(0)}, BIGINT(0)},
                            {{INT(-60)}, BIGINT(60)},
                            {{INT(INT_MAX)}, BIGINT(INT_MAX)},
                            {{INT(INT_MIN)}, BIGINT(-1LL * INT_MIN)}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, positive_test) {
    std::string func_name = "positive";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

        DataSet data_set = {{{0.0123}, 0.0123}, {{90.45}, 90.45}, {{0.0}, 0.0}, {{-60.0}, -60.0}};

        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {AnyType {Notnull {PrimitiveType::TYPE_DECIMAL64}, 5, 11}};

        DataSet data_set = {
                {{DECIMAL64(12345, 123, 5)}, {DECIMAL64(12345, 123, 5)}},
                {{DECIMAL64(12345, 12345, 5)}, {DECIMAL64(12345, 12345, 5)}},
        };

        static_cast<void>(
                check_function<DataTypeDecimal64, false>(func_name, input_types, data_set, 5, 11));
    }
    // negative case
    {
        InputTypeSet input_types = {AnyType {Notnull {PrimitiveType::TYPE_DECIMAL64}, 5, 11}};

        DataSet data_set = {
                // column's data should keep all the same scale. will be reinterpreted as the same scale.
                {{DECIMAL64(12345, 123, 3)}, {DECIMAL64(12345, 12300, 5)}},
        };

        static_cast<void>(check_function<DataTypeDecimal64, false>(func_name, input_types, data_set,
                                                                   5, 11, false, true));
    }
    // negative case
    {
        InputTypeSet input_types = {AnyType {Notnull {PrimitiveType::TYPE_DECIMAL64}, 5, 11}};

        DataSet data_set = {
                {{DECIMAL64(12345, 12345, 5)}, {DECIMAL64(12345, 12345, 5)}},
        };

        static_cast<void>(check_function<DataTypeDecimal64, false>(func_name, input_types, data_set,
                                                                   6, 12, false, true));
    }
}

TEST(MathFunctionTest, negative_test) {
    std::string func_name = "negative";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

        DataSet data_set = {{{0.0123}, -0.0123}, {{90.45}, -90.45}, {{0.0}, 0.0}, {{-60.0}, 60.0}};

        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, sign_test) {
    std::string func_name = "sign"; // sign(x) // 1 0 -1

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

        DataSet data_set = {{{30.7}, (int8_t)1.0}, {{0.0}, (int8_t)0.0}, {{-10.6}, (int8_t)-1.0}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, round_test) {
    std::string func_name = "round"; // round(double) && round(double, int)

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

        DataSet data_set = {{{30.1}, 30.0}, {{90.6}, 91.0}, {{Null()}, Null()},
                            {{0.0}, 0.0},   {{-1.1}, -1.0}, {{-60.7}, -61.0}};

        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, round_bankers_test) {
    std::string func_name = "round_bankers";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

        DataSet data_set = {{{0.4}, 0.0}, {{-3.5}, -4.0}, {{4.5}, 4.0}, {{Null()}, Null()}};

        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, least_test) {
    std::string func_name = "least";

    InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

    DataSet data_set = {
            {{3, 2}, 2}, {{3, 3}, 3}, {{Null(), -2}, Null()}, {{193, -2}, -2}, {{193, -1}, -1}};

    static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, greatest_test) {
    std::string func_name = "greatest";

    InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

    DataSet data_set = {
            {{3, 2}, 3}, {{3, 3}, 3}, {{Null(), -2}, Null()}, {{193, -2}, 193}, {{193, -1}, 193}};

    static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, bin_test) {
    std::string func_name = "bin";

    InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT};

    DataSet data_set = {{{(int64_t)10}, std::string("1010")},
                        {{(int64_t)1}, std::string("1")},
                        {{(int64_t)0}, std::string("0")},
                        {{Null()}, Null()}};

    static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, hex_test) {
    std::string func_name = "hex"; // hex(int)

    InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT};

    DataSet data_set = {{{Null()}, Null()},
                        {{(int64_t)-1}, std::string("FFFFFFFFFFFFFFFF")},
                        {{(int64_t)-2}, std::string("FFFFFFFFFFFFFFFE")},
                        {{(int64_t)12}, std::string("C")},
                        {{(int64_t)144}, std::string("90")},
                        {{(int64_t)151233}, std::string("24EC1")},
                        {{(int64_t)0}, std::string("0")},
                        {{(int64_t)9223372036854775807}, std::string("7FFFFFFFFFFFFFFF")},
                        {{(int64_t)-7453337203775808}, std::string("FFE5853AB393E6C0")}};

    static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, random_test) {
#ifndef NDEBUG
    GTEST_SKIP() << "random(seed) exact-value assertions are release-only; debug builds run "
                    "mock_const_execute before the real call.";
#endif

    std::string func_name = "random"; // random(x)
    InputTypeSet input_types = {Consted {PrimitiveType::TYPE_BIGINT}};
    DataSet data_set = {{{Null()}, Null()},
                        {{(int64_t)0}, 0.15979336337046085},
                        {{(int64_t)10}, 0.60128310734097479},
                        {{(int64_t)123}, 0.31320017867847078},
                        {{(int64_t)std::numeric_limits<int64_t>::max()}, 0.20676730979843233},
                        {{(int64_t)std::numeric_limits<int64_t>::min()}, 0.15979336337046085}};

    for (const auto& data : data_set) {
        DataSet data_line = {data};
        static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_line));
    }
}

TEST(MathFunctionTest, uniform_mixed_const_probe_test) {
    auto input_type = std::make_shared<DataTypeInt64>();
    auto return_type = std::make_shared<DataTypeInt64>();

    Block block;
    auto min_data = ColumnHelper::create_column<DataTypeInt64>({1});
    auto max_data = ColumnHelper::create_column<DataTypeInt64>({10});
    auto seed_column = ColumnHelper::create_column<DataTypeInt64>({101, 202, 303});

    block.insert({ColumnConst::create(min_data, 3), input_type, "min"});
    block.insert({ColumnConst::create(max_data, 3), input_type, "max"});
    block.insert({seed_column, input_type, "seed"});

    FunctionBasePtr function = SimpleFunctionFactory::instance().get_function(
            "uniform", block.get_columns_with_type_and_name(), return_type);
    ASSERT_TRUE(function != nullptr);

    block.insert({nullptr, return_type, "result"});

    FunctionUtils fn_utils(return_type, {input_type, input_type, input_type}, false);
    auto* fn_ctx = fn_utils.get_fn_ctx();
    std::vector<std::shared_ptr<ConstantExprResult>> constant_cols {
            std::make_shared<ConstantExprResult>(block.get_by_position(0).column),
            std::make_shared<ConstantExprResult>(block.get_by_position(1).column),
            nullptr,
    };
    fn_ctx->set_constant_cols(constant_cols);

    ASSERT_TRUE(function->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());

    auto exec_status = function->execute(fn_ctx, block, {0, 1, 2}, 3, 3);

    static_cast<void>(function->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
    static_cast<void>(function->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();

    const auto& result_column = assert_cast<const ColumnInt64&>(*block.get_by_position(3).column);
    auto expected_uniform = [](int64_t seed) {
        std::mt19937_64 generator(seed);
        std::uniform_int_distribution<int64_t> distribution(1, 10);
        return distribution(generator);
    };

    EXPECT_EQ(result_column.get_element(0), expected_uniform(101));
    EXPECT_EQ(result_column.get_element(1), expected_uniform(202));
    EXPECT_EQ(result_column.get_element(2), expected_uniform(303));
}

TEST(MathFunctionTest, conv_test) {
    std::string func_name = "conv";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_TINYINT,
                                    PrimitiveType::TYPE_TINYINT};
        DataSet data_set = {{{Null(), Null(), Null()}, Null()},
                            {{BIGINT(230), TINYINT(10), TINYINT(16)}, VARCHAR("E6")},
                            {{BIGINT(15), TINYINT(10), TINYINT(2)}, VARCHAR("1111")}};

        for (const auto& data : data_set) {
            DataSet data_line = {data};
            static_cast<void>(
                    check_function<DataTypeString, true>(func_name, input_types, data_line));
        }
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_TINYINT,
                                    PrimitiveType::TYPE_TINYINT};
        DataSet data_set = {{{Null(), Null(), Null()}, Null()},
                            {{VARCHAR("ff"), TINYINT(16), TINYINT(10)}, VARCHAR("255")}};

        for (const auto& data : data_set) {
            DataSet data_line = {data};
            static_cast<void>(
                    check_function<DataTypeString, true>(func_name, input_types, data_line));
        }
    }
}

TEST(MathFunctionTest, conv_int64_boundary_test) {
    InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_TINYINT,
                                PrimitiveType::TYPE_TINYINT};
    DataSet data_set = {
            {{BIGINT(8000000000000000LL), TINYINT(16), TINYINT(-10)},
             VARCHAR("-9223372036854775808")},
            {{BIGINT(8000000000000000LL), TINYINT(16), TINYINT(10)},
             VARCHAR("9223372036854775808")},
            {{BIGINT(std::numeric_limits<int64_t>::min()), TINYINT(10), TINYINT(10)},
             VARCHAR("9223372036854775808")},
            {{BIGINT(std::numeric_limits<int64_t>::min()), TINYINT(10), TINYINT(-10)},
             VARCHAR("-9223372036854775808")},
            {{BIGINT(8000000000000000LL), TINYINT(16), TINYINT(-16)}, VARCHAR("-8000000000000000")},
            {{BIGINT(10000000000000000LL), TINYINT(16), TINYINT(-10)}, VARCHAR("-1")},
            {{BIGINT(10000000000000000LL), TINYINT(16), TINYINT(10)},
             VARCHAR("18446744073709551615")},
            {{BIGINT(-10), TINYINT(10), TINYINT(10)}, VARCHAR("18446744073709551606")},
            {{BIGINT(-10), TINYINT(2), TINYINT(10)}, VARCHAR("18446744073709551614")},
            {{BIGINT(-10), TINYINT(10), TINYINT(-10)}, VARCHAR("-10")},
            {{BIGINT(-10), TINYINT(2), TINYINT(-10)}, VARCHAR("-2")},
            {{BIGINT(-255), TINYINT(10), TINYINT(-16)}, VARCHAR("-FF")},
            {{BIGINT(-1), TINYINT(10), TINYINT(16)}, VARCHAR("FFFFFFFFFFFFFFFF")},
            {{BIGINT(255), TINYINT(10), TINYINT(16)}, VARCHAR("FF")},
            {{BIGINT(255), TINYINT(10), TINYINT(-16)}, VARCHAR("FF")},
            {{BIGINT(0), TINYINT(16), TINYINT(10)}, VARCHAR("0")},
            {{BIGINT(0), TINYINT(16), TINYINT(-10)}, VARCHAR("0")},
            {{Null(), TINYINT(16), TINYINT(10)}, Null()},
            {{Null(), TINYINT(16), TINYINT(-10)}, Null()},
    };
    check_function_all_arg_comb<DataTypeString, true>("conv", input_types, data_set);
}

TEST(MathFunctionTest, conv_string_boundary_test) {
    InputTypeSet input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_TINYINT,
                                PrimitiveType::TYPE_TINYINT};
    DataSet data_set = {
            {{VARCHAR("-10"), TINYINT(10), TINYINT(10)}, VARCHAR("18446744073709551606")},
            {{VARCHAR("-10"), TINYINT(2), TINYINT(10)}, VARCHAR("18446744073709551614")},
            {{VARCHAR("-10"), TINYINT(10), TINYINT(-10)}, VARCHAR("-10")},
            {{VARCHAR("-10"), TINYINT(2), TINYINT(-10)}, VARCHAR("-2")},
            {{VARCHAR("-ff"), TINYINT(16), TINYINT(-16)}, VARCHAR("-FF")},
            {{VARCHAR("  -10  "), TINYINT(10), TINYINT(10)}, VARCHAR("18446744073709551606")},
            {{VARCHAR("-10.5"), TINYINT(10), TINYINT(10)}, VARCHAR("18446744073709551606")},
            {{VARCHAR("-0"), TINYINT(10), TINYINT(10)}, VARCHAR("0")},
            {{VARCHAR("-100"), TINYINT(10), TINYINT(16)}, VARCHAR("FFFFFFFFFFFFFF9C")},
            {{VARCHAR("-ff"), TINYINT(16), TINYINT(10)}, VARCHAR("18446744073709551361")},
            {{VARCHAR("-9223372036854775808"), TINYINT(10), TINYINT(10)},
             VARCHAR("9223372036854775808")},
            {{VARCHAR("-9223372036854775808"), TINYINT(10), TINYINT(-10)},
             VARCHAR("-9223372036854775808")},
            {{VARCHAR("-9223372036854775809"), TINYINT(10), TINYINT(10)},
             VARCHAR("9223372036854775807")},
            {{VARCHAR("18446744073709551615"), TINYINT(10), TINYINT(16)},
             VARCHAR("FFFFFFFFFFFFFFFF")},
            {{VARCHAR("18446744073709551615"), TINYINT(10), TINYINT(-10)}, VARCHAR("-1")},
            {{VARCHAR("-18446744073709551615"), TINYINT(10), TINYINT(10)}, VARCHAR("1")},
            {{VARCHAR("18446744073709551616"), TINYINT(10), TINYINT(10)},
             VARCHAR("18446744073709551615")},
            {{VARCHAR("-18446744073709551616"), TINYINT(10), TINYINT(10)},
             VARCHAR("18446744073709551615")},
            {{VARCHAR("18446744073709551616"), TINYINT(10), TINYINT(-10)}, VARCHAR("-1")},
            {{VARCHAR("-18446744073709551616"), TINYINT(10), TINYINT(-10)}, VARCHAR("-1")},
            {{VARCHAR(""), TINYINT(10), TINYINT(10)}, VARCHAR("0")},
            {{VARCHAR("-+10"), TINYINT(10), TINYINT(10)}, VARCHAR("0")},
            {{Null(), TINYINT(10), TINYINT(10)}, Null()},
    };
    check_function_all_arg_comb<DataTypeString, true>("conv", input_types, data_set);
}

TEST(MathFunctionTest, conv_negative_source_base_test) {
    InputTypeSet int_input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_TINYINT,
                                    PrimitiveType::TYPE_TINYINT};
    DataSet int_data_set = {
            {{BIGINT(-121), TINYINT(-2), TINYINT(-10)}, VARCHAR("-1")},
            {{BIGINT(-121), TINYINT(-2), TINYINT(10)}, VARCHAR("18446744073709551615")},
            {{BIGINT(-1012), TINYINT(-2), TINYINT(-10)}, VARCHAR("-5")},
            {{BIGINT(-10), TINYINT(-2), TINYINT(-10)}, VARCHAR("-2")},
            {{BIGINT(-10), TINYINT(-10), TINYINT(-10)}, VARCHAR("-10")},
            {{BIGINT(-10), TINYINT(-36), TINYINT(-10)}, VARCHAR("-36")},
            {{BIGINT(std::numeric_limits<int64_t>::min()), TINYINT(-10), TINYINT(-10)},
             VARCHAR("-9223372036854775808")},
            {{BIGINT(-10000000000000000LL), TINYINT(-16), TINYINT(-10)}, VARCHAR("-1")},
            {{BIGINT(10), TINYINT(-10), TINYINT(-10)}, Null()},
            {{BIGINT(0), TINYINT(-2), TINYINT(-10)}, Null()},
            {{Null(), TINYINT(-2), TINYINT(-10)}, Null()},
    };
    check_function_all_arg_comb<DataTypeString, true>("conv", int_input_types, int_data_set);

    InputTypeSet string_input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_TINYINT,
                                       PrimitiveType::TYPE_TINYINT};
    DataSet string_data_set = {
            {{VARCHAR("-121"), TINYINT(-2), TINYINT(-10)}, VARCHAR("-1")},
            {{VARCHAR("-121"), TINYINT(-2), TINYINT(10)}, VARCHAR("18446744073709551615")},
            {{VARCHAR("-1a1"), TINYINT(-10), TINYINT(-10)}, VARCHAR("-1")},
            {{VARCHAR("-1a1"), TINYINT(-10), TINYINT(10)}, VARCHAR("18446744073709551615")},
            {{VARCHAR("  -1A1  "), TINYINT(-10), TINYINT(-16)}, VARCHAR("-1")},
            {{VARCHAR("-1012"), TINYINT(-2), TINYINT(-10)}, VARCHAR("-5")},
            {{VARCHAR("-123a9"), TINYINT(-10), TINYINT(-10)}, VARCHAR("-123")},
            {{VARCHAR("-1z1"), TINYINT(-36), TINYINT(-10)}, VARCHAR("-2557")},
            {{VARCHAR("-10"), TINYINT(-2), TINYINT(-10)}, VARCHAR("-2")},
            {{VARCHAR("-10"), TINYINT(-10), TINYINT(-10)}, VARCHAR("-10")},
            {{VARCHAR("-10"), TINYINT(-36), TINYINT(-10)}, VARCHAR("-36")},
            {{VARCHAR("-9223372036854775808"), TINYINT(-10), TINYINT(-10)},
             VARCHAR("-9223372036854775808")},
            {{VARCHAR("-18446744073709551616"), TINYINT(-10), TINYINT(-10)}, Null()},
            {{VARCHAR("10"), TINYINT(-10), TINYINT(-10)}, Null()},
            {{VARCHAR("-0"), TINYINT(-2), TINYINT(-10)}, Null()},
            {{Null(), TINYINT(-2), TINYINT(-10)}, Null()},
    };
    check_function_all_arg_comb<DataTypeString, true>("conv", string_input_types, string_data_set);
}

TEST(MathFunctionTest, conv_base_range_test) {
    InputTypeSet int_input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_TINYINT,
                                    PrimitiveType::TYPE_TINYINT};
    InputTypeSet string_input_types = {PrimitiveType::TYPE_VARCHAR, PrimitiveType::TYPE_TINYINT,
                                       PrimitiveType::TYPE_TINYINT};
    DataSet int_data_set;
    DataSet string_data_set;
    for (int base = std::numeric_limits<Int8>::min(); base <= std::numeric_limits<Int8>::max();
         ++base) {
        const int abs_base = std::abs(base);
        const bool valid_base = abs_base >= 2 && abs_base <= 36;
        Expect expected = valid_base ? Expect(VARCHAR("10")) : Expect(Null());
        for (Int64 value : {-10, 0, 10}) {
            std::string converted = value == 0 ? "0"
                                               : std::to_string(value < 0 ? UInt64 {0} - abs_base
                                                                          : UInt64(abs_base));
            Expect src_expected = valid_base && (base > 0 || value < 0) ? Expect(VARCHAR(converted))
                                                                        : Expect(Null());
            int_data_set.push_back({{BIGINT(value), TINYINT(base), TINYINT(10)}, src_expected});
            string_data_set.push_back(
                    {{VARCHAR(std::to_string(value)), TINYINT(base), TINYINT(10)}, src_expected});
        }
        int_data_set.push_back({{BIGINT(abs_base), TINYINT(10), TINYINT(base)}, expected});
        string_data_set.push_back(
                {{VARCHAR(std::to_string(abs_base)), TINYINT(10), TINYINT(base)}, expected});
    }
    check_function_all_arg_comb<DataTypeString, true>("conv", int_input_types, int_data_set);
    check_function_all_arg_comb<DataTypeString, true>("conv", string_input_types, string_data_set);
}

TEST(MathFunctionTest, money_format_test) {
    std::string func_name = "money_format";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT};
        DataSet data_set = {{{Null()}, Null()},
                            {{BIGINT(17014116)}, VARCHAR("17,014,116.00")},
                            {{BIGINT(-17014116)}, VARCHAR("-17,014,116.00")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_LARGEINT};
        DataSet data_set = {{{Null()}, Null()},
                            {{LARGEINT(17014116)}, VARCHAR("17,014,116.00")},
                            {{LARGEINT(-17014116)}, VARCHAR("-17,014,116.00")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};
        DataSet data_set = {{{Null()}, Null()},
                            {{DOUBLE(17014116.67)}, VARCHAR("17,014,116.67")},
                            {{DOUBLE(-17014116.67)}, VARCHAR("-17,014,116.67")},
                            {{DOUBLE(-123.45)}, VARCHAR("-123.45")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DECIMALV2};
        DataSet data_set = {{{Null()}, Null()},
                            {{DECIMALV2VALUEFROMDOUBLE(17014116.67)}, VARCHAR("17,014,116.67")},
                            {{DECIMALV2VALUEFROMDOUBLE(-17014116.67)}, VARCHAR("-17,014,116.67")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DECIMAL64};
        DataSet data_set = {{{Null()}, Null()},
                            {{DECIMAL64(17014116, 670000000, 9)}, VARCHAR("17,014,116.67")},
                            {{DECIMAL64(-17014116, -670000000, 9)}, VARCHAR("-17,014,116.67")}};

        check_function_all_arg_comb<DataTypeString, true>(func_name, input_types, data_set);
    }
}

TEST(MathFunctionTest, format_round_test) {
    std::string func_name = "format_round";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_INT};
        DataSet data_set = {{{Null(), INT(2)}, Null()},
                            {{BIGINT(17014116), INT(2)}, VARCHAR("17,014,116.00")},
                            {{BIGINT(-17014116), INT(2)}, VARCHAR("-17,014,116.00")},
                            {{BIGINT(1), INT(0)}, VARCHAR("1")},
                            {{BIGINT(123456), INT(0)}, VARCHAR("123,456")},
                            {{BIGINT(123456), INT(3)}, VARCHAR("123,456.000")},
                            {{BIGINT(123456), INT(10)}, VARCHAR("123,456.0000000000")},
                            {{BIGINT(123456), INT(20)}, VARCHAR("123,456.00000000000000000000")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_INT};
        DataSet data_set = {
                {{Null(), INT(2)}, Null()},
                {{LARGEINT(17014116), INT(2)}, VARCHAR("17,014,116.00")},
                {{LARGEINT(-17014116), INT(2)}, VARCHAR("-17,014,116.00")},
                {{LARGEINT(1), INT(0)}, VARCHAR("1")},
                {{LARGEINT(123456), INT(0)}, VARCHAR("123,456")},
                {{LARGEINT(123456), INT(3)}, VARCHAR("123,456.000")},
                {{LARGEINT(123456), INT(10)}, VARCHAR("123,456.0000000000")},
                {{LARGEINT(123456), INT(20)}, VARCHAR("123,456.00000000000000000000")},
                {{LARGEINT(123456789123456789), INT(2)}, VARCHAR("123,456,789,123,456,789.00")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_INT};
        DataSet data_set = {{{Null(), INT(2)}, Null()},
                            {{DOUBLE(17014116.67), INT(2)}, VARCHAR("17,014,116.67")},
                            {{DOUBLE(-17014116.67), INT(2)}, VARCHAR("-17,014,116.67")},
                            {{DOUBLE(-123.45), INT(2)}, VARCHAR("-123.45")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DECIMALV2, PrimitiveType::TYPE_INT};
        DataSet data_set = {
                {{Null(), INT(2)}, Null()},
                {{DECIMALV2VALUEFROMDOUBLE(17014116.67), INT(2)}, VARCHAR("17,014,116.67")},
                {{DECIMALV2VALUEFROMDOUBLE(-17014116.67), INT(2)}, VARCHAR("-17,014,116.67")}};

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set));
    }
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DECIMAL64, 5, 18},
                                    PrimitiveType::TYPE_INT};
        DataSet data_set = {{{Null(), INT(2)}, Null()},
                            {{DECIMAL64(17014116, 67000, 5), INT(2)}, VARCHAR("17,014,116.67")},
                            {{DECIMAL64(-17014116, -67000, 5), INT(2)}, VARCHAR("-17,014,116.67")}};

        check_function_all_arg_comb<DataTypeString, true>(func_name, input_types, data_set);
    }
    // negative case
    {
        InputTypeSet input_types = {{PrimitiveType::TYPE_DECIMAL64, 5, 18},
                                    PrimitiveType::TYPE_INT};
        DataSet data_set = {
                // oob of 9e19(int64)
                {{DECIMAL64(123456789012345, 67000, 5), INT(2)}, VARCHAR("12,345,678,901,234.67")},
                // different scale
                {{DECIMAL64(-17014116, -671, 3), INT(2)}, VARCHAR("-17,014,116.67")},
        };

        static_cast<void>(check_function<DataTypeString, true>(func_name, input_types, data_set, -1,
                                                               -1, false, true));
    }
}

TEST(MathFunctionTest, signbit_test) {
    std::string func_name = "signbit";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

        DataSet data_set = {{{1.0}, UInt8(0)},  {{0.9}, UInt8(0)}, {{-1.0}, UInt8(1)},
                            {{-0.9}, UInt8(1)}, {{0.0}, UInt8(0)}, {{Null()}, Null()}};

        static_cast<void>(check_function<DataTypeBool, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, even_test) {
    std::string func_name = "even";

    InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};

    DataSet data_set = {{{-1.0}, -2.0}, {{-2.2}, -4.0}, {{2.2}, 4.0},
                        {{0.0}, 0.0},   {{0.5}, 2.0},   {{3.2}, 4.0},
                        {{-3.2}, -4.0}, {{-0.5}, -2.0}, {{Null()}, Null()}};

    static_cast<void>(check_function<DataTypeFloat64, true>(func_name, input_types, data_set));
}

TEST(MathFunctionTest, gcd_test) {
    std::string func_name = "gcd";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_TINYINT};

        DataSet data_set = {
                {{TINYINT(1), TINYINT(2)}, TINYINT(1)},  {{TINYINT(2), TINYINT(4)}, TINYINT(2)},
                {{TINYINT(-2), TINYINT(4)}, TINYINT(2)}, {{TINYINT(2), TINYINT(-4)}, TINYINT(2)},
                {{TINYINT(0), TINYINT(0)}, TINYINT(0)},  {{Null(), TINYINT(2)}, Null()}};

        static_cast<void>(check_function<DataTypeInt8, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_SMALLINT};

        DataSet data_set = {{{SMALLINT(2), SMALLINT(4)}, SMALLINT(2)},
                            {{SMALLINT(2), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

        DataSet data_set = {{{INT(1), INT(2)}, 1},   {{INT(2), INT(4)}, 2},
                            {{INT(-2), INT(4)}, 2},  {{INT(2), INT(-4)}, 2},
                            {{INT(-2), INT(-4)}, 2}, {{INT(0), INT(4)}, 4},
                            {{INT(0), INT(0)}, 0},   {{Null(), INT(2)}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT};

        DataSet data_set = {{{BIGINT(2), BIGINT(4)}, BIGINT(2)}, {{BIGINT(2), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT};

        DataSet data_set = {{{LARGEINT(2), LARGEINT(4)}, LARGEINT(2)},
                            {{LARGEINT(2), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, lcm_test) {
    std::string func_name = "lcm";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_SMALLINT};

        DataSet data_set = {{{SMALLINT(2), SMALLINT(4)}, SMALLINT(4)},
                            {{SMALLINT(2), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt16, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT};

        DataSet data_set = {{{INT(3), INT(5)}, INT(15)},  {{INT(2), INT(4)}, INT(4)},
                            {{INT(-2), INT(4)}, INT(4)},  {{INT(2), INT(-4)}, INT(4)},
                            {{INT(-2), INT(-4)}, INT(4)}, {{INT(0), INT(4)}, INT(0)},
                            {{INT(0), INT(0)}, INT(0)},   {{Null(), INT(2)}, Null()}};

        static_cast<void>(check_function<DataTypeInt32, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT};

        DataSet data_set = {{{BIGINT(2), BIGINT(4)}, BIGINT(4)}, {{BIGINT(2), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT};

        DataSet data_set = {{{LARGEINT(2), LARGEINT(4)}, LARGEINT(4)},
                            {{LARGEINT(2), Null()}, Null()}};

        static_cast<void>(check_function<DataTypeInt128, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, isnan_test) {
    std::string func_name = "isnan";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};
        DataSet data_set = {{{Null()}, Null()},
                            {{DOUBLE(0.0)}, uint8_t {0}},
                            {{DOUBLE(-1.0)}, uint8_t {0}},
                            {{DOUBLE(1.0)}, uint8_t {0}},
                            {{DOUBLE(NAN)}, uint8_t {1}},
                            {{DOUBLE(INFINITY)}, uint8_t {0}},
                            {{DOUBLE(-INFINITY)}, uint8_t {0}}};
        static_cast<void>(check_function<DataTypeBool, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_FLOAT};
        DataSet data_set = {{{Null()}, Null()},
                            {{FLOAT(0.0)}, uint8_t {0}},
                            {{FLOAT(-1.0)}, uint8_t {0}},
                            {{FLOAT(1.0)}, uint8_t {0}},
                            {{FLOAT(NAN)}, uint8_t {1}},
                            {{FLOAT(INFINITY)}, uint8_t {0}},
                            {{FLOAT(-INFINITY)}, uint8_t {0}}};
        static_cast<void>(check_function<DataTypeBool, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, isinf_test) {
    std::string func_name = "isinf";

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_DOUBLE};
        DataSet data_set = {{{Null()}, Null()},
                            {{DOUBLE(0.0)}, uint8_t {0}},
                            {{DOUBLE(-1.0)}, uint8_t {0}},
                            {{DOUBLE(1.0)}, uint8_t {0}},
                            {{DOUBLE(NAN)}, uint8_t {0}},
                            {{DOUBLE(INFINITY)}, uint8_t {1}},
                            {{DOUBLE(-INFINITY)}, uint8_t {1}}};
        static_cast<void>(check_function<DataTypeBool, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_FLOAT};
        DataSet data_set = {{{Null()}, Null()},
                            {{FLOAT(0.0)}, uint8_t {0}},
                            {{FLOAT(-1.0)}, uint8_t {0}},
                            {{FLOAT(1.0)}, uint8_t {0}},
                            {{FLOAT(NAN)}, uint8_t {0}},
                            {{FLOAT(INFINITY)}, uint8_t {1}},
                            {{FLOAT(-INFINITY)}, uint8_t {1}}};
        static_cast<void>(check_function<DataTypeBool, true>(func_name, input_types, data_set));
    }
}

TEST(MathFunctionTest, factorial_test) {
    std::string func_name = "factorial"; // factorial(x), x ∈ [0, 20]

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_BIGINT};

        DataSet data_set = {{{BIGINT(0)}, BIGINT(1)},   {{BIGINT(1)}, BIGINT(1)},
                            {{BIGINT(5)}, BIGINT(120)}, {{BIGINT(20)}, BIGINT(2432902008176640000)},
                            {{BIGINT(21)}, Null()},     {{BIGINT(-1)}, Null()},
                            {{Null()}, Null()}};

        static_cast<void>(
                check_function_all_arg_comb<DataTypeInt64, true>(func_name, input_types, data_set));
    }

    {
        InputTypeSet input_types = {Consted {PrimitiveType::TYPE_BIGINT}};

        DataSet data_set = {{{Null()}, Null()},         {{BIGINT(0)}, BIGINT(1)},
                            {{BIGINT(5)}, BIGINT(120)}, {{BIGINT(20)}, BIGINT(2432902008176640000)},
                            {{BIGINT(21)}, Null()},     {{BIGINT(-1)}, Null()}};

        for (const auto& row : data_set) {
            DataSet one = {row};
            static_cast<void>(check_function<DataTypeInt64, true>(func_name, input_types, one));
        }
    }
}

TEST(MathFunctionTest, log_unary_null_payload_test) {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nullable_double_type = make_nullable(double_type);
    const double nan = std::numeric_limits<double>::quiet_NaN();

    for (const std::string func_name : {"ln", "log2", "log10"}) {
        auto nested =
                ColumnHelper::create_column<DataTypeFloat64>({1.0, 100.0, 0.0, -2.0, 8.0, nan});
        ColumnPtr input_col = ColumnNullable::create(
                nested, ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0, 0, 0, 0}));

        Block block;
        block.insert({input_col, nullable_double_type, "x"});
        FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
                func_name, block.get_columns_with_type_and_name(), nullable_double_type);
        ASSERT_NE(func, nullptr);
        block.insert({nullptr, nullable_double_type, "result"});

        Status st = func->execute(nullptr, block, {0}, 1, block.rows());
        ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();

        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& res_data =
                assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_DOUBLE_EQ(res_data[0], 0.0);
        // NULL input and non-positive inputs must produce NULL with initialized 0.0 slots.
        for (size_t idx : {size_t {1}, size_t {2}, size_t {3}}) {
            EXPECT_TRUE(res.is_null_at(idx)) << func_name << " row " << idx;
            EXPECT_DOUBLE_EQ(res_data[idx], 0.0) << func_name << " row " << idx;
        }
        EXPECT_FALSE(res.is_null_at(4));
        if (func_name == "log2") {
            EXPECT_NEAR(res_data[4], 3.0, 1e-12);
        } else if (func_name == "ln") {
            EXPECT_NEAR(res_data[4], std::log(8.0), 1e-12);
        } else {
            EXPECT_NEAR(res_data[4], std::log10(8.0), 1e-12);
        }
        // NaN preserves existing behavior (non-NULL NaN).
        EXPECT_FALSE(res.is_null_at(5));
        EXPECT_TRUE(std::isnan(res_data[5]));
        // The shared input must be preserved.
        EXPECT_DOUBLE_EQ(assert_cast<const ColumnFloat64&>(*nested).get_data()[1], 100.0);
    }
}

TEST(MathFunctionTest, log_constant_base_test) {
    auto type = make_nullable(std::make_shared<DataTypeFloat64>());
    const auto nan = std::numeric_limits<double>::quiet_NaN();
    auto values = ColumnHelper::create_nullable_column<DataTypeFloat64>({8.0, 4.0, -1.0, 0.0, nan},
                                                                        {0, 1, 0, 0, 0});
    for (double base : {2.0, 0.5, 1.0, 1.0 + 5e-10, 0.0, -2.0, nan}) {
        ColumnPtr bases = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeFloat64>({base}, {0}), values->size());
        Block block;
        block.insert({bases, type, "base"});
        block.insert({values, type, "x"});
        auto func = SimpleFunctionFactory::instance().get_function(
                "log", block.get_columns_with_type_and_name(), type);
        ASSERT_NE(func, nullptr);
        block.insert({nullptr, type, "result"});
        ASSERT_TRUE(func->execute(nullptr, block, {0, 1}, 2, block.rows()).ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& out = assert_cast<const ColumnFloat64&>(result.get_nested_column()).get_data();
        for (size_t i = 1; i <= 3; ++i) {
            EXPECT_TRUE(result.is_null_at(i));
            EXPECT_DOUBLE_EQ(out[i], 0.0);
        }
        if (std::isnan(base)) {
            EXPECT_FALSE(result.is_null_at(0));
            EXPECT_TRUE(std::isnan(out[0]));
        } else if (base == 2.0 || base == 0.5) {
            EXPECT_FALSE(result.is_null_at(0));
            EXPECT_NEAR(out[0], base == 2.0 ? 3.0 : -3.0, 1e-12);
            EXPECT_FALSE(result.is_null_at(4));
            EXPECT_TRUE(std::isnan(out[4]));
        } else {
            EXPECT_TRUE(result.is_null_at(0));
            EXPECT_TRUE(result.is_null_at(4));
            EXPECT_DOUBLE_EQ(out[0], 0.0);
        }
    }
}

TEST(MathFunctionTest, binary_math_null_payload_test) {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nullable_double_type = make_nullable(double_type);
    auto int64_type = std::make_shared<DataTypeInt64>();
    auto nullable_int64_type = make_nullable(int64_type);

    auto run_binary = [](const std::string& func_name, ColumnPtr left_col, DataTypePtr left_type,
                         ColumnPtr right_col, DataTypePtr right_type, DataTypePtr return_type,
                         Block& block) {
        block.clear();
        block.insert({std::move(left_col), left_type, "a"});
        block.insert({std::move(right_col), right_type, "b"});
        FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
                func_name, block.get_columns_with_type_and_name(), return_type);
        EXPECT_NE(func, nullptr);
        block.insert({nullptr, return_type, "result"});
        return func->execute(nullptr, block, {0, 1}, 2, block.rows());
    };

    // Both spellings must skip masked NaN/Inf inputs and preserve shared columns.
    for (const auto* name : {"atan", "atan2"}) {
        SCOPED_TRACE(name);
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const double inf = std::numeric_limits<double>::infinity();
        auto left_nested = ColumnHelper::create_column<DataTypeFloat64>({0.0, nan, 1.0});
        ColumnPtr left_col = ColumnNullable::create(
                left_nested, ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0}));
        auto right_col =
                ColumnHelper::create_nullable_column<DataTypeFloat64>({1.0, 2.0, -inf}, {0, 0, 1});

        Block block;
        Status st = run_binary(name, left_col, nullable_double_type, right_col,
                               nullable_double_type, nullable_double_type, block);
        ASSERT_TRUE(st.ok()) << st.to_string();
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& res_data =
                assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_DOUBLE_EQ(res_data[0], 0.0);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_DOUBLE_EQ(res_data[1], 0.0);
        EXPECT_TRUE(res.is_null_at(2));
        // Replacing just the masked second operand would compute atan2(1, 0).
        EXPECT_DOUBLE_EQ(res_data[2], 0.0);
        EXPECT_TRUE(std::isnan(assert_cast<const ColumnFloat64&>(*left_nested).get_data()[1]));
    }

    {
        // Ignoring either mask on the last two rows would yield log(10, 100) = 2.
        auto left_col = ColumnHelper::create_nullable_column<DataTypeFloat64>(
                {10.0, -5.0, 10.0, 10.0}, {0, 1, 0, 1});
        auto right_col = ColumnHelper::create_nullable_column<DataTypeFloat64>(
                {100.0, 100.0, 100.0, 100.0}, {0, 0, 1, 0});

        Block block;
        Status st = run_binary("log", left_col, nullable_double_type, right_col,
                               nullable_double_type, nullable_double_type, block);
        ASSERT_TRUE(st.ok()) << st.to_string();
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& res_data =
                assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_NEAR(res_data[0], 2.0, 1e-12);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_DOUBLE_EQ(res_data[1], 0.0);
        EXPECT_TRUE(res.is_null_at(2));
        EXPECT_DOUBLE_EQ(res_data[2], 0.0);
        EXPECT_TRUE(res.is_null_at(3));
        EXPECT_DOUBLE_EQ(res_data[3], 0.0);
    }

    {
        auto bases =
                ColumnHelper::create_nullable_column<DataTypeFloat64>({2.0, 4.0, 1.0}, {0, 1, 0});
        ColumnPtr value = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeFloat64>({8.0}, {0}), 3);
        Block block;
        ASSERT_TRUE(run_binary("log", bases, nullable_double_type, value, nullable_double_type,
                               nullable_double_type, block)
                            .ok());
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_NEAR(assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data()[0], 3.0,
                    1e-12);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_TRUE(res.is_null_at(2));

        ColumnPtr null_base = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeFloat64>({2.0}, {1}), 3);
        for (const auto* name : {"log", "atan", "atan2"}) {
            ASSERT_TRUE(run_binary(name, null_base, nullable_double_type, bases,
                                   nullable_double_type, nullable_double_type, block)
                                .ok());
            EXPECT_EQ(block.get_by_position(2).column->size(), 3);
            EXPECT_TRUE(block.get_by_position(2).get_nullable_column_info().only_null);
        }
    }

    // gcd and lcm skip NULL rows directly so neither masked INT64_MIN under NULL nor a valid
    // non-NULL INT64_MIN paired with NULL invokes std::gcd/std::lcm (which aborts on INT_MIN).
    {
        const auto min_int64 = std::numeric_limits<int64_t>::min();
        for (const std::string func_name : {"gcd", "lcm"}) {
            // Nullable inputs with all-zero maps still need a full-length nullable result.
            auto left = ColumnHelper::create_nullable_column<DataTypeInt64>({12, 9}, {0, 0});
            auto right = ColumnHelper::create_nullable_column<DataTypeInt64>({18, 8}, {0, 0});
            ColumnPtr left_const = ColumnConst::create(
                    ColumnHelper::create_nullable_column<DataTypeInt64>({12}, {0}), 2);
            ColumnPtr right_const = ColumnConst::create(
                    ColumnHelper::create_nullable_column<DataTypeInt64>({18}, {0}), 2);
            auto check_no_nulls = [&](const ColumnPtr& a, const ColumnPtr& b, Int64 second_gcd,
                                      Int64 second_lcm) {
                Block block;
                Status st = run_binary(func_name, a, nullable_int64_type, b, nullable_int64_type,
                                       nullable_int64_type, block);
                ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();
                const auto& res = *block.get_by_position(2).column;
                ASSERT_TRUE(res.is_nullable());
                ASSERT_EQ(res.size(), 2);
                ASSERT_FALSE(res.is_null_at(0));
                ASSERT_FALSE(res.is_null_at(1));
                EXPECT_EQ(res[0].get<TYPE_BIGINT>(), func_name == "gcd" ? 6 : 36);
                EXPECT_EQ(res[1].get<TYPE_BIGINT>(), func_name == "gcd" ? second_gcd : second_lcm);
            };
            ASSERT_NO_FATAL_FAILURE(check_no_nulls(left, right, 1, 72));
            ASSERT_NO_FATAL_FAILURE(check_no_nulls(left_const, right, 4, 24));
            ASSERT_NO_FATAL_FAILURE(check_no_nulls(left, right_const, 9, 18));
            ASSERT_NO_FATAL_FAILURE(check_no_nulls(left_const, right_const, 6, 36));

            // Only the right map contributes; an empty left map must not select the unmasked loop.
            {
                auto masked_right =
                        ColumnHelper::create_nullable_column<DataTypeInt64>({18, 8}, {0, 1});
                Block block;
                Status st = run_binary(func_name, left, nullable_int64_type, masked_right,
                                       nullable_int64_type, nullable_int64_type, block);
                ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();
                const auto& res =
                        assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
                EXPECT_EQ(res.get_null_map_column_ptr().get(),
                          block.get_by_position(1).get_nullable_null_map_column().get());
                EXPECT_TRUE(res.is_null_at(1));
                EXPECT_EQ(assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data()[1],
                          0);
            }

            // Vector-vector: masked INT64_MIN under NULL and valid non-NULL INT64_MIN paired with
            // NULL on the opposite side; shared input storage must remain untouched.
            {
                auto left_nested = ColumnHelper::create_column<DataTypeInt64>(
                        {12, min_int64, 6, min_int64, 4, min_int64});
                ColumnPtr left_col = ColumnNullable::create(
                        left_nested,
                        ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0, 1, 1, 0}));
                auto right_col = ColumnHelper::create_nullable_column<DataTypeInt64>(
                        {18, 4, min_int64, min_int64, min_int64, 4}, {0, 0, 1, 1, 0, 1});

                Block block;
                Status st = run_binary(func_name, left_col, nullable_int64_type, right_col,
                                       nullable_int64_type, nullable_int64_type, block);
                ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();

                const auto& res =
                        assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
                const auto& res_data =
                        assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
                EXPECT_FALSE(res.is_null_at(0));
                EXPECT_EQ(res_data[0], func_name == "gcd" ? 6 : 36);
                for (size_t idx : {size_t {1}, size_t {2}, size_t {3}, size_t {4}, size_t {5}}) {
                    EXPECT_TRUE(res.is_null_at(idx)) << func_name << " row " << idx;
                    EXPECT_EQ(res_data[idx], 0) << func_name << " row " << idx;
                }
                EXPECT_FALSE(left_col->is_null_at(2));
                EXPECT_FALSE(right_col->is_null_at(1));
                EXPECT_EQ(assert_cast<const ColumnInt64&>(*left_nested).get_data()[1], min_int64);
            }

            // Mixed-NULL vector-const and all-NULL paired with constant INT64_MIN.
            {
                auto left_col = ColumnHelper::create_nullable_column<DataTypeInt64>({12, min_int64},
                                                                                    {0, 1});
                ColumnPtr right_col =
                        ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({18}), 2);

                Block block;
                Status st = run_binary(func_name, left_col, nullable_int64_type, right_col,
                                       int64_type, nullable_int64_type, block);
                ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();
                const auto& res =
                        assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
                const auto& res_data =
                        assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
                EXPECT_FALSE(res.is_null_at(0));
                EXPECT_EQ(res_data[0], func_name == "gcd" ? 6 : 36);
                EXPECT_EQ(res.get_null_map_column_ptr().get(),
                          block.get_by_position(0).get_nullable_null_map_column().get());
                EXPECT_TRUE(res.is_null_at(1));
                EXPECT_EQ(res_data[1], 0);
            }

            {
                auto left_col =
                        ColumnHelper::create_nullable_column<DataTypeInt64>({12, 4}, {1, 1});
                ColumnPtr right_col = ColumnConst::create(
                        ColumnHelper::create_column<DataTypeInt64>({min_int64}), 2);

                Block block;
                Status st = run_binary(func_name, left_col, nullable_int64_type, right_col,
                                       int64_type, nullable_int64_type, block);
                ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();
                EXPECT_TRUE(block.get_by_position(2).column->only_null());
                EXPECT_EQ(block.get_by_position(2).column->size(), 2);
            }

            // Non-nullable inputs return a non-nullable ColumnInt64.
            {
                Block block;
                Status st = run_binary(func_name, ColumnHelper::create_column<DataTypeInt64>({12}),
                                       int64_type, ColumnHelper::create_column<DataTypeInt64>({18}),
                                       int64_type, int64_type, block);
                ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();
                EXPECT_FALSE(is_column_nullable(*block.get_by_position(2).column));
                EXPECT_EQ(assert_cast<const ColumnInt64&>(*block.get_by_position(2).column)
                                  .get_data()[0],
                          func_name == "gcd" ? 6 : 36);
            }

            // Empty 0-row batch returns an empty nullable column.
            {
                Block block;
                Status st = run_binary(func_name, nullable_int64_type->create_column(),
                                       nullable_int64_type, int64_type->create_column(), int64_type,
                                       nullable_int64_type, block);
                ASSERT_TRUE(st.ok()) << func_name << ": " << st.to_string();
                EXPECT_EQ(block.get_by_position(2).column->size(), 0);
                EXPECT_TRUE(is_column_nullable(*block.get_by_position(2).column));
            }
        }
    }
}

TEST(MathFunctionTest, uniform_nullable_seed_and_bounds_test) {
    auto int64_type = std::make_shared<DataTypeInt64>();
    auto nullable_int64_type = make_nullable(int64_type);
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nullable_double_type = make_nullable(double_type);

    auto run_uniform = [](Block& block, const DataTypePtr& return_type) {
        FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
                "uniform", block.get_columns_with_type_and_name(), return_type);
        EXPECT_NE(func, nullptr);
        block.insert({nullptr, return_type, "result"});
        return func->execute(nullptr, block, {0, 1, 2}, 3, block.rows());
    };

    // BIGINT overload with mixed NULL seed column and shared nested seed untouched.
    {
        auto seed_nested = ColumnHelper::create_column<DataTypeInt64>({101, 999999, 303});
        ColumnPtr seed_col = ColumnNullable::create(
                seed_nested, ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0}));

        Block block;
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({1}), 3),
                      int64_type, "min"});
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({10}), 3),
                      int64_type, "max"});
        block.insert({seed_col, nullable_int64_type, "gen"});

        Status st = run_uniform(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();

        auto expected = [](int64_t seed) {
            std::mt19937_64 generator(seed);
            std::uniform_int_distribution<int64_t> distribution(1, 10);
            return distribution(generator);
        };
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
        EXPECT_EQ(res.get_null_map_column_ptr().get(),
                  block.get_by_position(2).get_nullable_null_map_column().get());
        const auto& res_data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_EQ(res_data[0], expected(101));
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_EQ(res_data[1], 0);
        EXPECT_FALSE(res.is_null_at(2));
        EXPECT_EQ(res_data[2], expected(303));
        EXPECT_EQ(assert_cast<const ColumnInt64&>(*seed_nested).get_data()[1], 999999);
    }

    // DOUBLE overload with nullable const bounds and mixed NULL seed column.
    {
        ColumnPtr min_col = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeFloat64>({1.0}, {0}), 3);
        ColumnPtr max_col = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeFloat64>({10.0}, {0}), 3);
        auto seed_col =
                ColumnHelper::create_nullable_column<DataTypeInt64>({101, 202, 303}, {0, 1, 0});

        Block block;
        block.insert({min_col, nullable_double_type, "min"});
        block.insert({max_col, nullable_double_type, "max"});
        block.insert({seed_col, nullable_int64_type, "gen"});

        Status st = run_uniform(block, nullable_double_type);
        ASSERT_TRUE(st.ok()) << st.to_string();

        auto expected = [](int64_t seed) {
            std::mt19937_64 generator(seed);
            std::uniform_real_distribution<double> distribution(1.0, 10.0);
            return distribution(generator);
        };
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
        EXPECT_EQ(res.get_null_map_column_ptr().get(),
                  block.get_by_position(2).get_nullable_null_map_column().get());
        const auto& res_data =
                assert_cast<const ColumnFloat64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_DOUBLE_EQ(res_data[0], expected(101));
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_DOUBLE_EQ(res_data[1], 0.0);
        EXPECT_FALSE(res.is_null_at(2));
        EXPECT_DOUBLE_EQ(res_data[2], expected(303));
    }

    // All-NULL constant min/max or seed short-circuits to all-NULL without failing min >= max.
    {
        Block block;
        block.insert({ColumnConst::create(
                              ColumnHelper::create_nullable_column<DataTypeInt64>({10}, {1}), 2),
                      nullable_int64_type, "min"});
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({1}), 2),
                      int64_type, "max"});
        block.insert({ColumnHelper::create_column<DataTypeInt64>({101, 202}), int64_type, "gen"});

        Status st = run_uniform(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(block.get_by_position(3).column->only_null());
        EXPECT_EQ(block.get_by_position(3).column->size(), 2);
    }

    // Empty 0-row batch returns empty nullable column.
    {
        Block block;
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({1}), 0),
                      int64_type, "min"});
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({10}), 0),
                      int64_type, "max"});
        block.insert({nullable_int64_type->create_column(), nullable_int64_type, "gen"});

        Status st = run_uniform(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(block.get_by_position(3).column->size(), 0);
        EXPECT_TRUE(is_column_nullable(*block.get_by_position(3).column));
    }
}
} // namespace doris
