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

#include <cmath>
#include <cstddef>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/types.h"
#include "exprs/aggregate/aggregate_function_product.h"
#include "exprs/function/function_test_util.h"
#include "testutil/any_type.h"
#include "testutil/poisoned_storage.h"

namespace doris {
using namespace ut_type;
template <typename T>
struct AnyValue {
    T value {};
    bool is_null = false;

    AnyValue(T v) : value(std::move(v)) {}

    AnyValue(std::nullptr_t) : is_null(true) {}
};

using IntDataSet = std::vector<std::pair<std::vector<AnyValue<int>>, AnyValue<int>>>;
using Ipv4DataSet = std::vector<std::pair<std::vector<AnyValue<IPv4>>, AnyValue<IPv4>>>;
using Ipv6DataSet = std::vector<std::pair<std::vector<AnyValue<IPv6>>, AnyValue<IPv6>>>;

IPv4 ip4_from_string(const std::string& str) {
    IPv4 ret;
    IPv4Value::from_string(ret, str.data(), str.size());
    return ret;
}

IPv6 ip6_from_string(const std::string& str) {
    IPv6 ret;
    IPv6Value::from_string(ret, str.data(), str.size());
    return ret;
}

//TODO: this interlayer could be removed totally
template <typename DataType, typename ReturnType = DataType, typename DataSetType = IntDataSet>
void check_function_array_wrapper(const std::string& func_name, const DataSetType data_set,
                                  PrimitiveType t_idx, PrimitiveType ret_t_idx,
                                  bool nullable = false) {
    InputTypeSet input_types;
    if (!nullable) {
        input_types = {PrimitiveType::TYPE_ARRAY, t_idx};
    } else {
        input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_NULL, t_idx};
    }
    DataSet converted_data_set;
    for (const auto& row : data_set) {
        TestArray array;
        for (auto any_value : row.first) {
            if (any_value.is_null) {
                array.emplace_back(Null());
            } else {
                //ATTN: these static cast is necessary, because AnyType contains certain type! store int8 and get
                // int32 will cause error
                array.emplace_back(static_cast<DataType::FieldType>(any_value.value));
            }
        }
        if (!row.second.is_null) {
            converted_data_set.emplace_back(std::make_pair<InputCell, Expect>(
                    {AnyType {array}}, static_cast<ReturnType::FieldType>(row.second.value)));
        } else {
            converted_data_set.emplace_back(
                    std::make_pair<InputCell, Expect>({AnyType {array}}, Null()));
        }
    }
    static_cast<void>(check_function<ReturnType, true>(func_name, input_types, converted_data_set));
}

TEST(VFunctionArrayAggregationTest, TestArrayMin) {
    const std::string func_name = "array_min";
    IntDataSet data_set = {
            {{}, nullptr},
            {{1, 2, 3}, 1},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_TINYINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_SMALLINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_FLOAT));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE));
    Ipv4DataSet ipv4_data_set = {
            {{}, nullptr},
            {{ip4_from_string("192.168.1.1"), ip4_from_string("192.168.1.2"),
              ip4_from_string("192.168.1.3")},
             ip4_from_string("192.168.1.1")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv4>(
            func_name, data_set, PrimitiveType::TYPE_IPV4, PrimitiveType::TYPE_IPV4));
    Ipv6DataSet ipv6_data_set = {
            {{}, nullptr},
            {{ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
             ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv6>(
            func_name, data_set, PrimitiveType::TYPE_IPV6, PrimitiveType::TYPE_IPV6));
}

TEST(VFunctionArrayAggregationTest, TestArrayMinNullable) {
    const std::string func_name = "array_min";
    IntDataSet data_set = {
            {{}, nullptr},
            {{nullptr}, nullptr},
            {{1, nullptr, 3}, 1},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_TINYINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_SMALLINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_FLOAT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE, true));
    Ipv4DataSet ipv4_data_set = {
            {{}, nullptr},
            {{ip4_from_string("192.168.1.1"), ip4_from_string("192.168.1.2"),
              ip4_from_string("192.168.1.3")},
             ip4_from_string("192.168.1.1")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv4>(
            func_name, data_set, PrimitiveType::TYPE_IPV4, PrimitiveType::TYPE_IPV4, true));
    Ipv6DataSet ipv6_data_set = {
            {{}, nullptr},
            {{ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
             ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv6>(
            func_name, data_set, PrimitiveType::TYPE_IPV6, PrimitiveType::TYPE_IPV6, true));
}

TEST(VFunctionArrayAggregationTest, TestArrayMax) {
    const std::string func_name = "array_max";
    IntDataSet data_set = {
            {{}, nullptr},
            {{1, 2, 3}, 3},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_TINYINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_SMALLINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_FLOAT));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE));
    Ipv4DataSet ipv4_data_set = {
            {{}, nullptr},
            {{ip4_from_string("192.168.1.1"), ip4_from_string("192.168.1.2"),
              ip4_from_string("192.168.1.3")},
             ip4_from_string("192.168.1.1")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv4>(
            func_name, data_set, PrimitiveType::TYPE_IPV4, PrimitiveType::TYPE_IPV4));
    Ipv6DataSet ipv6_data_set = {
            {{}, nullptr},
            {{ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
             ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv6>(
            func_name, data_set, PrimitiveType::TYPE_IPV6, PrimitiveType::TYPE_IPV6));
}

TEST(VFunctionArrayAggregationTest, TestArrayMaxNullable) {
    const std::string func_name = "array_max";
    IntDataSet data_set = {
            {{}, nullptr},
            {{nullptr}, nullptr},
            {{1, nullptr, 3}, 3},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_TINYINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_SMALLINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_FLOAT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE, true));
    Ipv4DataSet ipv4_data_set = {
            {{}, nullptr},
            {{ip4_from_string("192.168.1.1"), ip4_from_string("192.168.1.2"),
              ip4_from_string("192.168.1.3")},
             ip4_from_string("192.168.1.1")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv4>(
            func_name, data_set, PrimitiveType::TYPE_IPV4, PrimitiveType::TYPE_IPV4, true));
    Ipv6DataSet ipv6_data_set = {
            {{}, nullptr},
            {{ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888"),
              ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
             ip6_from_string("2001:db8:3333:4444:5555:6666:7777:8888")},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeIPv6>(
            func_name, data_set, PrimitiveType::TYPE_IPV6, PrimitiveType::TYPE_IPV6, true));
}

TEST(VFunctionArrayAggregationTest, TestArraySum) {
    const std::string func_name = "array_sum";
    IntDataSet data_set = {
            {{}, nullptr},
            {{1, 2, 3}, 6},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_BIGINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_BIGINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_BIGINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128, DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_DOUBLE));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE));
}

TEST(VFunctionArrayAggregationTest, TestArraySumNullable) {
    const std::string func_name = "array_sum";
    IntDataSet data_set = {
            {{}, nullptr},
            {{nullptr}, nullptr},
            {{1, nullptr, 3}, 4},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_BIGINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_BIGINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_BIGINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128, DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_DOUBLE, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE, true));
}

TEST(VFunctionArrayAggregationTest, TestArrayAverage) {
    const std::string func_name = "array_avg";
    IntDataSet data_set = {
            {{}, nullptr},
            {{1, 2, 3}, 2},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_DOUBLE));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_DOUBLE));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_DOUBLE));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_DOUBLE));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_DOUBLE));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_DOUBLE));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE));
}

TEST(VFunctionArrayAggregationTest, TestArrayAverageNullable) {
    const std::string func_name = "array_avg";
    IntDataSet data_set = {
            {{}, nullptr},
            {{nullptr}, nullptr},
            {{1, nullptr, 3}, 2},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt8, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_TINYINT, PrimitiveType::TYPE_DOUBLE, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt16, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_SMALLINT, PrimitiveType::TYPE_DOUBLE, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt32, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_DOUBLE, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_DOUBLE, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_DOUBLE, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_DOUBLE, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE, true));
}

TEST(VFunctionArrayAggregationTest, TestArrayAverageLargeIntegers) {
    const std::string func_name = "array_avg";
    // The sum is 1. A double sum loses the 1 next to the large values and gives 0.
    std::vector<std::pair<std::vector<AnyValue<Int64>>, AnyValue<double>>> bigint_data_set = {
            {{std::numeric_limits<Int64>::max(), 1, -std::numeric_limits<Int64>::max()}, 1.0 / 3},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt64, DataTypeFloat64>(
            func_name, bigint_data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_DOUBLE));
    std::vector<std::pair<std::vector<AnyValue<Int128>>, AnyValue<double>>> largeint_data_set = {
            {{std::numeric_limits<Int128>::max(), 1, -std::numeric_limits<Int128>::max()}, 1.0 / 3},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt128, DataTypeFloat64>(
            func_name, largeint_data_set, PrimitiveType::TYPE_LARGEINT,
            PrimitiveType::TYPE_DOUBLE));
}

TEST(VFunctionArrayAggregationTest, TestArrayProduct) {
    const std::string func_name = "array_product";
    IntDataSet data_set = {
            {{}, nullptr},
            {{1, 2, 3}, 6},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt32, DataTypeInt32>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128, DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32, DataTypeFloat32>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_FLOAT));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE));
}

TEST(VFunctionArrayAggregationTest, TestArrayProductFloatSequentialOrder) {
    const std::string func_name = "array_product";
    std::vector<std::pair<std::vector<AnyValue<double>>, AnyValue<double>>> double_data_set = {
            {{std::ldexp(1.0, 600), std::ldexp(1.0, -400), std::ldexp(1.0, 600),
              std::ldexp(1.0, -400)},
             std::ldexp(1.0, 400)},
            {{std::ldexp(1.0, -600), std::ldexp(1.0, 400), std::ldexp(1.0, -600),
              std::ldexp(1.0, 400)},
             std::ldexp(1.0, -400)},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64, DataTypeFloat64>(
            func_name, double_data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE));
}

TEST(VFunctionArrayAggregationTest, TestArrayProductNullable) {
    const std::string func_name = "array_product";
    IntDataSet data_set = {
            {{}, nullptr},
            {{nullptr}, nullptr},
            {{1, nullptr, 3}, 3},
    };
    static_cast<void>(check_function_array_wrapper<DataTypeInt32, DataTypeInt32>(
            func_name, data_set, PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt64, DataTypeInt64>(
            func_name, data_set, PrimitiveType::TYPE_BIGINT, PrimitiveType::TYPE_BIGINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeInt128, DataTypeInt128>(
            func_name, data_set, PrimitiveType::TYPE_LARGEINT, PrimitiveType::TYPE_LARGEINT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat32, DataTypeFloat32>(
            func_name, data_set, PrimitiveType::TYPE_FLOAT, PrimitiveType::TYPE_FLOAT, true));
    static_cast<void>(check_function_array_wrapper<DataTypeFloat64, DataTypeFloat64>(
            func_name, data_set, PrimitiveType::TYPE_DOUBLE, PrimitiveType::TYPE_DOUBLE, true));
}

template <typename Data, typename Value>
concept product_without_multiplier = requires(Data data, Value value) {
    data.add(value);
    data.merge(data);
} && !requires(Data data, Value value) {
    data.add(value, value);
} && !requires(Data data, Value value) { data.merge(data, value); };

template <typename Function>
concept has_product_scale_field = requires(Function fn) { fn.scale; };

template <typename Function>
concept has_product_multiplier_field = requires(Function fn) { fn.multiplier; };

template <typename Function>
concept has_product_scale = requires(Function fn) { fn.test_scale(); };

template <typename Function>
concept has_product_multiplier = requires(Function fn) { fn.test_multiplier(); };

TEST(VFunctionArrayAggregationTest, TestArrayProductDirectStateAndMerge) {
    static_assert(
            product_without_multiplier<AggregateFunctionProductData<TYPE_DECIMALV2>, Decimal128V2>);
    static_assert(sizeof(AggregateFunctionProduct<TYPE_INT, TYPE_INT,
                                                  AggregateFunctionProductData<TYPE_INT>>) <
                  sizeof(AggregateFunctionProduct<TYPE_DECIMAL128I, TYPE_DECIMAL128I,
                                                  AggregateFunctionProductData<TYPE_DECIMAL128I>>));

    Arena arena;
    auto merge_product = [&arena](auto& fn, const IColumn& input, IColumn& output) {
        AggregateFunctionGuard state1(&fn);
        AggregateFunctionGuard state2(&fn);
        fn.reset(state1.data());
        fn.reset(state2.data());

        const IColumn* cols[] = {&input};
        fn.add(state1.data(), cols, 0, arena);
        fn.add(state1.data(), cols, 1, arena);
        fn.add(state2.data(), cols, 2, arena);
        fn.merge(state1.data(), state2.data(), arena);
        fn.insert_result_into(state1.data(), output);
    };

    {
        using Data = AggregateFunctionProductData<TYPE_INT>;
        using Function = AggregateFunctionProduct<TYPE_INT, TYPE_INT, Data>;
        static_assert(product_without_multiplier<Data, Int32>);
        static_assert(!has_product_scale_field<Function>);
        static_assert(!has_product_multiplier_field<Function>);
        static_assert(!has_product_scale<Function>);
        static_assert(!has_product_multiplier<Function>);

        PoisonedStorage<Function> fn_storage(0xAA, DataTypes {std::make_shared<DataTypeInt32>()});
        auto col = ColumnInt32::create();
        col->insert_value(2);
        col->insert_value(3);
        col->insert_value(4);
        auto out = ColumnInt32::create();
        merge_product(*fn_storage, *col, *out);
        ASSERT_EQ(out->size(), 1u);
        EXPECT_EQ(out->get_data()[0], 24);
    }

    {
        using Data = AggregateFunctionProductData<TYPE_DOUBLE>;
        using Function = AggregateFunctionProduct<TYPE_DOUBLE, TYPE_DOUBLE, Data>;
        static_assert(product_without_multiplier<Data, double>);
        static_assert(!has_product_scale_field<Function>);
        static_assert(!has_product_multiplier_field<Function>);
        static_assert(!has_product_scale<Function>);
        static_assert(!has_product_multiplier<Function>);

        PoisonedStorage<Function> fn_storage(0xAA, DataTypes {std::make_shared<DataTypeFloat64>()});
        auto col = ColumnFloat64::create();
        col->insert_value(2.5);
        col->insert_value(3.0);
        col->insert_value(4.0);
        auto out = ColumnFloat64::create();
        merge_product(*fn_storage, *col, *out);
        ASSERT_EQ(out->size(), 1u);
        EXPECT_DOUBLE_EQ(out->get_data()[0], 30.0);
    }

    {
        using Data = AggregateFunctionProductData<TYPE_DECIMAL128I>;
        using Function = AggregateFunctionProduct<TYPE_DECIMAL128I, TYPE_DECIMAL128I, Data>;
        static_assert(has_product_scale_field<Function>);
        static_assert(has_product_multiplier_field<Function>);
        PoisonedStorage<Function> dec_fn_storage(
                0xAA, DataTypes {std::make_shared<DataTypeDecimal128>(10, 2)});
        auto& dec_fn = *dec_fn_storage;
        EXPECT_EQ(dec_fn.test_scale(), 2u);
        ASSERT_EQ(dec_fn.test_multiplier().value, 100);

        auto col = ColumnDecimal128V3::create(0, 2);
        col->insert_value(Decimal128V3::from_int_frac(2, 0, 2));
        col->insert_value(Decimal128V3::from_int_frac(3, 0, 2));
        col->insert_value(Decimal128V3::from_int_frac(4, 0, 2));
        auto out = ColumnDecimal128V3::create(0, 2);
        merge_product(dec_fn, *col, *out);
        ASSERT_EQ(out->size(), 1u);
        EXPECT_EQ(out->get_data()[0].value, 2400);
    }

    {
        using Data = AggregateFunctionProductData<TYPE_DECIMAL128I>;
        using Function = AggregateFunctionProduct<TYPE_DECIMAL32, TYPE_DECIMAL128I, Data>;
        static_assert(has_product_scale_field<Function>);
        static_assert(has_product_multiplier_field<Function>);
        PoisonedStorage<Function> widen_fn_storage(
                0xAA, DataTypes {std::make_shared<DataTypeDecimal32>(9, 2)});
        auto& widen_fn = *widen_fn_storage;
        EXPECT_EQ(widen_fn.test_scale(), 2u);
        ASSERT_EQ(widen_fn.test_multiplier().value, 100);

        auto col = ColumnDecimal32::create(0, 2);
        col->insert_value(Decimal32::from_int_frac(2, 0, 2));
        col->insert_value(Decimal32::from_int_frac(3, 0, 2));
        col->insert_value(Decimal32::from_int_frac(4, 0, 2));
        auto out = ColumnDecimal128V3::create(0, 2);
        merge_product(widen_fn, *col, *out);
        ASSERT_EQ(out->size(), 1u);
        EXPECT_EQ(out->get_data()[0].value, 2400);
    }
}

} // namespace doris
