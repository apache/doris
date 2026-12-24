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

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/data_type_ipv6.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/types.h"
#include "core/value/timestamp_ns_value.h"
#include "core/value/timestamptz_value.h"
#include "core/value/uuid_value.h"
#include "core/value/vdatetime_value.h"
#include "exprs/aggregate/aggregate_function_product.h"
#include "exprs/function/function.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "testutil/any_type.h"
#include "testutil/function_utils.h"
#include "testutil/poisoned_storage.h"
#include "util/defer_op.h"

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

namespace {

void execute_array_function(const std::string& name, Block& block, const DataTypePtr& result_type,
                            int expected_code = ErrorCode::OK) {
    auto function = SimpleFunctionFactory::instance().get_function(
            name, block.get_columns_with_type_and_name(), result_type);
    ASSERT_NE(function, nullptr);
    FunctionUtils utils(result_type, {block.get_by_position(0).type}, false);
    auto* context = utils.get_fn_ctx();
    using Scope = FunctionContext::FunctionStateScope;
    ASSERT_TRUE(function->open(context, Scope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(function->open(context, Scope::THREAD_LOCAL).ok());
    block.insert({nullptr, result_type, "result"});
    Defer close([&] {
        EXPECT_TRUE(function->close(context, Scope::THREAD_LOCAL).ok());
        EXPECT_TRUE(function->close(context, Scope::FRAGMENT_LOCAL).ok());
    });
    // IFunctionBase::execute converts product overflow to Status. Check the original exception.
    auto prepared = function->prepare(context, block, {0}, 1);
    auto status = prepared->execute(context, block, {0}, 1, block.rows());
    ASSERT_EQ(status.code(), expected_code) << status;
}

template <PrimitiveType Result>
void check_array_result(
        const IColumn* column,
        const std::vector<std::optional<typename PrimitiveTypeTraits<Result>::CppType>>& expected,
        UInt32 scale) {
    using Output = PrimitiveTypeTraits<Result>;
    using R = Output::CppType;
    const auto* result = check_and_get_column<ColumnNullable>(column);
    ASSERT_NE(result, nullptr);
    ASSERT_EQ(result->size(), expected.size());
    const auto* output =
            check_and_get_column<typename Output::ColumnType>(result->get_nested_column());
    ASSERT_NE(output, nullptr);
    if constexpr (is_decimalv3(Result)) {
        EXPECT_EQ(output->get_scale(), scale);
    }
    for (size_t row = 0; row < expected.size(); ++row) {
        SCOPED_TRACE(row);
        EXPECT_EQ(result->is_null_at(row), !expected[row].has_value());
        if (!expected[row].has_value()) {
            continue;
        }
        const R actual = output->get_element(row);
        const R want = *expected[row];
        if constexpr (std::is_floating_point_v<R>) {
            // Include the first NaN payload and the sign of zero in the comparison.
            EXPECT_EQ(std::memcmp(&actual, &want, sizeof(R)), 0) << actual << " vs " << want;
        } else {
            EXPECT_EQ(actual, want);
        }
    }
}

// Build the nested column directly so NULL slots retain their poison payloads.
template <PrimitiveType Element>
struct ArrayAggregationBlock {
    using Input = PrimitiveTypeTraits<Element>;
    using T = Input::CppType;
    template <PrimitiveType Result>
    using Expected = std::vector<std::optional<typename PrimitiveTypeTraits<Result>::CppType>>;
    std::vector<T> values;
    std::vector<UInt64> offsets;
    std::vector<UInt8> nulls;
    UInt32 scale = 2;

    template <PrimitiveType Type>
    static DataTypePtr make_type(UInt32 decimal_scale) {
        using DataType = typename PrimitiveTypeTraits<Type>::DataType;
        if constexpr (is_decimalv3(Type)) {
            return std::make_shared<DataType>(max_decimal_precision<Type>(), decimal_scale);
        } else if constexpr (is_string_type(Type)) {
            return std::make_shared<DataType>(64, Type);
        } else if constexpr (Type == TYPE_DATETIMEV2) {
            return std::make_shared<DataType>(6);
        } else {
            return std::make_shared<DataType>();
        }
    }

    template <PrimitiveType Result = Element>
    void check(const std::string& name, const Expected<Result>& expected,
               std::optional<UInt32> result_scale = std::nullopt) const {
        SCOPED_TRACE(name);
        SCOPED_TRACE(static_cast<int>(Element));
        SCOPED_TRACE(static_cast<int>(Result));
        auto input_type = make_type<Element>(scale);
        auto data = input_type->create_column();
        auto& typed = assert_cast<typename Input::ColumnType&>(*data);
        for (const auto& value : values) {
            typed.insert_value(value);
        }
        auto mask = ColumnUInt8::create(values.size(), 0);
        if (!nulls.empty()) {
            ASSERT_EQ(nulls.size(), values.size());
            std::ranges::copy(nulls, mask->get_data().data());
        }
        MutableColumnPtr nested = ColumnNullable::create(std::move(data), std::move(mask));
        auto ends = ColumnArray::ColumnOffsets::create(offsets.size());
        std::ranges::copy(offsets, ends->get_data().data());
        auto array = ColumnArray::create(std::move(nested), std::move(ends));
        auto type = std::make_shared<DataTypeArray>(input_type);
        auto result_type = make_nullable(make_type<Result>(result_scale.value_or(scale)));
        Block block;
        block.insert({std::move(array), type, "array"});
        ASSERT_NO_FATAL_FAILURE(execute_array_function(name, block, result_type));

        check_array_result<Result>(block.get_by_position(1).column.get(), expected,
                                   result_scale.value_or(scale));
    }
};

template <PrimitiveType Element>
using NumericArrayBlock = ArrayAggregationBlock<Element>;

template <PrimitiveType Element>
void check_long_numeric_arrays() {
    using T = PrimitiveTypeTraits<Element>::CppType;
    constexpr auto integer_sum = Element == TYPE_LARGEINT ? TYPE_LARGEINT : TYPE_BIGINT;
    constexpr auto sum_type = is_float_or_double(Element) ? TYPE_DOUBLE : integer_sum;
    NumericArrayBlock<Element> input {
            .values = {-7, 1, 2, 3}, .offsets = {0, 1, 4, 304, 304, 641}, .nulls = {}};
    input.values.resize(304, 1);
    input.values[64] = -10;
    input.values[303] = 11;
    input.values.resize(641, -1);
    input.values[350] = 12;
    input.values[640] = -14;
    auto check = [&] {
        input.template check<sum_type>("array_sum", {std::nullopt, -7, 6, 299, std::nullopt, -337});
        input.template check<TYPE_DOUBLE>("array_avg",
                                          {std::nullopt, -7, 2, 299.0 / 300, std::nullopt, -1});
        input.check("array_min", {std::nullopt, -7, 1, -10, std::nullopt, -14});
        input.check("array_max", {std::nullopt, -7, 3, 11, std::nullopt, 12});
    };
    check();
    input.nulls.resize(input.values.size(), 0);
    check();
    input.nulls[64] = input.nulls[640] = 1;
    input.values[64] = std::numeric_limits<T>::max();
    input.values[640] = std::numeric_limits<T>::lowest();
    input.template check<sum_type>("array_sum", {std::nullopt, -7, 6, 309, std::nullopt, -323});
    input.template check<TYPE_DOUBLE>(
            "array_avg", {std::nullopt, -7, 2, 309.0 / 299, std::nullopt, -323.0 / 336});
    input.check("array_min", {std::nullopt, -7, 1, 1, std::nullopt, -1});
    input.check("array_max", {std::nullopt, -7, 3, 11, std::nullopt, 12});
}

TEST(VFunctionArrayAggregationTest, LongArraysAndMixedRows) {
    check_long_numeric_arrays<TYPE_INT>();
    check_long_numeric_arrays<TYPE_BIGINT>();
    check_long_numeric_arrays<TYPE_LARGEINT>();
    check_long_numeric_arrays<TYPE_FLOAT>();
    check_long_numeric_arrays<TYPE_DOUBLE>();
}

TEST(VFunctionArrayAggregationTest, BooleanExtremes) {
    NumericArrayBlock<TYPE_BOOLEAN> input {
            .values = {1, 0, 1, 0, 1}, .offsets = {0, 1, 3, 5}, .nulls = {}};
    input.check("array_min", {std::nullopt, 1, 0, 0});
    input.check("array_max", {std::nullopt, 1, 1, 1});
    input.nulls = {1, 1, 0, 0, 1};
    input.check("array_min", {std::nullopt, std::nullopt, 1, 0});
    input.check("array_max", {std::nullopt, std::nullopt, 1, 0});
}

template <PrimitiveType Element>
void check_poisoned_nulls(typename PrimitiveTypeTraits<Element>::CppType high,
                          typename PrimitiveTypeTraits<Element>::CppType low) {
    constexpr auto sum_type = is_float_or_double(Element) ? TYPE_DOUBLE : TYPE_BIGINT;
    NumericArrayBlock<Element> input {.values = {high, low, low, 2, high, 3, low},
                                      .offsets = {0, 2, 7},
                                      .nulls = {1, 1, 1, 0, 1, 0, 1}};
    input.template check<sum_type>("array_sum", {std::nullopt, std::nullopt, 5});
    input.template check<TYPE_DOUBLE>("array_avg", {std::nullopt, std::nullopt, 2.5});
    input.check("array_min", {std::nullopt, std::nullopt, 2});
    input.check("array_max", {std::nullopt, std::nullopt, 3});
    input.check("array_product", {std::nullopt, std::nullopt, 6});

    input.nulls.assign(input.values.size(), 1);
    const auto none = std::nullopt;
    input.template check<sum_type>("array_sum", {none, none, none});
    input.template check<TYPE_DOUBLE>("array_avg", {none, none, none});
    input.check("array_min", {none, none, none});
    input.check("array_max", {none, none, none});
    input.check("array_product", {none, none, none});
    input.nulls.assign(input.values.size(), 0);
    input.values.assign(input.values.size(), 2);
    input.check("array_product", {std::nullopt, 4, 32});
}

TEST(VFunctionArrayAggregationTest, PoisonedNullSlots) {
    check_poisoned_nulls<TYPE_INT>(std::numeric_limits<Int32>::max(),
                                   std::numeric_limits<Int32>::min());
    check_poisoned_nulls<TYPE_FLOAT>(std::numeric_limits<float>::quiet_NaN(),
                                     std::numeric_limits<float>::infinity());
    check_poisoned_nulls<TYPE_DOUBLE>(std::numeric_limits<double>::quiet_NaN(),
                                      std::numeric_limits<double>::infinity());
}

template <PrimitiveType Element>
void check_floating_extremes() {
    using T = PrimitiveTypeTraits<Element>::CppType;
    const T nan = std::numeric_limits<T>::quiet_NaN();
    const T inf = std::numeric_limits<T>::infinity();
    NumericArrayBlock<Element> input {
            .values = {1, nan, nan, 1, nan, 2, -inf, nan, -nan, 1, inf, -inf, 1, inf},
            .offsets = {2, 4, 7, 9, 11, 14},
            .nulls = {}};
    input.check("array_min", {1, 1, -inf, nan, 1, -inf});
    input.check("array_max", {nan, nan, nan, nan, inf, inf});
    input.nulls.assign(input.values.size(), 0);
    input.nulls[0] = input.nulls[2] = input.nulls[7] = 1;
    input.check("array_min", {nan, 1, -inf, -nan, 1, -inf});
    input.check("array_max", {nan, 1, nan, -nan, inf, inf});

    NumericArrayBlock<Element> long_rows {
            .values = std::vector<T>(900, 1), .offsets = {300, 600, 900}, .nulls = {}};
    long_rows.values[0] = nan;
    long_rows.values[145] = -nan;
    long_rows.values[450] = -nan;
    long_rows.values[599] = nan;
    long_rows.values[899] = nan;
    long_rows.values[799] = -inf;
    long_rows.check("array_min", {1, 1, -inf});
    long_rows.check("array_max", {nan, -nan, nan});
    long_rows.nulls.resize(900, 0);
    long_rows.nulls[0] = long_rows.nulls[450] = long_rows.nulls[899] = 1;
    long_rows.check("array_min", {1, 1, -inf});
    long_rows.check("array_max", {-nan, nan, 1});

    // One full block after the seed, with the opposite zero in the scalar tail.
    constexpr size_t len = 128 / sizeof(T) + 2;
    NumericArrayBlock<Element> short_zeros {
            .values = std::vector<T>(2 * len, 1), .offsets = {len, 2 * len}, .nulls = {}};
    std::fill(short_zeros.values.begin() + len, short_zeros.values.end(), -1);
    short_zeros.values[8] = short_zeros.values[2 * len - 1] = -T {0};
    short_zeros.values[len - 1] = short_zeros.values[len + 8] = T {0};
    short_zeros.check("array_min", {-T {0}, -1});
    short_zeros.check("array_max", {1, T {0}});
    short_zeros.values[0] = nan;
    short_zeros.check("array_min", {-T {0}, -1});

    // The first zero in input order is in a later lane than the second zero.
    NumericArrayBlock<Element> zeros {
            .values = std::vector<T>(600, 1), .offsets = {300, 600}, .nulls = {}};
    std::fill(zeros.values.begin() + 300, zeros.values.end(), -1);
    zeros.values[8] = zeros.values[333] = -T {0};
    zeros.values[33] = zeros.values[308] = T {0};
    zeros.check("array_min", {-T {0}, -1});
    zeros.check("array_max", {1, T {0}});
}

TEST(VFunctionArrayAggregationTest, FloatingPointOrdering) {
    check_floating_extremes<TYPE_FLOAT>();
    check_floating_extremes<TYPE_DOUBLE>();
}

template <PrimitiveType Element>
void check_integer_precision() {
    using T = PrimitiveTypeTraits<Element>::CppType;
    constexpr T large = std::numeric_limits<T>::max();
    NumericArrayBlock<Element> input {
            .values = std::vector<T>(337, 0), .offsets = {337}, .nulls = {}};
    input.values[0] = large;
    input.values[150] = 1;
    input.values[336] = -large;
    input.check("array_sum", {1});
    input.check("array_min", {-large});
    input.check("array_max", {large});
    input.template check<TYPE_DOUBLE>("array_avg", {1.0 / 337});
    input.nulls.resize(337, 0);
    input.nulls[1] = 1;
    input.values[1] = large;
    input.template check<TYPE_DOUBLE>("array_avg", {1.0 / 336});
    input.check("array_sum", {1});
}

TEST(VFunctionArrayAggregationTest, LongIntegerPrecision) {
    check_integer_precision<TYPE_BIGINT>();
    check_integer_precision<TYPE_LARGEINT>();
    const Int64 large = std::numeric_limits<Int64>::max();
    NumericArrayBlock<TYPE_BIGINT> input {.values = {large, large}, .offsets = {2}, .nulls = {}};
    input.check<TYPE_DOUBLE>("array_avg", {static_cast<double>(large)});
}

TEST(VFunctionArrayAggregationTest, ProductOverflow) {
    NumericArrayBlock<TYPE_INT> input {.values = {100000, 50000, 0}, .offsets = {3}, .nulls = {}};
    try {
        input.check("array_product", {0});
        FAIL() << "Expected overflow before the zero factor";
    } catch (const Exception& e) {
        const std::string message = e.what();
        EXPECT_NE(message.find("Product overflow"), std::string::npos);
        EXPECT_NE(message.find("50000 * 100000"), std::string::npos);
    }
    constexpr Int128 large = Int128 {1} << 126;
    NumericArrayBlock<TYPE_LARGEINT> wide {
            .values = {large, 2, -2}, .offsets = {3}, .nulls = {0, 1, 0}};
    wide.check("array_product", {std::numeric_limits<Int128>::min()});
    wide.nulls[1] = 0;
    EXPECT_THROW(wide.check("array_product", {0}), Exception);
}

template <PrimitiveType Element>
void check_string_array_extremes() {
    const String first = "alpha-0123456789-long-a";
    const String last = "alpha-0123456789-long-z";
    ArrayAggregationBlock<Element> input {.values = {"solo", last, first, "alpha", "", "b"},
                                          .offsets = {0, 1, 4, 6},
                                          .nulls = {}};
    input.check("array_min", {std::nullopt, "solo", "alpha", ""});
    input.check("array_max", {std::nullopt, "solo", last, "b"});

    input = {.values = {"zzzz", "", "", last, "zzzz", first, "abc", "ab"},
             .offsets = {0, 2, 6, 8},
             .nulls = {1, 1, 1, 0, 1, 0, 0, 0}};
    input.check("array_min", {std::nullopt, std::nullopt, first, "ab"});
    input.check("array_max", {std::nullopt, std::nullopt, last, "abc"});
}

TEST(VFunctionArrayAggregationTest, StringExtremes) {
    check_string_array_extremes<TYPE_CHAR>();
    check_string_array_extremes<TYPE_VARCHAR>();
    check_string_array_extremes<TYPE_STRING>();
}

template <PrimitiveType Element>
void check_ordered_array_extremes(typename PrimitiveTypeTraits<Element>::CppType low,
                                  typename PrimitiveTypeTraits<Element>::CppType middle,
                                  typename PrimitiveTypeTraits<Element>::CppType high) {
    ArrayAggregationBlock<Element> input {
            .values = {high, low, middle, high}, .offsets = {0, 3, 4}, .nulls = {}};
    input.check("array_min", {std::nullopt, low, high});
    input.check("array_max", {std::nullopt, high, high});
    input = {.values = {low, high, low, middle, high, high, middle, low},
             .offsets = {2, 5, 8},
             .nulls = {1, 1, 1, 0, 1, 0, 0, 0}};
    input.check("array_min", {std::nullopt, middle, low});
    input.check("array_max", {std::nullopt, middle, high});
}

TEST(VFunctionArrayAggregationTest, TemporalExtremes) {
    using Date = DateV2Value<DateV2ValueType>;
    using DateTime = DateV2Value<DateTimeV2ValueType>;
    Date before, leap_day, after;
    ASSERT_TRUE(before.check_range_and_set_time(2024, 2, 28, 0, 0, 0, 0));
    ASSERT_TRUE(leap_day.check_range_and_set_time(2024, 2, 29, 0, 0, 0, 0));
    ASSERT_TRUE(after.check_range_and_set_time(2024, 3, 1, 0, 0, 0, 0));
    check_ordered_array_extremes<TYPE_DATEV2>(before, leap_day, after);

    auto early = DateTime::create_from_olap_datetime(20240229235959);
    auto late = early;
    late.set_microsecond(999999);
    const auto midnight = DateTime::create_from_olap_datetime(20240301000000);
    check_ordered_array_extremes<TYPE_DATETIMEV2>(early, late, midnight);
    check_ordered_array_extremes<TYPE_TIMESTAMPTZ>(TimestampTzValue(early), TimestampTzValue(late),
                                                   TimestampTzValue(midnight));
    check_ordered_array_extremes<TYPE_TIMESTAMP_NS>(TimeStampNsValue(-1), TimeStampNsValue(0),
                                                    TimeStampNsValue(1));
}

TEST(VFunctionArrayAggregationTest, AddressAndUuidExtremes) {
    check_ordered_array_extremes<TYPE_IPV4>(ip4_from_string("1.2.3.4"), ip4_from_string("10.0.0.1"),
                                            ip4_from_string("250.0.0.1"));
    check_ordered_array_extremes<TYPE_IPV6>(ip6_from_string("::1"), ip6_from_string("2001:db8::1"),
                                            ip6_from_string("ffff::1"));
    UUIDValueType low, middle, high;
    ASSERT_TRUE(UUIDValue::from_string(low, "00000000-0000-4000-8000-000000000001"));
    ASSERT_TRUE(UUIDValue::from_string(middle, "00000000-0000-4000-8000-000000000002"));
    ASSERT_TRUE(UUIDValue::from_string(high, "ffffffff-ffff-4fff-8000-000000000000"));
    check_ordered_array_extremes<TYPE_UUID>(low, middle, high);
}

template <PrimitiveType Element, PrimitiveType Result>
void check_decimal_reductions() {
    using T = typename PrimitiveTypeTraits<Element>::CppType;
    using R = typename PrimitiveTypeTraits<Result>::CppType;
    ArrayAggregationBlock<Element> input {
            .values = {T(-123), T(200), T(500)}, .offsets = {0, 2, 3}, .nulls = {}, .scale = 2};
    input.template check<Result>("array_sum", {std::nullopt, R(77), R(500)}, 2);
    input.template check<Result>("array_avg", {std::nullopt, R(3850), R(50000)}, 4);
    input.template check<Result>("array_product", {std::nullopt, R(-246), R(500)}, 2);

    input = {.values = {T(900), T(-900), T(-900), T(125), T(900), T(-250), T(303), T(-123)},
             .offsets = {0, 2, 7, 8},
             .nulls = {1, 1, 1, 0, 1, 0, 0, 0},
             .scale = 2};
    input.template check<Result>("array_sum", {std::nullopt, std::nullopt, R(178), R(-123)}, 2);
    input.template check<Result>("array_avg", {std::nullopt, std::nullopt, R(5933), R(-12300)}, 4);
    // Rescale after each factor. 1.25 * -2.50 truncates to -3.12 before multiplying by 3.03.
    input.template check<Result>("array_product", {std::nullopt, std::nullopt, R(-945), R(-123)},
                                 2);
    input.scale = 6;
    input.template check<Result>("array_avg", {std::nullopt, std::nullopt, R(59), R(-123)}, 6);
}

template <PrimitiveType Element>
void check_decimal_arrays() {
    using T = typename PrimitiveTypeTraits<Element>::CppType;
    check_ordered_array_extremes<Element>(T(-250), T(0), T(125));
    if constexpr (Element != TYPE_DECIMAL256) {
        check_decimal_reductions<Element, TYPE_DECIMAL128I>();
    }
    check_decimal_reductions<Element, TYPE_DECIMAL256>();
}

TEST(VFunctionArrayAggregationTest, DecimalV3) {
    check_decimal_arrays<TYPE_DECIMAL32>();
    check_decimal_arrays<TYPE_DECIMAL64>();
    check_decimal_arrays<TYPE_DECIMAL128I>();
    check_decimal_arrays<TYPE_DECIMAL256>();

    const auto large = DataTypeDecimal256::get_scale_multiplier(40);
    ArrayAggregationBlock<TYPE_DECIMAL256> input {.values = {Decimal256(large), Decimal256(-200)},
                                                  .offsets = {2},
                                                  .nulls = {},
                                                  .scale = 2};
    input.check("array_sum", {Decimal256(large - 200)}, 2);
    input.check("array_product", {Decimal256(large * -2)}, 2);
}

TEST(VFunctionArrayAggregationTest, RejectDecimalNarrowing) {
    const auto type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeDecimal256>(76, 4));
    const auto result = make_nullable(std::make_shared<DataTypeDecimal128>(38, 4));
    for (const auto* name : {"array_sum", "array_avg", "array_product"}) {
        auto array = type->create_column();
        array->insert_default();
        Block block;
        block.insert({std::move(array), type, "array"});
        ASSERT_NO_FATAL_FAILURE(
                execute_array_function(name, block, result, ErrorCode::RUNTIME_ERROR));
    }
}

TEST(VFunctionArrayAggregationTest, OuterNullableArray) {
    const auto elem_type = std::make_shared<DataTypeInt32>();
    auto data = ColumnInt32::create();
    for (int32_t v : {10, 20, 2, 3, 7, 8, 4, -5}) {
        data->insert_value(v);
    }
    auto elem_nulls = ColumnUInt8::create(8, 0);
    auto offsets = ColumnArray::ColumnOffsets::create(4);
    offsets->get_data()[0] = 2;
    offsets->get_data()[1] = 4;
    offsets->get_data()[2] = 6;
    offsets->get_data()[3] = 8;
    auto array = ColumnArray::create(ColumnNullable::create(std::move(data), std::move(elem_nulls)),
                                     std::move(offsets));

    auto outer_null_map = ColumnUInt8::create(4);
    outer_null_map->get_data()[0] = 1;
    outer_null_map->get_data()[1] = 0;
    outer_null_map->get_data()[2] = 1;
    outer_null_map->get_data()[3] = 0;
    auto nullable_array = ColumnNullable::create(std::move(array), std::move(outer_null_map));
    const auto nullable_type = make_nullable(std::make_shared<DataTypeArray>(elem_type));

    auto run_and_check = [&](const std::string& name, const DataTypePtr& res_type, auto check_fn) {
        Block block;
        block.insert({nullable_array->clone(), nullable_type, "array"});
        ASSERT_NO_FATAL_FAILURE(execute_array_function(name, block, res_type));
        check_fn(block.get_by_position(1).column->convert_to_full_column_if_const().get());
    };

    run_and_check("array_product", make_nullable(std::make_shared<DataTypeInt32>()),
                  [](const IColumn* col) {
                      check_array_result<TYPE_INT>(col, {std::nullopt, 6, std::nullopt, -20}, 0);
                  });
    run_and_check("array_sum", make_nullable(std::make_shared<DataTypeInt64>()),
                  [](const IColumn* col) {
                      check_array_result<TYPE_BIGINT>(col, {std::nullopt, 5, std::nullopt, -1}, 0);
                  });
    run_and_check(
            "array_avg", make_nullable(std::make_shared<DataTypeFloat64>()),
            [](const IColumn* col) {
                check_array_result<TYPE_DOUBLE>(col, {std::nullopt, 2.5, std::nullopt, -0.5}, 0);
            });
    run_and_check("array_min", make_nullable(std::make_shared<DataTypeInt32>()),
                  [](const IColumn* col) {
                      check_array_result<TYPE_INT>(col, {std::nullopt, 2, std::nullopt, -5}, 0);
                  });
    run_and_check("array_max", make_nullable(std::make_shared<DataTypeInt32>()),
                  [](const IColumn* col) {
                      check_array_result<TYPE_INT>(col, {std::nullopt, 3, std::nullopt, 4}, 0);
                  });

    // All-NULL outer Nullable(Array) returns NULL.
    {
        auto all_null_data = ColumnInt32::create();
        all_null_data->insert_value(100000);
        all_null_data->insert_value(50000);
        auto all_null_offsets = ColumnArray::ColumnOffsets::create(1);
        all_null_offsets->get_data()[0] = 2;
        auto all_null_col = ColumnNullable::create(
                ColumnArray::create(
                        ColumnNullable::create(std::move(all_null_data), ColumnUInt8::create(2, 0)),
                        std::move(all_null_offsets)),
                ColumnUInt8::create(1, 1));
        Block block;
        block.insert({std::move(all_null_col), nullable_type, "array"});
        ASSERT_NO_FATAL_FAILURE(execute_array_function(
                "array_product", block, make_nullable(std::make_shared<DataTypeInt32>())));
        check_array_result<TYPE_INT>(
                block.get_by_position(1).column->convert_to_full_column_if_const().get(),
                {std::nullopt}, 0);
    }

    // Outer Nullable(Array(String)).
    {
        auto str_data = ColumnString::create();
        str_data->insert_data("aaa", 3);
        str_data->insert_data("zzz", 3);
        str_data->insert_data("mid", 3);
        str_data->insert_data("abc", 3);
        auto str_offsets = ColumnArray::ColumnOffsets::create(2);
        str_offsets->get_data()[0] = 2;
        str_offsets->get_data()[1] = 4;
        auto str_nulls = ColumnUInt8::create(2);
        str_nulls->get_data()[0] = 1;
        str_nulls->get_data()[1] = 0;
        const auto str_arr_type =
                make_nullable(std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()));
        Block block;
        block.insert({ColumnNullable::create(
                              ColumnArray::create(ColumnNullable::create(std::move(str_data),
                                                                         ColumnUInt8::create(4, 0)),
                                                  std::move(str_offsets)),
                              std::move(str_nulls)),
                      str_arr_type, "str_array"});
        ASSERT_NO_FATAL_FAILURE(execute_array_function(
                "array_min", block, make_nullable(std::make_shared<DataTypeString>())));
        check_array_result<TYPE_STRING>(
                block.get_by_position(1).column->convert_to_full_column_if_const().get(),
                {std::nullopt, String("abc")}, 0);
    }
}

TEST(VFunctionArrayAggregationTest, DecimalV3WideIntermediateNoOverflow) {
    // Bug #2a: DECIMALV3(38, 18) array_product([2, 100]) == 200 (intermediate 200 * 10^36 > INT128_MAX).
    {
        const Int128 s18 = DataTypeDecimal128::get_scale_multiplier(18);
        ArrayAggregationBlock<TYPE_DECIMAL128I> input {
                .values = {Decimal128V3(Int128 {2} * s18), Decimal128V3(Int128 {100} * s18)},
                .offsets = {2},
                .nulls = {},
                .scale = 18};
        input.check<TYPE_DECIMAL128I>("array_product", {Decimal128V3(Int128 {200} * s18)}, 18);
    }

    // Bug #2b: DECIMALV3(38, 0) array_avg([9e33, 9e33]) -> DECIMALV3(38, 4) == 9e33.0000
    // (sum * 10^4 = 1.8e38 > INT128_MAX, but final 9e37 fits in Int128).
    {
        const Int128 nine_e33 = Int128 {9} * DataTypeDecimal128::get_scale_multiplier(33);
        const Int128 nine_e37 = Int128 {9} * DataTypeDecimal128::get_scale_multiplier(37);
        ArrayAggregationBlock<TYPE_DECIMAL128I> input {
                .values = {Decimal128V3(nine_e33), Decimal128V3(nine_e33)},
                .offsets = {2},
                .nulls = {},
                .scale = 0};
        input.check<TYPE_DECIMAL128I>("array_avg", {Decimal128V3(nine_e37)}, 4);
    }

    // Bug #2c: DECIMALV3(76, 4) array_product([10^35, 10^34]) == 10^69 via wide::Int512
    // (intermediate 10^77 > INT256_MAX, final 10^73 fits in Int256).
    {
        const wide::Int256 e39 = DataTypeDecimal256::get_scale_multiplier(39);
        const wide::Int256 e38 = DataTypeDecimal256::get_scale_multiplier(38);
        const wide::Int256 e73 = DataTypeDecimal256::get_scale_multiplier(73);
        ArrayAggregationBlock<TYPE_DECIMAL256> input {.values = {Decimal256(e39), Decimal256(e38)},
                                                      .offsets = {2},
                                                      .nulls = {},
                                                      .scale = 4};
        input.check<TYPE_DECIMAL256>("array_product", {Decimal256(e73)}, 4);
    }

    // Bug #2d: DECIMALV3(76, 0) array_avg([9e71 x 7]) -> DECIMALV3(76, 4) == 9e71.0000
    // (sum * 10^4 = 6.3e76 > INT256_MAX, while final raw value 9e75 <= 10^76 - 1 is valid).
    {
        const wide::Int256 nine_e71 =
                wide::Int256(9) * DataTypeDecimal256::get_scale_multiplier(71);
        const wide::Int256 nine_e75 =
                wide::Int256(9) * DataTypeDecimal256::get_scale_multiplier(75);
        ArrayAggregationBlock<TYPE_DECIMAL256> input {
                .values = std::vector<Decimal256>(7, Decimal256(nine_e71)),
                .offsets = {7},
                .nulls = {},
                .scale = 0};
        input.check<TYPE_DECIMAL256>("array_avg", {Decimal256(nine_e75)}, 4);
    }
}

template <PrimitiveType Element>
void check_float_max_simd_lanes() {
    using T = typename PrimitiveTypeTraits<Element>::CppType;
    const T nan = std::numeric_limits<T>::quiet_NaN();
    const T neg_nan = -nan;
    constexpr size_t block_len = 128 / sizeof(T);
    constexpr size_t row_len = block_len * 3 + 7;

    // Row 0: leading NaN at index 0 -> returns immediately preserving payload (-nan).
    // Row 1: leading NULL followed by NaN -> returns immediately preserving payload (nan).
    // Row 2: NaN in last SIMD lane + opposite NaN in scalar tail -> preserves first valid NaN.
    // Row 3: poisoned NaN in NULL slots across multiple SIMD lanes, valid values <= 0 with -0.0 first.
    NumericArrayBlock<Element> input {.values = std::vector<T>(row_len * 4, T {-1}),
                                      .offsets = {row_len, row_len * 2, row_len * 3, row_len * 4},
                                      .nulls = std::vector<UInt8>(row_len * 4, 0)};

    // Row 0
    input.values[0] = neg_nan;
    input.values[block_len + 3] = nan;
    // Row 1
    input.nulls[row_len] = 1;
    input.values[row_len] = neg_nan;
    input.values[row_len + 1] = nan;
    input.values[row_len + block_len] = neg_nan;
    // Row 2
    input.values[row_len * 2 + block_len * 2 - 1] = neg_nan;
    input.values[row_len * 3 - 1] = nan;
    // Row 3: poisoned NaNs in NULL slots, -0.0 appears before +0.0 across different lanes.
    input.nulls[row_len * 3 + 5] = 1;
    input.values[row_len * 3 + 5] = nan;
    input.nulls[row_len * 3 + block_len + 2] = 1;
    input.values[row_len * 3 + block_len + 2] = neg_nan;
    input.values[row_len * 3 + block_len + 7] = -T {0};
    input.values[row_len * 3 + block_len * 2 + 1] = T {0};

    input.check("array_max", {neg_nan, nan, neg_nan, -T {0}});
}

TEST(VFunctionArrayAggregationTest, FloatMaxLeadingNanAndMultiLane) {
    check_float_max_simd_lanes<TYPE_FLOAT>();
    check_float_max_simd_lanes<TYPE_DOUBLE>();
}

} // namespace

} // namespace doris
