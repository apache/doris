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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Functions/array/arrayAggregation.cpp
// and modified by Doris

#include <glog/logging.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>
#include <utility>

#include "common/compiler_util.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/extended_types.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "core/wide_integer.h"
#include "exec/common/arithmetic_overflow.h"
#include "exec/common/find_extreme.h"
#include "exprs/function/array/function_array_join.h"
#include "exprs/function/array/function_array_mapped.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"

namespace doris {

enum class AggregateOperation : uint8_t { MIN, MAX, SUM, AVERAGE, PRODUCT };

struct NameArrayMin {
    static constexpr const char* name = "array_min";
};
struct NameArrayMax {
    static constexpr const char* name = "array_max";
};
struct NameArraySum {
    static constexpr const char* name = "array_sum";
};
struct NameArrayAverage {
    static constexpr const char* name = "array_avg";
};
struct NameArrayProduct {
    static constexpr const char* name = "array_product";
};

template <AggregateOperation Op, typename Name>
class FunctionArrayAggregation final : public IFunction {
    static constexpr bool is_min_max =
            Op == AggregateOperation::MIN || Op == AggregateOperation::MAX;
    template <PrimitiveType PType>
    using CppType = typename PrimitiveTypeTraits<PType>::CppType;
    template <PrimitiveType ResultPType>
    using ScaleParam = std::conditional_t<is_decimalv3(ResultPType),
                                          typename NativeType<CppType<ResultPType>>::Type, int>;
    template <PrimitiveType ResultPType>
    using WideDecimalInt = std::conditional_t<ResultPType == TYPE_DECIMAL128I, wide::Int256,
                                              wide::integer<512, signed>>;

public:
    static constexpr const char* name = Name::name;
    static FunctionPtr create() { return std::make_shared<FunctionArrayAggregation>(); }
    String get_name() const override { return name; }
    size_t get_number_of_arguments() const override { return 1; }

    DataTypePtr get_return_type_impl(const DataTypes& arguments) const override {
        const DataTypePtr& nested =
                assert_cast<const DataTypeArray&>(*arguments[0]).get_nested_type();
        if constexpr (is_min_max) {
            return make_nullable(nested);
        }
        const PrimitiveType elem = nested->get_primitive_type();
        if (is_int(elem) || is_float_or_double(elem)) {
            if constexpr (Op == AggregateOperation::PRODUCT) {
                return make_nullable(nested);
            } else if (Op == AggregateOperation::AVERAGE || is_float_or_double(elem)) {
                return make_nullable(std::make_shared<DataTypeFloat64>());
            }
            return make_nullable(elem == TYPE_LARGEINT
                                         ? DataTypePtr(std::make_shared<DataTypeInt128>())
                                         : DataTypePtr(std::make_shared<DataTypeInt64>()));
        } else if (is_decimalv3(elem)) {
            const UInt32 scale = Op == AggregateOperation::AVERAGE
                                         ? std::max<UInt32>(nested->get_scale(), 4)
                                         : nested->get_scale();
            return make_nullable(
                    elem == TYPE_DECIMAL256
                            ? DataTypePtr(std::make_shared<DataTypeDecimal256>(
                                      max_decimal_precision<TYPE_DECIMAL256>(), scale))
                            : DataTypePtr(std::make_shared<DataTypeDecimal128>(
                                      max_decimal_precision<TYPE_DECIMAL128I>(), scale)));
        }
        throw Exception(ErrorCode::INVALID_ARGUMENT, "Unexpected type {} for function {}",
                        nested->get_name(), get_name());
    }

    Status execute_impl(FunctionContext* /*context*/, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t /*input_rows_count*/) const override {
        const ColumnWithTypeAndName& arg = block.get_by_position(arguments[0]);
        ColumnWithTypeAndName& out = block.get_by_position(result);
        const auto& array = assert_cast<const ColumnArray&>(*arg.column);
        const auto& nested_nullable = assert_cast<const ColumnNullable&>(array.get_data());
        const IColumn& nested_col = nested_nullable.get_nested_column();
        const UInt8* nested_nulls =
                nested_nullable.has_null() ? nested_nullable.get_null_map_data().data() : nullptr;
        const PrimitiveType elem = assert_cast<const DataTypeArray&>(*arg.type)
                                           .get_nested_type()
                                           ->get_primitive_type();
        if constexpr (is_min_max) {
            return _execute_min_max(elem, nested_col, array.get_offsets(), nested_nulls, out);
        } else {
            return _execute_arithmetic(elem, nested_col, array.get_offsets(), nested_nulls, out);
        }
    }

private:
    static constexpr PrimitiveType _result_ptype(PrimitiveType elem) {
        if constexpr (is_min_max || Op == AggregateOperation::PRODUCT) {
            return elem;
        } else if (Op == AggregateOperation::AVERAGE || is_float_or_double(elem)) {
            return TYPE_DOUBLE;
        }
        return elem == TYPE_LARGEINT ? TYPE_LARGEINT : TYPE_BIGINT;
    }

    template <PrimitiveType ElementPType, PrimitiveType ResultPType>
    static constexpr PrimitiveType _sum_accum_ptype() {
        if constexpr (Op == AggregateOperation::SUM || is_decimalv3(ResultPType)) {
            return ResultPType;
        } else if constexpr (ElementPType == TYPE_LARGEINT || ElementPType == TYPE_BIGINT) {
            return TYPE_LARGEINT;
        }
        return is_float_or_double(ElementPType) ? TYPE_DOUBLE : TYPE_BIGINT;
    }

    template <PrimitiveType ElementPType, PrimitiveType ResultPType, bool has_null>
    static CppType<ResultPType> _sum_or_avg_slice(const CppType<ElementPType>* __restrict vals,
                                                  const UInt8* __restrict nested_nulls,
                                                  size_t start, size_t end,
                                                  const ScaleParam<ResultPType>& scale_factor) {
        using ResultType = CppType<ResultPType>;
        using AccumType =
                typename NativeType<CppType<_sum_accum_ptype<ElementPType, ResultPType>()>>::Type;
        AccumType sum {};
        [[maybe_unused]] size_t count = 0;
        for (size_t pos = start; pos < end; ++pos) {
            if constexpr (has_null) {
                if (nested_nulls[pos]) {
                    continue;
                }
                if constexpr (Op == AggregateOperation::AVERAGE) {
                    ++count;
                }
            }
            if constexpr (std::is_floating_point_v<AccumType>) {
                ALLOW_FP_REASSOCIATION
                sum += static_cast<AccumType>(vals[pos]);
            } else if constexpr (ResultPType == TYPE_DECIMAL256) {
                sum += AccumType(vals[pos].value);
            } else if constexpr (is_decimalv3(ResultPType)) {
                static_cast<void>(__builtin_add_overflow(sum, AccumType(vals[pos].value), &sum));
            } else {
                static_cast<void>(__builtin_add_overflow(sum, vals[pos], &sum));
            }
        }
        if constexpr (Op == AggregateOperation::SUM) {
            return ResultType(sum);
        } else {
            const size_t valid_count = has_null ? count : (end - start);
            if constexpr (is_decimalv3(ResultPType)) {
                if (scale_factor == AccumType {1}) {
                    return ResultType(sum / static_cast<AccumType>(valid_count));
                }
                // Fast path: keep Decimal128I scale-up in native Int128 when it does not overflow;
                // widen to software Int256 only on overflow to avoid slow 256-bit division.
                if constexpr (ResultPType == TYPE_DECIMAL128I) {
                    AccumType scaled {};
                    if (LIKELY(!common::mul_overflow(sum, scale_factor, scaled))) {
                        return ResultType(scaled / static_cast<AccumType>(valid_count));
                    }
                }
                using WideInt = WideDecimalInt<ResultPType>;
                return ResultType(static_cast<AccumType>((WideInt(sum) * WideInt(scale_factor)) /
                                                         WideInt(valid_count)));
            } else {
                return static_cast<Float64>(sum) / static_cast<Float64>(valid_count);
            }
        }
    }

    template <PrimitiveType ElementPType, PrimitiveType ResultPType, bool has_null>
    static CppType<ResultPType> _product_slice(const CppType<ElementPType>* __restrict vals,
                                               const UInt8* __restrict nested_nulls, size_t start,
                                               size_t end,
                                               const ScaleParam<ResultPType>& scale_divisor) {
        using ResultType = CppType<ResultPType>;
        using ProdType = typename NativeType<ResultType>::Type;
        ProdType product {};
        if constexpr (is_decimalv3(ResultPType)) {
            product = ProdType(vals[start].value);
        } else {
            product = vals[start];
        }
        for (size_t pos = start + 1; pos < end; ++pos) {
            if constexpr (has_null) {
                if (nested_nulls[pos]) {
                    continue;
                }
            }
            if constexpr (is_decimalv3(ResultPType)) {
                const ProdType factor = ProdType(vals[pos].value);
                // Fast path: keep Decimal128I multiply/rescale in native Int128 when the product
                // fits, falling back to wide::Int256 only on overflow to avoid slow software
                // 256-bit division on the common non-overflow path.
                if constexpr (ResultPType == TYPE_DECIMAL128I) {
                    ProdType next {};
                    if (LIKELY(!common::mul_overflow(product, factor, next))) {
                        product = scale_divisor == ProdType {1} ? next : next / scale_divisor;
                        continue;
                    }
                }
                using WideInt = WideDecimalInt<ResultPType>;
                const WideInt prod = WideInt(product) * WideInt(factor);
                product = static_cast<ProdType>(
                        scale_divisor == ProdType {1} ? prod : prod / WideInt(scale_divisor));
            } else if constexpr (std::is_floating_point_v<ProdType>) {
                product *= vals[pos];
            } else {
                ProdType next {};
                if (UNLIKELY(common::mul_overflow(product, vals[pos], next))) {
                    throw Exception(ErrorCode::INTERNAL_ERROR,
                                    "Product overflow for type {} and value {} * {}", ElementPType,
                                    vals[pos], product);
                }
                product = next;
            }
        }
        return ResultType(product);
    }

    template <PrimitiveType ElementPType, PrimitiveType ResultPType, bool has_null>
    static void _execute_pod_loop(const CppType<ElementPType>* __restrict vals,
                                  const ColumnArray::Offsets64& offs,
                                  const UInt8* __restrict nested_nulls,
                                  const ScaleParam<ResultPType>& scale,
                                  CppType<ResultPType>* __restrict dst,
                                  UInt8* __restrict dst_nulls) {
        size_t prev_end = 0;
        for (size_t row = 0, num_rows = offs.size(); row < num_rows; ++row) {
            size_t start = prev_end;
            const size_t end = offs[row];
            prev_end = end;
            if constexpr (has_null) {
                while (start < end && nested_nulls[start]) {
                    ++start;
                }
            }
            if (start == end) {
                dst_nulls[row] = 1;
                dst[row] = {};
                continue;
            }
            if constexpr (is_min_max) {
                if constexpr (Op == AggregateOperation::MIN) {
                    if constexpr (has_null) {
                        dst[row] = find_extreme_min_not_null(vals, nested_nulls, start, end);
                    } else {
                        dst[row] = find_extreme_min(vals, start, end);
                    }
                } else {
                    if constexpr (has_null) {
                        dst[row] = find_extreme_max_not_null(vals, nested_nulls, start, end);
                    } else {
                        dst[row] = find_extreme_max(vals, start, end);
                    }
                }
            } else if constexpr (Op == AggregateOperation::PRODUCT) {
                dst[row] = _product_slice<ElementPType, ResultPType, has_null>(vals, nested_nulls,
                                                                               start, end, scale);
            } else {
                dst[row] = _sum_or_avg_slice<ElementPType, ResultPType, has_null>(
                        vals, nested_nulls, start, end, scale);
            }
        }
    }

    template <PrimitiveType ElementPType, PrimitiveType ResultPType>
    static Status _execute_pod(const IColumn& nested_col, const ColumnArray::Offsets64& offs,
                               const UInt8* nested_nulls, ColumnWithTypeAndName& out) {
        using InCol = typename PrimitiveTypeTraits<ElementPType>::ColumnType;
        using OutCol = typename PrimitiveTypeTraits<ResultPType>::ColumnType;
        using OutType = typename PrimitiveTypeTraits<ResultPType>::DataType;
        const auto& nested = assert_cast<const InCol&>(nested_col);
        const size_t num_rows = offs.size();
        ScaleParam<ResultPType> scale {};
        typename OutCol::MutablePtr res_data;
        if constexpr (is_decimalv3(ResultPType)) {
            const UInt32 in_scale = nested.get_scale();
            const UInt32 out_scale = is_min_max ? in_scale : out.type->get_scale();
            if constexpr (Op == AggregateOperation::AVERAGE) {
                DCHECK_GE(out_scale, in_scale);
                scale = OutType::get_scale_multiplier(out_scale - in_scale);
            } else if constexpr (Op == AggregateOperation::PRODUCT) {
                scale = OutType::get_scale_multiplier(in_scale);
            }
            res_data = OutCol::create(num_rows, out_scale);
        } else {
            res_data = OutCol::create(num_rows);
        }
        ColumnUInt8::MutablePtr null_map = ColumnUInt8::create(num_rows, 0);
        const CppType<ElementPType>* __restrict vals = nested.get_data().data();
        CppType<ResultPType>* __restrict dst = res_data->get_data().data();
        UInt8* __restrict dst_nulls = null_map->get_data().data();
        nested_nulls ? _execute_pod_loop<ElementPType, ResultPType, true>(vals, offs, nested_nulls,
                                                                          scale, dst, dst_nulls)
                     : _execute_pod_loop<ElementPType, ResultPType, false>(vals, offs, nullptr,
                                                                           scale, dst, dst_nulls);
        out.column = ColumnNullable::create(std::move(res_data), std::move(null_map));
        return Status::OK();
    }

    template <bool has_null>
    static void _execute_string_loop(const ColumnString& nested, const ColumnArray::Offsets64& offs,
                                     const UInt8* __restrict nested_nulls, ColumnString& res_data,
                                     UInt8* __restrict dst_nulls) {
        size_t prev_end = 0;
        for (size_t row = 0, num_rows = offs.size(); row < num_rows; ++row) {
            size_t start = prev_end;
            const size_t end = offs[row];
            prev_end = end;
            if constexpr (has_null) {
                while (start < end && nested_nulls[start]) {
                    ++start;
                }
            }
            if (start == end) {
                dst_nulls[row] = 1;
                res_data.insert_default();
                continue;
            }
            StringRef best = nested.get_data_at(start);
            for (size_t pos = start + 1; pos < end; ++pos) {
                if constexpr (has_null) {
                    if (nested_nulls[pos]) {
                        continue;
                    }
                }
                const StringRef val = nested.get_data_at(pos);
                if (Op == AggregateOperation::MIN ? val < best : val > best) {
                    best = val;
                }
            }
            res_data.insert_data(best.data, best.size);
        }
    }

    static Status _execute_string(const IColumn& nested_col, const ColumnArray::Offsets64& offs,
                                  const UInt8* nested_nulls, ColumnWithTypeAndName& out) {
        const auto& nested = assert_cast<const ColumnString&>(nested_col);
        ColumnString::MutablePtr res_data = ColumnString::create();
        res_data->get_offsets().reserve(offs.size());
        ColumnUInt8::MutablePtr null_map = ColumnUInt8::create(offs.size(), 0);
        UInt8* __restrict dst_nulls = null_map->get_data().data();
        nested_nulls ? _execute_string_loop<true>(nested, offs, nested_nulls, *res_data, dst_nulls)
                     : _execute_string_loop<false>(nested, offs, nullptr, *res_data, dst_nulls);
        out.column = ColumnNullable::create(std::move(res_data), std::move(null_map));
        return Status::OK();
    }

    template <PrimitiveType ElementPType>
    static Status _execute_decimal(const IColumn& nested_col, const ColumnArray::Offsets64& offs,
                                   const UInt8* nested_nulls, ColumnWithTypeAndName& out) {
        const PrimitiveType res_ptype = out.type->get_primitive_type();
        if (res_ptype == TYPE_DECIMAL256) {
            return _execute_pod<ElementPType, TYPE_DECIMAL256>(nested_col, offs, nested_nulls, out);
        } else if constexpr (ElementPType != TYPE_DECIMAL256) {
            if (res_ptype == TYPE_DECIMAL128I) {
                return _execute_pod<ElementPType, TYPE_DECIMAL128I>(nested_col, offs, nested_nulls,
                                                                    out);
            }
        }
        return Status::RuntimeError("Unexpected column for {}: {}", name, nested_col.get_name());
    }

    static Status _execute_min_max(PrimitiveType elem, const IColumn& nested_col,
                                   const ColumnArray::Offsets64& offs, const UInt8* nested_nulls,
                                   ColumnWithTypeAndName& out) {
        switch (elem) {
        case TYPE_BOOLEAN:
            return _execute_pod<TYPE_BOOLEAN, TYPE_BOOLEAN>(nested_col, offs, nested_nulls, out);
        case TYPE_TINYINT:
            return _execute_pod<TYPE_TINYINT, TYPE_TINYINT>(nested_col, offs, nested_nulls, out);
        case TYPE_SMALLINT:
            return _execute_pod<TYPE_SMALLINT, TYPE_SMALLINT>(nested_col, offs, nested_nulls, out);
        case TYPE_INT:
            return _execute_pod<TYPE_INT, TYPE_INT>(nested_col, offs, nested_nulls, out);
        case TYPE_BIGINT:
            return _execute_pod<TYPE_BIGINT, TYPE_BIGINT>(nested_col, offs, nested_nulls, out);
        case TYPE_LARGEINT:
            return _execute_pod<TYPE_LARGEINT, TYPE_LARGEINT>(nested_col, offs, nested_nulls, out);
        case TYPE_FLOAT:
            return _execute_pod<TYPE_FLOAT, TYPE_FLOAT>(nested_col, offs, nested_nulls, out);
        case TYPE_DOUBLE:
            return _execute_pod<TYPE_DOUBLE, TYPE_DOUBLE>(nested_col, offs, nested_nulls, out);
        case TYPE_DECIMAL32:
            return _execute_pod<TYPE_DECIMAL32, TYPE_DECIMAL32>(nested_col, offs, nested_nulls,
                                                                out);
        case TYPE_DECIMAL64:
            return _execute_pod<TYPE_DECIMAL64, TYPE_DECIMAL64>(nested_col, offs, nested_nulls,
                                                                out);
        case TYPE_DECIMAL128I:
            return _execute_pod<TYPE_DECIMAL128I, TYPE_DECIMAL128I>(nested_col, offs, nested_nulls,
                                                                    out);
        case TYPE_DECIMAL256:
            return _execute_pod<TYPE_DECIMAL256, TYPE_DECIMAL256>(nested_col, offs, nested_nulls,
                                                                  out);
        case TYPE_DATEV2:
            return _execute_pod<TYPE_DATEV2, TYPE_DATEV2>(nested_col, offs, nested_nulls, out);
        case TYPE_DATETIMEV2:
            return _execute_pod<TYPE_DATETIMEV2, TYPE_DATETIMEV2>(nested_col, offs, nested_nulls,
                                                                  out);
        case TYPE_TIMESTAMP_NS:
            return _execute_pod<TYPE_TIMESTAMP_NS, TYPE_TIMESTAMP_NS>(nested_col, offs,
                                                                      nested_nulls, out);
        case TYPE_TIMESTAMPTZ:
            return _execute_pod<TYPE_TIMESTAMPTZ, TYPE_TIMESTAMPTZ>(nested_col, offs, nested_nulls,
                                                                    out);
        case TYPE_IPV4:
            return _execute_pod<TYPE_IPV4, TYPE_IPV4>(nested_col, offs, nested_nulls, out);
        case TYPE_IPV6:
            return _execute_pod<TYPE_IPV6, TYPE_IPV6>(nested_col, offs, nested_nulls, out);
        case TYPE_UUID:
            return _execute_pod<TYPE_UUID, TYPE_UUID>(nested_col, offs, nested_nulls, out);
        case TYPE_CHAR:
        case TYPE_VARCHAR:
        case TYPE_STRING:
            return _execute_string(nested_col, offs, nested_nulls, out);
        default:
            return Status::RuntimeError("Unexpected column for {}: {}", name,
                                        nested_col.get_name());
        }
    }

    static Status _execute_arithmetic(PrimitiveType elem, const IColumn& nested_col,
                                      const ColumnArray::Offsets64& offs, const UInt8* nested_nulls,
                                      ColumnWithTypeAndName& out) {
        switch (elem) {
        case TYPE_TINYINT:
            return _execute_pod<TYPE_TINYINT, _result_ptype(TYPE_TINYINT)>(nested_col, offs,
                                                                           nested_nulls, out);
        case TYPE_SMALLINT:
            return _execute_pod<TYPE_SMALLINT, _result_ptype(TYPE_SMALLINT)>(nested_col, offs,
                                                                             nested_nulls, out);
        case TYPE_INT:
            return _execute_pod<TYPE_INT, _result_ptype(TYPE_INT)>(nested_col, offs, nested_nulls,
                                                                   out);
        case TYPE_BIGINT:
            return _execute_pod<TYPE_BIGINT, _result_ptype(TYPE_BIGINT)>(nested_col, offs,
                                                                         nested_nulls, out);
        case TYPE_LARGEINT:
            return _execute_pod<TYPE_LARGEINT, _result_ptype(TYPE_LARGEINT)>(nested_col, offs,
                                                                             nested_nulls, out);
        case TYPE_FLOAT:
            return _execute_pod<TYPE_FLOAT, _result_ptype(TYPE_FLOAT)>(nested_col, offs,
                                                                       nested_nulls, out);
        case TYPE_DOUBLE:
            return _execute_pod<TYPE_DOUBLE, _result_ptype(TYPE_DOUBLE)>(nested_col, offs,
                                                                         nested_nulls, out);
        case TYPE_DECIMAL32:
            return _execute_decimal<TYPE_DECIMAL32>(nested_col, offs, nested_nulls, out);
        case TYPE_DECIMAL64:
            return _execute_decimal<TYPE_DECIMAL64>(nested_col, offs, nested_nulls, out);
        case TYPE_DECIMAL128I:
            return _execute_decimal<TYPE_DECIMAL128I>(nested_col, offs, nested_nulls, out);
        case TYPE_DECIMAL256:
            return _execute_decimal<TYPE_DECIMAL256>(nested_col, offs, nested_nulls, out);
        default:
            return Status::RuntimeError("Unexpected column for {}: {}", name,
                                        nested_col.get_name());
        }
    }
};

using FunctionArrayMin = FunctionArrayAggregation<AggregateOperation::MIN, NameArrayMin>;
using FunctionArrayMax = FunctionArrayAggregation<AggregateOperation::MAX, NameArrayMax>;
using FunctionArraySum = FunctionArrayAggregation<AggregateOperation::SUM, NameArraySum>;
using FunctionArrayAverage =
        FunctionArrayAggregation<AggregateOperation::AVERAGE, NameArrayAverage>;
using FunctionArrayProduct =
        FunctionArrayAggregation<AggregateOperation::PRODUCT, NameArrayProduct>;
using FunctionArrayJoin = FunctionArrayMapped<ArrayJoinImpl, NameArrayJoin>;

void register_function_array_aggregation(SimpleFunctionFactory& factory) {
    factory.register_function<FunctionArrayMin>();
    factory.register_function<FunctionArrayMax>();
    factory.register_function<FunctionArraySum>();
    factory.register_function<FunctionArrayAverage>();
    factory.register_function<FunctionArrayProduct>();
    factory.register_function<FunctionArrayJoin>();
}

} // namespace doris
