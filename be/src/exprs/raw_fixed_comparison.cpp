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

#include "exprs/raw_fixed_comparison.h"

#include <cstring>
#include <utility>

#include "common/check.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/primitive_type.h"
#include "exprs/expr_zonemap_filter.h"
#include "exprs/vexpr.h"

namespace doris {
namespace {

using simd::RawComparisonOp;

template <typename T, PrimitiveType PT>
void execute_raw_comparison(const uint8_t* values, size_t num_values, const Field& literal,
                            RawComparisonOp op, uint8_t* matches) {
    const T rhs = literal.get<PT>();
    simd::raw_compare(values, num_values, rhs, op, matches);
}

template <typename T>
bool raw_scalar_comparison_matches(const T& lhs, const T& rhs, RawComparisonOp op) {
    switch (op) {
    case RawComparisonOp::EQ:
        return lhs == rhs;
    case RawComparisonOp::NE:
        return lhs != rhs;
    case RawComparisonOp::LT:
        return lhs < rhs;
    case RawComparisonOp::LE:
        return lhs <= rhs;
    case RawComparisonOp::GT:
        return lhs > rhs;
    case RawComparisonOp::GE:
        return lhs >= rhs;
    }
    __builtin_unreachable();
}

template <PrimitiveType PT>
void execute_raw_scalar_comparison(const uint8_t* values, size_t num_values, const Field& literal,
                                   RawComparisonOp op, uint8_t* matches) {
    using T = typename PrimitiveTypeTraits<PT>::CppType;
    const T& rhs = literal.get<PT>();
    for (size_t row = 0; row < num_values; ++row) {
        T lhs;
        std::memcpy(&lhs, values + row * sizeof(T), sizeof(T));
        matches[row] &= raw_scalar_comparison_matches(lhs, rhs, op) ? 1 : 0;
    }
}

size_t raw_comparison_value_size(PrimitiveType primitive_type) {
    switch (primitive_type) {
#define RETURN_RAW_COMPARISON_SIZE(TYPE) \
    case TYPE:                           \
        return sizeof(typename PrimitiveTypeTraits<TYPE>::CppType)
        RETURN_RAW_COMPARISON_SIZE(TYPE_BOOLEAN);
        RETURN_RAW_COMPARISON_SIZE(TYPE_TINYINT);
        RETURN_RAW_COMPARISON_SIZE(TYPE_SMALLINT);
        RETURN_RAW_COMPARISON_SIZE(TYPE_INT);
        RETURN_RAW_COMPARISON_SIZE(TYPE_BIGINT);
        RETURN_RAW_COMPARISON_SIZE(TYPE_LARGEINT);
        RETURN_RAW_COMPARISON_SIZE(TYPE_FLOAT);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DOUBLE);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DATE);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DATETIME);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DATEV2);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DATETIMEV2);
        RETURN_RAW_COMPARISON_SIZE(TYPE_TIMESTAMP_NS);
        RETURN_RAW_COMPARISON_SIZE(TYPE_TIMESTAMPTZ);
        RETURN_RAW_COMPARISON_SIZE(TYPE_TIMEV2);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DECIMAL32);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DECIMAL64);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DECIMALV2);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DECIMAL128I);
        RETURN_RAW_COMPARISON_SIZE(TYPE_DECIMAL256);
        RETURN_RAW_COMPARISON_SIZE(TYPE_IPV4);
        RETURN_RAW_COMPARISON_SIZE(TYPE_IPV6);
        RETURN_RAW_COMPARISON_SIZE(TYPE_UUID);
#undef RETURN_RAW_COMPARISON_SIZE
    default:
        return 0;
    }
}

} // namespace

std::optional<RawFixedComparisonOperands> extract_raw_fixed_comparison(const VExpr& expr,
                                                                       const DataTypePtr& data_type,
                                                                       int column_id) {
    const auto forward_op = raw_comparison_op(expr.op(), false);
    if (data_type == nullptr || expr.fn().binary_type != TFunctionBinaryType::BUILTIN ||
        !forward_op.has_value()) {
        return std::nullopt;
    }
    auto slot_literal = expr_zonemap::extract_slot_and_literal(expr.children());
    if (!slot_literal.has_value() || slot_literal->slot_index != column_id ||
        slot_literal->literal.is_null()) {
        return std::nullopt;
    }
    const auto raw_type = remove_nullable(data_type);
    if (!remove_nullable(slot_literal->slot_type)->equals(*raw_type) ||
        !remove_nullable(slot_literal->literal_type)->equals(*raw_type)) {
        return std::nullopt;
    }
    const auto type = raw_type->get_primitive_type();
    const size_t width = raw_comparison_value_size(type);
    if (width == 0) {
        return std::nullopt;
    }
    const auto op =
            slot_literal->literal_on_left ? *raw_comparison_op(expr.op(), true) : *forward_op;
    return RawFixedComparisonOperands {
            .literal = std::move(slot_literal->literal), .type = type, .op = op, .width = width};
}

Status execute_raw_fixed_comparison(const RawFixedComparisonOperands& comparison,
                                    const uint8_t* values, size_t num_values, size_t value_width,
                                    uint8_t* matches) {
    const auto& [literal, type, op, expected_width] = comparison;
    DORIS_CHECK(values != nullptr || num_values == 0);
    DORIS_CHECK(matches != nullptr || num_values == 0);
    if (value_width != expected_width) {
        return Status::Corruption("Raw expression width {} does not match expected {}", value_width,
                                  expected_width);
    }
    if (num_values == 0) {
        return Status::OK();
    }
    switch (type) {
    case TYPE_INT:
        execute_raw_comparison<int32_t, TYPE_INT>(values, num_values, literal, op, matches);
        break;
    case TYPE_BIGINT:
        execute_raw_comparison<int64_t, TYPE_BIGINT>(values, num_values, literal, op, matches);
        break;
    case TYPE_FLOAT:
        execute_raw_comparison<float, TYPE_FLOAT>(values, num_values, literal, op, matches);
        break;
    case TYPE_DOUBLE:
        execute_raw_comparison<double, TYPE_DOUBLE>(values, num_values, literal, op, matches);
        break;
#define EXECUTE_RAW_SCALAR_COMPARISON(TYPE)                                            \
    case TYPE:                                                                         \
        execute_raw_scalar_comparison<TYPE>(values, num_values, literal, op, matches); \
        break
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_BOOLEAN);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_TINYINT);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_SMALLINT);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_LARGEINT);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DATE);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DATETIME);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DATEV2);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DATETIMEV2);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_TIMESTAMP_NS);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_TIMESTAMPTZ);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_TIMEV2);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DECIMAL32);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DECIMAL64);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DECIMALV2);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DECIMAL128I);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_DECIMAL256);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_IPV4);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_IPV6);
        EXECUTE_RAW_SCALAR_COMPARISON(TYPE_UUID);
#undef EXECUTE_RAW_SCALAR_COMPARISON
    default:
        __builtin_unreachable();
    }
    return Status::OK();
}

} // namespace doris
