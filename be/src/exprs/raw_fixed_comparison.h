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

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

#include "common/status.h"
#include "core/data_type/data_type.h"
#include "core/field.h"
#include "exprs/vexpr_fwd.h"
#include "util/simd/parquet_kernels.h"

namespace doris {

inline std::optional<simd::RawComparisonOp> raw_comparison_op(std::string_view function_name,
                                                              bool reverse) {
    using simd::RawComparisonOp;
    RawComparisonOp op;
    if (function_name == "eq" || function_name == "eq_for_null") {
        op = RawComparisonOp::EQ;
    } else if (function_name == "ne") {
        op = RawComparisonOp::NE;
    } else if (function_name == "lt") {
        op = RawComparisonOp::LT;
    } else if (function_name == "le") {
        op = RawComparisonOp::LE;
    } else if (function_name == "gt") {
        op = RawComparisonOp::GT;
    } else if (function_name == "ge") {
        op = RawComparisonOp::GE;
    } else {
        return std::nullopt;
    }
    if (!reverse || op == RawComparisonOp::EQ || op == RawComparisonOp::NE) {
        return op;
    }
    switch (op) {
    case RawComparisonOp::LT:
        return RawComparisonOp::GT;
    case RawComparisonOp::LE:
        return RawComparisonOp::GE;
    case RawComparisonOp::GT:
        return RawComparisonOp::LT;
    case RawComparisonOp::GE:
        return RawComparisonOp::LE;
    case RawComparisonOp::EQ:
    case RawComparisonOp::NE:
        break;
    }
    __builtin_unreachable();
}

// Validated operands for comparing fixed-width values without consulting the expression tree.
struct RawFixedComparisonOperands {
    Field literal;
    PrimitiveType type;
    simd::RawComparisonOp op;
    size_t width;
};

std::optional<RawFixedComparisonOperands> extract_raw_fixed_comparison(std::string_view name,
                                                                       const VExprSPtrs& children,
                                                                       const DataTypePtr& data_type,
                                                                       int column_id);

Status execute_raw_fixed_comparison(const RawFixedComparisonOperands& comparison,
                                    const uint8_t* values, size_t num_values, size_t value_width,
                                    uint8_t* matches);

} // namespace doris
