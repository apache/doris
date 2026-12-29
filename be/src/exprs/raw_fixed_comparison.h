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

#include "common/status.h"
#include "core/data_type/data_type.h"
#include "core/field.h"
#include "exprs/vexpr_fwd.h"
#include "gen_cpp/Opcodes_types.h"
#include "util/simd/parquet_kernels.h"

namespace doris {

inline std::optional<simd::RawComparisonOp> raw_comparison_op(TExprOpcode::type opcode,
                                                              bool reverse) {
    using simd::RawComparisonOp;
    switch (opcode) {
    case TExprOpcode::EQ:
    case TExprOpcode::EQ_FOR_NULL:
        // Raw comparison receives only non-null values.
        return RawComparisonOp::EQ;
    case TExprOpcode::NE:
        return RawComparisonOp::NE;
    case TExprOpcode::LT:
        return reverse ? RawComparisonOp::GT : RawComparisonOp::LT;
    case TExprOpcode::LE:
        return reverse ? RawComparisonOp::GE : RawComparisonOp::LE;
    case TExprOpcode::GT:
        return reverse ? RawComparisonOp::LT : RawComparisonOp::GT;
    case TExprOpcode::GE:
        return reverse ? RawComparisonOp::LE : RawComparisonOp::GE;
    default:
        return std::nullopt;
    }
}

// Validated operands for comparing fixed-width values without consulting the expression tree.
struct RawFixedComparisonOperands {
    Field literal;
    PrimitiveType type;
    simd::RawComparisonOp op;
    size_t width;
};

std::optional<RawFixedComparisonOperands> extract_raw_fixed_comparison(const VExpr& expr,
                                                                       const DataTypePtr& data_type,
                                                                       int column_id);

Status execute_raw_fixed_comparison(const RawFixedComparisonOperands& comparison,
                                    const uint8_t* values, size_t num_values, size_t value_width,
                                    uint8_t* matches);

} // namespace doris
