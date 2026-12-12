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
#include <utility>

#include "common/status.h"
#include "core/data_type/data_type.h"
#include "core/field.h"
#include "util/simd/parquet_kernels.h"

namespace doris {

class VExpr;
class VectorizedFnCall;

// Owns the comparison after validating its file-local column and logical type.
class BoundRawFixedComparison {
public:
    static std::optional<BoundRawFixedComparison> bind(const VExpr& expr,
                                                       const DataTypePtr& data_type, int column_id);

    Status execute(const uint8_t* values, size_t num_values, size_t value_width,
                   uint8_t* matches) const;

private:
    friend class VectorizedFnCall;

    static std::optional<BoundRawFixedComparison> _bind_comparison(const VectorizedFnCall& expr,
                                                                   const DataTypePtr& data_type,
                                                                   int column_id);

    BoundRawFixedComparison(Field literal, PrimitiveType type, simd::RawComparisonOp op,
                            size_t width)
            : _literal(std::move(literal)), _type(type), _op(op), _width(width) {}

    Field _literal;
    PrimitiveType _type;
    simd::RawComparisonOp _op;
    size_t _width;
};

} // namespace doris
