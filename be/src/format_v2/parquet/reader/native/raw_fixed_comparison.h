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

#include <optional>
#include <typeinfo>
#include <utility>

#include "exprs/raw_fixed_comparison.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vectorized_fn_call.h"

namespace doris::format::parquet::native {

// The Parquet consumer retains these operands across the decoded spans of one read.
class BoundRawFixedComparison {
public:
    static std::optional<BoundRawFixedComparison> bind(const VExpr& expr,
                                                       const DataTypePtr& data_type, int column_id);

    Status execute(const uint8_t* values, size_t num_values, size_t value_width,
                   uint8_t* matches) const {
        return execute_raw_fixed_comparison(_operands, values, num_values, value_width, matches);
    }

private:
    explicit BoundRawFixedComparison(RawFixedComparisonOperands operands)
            : _operands(std::move(operands)) {}

    RawFixedComparisonOperands _operands;
};

inline std::optional<BoundRawFixedComparison> BoundRawFixedComparison::bind(
        const VExpr& expr, const DataTypePtr& data_type, int column_id) {
    const auto* comparison = &expr;
    VExprSPtr impl;
    if (const auto* filter = dynamic_cast<const RuntimeFilterExpr*>(&expr)) {
        // Decoder spans contain no NULL payload; leave null-aware filters on their existing path.
        if (filter->is_null_aware()) {
            return std::nullopt;
        }
        impl = filter->get_impl();
        comparison = impl.get();
    }
    // A subclass can override raw evaluation and must keep that behavior.
    if (comparison == nullptr || typeid(*comparison) != typeid(VectorizedFnCall)) {
        return std::nullopt;
    }
    const auto& function = static_cast<const VectorizedFnCall&>(*comparison);
    auto operands = extract_raw_fixed_comparison(function.function_name(), function.children(),
                                                 data_type, column_id);
    if (!operands) {
        return std::nullopt;
    }
    return BoundRawFixedComparison(std::move(*operands));
}

} // namespace doris::format::parquet::native
