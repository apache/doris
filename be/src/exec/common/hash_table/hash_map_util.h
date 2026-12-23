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

#include "exec/common/hash_table/hash_key_type.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"

namespace doris {

inline std::vector<DataTypePtr> get_data_types(const VExprContextSPtrs& expr_contexts) {
    std::vector<DataTypePtr> data_types;
    for (const auto& ctx : expr_contexts) {
        data_types.emplace_back(ctx->root()->data_type());
    }
    return data_types;
}

template <typename DataVariants>
Status init_hash_table_context(DataVariants* data, const std::vector<DataTypePtr>& data_types,
                               const auto&... init_args) {
    auto type = HashKeyType::EMPTY;
    try {
        data->layout = KeyLayoutSpec(data_types);
        type = data->layout.kind();
        data->init(data->layout, init_args...);
    } catch (const Exception& e) {
        // A failed emplace can leave the variant valueless. Restore the empty state.
        data->context.template emplace<std::monostate>();
        return e.to_status();
    }

    CHECK(!data->context.valueless_by_exception());

    if (type != HashKeyType::without_key && type != HashKeyType::EMPTY &&
        std::holds_alternative<std::monostate>(data->context)) {
        return Status::InternalError("Failed to initialize hash table context");
    }
    return Status::OK();
}

// The operator selects one concrete table context from its supported key layouts.
template <typename ContextVariant>
struct DataVariants {
    DataVariants() = default;
    DataVariants(const DataVariants&) = delete;
    DataVariants& operator=(const DataVariants&) = delete;
    ContextVariant context;
    KeyLayoutSpec layout {DataTypes {}};

    size_t key_memory(size_t rows, size_t variable_bytes = 0) const {
        return layout.key_bytes(rows, variable_bytes, false);
    }

    template <typename Table>
    void emplace_single_fixed(bool nullable) {
        if (nullable) {
            context.template emplace<SingleFixedKeyContext<DataWithNullKey<Table>>>();
        } else {
            context.template emplace<SingleFixedKeyContext<Table>>();
        }
    }
};

} // namespace doris
