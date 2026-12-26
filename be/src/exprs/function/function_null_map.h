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

#include <array>
#include <cstddef>
#include <cstdint>
#include <utility>

#include "common/check.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "exec/common/util.hpp"

namespace doris {

// For functions that skip NULL rows and propagate exactly the input NULLs.
// A single all-NULL argument takes precedence over argument validation. Mixed
// masks that happen to cover every row together do not have that property.
struct FunctionNullMap {
    bool only_null = false;
    ColumnPtr column;

    template <size_t MaxArgs>
    static FunctionNullMap collect(const Block& block, const ColumnNumbers& arguments) {
        DORIS_CHECK(arguments.size() <= MaxArgs);
        std::array<const ColumnUInt8::Ptr*, MaxArgs> masks;
        size_t count = 0;
        for (auto arg : arguments) {
            const auto& input = block.get_by_position(arg);
            if (!input.type->is_nullable()) {
                continue;
            }
            const auto info = input.get_nullable_column_info();
            if (info.only_null) {
                return {.only_null = true, .column = nullptr};
            }
            if (info.has_null) {
                masks[count++] = &input.get_nullable_null_map_column();
            }
        }

        // A lone mask can be shared. For multiple masks, wait until all
        // arguments are known and combine the first two directly into the result.
        if (count == 0) {
            return {};
        }
        if (count == 1) {
            return {.column = *masks[0]};
        }
        const auto& left = (*masks[0])->get_data();
        const auto& right = (*masks[1])->get_data();
        auto merged = ColumnUInt8::create(left.size());
        auto& dst = merged->get_data();
        for (size_t i = 0; i < left.size(); ++i) {
            dst[i] = left[i] | right[i];
        }
        for (size_t i = 2; i < count; ++i) {
            VectorizedUtils::update_null_map(dst, (*masks[i])->get_data());
        }
        return {.column = std::move(merged)};
    }

    const uint8_t* data() const {
        return column ? assert_cast<const ColumnUInt8&>(*column).get_data().data() : nullptr;
    }

    ColumnPtr wrap(ColumnPtr result) const {
        if (column) {
            return ColumnNullable::create(result, column);
        }
        return ColumnNullable::create(result, ColumnUInt8::create(result->size(), 0));
    }
};

} // namespace doris
