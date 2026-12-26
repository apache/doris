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

#include <algorithm>
#include <optional>
#include <span>
#include <string_view>

#include "core/column/column.h"
#include "core/string_ref.h"
#include "util/hash_util.hpp"

namespace doris::iceberg {

// The transformed block owns the data and null maps for the duration of dispatch.
struct PartitionRouteField {
    const IColumn* values;
    const UInt8* nulls;

    std::optional<StringRef> value_at(size_t row) const {
        if (nulls && nulls[row]) {
            return std::nullopt;
        }
        return values->get_data_at(row);
    }
};

// The map stores the first row index for each tuple. The fields outlive the map.
struct PartitionRouteHash {
    std::span<const PartitionRouteField> fields;

    size_t operator()(size_t row) const {
        size_t seed = 0;
        for (const auto& field : fields) {
            const auto value = field.value_at(row);
            // Frame each field separately. NULL, empty strings and equal prefixes of
            // different lengths must not systematically fall into the same bucket.
            HashUtil::hash_combine(seed, value ? value->size : std::string_view::npos);
            if (value && value->size != 0) {
                seed = HashUtil::xxHash64WithSeed(value->data, value->size, seed);
            }
        }
        return seed;
    }
};

struct PartitionRouteEqual {
    std::span<const PartitionRouteField> fields;

    bool operator()(size_t lhs, size_t rhs) const {
        return std::ranges::all_of(fields, [lhs, rhs](const PartitionRouteField& field) {
            return field.value_at(lhs) == field.value_at(rhs);
        });
    }
};

} // namespace doris::iceberg
