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

#include <cstring>

#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"

namespace doris {

// Sorted keys often span whole blocks. Check both boundaries and bytes: repeated
// bytes alone would also match e.g. ["aa", "a", "aaa"].
inline bool uniform_string_key(const IColumn* column, StringRef& key) {
    if (const auto* constant = check_and_get_column<ColumnConst>(column)) {
        column = &constant->get_data_column();
    }
    if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
        if (nullable->has_null()) {
            return false;
        }
        column = &nullable->get_nested_column();
    }
    const auto* strings = check_and_get_column<ColumnString>(column);
    if (!strings || strings->empty()) {
        return false;
    }
    const auto& offsets = strings->get_offsets();
    const auto& chars = strings->get_chars();
    const size_t len = offsets[0];
    if (len * offsets.size() != chars.size()) {
        return false;
    }
    if (len && memcmp(chars.data(), chars.data() + len, chars.size() - len) != 0) {
        return false;
    }
    uint32_t mismatch = 0;
    for (size_t i = 0; i < offsets.size(); ++i) {
        mismatch |= offsets[i] ^ static_cast<uint32_t>((i + 1) * len);
    }
    key = strings->get_data_at(0);
    return mismatch == 0;
}

} // namespace doris
