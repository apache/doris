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
#include <string>
#include <utility>
#include <vector>

#include "core/field.h"

namespace doris {

class TabletColumn;
class TabletSchema;

class OlapTuple {
public:
    OlapTuple() = default;
    explicit OlapTuple(std::vector<Field> fields) : _fields(std::move(fields)) {}

    void add_null() { _fields.emplace_back(PrimitiveType::TYPE_NULL); }

    void add_field(Field f) { _fields.push_back(std::move(f)); }

    size_t size() const { return _fields.size(); }
    bool empty() const { return _fields.empty(); }

    // Return debug string for profile/logging without schema (decimal scale falls back to 0).
    std::string debug_string() const {
        std::string result;
        for (size_t i = 0; i < _fields.size(); ++i) {
            if (i > 0) {
                result.append(",");
            }
            if (_fields[i].is_null()) {
                result.append("null");
            } else {
                result.append(_fields[i].to_debug_string(0));
            }
        }
        return result;
    }

    // Schema-aware string representation (preserves decimal scale/frac).
    std::string to_string(const TabletSchema& schema) const;

    // Encode the first `num_keys` key columns as a memcomparable byte string.
    // If this tuple holds fewer than `num_keys` columns, appends a trailing padding marker
    // (MINIMAL 0x00, or MAXIMAL 0xFF / NORMAL_NEXT 0x03 for MoW) and stops.
    template <bool is_mow = false>
    void encode_key_with_padding(const TabletSchema& schema, std::string* buf, size_t num_keys,
                                 bool padding_minimal) const;

    // Encode the first `num_keys` columns without trailing padding markers.
    template <bool full_encode = false>
    void encode_key(const TabletSchema& schema, std::string* buf, size_t num_keys) const;

    // Encode a single non-null field at column index `cid` into `buf`.
    void encode_single_field(const TabletSchema& schema, uint32_t cid, std::string* buf,
                             bool full_encode) const;

    const Field& get_field(size_t i) const { return _fields[i]; }
    Field& get_field(size_t i) { return _fields[i]; }

private:
    static void _encode_column_value(const TabletColumn& column, const Field& value,
                                     bool full_encode, std::string* buf);

    std::vector<Field> _fields;
};

extern template void OlapTuple::encode_key_with_padding<false>(const TabletSchema& schema,
                                                               std::string* buf, size_t num_keys,
                                                               bool padding_minimal) const;
extern template void OlapTuple::encode_key_with_padding<true>(const TabletSchema& schema,
                                                              std::string* buf, size_t num_keys,
                                                              bool padding_minimal) const;
extern template void OlapTuple::encode_key<false>(const TabletSchema& schema, std::string* buf,
                                                  size_t num_keys) const;
extern template void OlapTuple::encode_key<true>(const TabletSchema& schema, std::string* buf,
                                                 size_t num_keys) const;

} // namespace doris
