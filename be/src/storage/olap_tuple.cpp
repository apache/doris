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

#include "storage/olap_tuple.h"

#include <glog/logging.h>

#include <algorithm>
#include <cstring>

#include "common/cast_set.h"
#include "common/consts.h"
#include "common/logging.h"
#include "core/data_type/primitive_type.h"
#include "storage/key_coder.h"
#include "storage/olap_common.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/types.h"
#include "util/slice.h"

namespace doris {

std::string OlapTuple::to_string(const TabletSchema& schema) const {
    DORIS_CHECK_LE(_fields.size(), schema.num_columns());
    std::string result;
    for (size_t i = 0; i < _fields.size(); ++i) {
        if (i > 0) {
            result.append("|");
        }
        if (_fields[i].is_null()) {
            result.append("1&NULL");
        } else {
            result.append("0&");
            result.append(_fields[i].to_debug_string(schema.column(i).frac()));
        }
    }
    return result;
}

void OlapTuple::encode_single_field(const TabletSchema& schema, uint32_t cid, std::string* buf,
                                    bool full_encode) const {
    DORIS_CHECK_LT(cid, _fields.size());
    DORIS_CHECK_LT(cid, schema.num_columns());
    const auto& f = _fields[cid];
    DCHECK(!f.is_null());
    _encode_column_value(schema.column(cid), f, full_encode, buf);
}

void OlapTuple::_encode_column_value(const TabletColumn& column, const Field& value,
                                     bool full_encode, std::string* buf) {
    FieldType ft = column.type();
    const KeyCoder* coder = get_key_coder(ft);

    if (field_is_slice_type(ft)) {
        // String types: CHAR, VARCHAR, STRING — all stored as String in Field.
        const String& str = value.get<TYPE_STRING>();

        if (ft == FieldType::OLAP_FIELD_TYPE_CHAR) {
            // CHAR type: pad with \0 (or truncate) to the declared column length.
            const size_t col_len = column.length();
            String padded(col_len, '\0');
            memcpy(padded.data(), str.data(), std::min(str.size(), col_len));

            Slice slice(padded.data(), col_len);
            if (full_encode) {
                coder->full_encode_ascending(&slice, buf);
            } else {
                coder->encode_ascending(&slice, column.index_length(), buf);
            }
        } else {
            // VARCHAR / STRING: use actual length.
            Slice slice(str.data(), str.size());
            if (full_encode) {
                coder->full_encode_ascending(&slice, buf);
            } else {
                coder->encode_ascending(&slice, column.index_length(), buf);
            }
        }
        return;
    }

    // Non-string scalar keys are fixed-width; their KeyCoder::encode_ascending
    // ignores `index_size` and delegates to full_encode_ascending.
    switch (ft) {
#define CASE(FT)                                                    \
    case FieldType::FT:                                             \
        full_encode_field_as_key<FieldType::FT>(value, coder, buf); \
        break;
        DORIS_APPLY_FOR_KEY_ENCODABLE_NON_STRING_TYPES(CASE)
#undef CASE
    default:
        LOG(FATAL) << "unsupported field type for encoding: " << int(ft);
        break;
    }
}

// Encodes the first `num_keys` key columns as a memcomparable byte string.
// Each slot is [marker][value bytes]. The marker sits at a position that
// real entries fill with KEY_NORMAL_MARKER (0x02), so any byte > 0x02 there
// sorts strictly after every real entry — independent of the value bytes.
//
// Examples — PK (a STRING, b STRING), stored entry (foo, bar) encodes as
// `02 foo | 02 bar`. Calls with num_keys=2 and only partial key "foo":
//
//   padding_minimal=true                  -> 02 foo | 00          (MINIMAL)
//   padding_minimal=false, is_mow=false   -> 02 foo | FF          (MAXIMAL)
//   padding_minimal=false, is_mow=true    -> 02 foo | 03      (NORMAL_NEXT)
template <bool is_mow>
void OlapTuple::encode_key_with_padding(const TabletSchema& schema, std::string* buf,
                                        size_t num_keys, bool padding_minimal) const {
    for (uint32_t cid = 0; cid < num_keys; cid++) {
        if (cid >= _fields.size()) {
            if (padding_minimal) {
                buf->push_back(KeyConsts::KEY_MINIMAL_MARKER);
            } else if (is_mow) {
                buf->push_back(KeyConsts::KEY_NORMAL_NEXT_MARKER);
            } else {
                buf->push_back(KeyConsts::KEY_MAXIMAL_MARKER);
            }
            break;
        }

        if (_fields[cid].is_null()) {
            buf->push_back(KeyConsts::KEY_NULL_FIRST_MARKER);
            continue;
        }

        DORIS_CHECK_LT(cid, schema.num_columns());
        buf->push_back(KeyConsts::KEY_NORMAL_MARKER);
        _encode_column_value(schema.column(cid), _fields[cid], is_mow, buf);
    }
}

template void OlapTuple::encode_key_with_padding<false>(const TabletSchema& schema,
                                                        std::string* buf, size_t num_keys,
                                                        bool padding_minimal) const;
template void OlapTuple::encode_key_with_padding<true>(const TabletSchema& schema, std::string* buf,
                                                       size_t num_keys, bool padding_minimal) const;

template <bool full_encode>
void OlapTuple::encode_key(const TabletSchema& schema, std::string* buf, size_t num_keys) const {
    for (uint32_t cid = 0; cid < num_keys; cid++) {
        if (cid >= _fields.size() || _fields[cid].is_null()) {
            buf->push_back(KeyConsts::KEY_NULL_FIRST_MARKER);
            continue;
        }
        DORIS_CHECK_LT(cid, schema.num_columns());
        buf->push_back(KeyConsts::KEY_NORMAL_MARKER);
        _encode_column_value(schema.column(cid), _fields[cid], full_encode, buf);
    }
}

template void OlapTuple::encode_key<false>(const TabletSchema& schema, std::string* buf,
                                           size_t num_keys) const;
template void OlapTuple::encode_key<true>(const TabletSchema& schema, std::string* buf,
                                          size_t num_keys) const;

} // namespace doris
