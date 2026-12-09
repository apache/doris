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
#include <string>
#include <string_view>
#include <vector>

namespace doris {

class IColumn;
class TabletColumn;
class TabletSchema;

// Encodes rows into the sortable binary key format shared by the short key
// index and the primary key index. Each column is encoded as a one byte
// marker (KeyConsts) followed by the KeyCoder encoded value, a null column
// is encoded as KEY_NULL_FIRST_MARKER without value bytes.
class RowKeyEncoder {
public:
    RowKeyEncoder(const TabletSchema& schema, bool mow);

    // Whether unsuffixed full-key bounds can prove logical key order. Variable-length
    // strings are not prefix-free, so they must be the last key column.
    static bool full_key_is_order_preserving(const TabletSchema& schema);

    // Layout limit, not proof that any particular bounds cover this many columns.
    static uint32_t ordered_prefix_columns(const TabletSchema& schema);
    static bool same_key_column(const TabletColumn& lhs, const TabletColumn& rhs);
    static uint32_t matching_key_prefix(const TabletSchema& source, const TabletSchema& target,
                                        uint32_t limit);

    // Project the stored bytes to a column prefix. A previously truncated key can
    // end before the desired boundary; in that case keep its available bytes.
    static std::optional<std::string_view> project_key_prefix(std::string_view key,
                                                              const TabletSchema& schema,
                                                              uint32_t columns, bool truncated);

    std::string full_encode_prefix(const std::vector<const IColumn*>& key_columns,
                                   size_t pos) const;

    // Encode the sort key columns at `pos` with full length.
    std::string full_encode(const std::vector<const IColumn*>& key_columns, size_t pos) const;

    // Encode the primary key columns at `pos` with full length, producing the key stored in and
    // probed against the primary key index. Every mow table builds this view; a table with cluster
    // keys is the case where it differs from full_encode(), which follows the segment's sort order.
    std::string full_encode_primary_keys(const std::vector<const IColumn*>& key_columns,
                                         size_t pos) const;

    // Encode the short key columns at `pos`, each column truncated to its
    // index length.
    std::string encode_short_keys(const std::vector<const IColumn*>& key_columns, size_t pos) const;

    // Append the encoded sequence column at `pos` to `encoded_keys`. A null
    // sequence value is encoded as the minimal value of the column length so
    // that it sorts first in the primary key index.
    void append_seq_suffix(std::string* encoded_keys, const IColumn* seq_column, size_t pos) const;

    // Append the encoded row id to `encoded_keys`, only used by mow tables
    // with cluster keys.
    void append_rowid_suffix(std::string* encoded_keys, uint32_t rowid) const;

    size_t num_sort_key_columns() const { return _sort_key_coders.size(); }

private:
    // Encodes row `pos` of a key column that is not NULL there: its stored value
    // through the KeyCoder of its FieldType, except CHAR, which is zero padded
    // to `length` straight into the key. Bound to the FieldType at init, so a
    // row costs no type switch.
    struct KeyColumnCoder {
        void (*full_encode_ascending)(const IColumn& column, size_t pos, size_t length,
                                      std::string* buf) = nullptr;
        void (*encode_ascending)(const IColumn& column, size_t pos, size_t length,
                                 size_t index_size, std::string* buf) = nullptr;
        // Declared length of the column: a CHAR key is padded to it, and a null
        // sequence value encodes to this many filler bytes.
        size_t length = 0;
    };
    static KeyColumnCoder _key_column_coder(const TabletColumn& column);

    static std::string _full_encode(const std::vector<KeyColumnCoder>& key_coders,
                                    const std::vector<const IColumn*>& key_columns, size_t pos);

    void _init_mow(const TabletSchema& schema);
    void _init_non_mow(const TabletSchema& schema);
    void _add_default_sort_key_columns(const TabletSchema& schema);
    void _add_sort_key_column(const TabletColumn& column);

    // The sort-key view: whatever the segment sorts by. Cluster key columns
    // for mow tables with cluster keys, primary key columns otherwise. Used by
    // full_encode() and encode_short_keys().
    std::vector<KeyColumnCoder> _sort_key_coders;
    std::vector<uint16_t> _sort_key_index_size;
    // The primary-key view, built for every mow table. It coincides with the
    // sort-key view unless the table has cluster keys, where the segment sorts
    // by those while its primary key index stays on the schema key columns.
    std::vector<KeyColumnCoder> _primary_key_coders;
    // Mow-only: the sequence column suffix of the primary key index.
    KeyColumnCoder _seq_coder;
    size_t _num_short_key_columns = 0;
};

} // namespace doris
