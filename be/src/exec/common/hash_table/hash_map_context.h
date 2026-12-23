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

#include <concepts>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "common/cast_set.h"
#include "core/column/column_nullable.h"
#include "core/custom_allocator.h"
#include "exec/common/columns_hashing.h"
#include "exec/common/hash_table/key_layout.h"

namespace doris {

template <typename Table>
concept IterableTable = requires(Table& t) {
    typename Table::iterator;
    t.begin();
    t.end();
};

template <typename Table>
struct TableCursor {};

template <IterableTable Table>
struct TableCursor<Table> {
    std::optional<typename Table::iterator> current;
};

// Own the table and reusable batch buffers. PreparedKeys borrows them only
// until the next preparation. Only an output pull needs a resumable cursor.
template <typename Table, typename Layout>
struct HashTableContext {
    using TableType = Table;
    using Key = typename Table::key_type;
    using Mapped = typename Table::mapped_type;
    static_assert(std::is_same_v<Key, typename Layout::Key>);

    HashTableContext() = default;
    HashTableContext(const HashTableContext&) = delete;
    HashTableContext& operator=(const HashTableContext&) = delete;
    explicit HashTableContext(PackedFields fields)
        requires std::constructible_from<Layout, PackedFields>
            : _layout(std::move(fields)) {}

    Table& table() & { return *_table; }
    const Table& table() const& { return *_table; }

    // Only the output path resumes a scan across pulls. A replacement must
    // retire its old iterator while the old table is still alive.
    void replace_table(std::shared_ptr<Table> next) {
        DORIS_CHECK(next != nullptr);
        if constexpr (IterableTable<Table>) {
            _cursor.current.reset();
        }
        _table = std::move(next);
    }

    void share_table_from(const HashTableContext& owner) { replace_table(owner._table); }

    bool output_started() const
        requires IterableTable<Table>
    {
        return _cursor.current.has_value();
    }

    auto& output_iterator() &
                requires IterableTable<Table>
    {
        if (!_cursor.current) {
            _cursor.current.emplace(_table->begin());
        }
        return *_cursor.current;
    }

    std::vector<Key> output_keys;

    void insert_keys_into_columns(std::vector<Key>& keys, MutableColumns& cols,
                                  uint32_t rows) const {
        _layout.append_keys(std::span<Key>(keys).first(rows), cols);
    }

    // External NULLs occupy their own slot, so the raw key alone cannot
    // distinguish a NULL from a real zero. Keep selector order across pulls.
    void append_selected(const PreparedKeys<Table>& batch, std::span<const uint32_t> selected,
                         MutableColumns& out) {
        output_keys.clear();
        auto flush = [&] {
            if (!output_keys.empty()) {
                _layout.append_keys(output_keys, out);
                output_keys.clear();
            }
        };
        for (auto row : selected) {
            if constexpr (stores_null_key<Table>) {
                if (batch.is_null_at(row)) {
                    flush();
                    out.front()->insert_default();
                    continue;
                }
            }
            output_keys.push_back(batch.key_at(row));
        }
        flush();
    }

    size_t key_buffer_bytes() const { return _buffer.bytes(); }

    void reset_batch() {
        if constexpr (requires { _buffer.release(); }) {
            _buffer.release();
        }
    }

    /// A single nullable key has a separate NULL slot. Route all such rows
    /// together even if the nested column has different bytes under the mask.
    /// array_enumerate_uniq supplies its own mask and counts NULLs separately.
    [[nodiscard]] PreparedKeys<Table> prepare_keys(const KeyInput& columns) & {
        const auto* null_map = columns.outer_nulls();
        const auto rows = columns.rows();
        if constexpr (stores_null_key<Table>) {
            DCHECK_EQ(null_map, nullptr);
            null_map =
                    assert_cast<const ColumnNullable&>(*columns.front()).get_null_map_data().data();
        }
        // A fixed-width grouping NULL bypasses lookup and needs no private copy.
        const auto* masked =
                std::is_same_v<typename Layout::Buffer, FixedKeyBuffer> ? nullptr : null_map;
        const auto* keys = _layout.read(columns, rows, masked, _buffer);
        _hashes.resize(rows);
        for (size_t i = 0; i < rows; ++i) {
            _hashes[i] = null_map && null_map[i] ? 0 : _table->hash(keys[i]);
        }
        if constexpr (uses_string_subtables<Table>) {
            return {keys, _hashes, null_map, &_string_scratch};
        } else {
            return {keys, _hashes, null_map, nullptr};
        }
    }

    // Single-column keys and NULL maps may borrow the input through the last lookup.
    PreparedKeys<Table> prepare_keys(const KeyInput&&) & = delete;

private:
    std::shared_ptr<Table> _table = std::make_shared<Table>();
    [[no_unique_address]] TableCursor<Table> _cursor;
    [[no_unique_address]] Layout _layout;
    [[no_unique_address]] typename Layout::Buffer _buffer;
    DorisVector<size_t> _hashes;
    [[no_unique_address]] std::conditional_t<uses_string_subtables<Table>, StringKeySubTableGroups,
                                             std::monostate>
            _string_scratch;
};

// A single UInt64 and two packed UInt32 columns can use the same table.
// The layout determines how the key is read and how many columns to restore.
template <typename Table>
using SingleFixedKeyContext =
        HashTableContext<Table, SingleFixedKeyLayout<typename Table::key_type>>;

template <typename Table>
using PackedKeyContext = HashTableContext<Table, PackedKeyLayout<typename Table::key_type>>;

template <typename Table>
using StringKeyContext = HashTableContext<Table, StringKeyLayout>;

template <typename Table>
using SerializedKeyContext = HashTableContext<Table, SerializedKeyLayout>;

template <typename Base>
struct DataWithNullKey : public Base {
    bool& has_null_key_data() { return has_null_key; }
    bool has_null_key_data() const { return has_null_key; }
    template <typename MappedType>
    MappedType& get_null_key_data() {
        return null_key_data;
    }
    template <typename MappedType>
    const MappedType& get_null_key_data() const {
        return null_key_data;
    }
    size_t size() const { return Base::size() + has_null_key; }
    bool empty() const { return Base::empty() && !has_null_key; }

    void clear() {
        Base::clear();
        has_null_key = false;
    }

    void clear_and_shrink() {
        Base::clear_and_shrink();
        has_null_key = false;
    }

protected:
    bool has_null_key = false;
    Base::Value null_key_data {};
};

} // namespace doris
