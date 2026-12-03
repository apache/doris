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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Core/Block.h
// and modified by Doris

#pragma once

#include <glog/logging.h>
#include <parallel_hashmap/phmap.h>

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <list>
#include <memory>
#include <ostream>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/be_mock_util.h"
#include "common/exception.h"
#include "common/factory_creator.h"
#include "common/status.h"
#include "core/block/column_with_type_and_name.h"
#include "core/block/columns_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/types.h"

class SipHash;

namespace doris {

class TupleDescriptor;
class PBlock;
class SlotDescriptor;

namespace segment_v2 {
enum CompressionTypePB : int;
} // namespace segment_v2

/** Container for set of columns for bunch of rows in memory.
  * This is unit of data processing.
  * Also contains metadata - data types of columns and their names
  *  (either original names from a table, or generated names during temporary calculations).
  * Allows to insert, remove columns in arbitrary position, to change order of columns.
  */
struct RuntimeFilterBitmap {
    uint64_t low = 0;
    uint64_t high = 0;

    static bool supports(int id) { return static_cast<unsigned>(id) < 128; }

    bool test(int id) const {
        return supports(id) && ((id < 64 ? low : high) & (uint64_t {1} << (id & 63))) != 0;
    }

    void set(int id) {
        if (supports(id)) {
            (id < 64 ? low : high) |= uint64_t {1} << (id & 63);
        }
    }

    RuntimeFilterBitmap& operator&=(const RuntimeFilterBitmap& rhs) {
        low &= rhs.low;
        high &= rhs.high;
        return *this;
    }

    RuntimeFilterBitmap& operator|=(const RuntimeFilterBitmap& rhs) {
        low |= rhs.low;
        high |= rhs.high;
        return *this;
    }
};

// A MIN_MAX filter has two independent predicates. Neither alone certifies the RF.
struct RuntimeFilterEvaluation {
    RuntimeFilterBitmap single;
    RuntimeFilterBitmap min;
    RuntimeFilterBitmap max;

    RuntimeFilterBitmap completed() const {
        auto complete = min;
        complete &= max;
        complete |= single;
        return complete;
    }
};

class MutableBlock;

class Block {
    ENABLE_FACTORY_CREATOR(Block);

private:
    using Container = ColumnsWithTypeAndName;
    Container data;
    RuntimeFilterBitmap _applied_runtime_filters;

public:
    Block() = default;
    Block(std::initializer_list<ColumnWithTypeAndName> il);
    Block(ColumnsWithTypeAndName data_);
    Block(const std::vector<SlotDescriptor*>& slots, size_t block_size);
    Block(const std::vector<SlotDescriptor>& slots, size_t block_size);

    MOCK_FUNCTION ~Block() = default;
    Block(const Block& block) = default;
    Block& operator=(const Block& p) = default;
    Block(Block&& block) noexcept
            : data(std::move(block.data)),
              _applied_runtime_filters(std::exchange(block._applied_runtime_filters, {})) {}
    Block& operator=(Block&& other) noexcept {
        data = std::move(other.data);
        _applied_runtime_filters = std::exchange(other._applied_runtime_filters, {});
        return *this;
    }

    void reserve(size_t count);
    // Make sure the nammes is useless when use block
    void clear_names();

    /// insert the column at the specified position
    void insert(size_t position, const ColumnWithTypeAndName& elem);
    void insert(size_t position, ColumnWithTypeAndName&& elem);
    /// insert the column to the end
    void insert(const ColumnWithTypeAndName& elem);
    void insert(ColumnWithTypeAndName&& elem);
    /// remove the column at the specified position
    void erase(size_t position);
    /// remove the column at the [start, end)
    void erase_tail(size_t start);
    /// remove the columns at the specified positions
    void erase(const std::set<size_t>& positions);
    // T was std::set<int>, std::vector<int>, std::list<int>
    template <class T>
    void erase_not_in(const T& container) {
        Container new_data;
        for (auto pos : container) {
            new_data.emplace_back(std::move(data[pos]));
        }
        std::swap(data, new_data);
    }

    std::unordered_map<std::string, uint32_t> get_name_to_pos_map() const {
        std::unordered_map<std::string, uint32_t> name_to_index_map;
        for (uint32_t i = 0; i < data.size(); ++i) {
            name_to_index_map[data[i].name] = i;
        }
        return name_to_index_map;
    }

    /// References are invalidated after calling functions above.
    ColumnWithTypeAndName& get_by_position(size_t position) {
        DCHECK(data.size() > position)
                << ", data.size()=" << data.size() << ", position=" << position;
        return data[position];
    }
    const ColumnWithTypeAndName& get_by_position(size_t position) const { return data[position]; }

    void replace_by_position(size_t position, ColumnPtr&& res) {
        this->get_by_position(position).column = std::move(res);
    }

    void replace_by_position(size_t position, const ColumnPtr& res) {
        this->get_by_position(position).column = res;
    }

    void replace_by_position_if_const(size_t position) {
        auto& element = this->get_by_position(position);
        element.column = element.column->convert_to_full_column_if_const();
    }

    ColumnWithTypeAndName& safe_get_by_position(size_t position);
    const ColumnWithTypeAndName& safe_get_by_position(size_t position) const;

    Container::iterator begin() { return data.begin(); }
    Container::iterator end() { return data.end(); }
    Container::const_iterator begin() const { return data.begin(); }
    Container::const_iterator end() const { return data.end(); }
    Container::const_iterator cbegin() const { return data.cbegin(); }
    Container::const_iterator cend() const { return data.cend(); }

    // Get position of column by name. Returns -1 if there is no column with that name.
    // ATTN: this method is O(N). better maintain name -> position map in caller if you need to call it frequently.
    int get_position_by_name(const std::string& name) const;

    const ColumnsWithTypeAndName& get_columns_with_type_and_name() const;

    std::vector<std::string> get_names() const;
    DataTypes get_data_types() const;

    DataTypePtr get_data_type(size_t index) const {
        CHECK(index < data.size());
        return data[index].type;
    }

    /// Returns number of rows from first column in block, not equal to nullptr. If no columns, returns 0.
    size_t rows() const;

    // Cut the rows in block, use in LIMIT operation
    void set_num_rows(size_t length);

    // Skip the rows in block, use in OFFSET, LIMIT operation
    void skip_num_rows(int64_t& offset);

    /// As the assumption we used around, the number of columns won't exceed int16 range. so no need to worry when we
    ///  assign it to int32.
    uint32_t columns() const { return static_cast<uint32_t>(data.size()); }

    /// Checks that every column in block is not nullptr and has same number of elements.
    void check_number_of_rows(bool allow_null_columns = false) const;

    Status check_type_and_column() const;

    Status check_column_and_type_not_null() const;

    Status check_no_column_string64() const;

    /// Approximate number of bytes used by column data in memory.
    /// This reflects the actual data footprint (e.g. string contents, numeric arrays)
    /// and is the metric used by adaptive batch size byte budgets.
    size_t bytes() const;

    /// Approximate number of allocated (reserved) bytes in memory.
    /// This may be larger than bytes() due to pre-allocated capacity in vectors/arenas.
    /// Used for memory tracking and profiling.
    MOCK_FUNCTION size_t allocated_bytes() const;

    /** Get a list of column names separated by commas. */
    std::string dump_names() const;

    std::string dump_types() const;

    /** List of names, types and lengths of columns. Designed for debugging. */
    std::string dump_structure() const;

    /** Get the same block, but empty. */
    Block clone_empty() const;

    Columns get_columns() const;
    Columns get_columns_and_convert();

    Block clone_without_columns(const std::vector<int>* column_offset = nullptr) const;

    /** Get empty columns with the same types as in block. */
    MutableColumns clone_empty_columns() const;

    // RAII owner for mutating columns borrowed from a live Block. While the
    // guard is alive, the Block's column slots are moved out and column data
    // must be accessed through mutable_columns(). The guard restores columns on
    // destruction, so use it when the caller may exit early after detaching.
    class ScopedMutableColumns {
    public:
        explicit ScopedMutableColumns(Block& block);
        ~ScopedMutableColumns();

        ScopedMutableColumns(const ScopedMutableColumns&) = delete;
        ScopedMutableColumns& operator=(const ScopedMutableColumns&) = delete;
        ScopedMutableColumns(ScopedMutableColumns&& other) noexcept;
        ScopedMutableColumns& operator=(ScopedMutableColumns&& other) noexcept;

        MutableColumns& mutable_columns() { return _columns; }
        const MutableColumns& mutable_columns() const { return _columns; }
        const DataTypePtr& get_datatype_by_position(size_t position) const;
        const std::string& get_name_by_position(size_t position) const;

        // Transfer the borrowed owners to another RAII object that will restore
        // them. After release(), the original Block remains without columns
        // until that owner restores them. Normal callers should let this guard
        // restore on destruction.
        MutableColumns release();
        void restore();

    private:
        Block* _block = nullptr;
        MutableColumns _columns;
    };

    // Single-column variant for localized mutation of a live Block slot. The
    // selected slot is unavailable from the Block until this guard restores it.
    class ScopedMutableColumn {
    public:
        ScopedMutableColumn(Block& block, size_t position);
        ~ScopedMutableColumn();

        ScopedMutableColumn(const ScopedMutableColumn&) = delete;
        ScopedMutableColumn& operator=(const ScopedMutableColumn&) = delete;
        ScopedMutableColumn(ScopedMutableColumn&& other) noexcept;
        ScopedMutableColumn& operator=(ScopedMutableColumn&& other) noexcept;

        MutableColumnPtr& mutable_column() { return _column; }
        const MutableColumnPtr& mutable_column() const { return _column; }

        void restore();

    private:
        Block* _block = nullptr;
        size_t _position = 0;
        MutableColumnPtr _column;
    };

    /** Get columns from a consumed block for mutation. Columns in block will be nullptr. */
    MutableColumns mutate_columns() &&;
    MutableColumns mutate_columns() & = delete;

    /** Temporarily mutate a live Block's columns. The returned guard owns the columns and
      * restores them on destruction; prefer this over manual move/writeback.
      */
    ScopedMutableColumns mutate_columns_scoped() &;
    ScopedMutableColumns mutate_columns_scoped() && = delete;

    /** Temporarily mutate one live Block column; use when only one slot needs ownership. */
    ScopedMutableColumn mutate_column_scoped(size_t position) &;
    ScopedMutableColumn mutate_column_scoped(size_t position) && = delete;

    /** Replace columns in a block */
    void set_columns(MutableColumns&& columns);

    const RuntimeFilterBitmap& applied_runtime_filters() const { return _applied_runtime_filters; }
    void set_applied_runtime_filters(RuntimeFilterBitmap filters) {
        _applied_runtime_filters = filters;
    }
    void add_applied_runtime_filters(const RuntimeFilterBitmap& filters) {
        _applied_runtime_filters |= filters;
    }
    void clear();
    void swap(Block& other) noexcept;
    void swap(Block&& other) noexcept;

    // Shuffle columns in place based on the result_column_ids
    void shuffle_columns(const std::vector<int>& result_column_ids);

    // column_size == -1 clears all columns; otherwise clear [0, column_size)
    // and drop the rest. Shared columns are detached through clone_empty(), so
    // allocation or clone failures propagate.
    void clear_column_data(int64_t column_size = -1);
    void clear_column_data(const std::vector<uint32_t>& columns_to_clear);

    MOCK_FUNCTION bool mem_reuse() { return !data.empty(); }

    bool is_empty_column() { return data.empty(); }

    bool empty() const { return rows() == 0; }

    /** 
      * Updates SipHash of the Block, using update method of columns.
      * Returns hash for block, that could be used to differentiate blocks
      *  with same structure, but different data.
      */
    void update_hash(SipHash& hash) const;

    /** 
     *  Get block data in string. 
     *  If code is in default_implementation_for_nulls or something likely, type and column's nullity could
     *   temporarily be not same. set allow_null_mismatch to true to dump it correctly.
    */
    std::string dump_data(size_t begin = 0, size_t row_limit = 100,
                          bool allow_null_mismatch = false) const;

    std::string dump_data_json(size_t begin = 0, size_t row_limit = 100,
                               bool allow_null_mismatch = false) const;

    /** Get one line data from block, only use in load data */
    std::string dump_one_line(size_t row, int column_end) const;

    Status append_to_block_by_selector(MutableBlock* dst, const IColumn::Selector& selector) const;

    // need exception safety
    static void filter_block_internal(Block* block, const std::vector<uint32_t>& columns_to_filter,
                                      const IColumn::Filter& filter);
    // need exception safety
    static void filter_block_internal(Block* block, const IColumn::Filter& filter,
                                      uint32_t column_to_keep);
    // need exception safety
    static void filter_block_internal(Block* block, const IColumn::Filter& filter);

    static Status filter_block(Block* block, const std::vector<uint32_t>& columns_to_filter,
                               size_t filter_column_id, size_t column_to_keep);

    static Status filter_block(Block* block, size_t filter_column_id, size_t column_to_keep);

    static void erase_useless_column(Block* block, size_t column_to_keep) {
        block->erase_tail(column_to_keep);
    }

    // serialize block to PBlock
    Status serialize(int be_exec_version, PBlock* pblock, size_t* uncompressed_bytes,
                     size_t* compressed_bytes, int64_t* compress_time,
                     segment_v2::CompressionTypePB compression_type,
                     bool allow_transfer_large_data = false) const;

    Status deserialize(const PBlock& pblock, size_t* uncompressed_bytes, int64_t* decompress_time);

    std::unique_ptr<Block> create_same_struct_block(size_t size, bool is_reserve = false) const;

    /** Compares (*this) n-th row and rhs m-th row.
      * Returns negative number, 0, or positive number  (*this) n-th row is less, equal, greater than rhs m-th row respectively.
      * Is used in sortings.
      *
      * If one of element's value is NaN or NULLs, then:
      * - if nan_direction_hint == -1, NaN and NULLs are considered as least than everything other;
      * - if nan_direction_hint ==  1, NaN and NULLs are considered as greatest than everything other.
      * For example, if nan_direction_hint == -1 is used by descending sorting, NaNs will be at the end.
      *
      * For non Nullable and non floating point types, nan_direction_hint is ignored.
      */
    int compare_at(size_t n, size_t m, const Block& rhs, int nan_direction_hint) const {
        DCHECK_EQ(columns(), rhs.columns());
        return compare_at(n, m, columns(), rhs, nan_direction_hint);
    }

    int compare_at(size_t n, size_t m, size_t num_columns, const Block& rhs,
                   int nan_direction_hint) const {
        DCHECK_GE(columns(), num_columns);
        DCHECK_GE(rhs.columns(), num_columns);

        DCHECK_LE(n, rows());
        DCHECK_LE(m, rhs.rows());
        for (size_t i = 0; i < num_columns; ++i) {
            DCHECK(get_by_position(i).type->equals(*rhs.get_by_position(i).type));
            auto res = get_by_position(i).column->compare_at(n, m, *(rhs.get_by_position(i).column),
                                                             nan_direction_hint);
            if (res) {
                return res;
            }
        }
        return 0;
    }

    int compare_at(size_t n, size_t m, const std::vector<uint32_t>* compare_columns,
                   const Block& rhs, int nan_direction_hint) const {
        DCHECK_GE(columns(), compare_columns->size());
        DCHECK_GE(rhs.columns(), compare_columns->size());

        DCHECK_LE(n, rows());
        DCHECK_LE(m, rhs.rows());
        for (auto i : *compare_columns) {
            DCHECK(get_by_position(i).type->equals(*rhs.get_by_position(i).type));
            auto res = get_by_position(i).column->compare_at(n, m, *(rhs.get_by_position(i).column),
                                                             nan_direction_hint);
            if (res) {
                return res;
            }
        }
        return 0;
    }

    //note(wb) no DCHECK here, because this method is only used after compare_at now, so no need to repeat check here.
    // If this method is used in more places, you can add DCHECK case by case.
    int compare_column_at(size_t n, size_t m, size_t col_idx, const Block& rhs,
                          int nan_direction_hint) const {
        auto res = get_by_position(col_idx).column->compare_at(
                n, m, *(rhs.get_by_position(col_idx).column), nan_direction_hint);
        return res;
    }

    void clear_column_mem_not_keep(const std::vector<bool>& column_keep_flags,
                                   bool need_keep_first);

    // Helper: sum byte_size() of all mutable columns.
    // Unlike Block::bytes() which operates on immutable ColumnPtr,
    // this works on MutableColumns during block construction (e.g. in BlockReader).
    static inline size_t columns_byte_size(const MutableColumns& cols) {
        size_t total = 0;
        for (const auto& col : cols) {
            total += col->byte_size();
        }
        return total;
    }

private:
    void erase_impl(size_t position);
};

using Blocks = std::vector<Block>;
using BlocksList = std::list<Block>;
using BlocksPtr = std::shared_ptr<Blocks>;
using BlocksPtrs = std::shared_ptr<std::vector<BlocksPtr>>;

class MutableBlock {
    ENABLE_FACTORY_CREATOR(MutableBlock);

private:
    MutableColumns _columns;
    DataTypes _data_types;
    std::vector<std::string> _names;
    RuntimeFilterBitmap _applied_runtime_filters;

    void merge_applied_runtime_filters(RuntimeFilterBitmap filters, bool was_empty) {
        if (was_empty) {
            _applied_runtime_filters = filters;
        } else {
            _applied_runtime_filters &= filters;
        }
    }

    void materialize_const_column(size_t position) {
        if (is_column_const(*_columns[position])) {
            // ScopedMutableBlock can retain a const destination while merge materializes
            // its source, so normalize the destination before appending full columns.
            _columns[position] =
                    IColumn::mutate(_columns[position]->convert_to_full_column_if_const());
        }
    }

public:
    // Build from a consumed Block. This has no restore contract: the source
    // Block is left without columns and must not be used as a live output block.
    // For caller-owned live Blocks, use ScopedMutableBlock or
    // mutate_columns_scoped() instead.
    static MutableBlock build_mutable_block(Block&& block) {
        return MutableBlock(std::move(block));
    }
    static MutableBlock build_mutable_block(std::nullptr_t) { return MutableBlock(); }
    static MutableBlock build_mutable_block(Block* block) = delete;
    MutableBlock() = default;
    ~MutableBlock() = default;
    MutableBlock(const MutableBlock&) = delete;
    MutableBlock& operator=(const MutableBlock&) = delete;
    MutableBlock(MutableBlock&& m_block) noexcept
            : _columns(std::move(m_block._columns)),
              _data_types(std::move(m_block._data_types)),
              _names(std::move(m_block._names)),
              _applied_runtime_filters(std::exchange(m_block._applied_runtime_filters, {})) {}

    // Consumes block columns and converts them to mutable columns recursively.
    // This constructor is for temporary/owned Blocks only.
    MutableBlock(Block&& block)
            : _columns(std::move(block).mutate_columns()),
              _data_types(block.get_data_types()),
              _names(block.get_names()),
              _applied_runtime_filters(block.applied_runtime_filters()) {
        block.set_applied_runtime_filters({});
    }

    MutableBlock& operator=(MutableBlock&& m_block) noexcept {
        _columns = std::move(m_block._columns);
        _data_types = std::move(m_block._data_types);
        _names = std::move(m_block._names);
        _applied_runtime_filters = std::exchange(m_block._applied_runtime_filters, {});
        return *this;
    }

    size_t rows() const;
    size_t columns() const { return _columns.size(); }

    bool empty() const { return rows() == 0; }

    MutableColumns& mutable_columns() { return _columns; }
    const MutableColumns& mutable_columns() const { return _columns; }

    void set_mutable_columns(MutableColumns&& columns) {
        _columns = std::move(columns);
        _applied_runtime_filters = {};
    }

    const RuntimeFilterBitmap& applied_runtime_filters() const { return _applied_runtime_filters; }
    void set_applied_runtime_filters(RuntimeFilterBitmap filters) {
        _applied_runtime_filters = filters;
    }

    DataTypes& data_types() { return _data_types; }

    MutableColumnPtr& get_column_by_position(size_t position) { return _columns[position]; }
    const MutableColumnPtr& get_column_by_position(size_t position) const {
        return _columns[position];
    }

    DataTypePtr& get_datatype_by_position(size_t position) { return _data_types[position]; }
    const DataTypePtr& get_datatype_by_position(size_t position) const {
        return _data_types[position];
    }

    int compare_one_column(size_t n, size_t m, size_t column_id, int nan_direction_hint) const {
        DCHECK_LE(column_id, columns());
        DCHECK_LE(n, rows());
        DCHECK_LE(m, rows());
        auto& column = get_column_by_position(column_id);
        return column->compare_at(n, m, *column, nan_direction_hint);
    }

    int compare_at(size_t n, size_t m, size_t num_columns, const MutableBlock& rhs,
                   int nan_direction_hint) const {
        DCHECK_GE(columns(), num_columns);
        DCHECK_GE(rhs.columns(), num_columns);

        DCHECK_LE(n, rows());
        DCHECK_LE(m, rhs.rows());
        for (size_t i = 0; i < num_columns; ++i) {
            DCHECK(get_datatype_by_position(i)->equals(*rhs.get_datatype_by_position(i)));
            auto res = get_column_by_position(i)->compare_at(n, m, *(rhs.get_column_by_position(i)),
                                                             nan_direction_hint);
            if (res) {
                return res;
            }
        }
        return 0;
    }

    int compare_at(size_t n, size_t m, const std::vector<uint32_t>* compare_columns,
                   const MutableBlock& rhs, int nan_direction_hint) const {
        DCHECK_GE(columns(), compare_columns->size());
        DCHECK_GE(rhs.columns(), compare_columns->size());

        DCHECK_LE(n, rows());
        DCHECK_LE(m, rhs.rows());
        for (auto i : *compare_columns) {
            DCHECK(get_datatype_by_position(i)->equals(*rhs.get_datatype_by_position(i)));
            auto res = get_column_by_position(i)->compare_at(n, m, *(rhs.get_column_by_position(i)),
                                                             nan_direction_hint);
            if (res) {
                return res;
            }
        }
        return 0;
    }

    std::string dump_types() const {
        std::string res;
        for (auto type : _data_types) {
            if (!res.empty()) {
                res += ", ";
            }
            res += type->get_name();
        }
        return res;
    }

    template <typename T>
    [[nodiscard]] Status merge(T&& block) {
        RETURN_IF_CATCH_EXCEPTION(return merge_impl(block););
    }

    template <typename T>
    [[nodiscard]] Status merge_ignore_overflow(T&& block) {
        RETURN_IF_CATCH_EXCEPTION(return merge_impl_ignore_overflow(block););
    }

    // only use for join. call ignore_overflow to prevent from throw exception in join
    template <typename T>
    [[nodiscard]] Status merge_impl_ignore_overflow(T&& block) {
        const bool was_empty = empty();
        const bool has_rows = !block.empty();
        if (_columns.size() != block.columns()) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "Merge block not match, self column count: {}, [columns: {}, types: {}], "
                    "input column count: {}, [columns: {}, "
                    "types: {}], ",
                    _columns.size(), dump_names(), dump_types(), block.columns(),
                    block.dump_names(), block.dump_types());
        }
        for (int i = 0; i < _columns.size(); ++i) {
            if (!_data_types[i]->equals(*block.get_by_position(i).type)) {
                throw doris::Exception(doris::ErrorCode::FATAL_ERROR,
                                       "Merge block not match, self:[columns: {}, types: {}], "
                                       "input:[columns: {}, types: {}], ",
                                       dump_names(), dump_types(), block.dump_names(),
                                       block.dump_types());
            }
            materialize_const_column(i);
            _columns[i]->insert_range_from_ignore_overflow(
                    *block.get_by_position(i).column->convert_to_full_column_if_const().get(), 0,
                    block.rows());
        }
        if (has_rows) {
            merge_applied_runtime_filters(block.applied_runtime_filters(), was_empty);
        }
        return Status::OK();
    }

    template <typename T>
    [[nodiscard]] Status merge_impl(T&& block) {
        const bool was_empty = empty();
        const bool has_rows = !block.empty();
        // merge is not supported in dynamic block
        if (_columns.empty() && _data_types.empty()) {
            _data_types = block.get_data_types();
            _names = block.get_names();
            _columns.resize(block.columns());
            for (size_t i = 0; i < block.columns(); ++i) {
                if (block.get_by_position(i).column) {
                    _columns[i] = (*std::move(block.get_by_position(i)
                                                      .column->convert_to_full_column_if_const()))
                                          .mutate();
                } else {
                    _columns[i] = _data_types[i]->create_column();
                }
            }
        } else {
            if (_columns.size() != block.columns()) {
                return Status::Error<ErrorCode::INTERNAL_ERROR>(
                        "Merge block not match, self column count: {}, [columns: {}, types: {}], "
                        "input column count: {}, [columns: {}, "
                        "types: {}], ",
                        _columns.size(), dump_names(), dump_types(), block.columns(),
                        block.dump_names(), block.dump_types());
            }
            for (int i = 0; i < _columns.size(); ++i) {
                materialize_const_column(i);
                if (!_data_types[i]->equals(*block.get_by_position(i).type)) {
                    DCHECK(_data_types[i]->is_nullable())
                            << " target type: " << _data_types[i]->get_name()
                            << " src type: " << block.get_by_position(i).type->get_name();
                    DCHECK(((DataTypeNullable*)_data_types[i].get())
                                   ->get_nested_type()
                                   ->equals(*block.get_by_position(i).type));
                    DCHECK(!block.get_by_position(i).type->is_nullable());
                    _columns[i]->insert_range_from(*make_nullable(block.get_by_position(i).column)
                                                            ->convert_to_full_column_if_const(),
                                                   0, block.rows());
                } else {
                    _columns[i]->insert_range_from(
                            *block.get_by_position(i)
                                     .column->convert_to_full_column_if_const()
                                     .get(),
                            0, block.rows());
                }
            }
        }
        if (has_rows) {
            merge_applied_runtime_filters(block.applied_runtime_filters(), was_empty);
        }
        return Status::OK();
    }

    // move to columns' data to a Block. this will invalidate
    Block to_block(int start_column = 0);
    Block to_block(int start_column, int end_column);

    void swap(MutableBlock& other) noexcept;

    void add_row(const Block* block, int row);
    // Batch add row should return error status if allocate memory failed.
    Status add_rows(const Block* block, const uint32_t* row_begin, const uint32_t* row_end,
                    const std::vector<int>* column_offset = nullptr);
    Status add_rows(const Block* block, size_t row_begin, size_t length);

    std::string dump_data(size_t row_limit = 100) const;
    std::string dump_data_json(size_t row_limit = 100) const;

    void clear() {
        _columns.clear();
        _data_types.clear();
        _names.clear();
        _applied_runtime_filters = {};
    }

    // Clear owned mutable columns in place. MutableBlock already owns its
    // columns exclusively, so this does not perform COW detaching or cloning.
    void clear_column_data() noexcept;

    size_t allocated_bytes() const;

    size_t bytes() const {
        size_t res = 0;
        for (const auto& elem : _columns) {
            res += elem->byte_size();
        }

        return res;
    }

    std::vector<std::string>& get_names() { return _names; }

    /** Get a list of column names separated by commas. */
    std::string dump_names() const;
};

// RAII adapter for code that wants the MutableBlock API over a live Block. It
// owns only the temporary mutable columns and restores them to the Block on
// destruction. While the adapter is alive, read/write column data through
// mutable_block()/mutable_columns(); the Block's column slots are moved out.
class ScopedMutableBlock {
public:
    ScopedMutableBlock() = delete;
    explicit ScopedMutableBlock(Block* block);
    ~ScopedMutableBlock() { restore(); }

    ScopedMutableBlock(const ScopedMutableBlock&) = delete;
    ScopedMutableBlock& operator=(const ScopedMutableBlock&) = delete;

    ScopedMutableBlock(ScopedMutableBlock&& other) noexcept
            : _block(std::exchange(other._block, nullptr)),
              _mutable_block(std::move(other._mutable_block)) {}

    ScopedMutableBlock& operator=(ScopedMutableBlock&& other) noexcept {
        if (this != &other) {
            restore();
            _block = std::exchange(other._block, nullptr);
            _mutable_block = std::move(other._mutable_block);
        }
        return *this;
    }

    MutableBlock& mutable_block() { return _mutable_block; }
    const MutableBlock& mutable_block() const { return _mutable_block; }
    MutableColumns& mutable_columns() { return _mutable_block.mutable_columns(); }
    const MutableColumns& mutable_columns() const { return _mutable_block.mutable_columns(); }

    void restore() {
        if (_block != nullptr) {
            _block->set_columns(std::move(_mutable_block.mutable_columns()));
            if (!_block->empty()) {
                _block->set_applied_runtime_filters(_mutable_block.applied_runtime_filters());
            }
            _block = nullptr;
        }
    }

private:
    Block* _block = nullptr;
    MutableBlock _mutable_block;
};

struct IteratorRowRef {
    std::shared_ptr<Block> block;
    int row_pos = -1;
    bool is_same = false;

    template <typename T>
    int compare(const IteratorRowRef& rhs, const T& compare_arguments) const {
        return block->compare_at(row_pos, rhs.row_pos, compare_arguments, *rhs.block, -1);
    }

    void reset() {
        block = nullptr;
        row_pos = -1;
        is_same = false;
    }
};

using BlockView = std::vector<IteratorRowRef>;
using BlockUPtr = std::unique_ptr<Block>;

} // namespace doris
