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
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Columns/ColumnNullable.cpp
// and modified by Doris

#include "core/column/column_nullable.h"

#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type.h"
#include "exec/common/sip_hash.h"
#include "exec/sort/sort_block.h"
#include "util/simd/bits.h"

namespace doris {
namespace {

const ColumnUInt8& check_nullable_null_map_column(const IColumn& null_map) {
    const auto* concrete = check_and_get_column<ColumnUInt8>(null_map);
    if (!concrete) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "ColumnNullable null map must be ColumnUInt8, but got {}",
                               null_map.get_name());
        __builtin_unreachable();
    }
    return *concrete;
}

ColumnUInt8::Ptr check_nullable_null_map_column_ptr(const ColumnPtr& null_map) {
    return ColumnUInt8::cast_to_column_ptr(&check_nullable_null_map_column(*null_map));
}

void check_nullable_sizes(const IColumn& nested_column, const IColumn& null_map) {
    const auto& null_map_concrete = check_nullable_null_map_column(null_map);
    if (nested_column.size() != null_map_concrete.size()) {
        throw doris::Exception(
                ErrorCode::INTERNAL_ERROR,
                "Size of nested column {} with size {} is not equal to size of null map {}",
                nested_column.get_name(), nested_column.size(), null_map_concrete.size());
    }
}

} // namespace

namespace {
ColumnUInt8::MutablePtr assert_mutable_null_map(MutableColumnPtr&& null_map) {
    if (is_column_const(*null_map)) [[unlikely]] {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "ColumnNullable cannot have constant null map");
    }
    auto mutable_null_map = ColumnUInt8::cast_to_column_mutptr(
            assert_cast<ColumnUInt8*, TypeCheckOnRelease::DISABLE>(null_map.get()));
    null_map = nullptr;
    return mutable_null_map;
}
} // namespace

ColumnNullable::ColumnNullable(MutableColumnPtr&& nested_column_, MutableColumnPtr&& null_map_)
        : ColumnNullable(std::move(nested_column_), assert_mutable_null_map(std::move(null_map_))) {
}

ColumnNullable::ColumnNullable(MutableColumnPtr&& nested_column_,
                               ColumnUInt8::MutablePtr&& null_map_)
        : _nested_column(std::move(nested_column_)), _null_map(std::move(null_map_)) {
    check_const_only_in_top_level();
    // after convert const column to full column, it may be a nullable column
    if (_nested_column->is_nullable()) {
        auto& nested_nullable = assert_cast<ColumnNullable&>(*_nested_column);
        nested_nullable.apply_null_map(get_null_map_column());
        _null_map = nested_nullable._null_map;
        _nested_column = nested_nullable.get_nested_column_ptr();
    }
    check_nullable_sizes(*static_cast<const IColumn::Ptr&>(_nested_column),
                         *static_cast<const ColumnUInt8::Ptr&>(_null_map));
}

ColumnNullable::ColumnNullable(SharedTag, ColumnPtr nested_column_, ColumnPtr null_map_) {
    check_nullable_sizes(*nested_column_, *null_map_);

    if (const auto* nullable_nested = check_and_get_column<ColumnNullable>(nested_column_.get())) {
        auto merged_null_map = null_map_->clone_empty();
        auto merged_null_map_ptr = assert_mutable_null_map(std::move(merged_null_map));
        merged_null_map_ptr->insert_range_from(*null_map_, 0, null_map_->size());
        auto& merged_null_map_data = merged_null_map_ptr->get_data();
        const auto& nested_null_map_data = nullable_nested->get_null_map_data();
        DCHECK_EQ(merged_null_map_data.size(), nested_null_map_data.size());
        for (size_t i = 0; i != merged_null_map_data.size(); ++i) {
            merged_null_map_data[i] |= nested_null_map_data[i];
        }

        static_cast<IColumn::Ptr&>(_nested_column) = nullable_nested->get_nested_column_ptr();
        static_cast<ColumnUInt8::Ptr&>(_null_map) = std::move(merged_null_map_ptr);
    } else {
        static_cast<IColumn::Ptr&>(_nested_column) = std::move(nested_column_);
        static_cast<ColumnUInt8::Ptr&>(_null_map) = check_nullable_null_map_column_ptr(null_map_);
    }

    check_const_only_in_top_level();
    check_nullable_sizes(*static_cast<const IColumn::Ptr&>(_nested_column),
                         *static_cast<const ColumnUInt8::Ptr&>(_null_map));
}

ColumnPtr ColumnNullable::as_equality_key_column(size_t* copied_bytes) const {
    auto nested = _nested_column->as_equality_key_column(copied_bytes);
    if (nested.get() == _nested_column.get()) {
        return get_ptr();
    }
    return ColumnNullable::create(nested, get_null_map_column_ptr());
}

void ColumnNullable::replace_columns(ColumnPtr nested_column, ColumnPtr null_map) {
    check_nullable_sizes(*nested_column, *null_map);
    static_cast<IColumn::Ptr&>(_nested_column) = std::move(nested_column);
    static_cast<ColumnUInt8::Ptr&>(_null_map) = check_nullable_null_map_column_ptr(null_map);
    check_const_only_in_top_level();
}

void ColumnNullable::update_xxHash_with_value(size_t start, size_t end, uint64_t& hash,
                                              const uint8_t* __restrict null_data) const {
    if (!has_null(start, end)) {
        _nested_column->update_xxHash_with_value(start, end, hash, nullptr);
    } else {
        const auto* __restrict real_null_data = get_null_map_column().get_data().data();
        for (size_t i = start; i < end; ++i) {
            if (real_null_data[i] != 0) {
                hash = HashUtil::xxHash64NullWithSeed(hash);
            }
        }
        _nested_column->update_xxHash_with_value(start, end, hash, real_null_data);
    }
}

void ColumnNullable::update_crc_with_value(size_t start, size_t end, uint32_t& hash,
                                           const uint8_t* __restrict null_data) const {
    if (!has_null(start, end)) {
        _nested_column->update_crc_with_value(start, end, hash, nullptr);
    } else {
        const auto* __restrict real_null_data = get_null_map_column().get_data().data();
        for (size_t i = start; i < end; ++i) {
            if (real_null_data[i] != 0) {
                hash = HashUtil::zlib_crc_hash_null(hash);
            }
        }
        _nested_column->update_crc_with_value(start, end, hash, real_null_data);
    }
}

void ColumnNullable::update_hash_with_value(size_t n, SipHash& hash) const {
    if (is_null_at(n)) {
        hash.update(0);
    } else {
        get_nested_column().update_hash_with_value(n, hash);
    }
}

void ColumnNullable::update_crcs_with_value(uint32_t* __restrict hashes, doris::PrimitiveType type,
                                            uint32_t rows, uint32_t offset,
                                            const uint8_t* __restrict null_data) const {
    DCHECK(null_data == nullptr);
    auto s = rows;
    DCHECK(s == size());
    const auto* __restrict real_null_data = get_null_map_column().get_data().data();
    if (!has_null()) {
        _nested_column->update_crcs_with_value(hashes, type, rows, offset, nullptr);
    } else {
        for (int i = 0; i < s; ++i) {
            if (real_null_data[i] != 0) {
                hashes[i] = HashUtil::zlib_crc_hash_null(hashes[i]);
            }
        }
        _nested_column->update_crcs_with_value(hashes, type, rows, offset, real_null_data);
    }
}

void ColumnNullable::update_equal_flags(EqualFlags& flags,
                                        const uint8_t* __restrict null_map) const {
    DCHECK(null_map == nullptr);
    // Without a NULL, the nested column compares every row as a value, which is faster.
    _nested_column->update_equal_flags(flags, has_null() ? get_null_map_data().data() : nullptr);
}

void ColumnNullable::update_crc32c_batch(uint32_t* __restrict hashes,
                                         const uint8_t* __restrict /* null_map */) const {
    const auto* __restrict real_null_data = get_null_map_column().get_data().data();
    if (!has_null()) {
        _nested_column->update_crc32c_batch(hashes, nullptr);
        return;
    }

    if (_nested_column->support_replace_column_null_data()) {
        // Keep the old optimized hash semantics: NULL rows are hashed as the nested type's
        // default value. Do this in a read-only way; replacing NULL payloads in _nested_column
        // from this const hash path can race with other readers of the same column.
        _nested_column->update_crc32c_batch_default_on_null(hashes, real_null_data);
    } else {
        auto s = size();
        for (int i = 0; i < s; ++i) {
            if (real_null_data[i] != 0) {
                hashes[i] = HashUtil::crc32c_null(hashes[i]);
            }
        }
        _nested_column->update_crc32c_batch(hashes, real_null_data);
    }
}

void ColumnNullable::update_crc32c_single(size_t start, size_t end, uint32_t& hash,
                                          const uint8_t* __restrict /* null_map */) const {
    const auto* __restrict real_null_data = get_null_map_column().get_data().data();
    constexpr int NULL_VALUE = 0;
    for (size_t i = start; i < end; ++i) {
        if (real_null_data[i] != 0) {
            hash = HashUtil::crc32c_fixed(NULL_VALUE, hash);
        }
    }
    _nested_column->update_crc32c_single(start, end, hash, real_null_data);
}

void ColumnNullable::update_hashes_with_value(uint64_t* __restrict hashes,
                                              const uint8_t* __restrict null_data) const {
    DCHECK(null_data == nullptr);
    auto s = size();
    const auto* __restrict real_null_data = get_null_map_column().get_data().data();
    if (!has_null()) {
        _nested_column->update_hashes_with_value(hashes, nullptr);
    } else {
        for (int i = 0; i < s; ++i) {
            if (real_null_data[i] != 0) {
                hashes[i] = HashUtil::xxHash64NullWithSeed(hashes[i]);
            }
        }
        _nested_column->update_hashes_with_value(hashes, real_null_data);
    }
}

MutableColumnPtr ColumnNullable::clone_resized(size_t new_size) const {
    MutableColumnPtr new_nested_col = get_nested_column().clone_resized(new_size);
    auto new_null_map = ColumnUInt8::create();

    if (new_size > 0) {
        new_null_map->get_data().resize(new_size);

        size_t count = std::min(size(), new_size);
        memcpy(new_null_map->get_data().data(), get_null_map_data().data(),
               count * sizeof(get_null_map_data()[0]));

        /// If resizing to bigger one, set all new values to NULLs.
        if (new_size > count) {
            memset(&new_null_map->get_data()[count], 1, new_size - count);
        }
    }

    return ColumnNullable::create(std::move(new_nested_col), std::move(new_null_map));
}

Field ColumnNullable::operator[](size_t n) const {
    return is_null_at(n) ? Field::create_field<TYPE_NULL>(Null()) : get_nested_column()[n];
}

void ColumnNullable::get(size_t n, Field& res) const {
    if (is_null_at(n)) {
        res = Field();
    } else {
        get_nested_column().get(n, res);
    }
}

StringRef ColumnNullable::get_data_at(size_t n) const {
    if (is_null_at(n)) {
        return {(const char*)nullptr, 0};
    }
    return get_nested_column().get_data_at(n);
}

void ColumnNullable::insert_data(const char* pos, size_t length) {
    if (pos == nullptr) {
        get_nested_column().insert_default();
        get_null_map_data().push_back(1);
    } else {
        get_nested_column().insert_data(pos, length);
        push_false_to_nullmap(1);
    }
}

void ColumnNullable::insert_many_strings(const StringRef* strings, size_t num) {
    auto not_null_count = 0;
    for (size_t i = 0; i != num; ++i) {
        if (strings[i].data == nullptr) {
            push_false_to_nullmap(not_null_count);
            not_null_count = 0;
            get_null_map_data().push_back(1);
        } else {
            not_null_count++;
        }
    }
    if (not_null_count) {
        push_false_to_nullmap(not_null_count);
    }
    _nested_column->insert_many_strings(strings, num);
}

void ColumnNullable::insert_many_from(const IColumn& src, size_t position, size_t length) {
    const auto& nullable_col = assert_cast<const ColumnNullable&>(src);
    get_null_map_column().insert_many_from(nullable_col.get_null_map_column(), position, length);
    get_nested_column().insert_many_from(*nullable_col._nested_column, position, length);
}

StringRef ColumnNullable::serialize_value_into_arena(size_t n, Arena& arena,
                                                     char const*& begin) const {
    auto* pos = arena.alloc_continue(serialize_size_at(n), begin);
    return {pos, serialize_impl(pos, n)};
}

const char* ColumnNullable::deserialize_and_insert_from_arena(const char* pos) {
    return pos + deserialize_impl(pos);
}

size_t ColumnNullable::deserialize_impl(const char* pos) {
    size_t sz = 0;
    UInt8 val = *reinterpret_cast<const UInt8*>(pos);
    sz += sizeof(val);

    get_null_map_data().push_back(val);

    if (val == 0) {
        sz += get_nested_column().deserialize_impl(pos + sz);
    } else {
        get_nested_column().insert_default();
    }
    return sz;
}

size_t ColumnNullable::get_max_row_byte_size() const {
    constexpr auto flag_size = sizeof(NullMap::value_type);
    return flag_size + get_nested_column().get_max_row_byte_size();
}

size_t ColumnNullable::serialize_impl(char* pos, const size_t row) const {
    return _serialize<&IColumn::serialize_impl>(pos, row);
}

size_t ColumnNullable::serialize_key(char* pos, size_t row) const {
    return _serialize<&IColumn::serialize_key>(pos, row);
}

template <auto write_child>
size_t ColumnNullable::_serialize(char* pos, size_t row) const {
    const auto& arr = get_null_map_data();
    memcpy_fixed<NullMap::value_type>(pos, (char*)&arr[row]);
    if (arr[row]) {
        return sizeof(NullMap::value_type);
    }
    return sizeof(NullMap::value_type) +
           (get_nested_column().*write_child)(pos + sizeof(NullMap::value_type), row);
}

void ColumnNullable::serialize(StringRef* keys, size_t num_rows) const {
    const bool has_null = simd::contain_one(get_null_map_data().data(), num_rows);
    const auto* __restrict null_map = get_null_map_column().get_data().data();
    _nested_column->serialize_with_nullable(keys, num_rows, has_null, null_map);
}

void ColumnNullable::deserialize(StringRef* keys, const size_t num_rows) {
    auto& null_maps = get_null_map_data();
    null_maps.reserve(null_maps.size() + num_rows);
    _nested_column->deserialize_with_nullable(keys, num_rows, null_maps);
}

void ColumnNullable::insert_range_from_ignore_overflow(const doris::IColumn& src, size_t start,
                                                       size_t length) {
    const auto& nullable_col = assert_cast<const ColumnNullable&>(src);
    get_null_map_column().insert_range_from(nullable_col.get_null_map_column(), start, length);
    get_nested_column().insert_range_from_ignore_overflow(*nullable_col._nested_column, start,
                                                          length);
}

void ColumnNullable::insert_range_from(const IColumn& src, size_t start, size_t length) {
    const auto& nullable_col = assert_cast<const ColumnNullable&>(src);
    get_null_map_column().insert_range_from(nullable_col.get_null_map_column(), start, length);
    get_nested_column().insert_range_from(*nullable_col._nested_column, start, length);
}

void ColumnNullable::insert_indices_from(const IColumn& src, const uint32_t* indices_begin,
                                         const uint32_t* indices_end) {
    const auto& src_concrete = assert_cast<const ColumnNullable&>(src);
    get_nested_column().insert_indices_from(src_concrete.get_nested_column(), indices_begin,
                                            indices_end);
    get_null_map_column().insert_indices_from(src_concrete.get_null_map_column(), indices_begin,
                                              indices_end);
}

void ColumnNullable::insert_indices_from_not_has_null(const IColumn& src,
                                                      const uint32_t* indices_begin,
                                                      const uint32_t* indices_end) {
    const auto& src_concrete = assert_cast<const ColumnNullable&>(src);
    get_nested_column().insert_indices_from(src_concrete.get_nested_column(), indices_begin,
                                            indices_end);
    push_false_to_nullmap(indices_end - indices_begin);
}

void ColumnNullable::insert(const Field& x) {
    if (x.is_null()) {
        get_nested_column().insert_default();
        get_null_map_data().push_back(1);
    } else {
        get_nested_column().insert(x);
        push_false_to_nullmap(1);
    }
}

void ColumnNullable::insert_duplicate_fields(const Field& x, const size_t n) {
    if (x.is_null()) {
        get_nested_column().insert_many_defaults(n);
        get_null_map_column().insert_many_vals(1, n);
    } else {
        get_nested_column().insert_duplicate_fields(x, n);
        get_null_map_column().insert_many_vals(0, n);
    }
}

void ColumnNullable::insert_from(const IColumn& src, size_t n) {
    const auto& src_concrete = assert_cast<const ColumnNullable&>(src);
    get_nested_column().insert_from(src_concrete.get_nested_column(), n);
    auto is_null = src_concrete.get_null_map_data()[n];
    get_null_map_data().push_back(is_null);
}

void ColumnNullable::append_data_by_selector(IColumn::MutablePtr& res,
                                             const IColumn::Selector& selector) const {
    append_data_by_selector(res, selector, 0, selector.size());
}

void ColumnNullable::append_data_by_selector(IColumn::MutablePtr& res,
                                             const IColumn::Selector& selector, size_t begin,
                                             size_t end) const {
    auto& res_column = assert_cast<ColumnNullable&>(*res);
    MutableColumnPtr res_nested_column = res_column.get_nested_column_ptr();
    get_nested_column().append_data_by_selector(res_nested_column, selector, begin, end);
    IColumn::MutablePtr res_null_map_column = res_column.get_null_map_column_ptr();
    get_null_map_column().append_data_by_selector(res_null_map_column, selector, begin, end);
}

void ColumnNullable::pop_back(size_t n) {
    get_nested_column().pop_back(n);
    get_null_map_column().pop_back(n);
}

ColumnPtr ColumnNullable::filter(const Filter& filt, ssize_t result_size_hint) const {
    ColumnPtr filtered_data = get_nested_column().filter(filt, result_size_hint);
    ColumnPtr filtered_null_map = get_null_map_column().filter(filt, result_size_hint);
    return ColumnNullable::create(filtered_data, filtered_null_map);
}

size_t ColumnNullable::filter(const Filter& filter) {
    const auto data_result_size = get_nested_column().filter(filter);
    const auto map_result_size = get_null_map_column().filter(filter);
    CHECK_EQ(data_result_size, map_result_size);
    return data_result_size;
}

Status ColumnNullable::filter_by_selector(const uint16_t* sel, size_t sel_size,
                                          IColumn* col_ptr) const {
    auto* nullable_col_ptr = assert_cast<ColumnNullable*>(col_ptr);
    auto nested_column = nullable_col_ptr->get_nested_column_ptr();

    /// `get_null_map_data` will set `_need_update_has_null` to true
    auto& res_nullmap = nullable_col_ptr->get_null_map_data();

    RETURN_IF_ERROR(get_nested_column().filter_by_selector(sel, sel_size, nested_column.get()));
    DCHECK(res_nullmap.empty());
    res_nullmap.resize(sel_size);
    auto& cur_nullmap = get_null_map_column().get_data();
    for (size_t i = 0; i < sel_size; i++) {
        res_nullmap[i] = cur_nullmap[sel[i]];
    }
    return Status::OK();
}

MutableColumnPtr ColumnNullable::permute(const Permutation& perm, size_t limit) const {
    MutableColumnPtr permuted_data = get_nested_column().permute(perm, limit);
    MutableColumnPtr permuted_null_map = get_null_map_column().permute(perm, limit);
    return ColumnNullable::create(std::move(permuted_data), std::move(permuted_null_map));
}

int ColumnNullable::compare_at(size_t n, size_t m, const IColumn& rhs_,
                               int null_direction_hint) const {
    /// NULL values share the properties of NaN values.
    /// Here the last parameter of compare_at is called null_direction_hint
    /// instead of the usual nan_direction_hint and is used to implement
    /// the ordering specified by either NULLS FIRST or NULLS LAST in the
    /// ORDER BY construction.
    const auto& nullable_rhs = assert_cast<const ColumnNullable&>(rhs_);

    if (is_null_at(n)) {
        return nullable_rhs.is_null_at(m) ? 0 : null_direction_hint;
    }
    if (nullable_rhs.is_null_at(m)) {
        return -null_direction_hint;
    }

    return get_nested_column().compare_at(n, m, nullable_rhs.get_nested_column(),
                                          null_direction_hint);
}

void ColumnNullable::compare_internal(size_t rhs_row_id, const IColumn& rhs, int nan_direction_hint,
                                      int direction, std::vector<uint8_t>& cmp_res,
                                      uint8_t* __restrict filter) const {
    const auto& rhs_null_column = assert_cast<const ColumnNullable&>(rhs);
    const bool right_is_null = rhs.is_null_at(rhs_row_id);
    const bool left_contains_null = has_null();
    if (!left_contains_null && !right_is_null) {
        get_nested_column().compare_internal(rhs_row_id, rhs_null_column.get_nested_column(),
                                             nan_direction_hint, direction, cmp_res, filter);
    } else {
        auto sz = this->size();
        DCHECK(cmp_res.size() == sz);

        size_t begin = simd::find_zero(cmp_res, 0);
        while (begin < sz) {
            size_t end = simd::find_one(cmp_res, begin + 1);
            if (right_is_null) {
                for (size_t row_id = begin; row_id < end; row_id++) {
                    if (!is_null_at(row_id)) {
                        if ((-nan_direction_hint * direction) < 0) {
                            filter[row_id] = 1;
                            cmp_res[row_id] = 1;
                        } else if ((-nan_direction_hint * direction) > 0) {
                            cmp_res[row_id] = 1;
                        }
                    }
                }
            } else {
                for (size_t row_id = begin; row_id < end; row_id++) {
                    if (is_null_at(row_id)) {
                        if (nan_direction_hint * direction < 0) {
                            filter[row_id] = 1;
                            cmp_res[row_id] = 1;
                        } else if (nan_direction_hint * direction > 0) {
                            cmp_res[row_id] = 1;
                        }
                    }
                }
            }
            begin = simd::find_zero(cmp_res, end + 1);
        }
        if (!right_is_null) {
            get_nested_column().compare_internal(rhs_row_id, rhs_null_column.get_nested_column(),
                                                 nan_direction_hint, direction, cmp_res, filter);
        }
    }
}

namespace {
// A single outlier before a descending run can make partial_sort repair its heap
// on every row. Check adjacent keys within each window so jumps between ordered
// runs do not obscure the order that the full sorter can exploit.
bool has_ordered_sample(const ColumnNullable& column, int null_direction_hint) {
    constexpr size_t NUM_WINDOWS = 4;
    constexpr size_t MAX_WINDOW_ROWS = 16;
    const auto& values = column.get_nested_column();
    const auto& null_map = column.get_null_map_data();
    const size_t stride = (null_map.size() + NUM_WINDOWS - 1) / NUM_WINDOWS;
    const size_t width = std::min(stride, MAX_WINDOW_ROWS);

    size_t mixed_windows = 0;
    for (size_t start = 0; start < null_map.size(); start += stride) {
        const size_t end = std::min(start + width, null_map.size());
        size_t prev = end;
        bool increasing = false;
        bool decreasing = false;
        for (size_t i = start; i < end; ++i) {
            if (null_map[i]) {
                continue;
            }
            if (prev != end) {
                const int cmp = values.compare_at(prev, i, values, null_direction_hint);
                increasing |= cmp < 0;
                decreasing |= cmp > 0;
            }
            prev = i;
            if (increasing && decreasing) {
                // One window may straddle a run boundary. Require a second mixed window.
                if (++mixed_windows == 2) {
                    return false;
                }
                break;
            }
        }
    }
    return true;
}
} // namespace

void ColumnNullable::get_permutation(bool reverse, size_t limit, int null_direction_hint,
                                     HybridSorter& sorter, Permutation& res) const {
    const bool nulls_last = (null_direction_hint > 0) != reverse;
    // Moving NULLs can only increase the requested nested limit. Skip sampling and
    // counting if even the original limit requires a full sort (e.g. VARBINARY).
    size_t nested_limit = 0;
    if (limit != 0 && get_nested_column().can_use_partial_sort(limit) &&
        !has_ordered_sample(*this, null_direction_hint)) {
        const auto& null_map = get_null_map_data();
        const size_t non_nulls = simd::count_zero_num(
                reinterpret_cast<const int8_t*>(null_map.data()), null_map.size());
        if (non_nulls == null_map.size()) {
            get_nested_column().get_permutation(reverse, limit, null_direction_hint, sorter, res);
            return;
        }

        // NULLS FIRST: moving NULLs to the front can only shrink the required non-NULL prefix.
        // NULLS LAST: every NULL may occupy a slot in the sorted prefix before we move it out.
        if (!nulls_last) {
            nested_limit = limit;
        } else if (limit < non_nulls) {
            nested_limit = limit + (null_map.size() - non_nulls);
        }
    }
    get_nested_column().get_permutation(reverse, nested_limit, null_direction_hint, sorter, res);

    if (nulls_last) {
        /// Shift all NULL values to the end.

        size_t read_idx = 0;
        size_t write_idx = 0;
        const size_t end_idx = res.size();
        limit = limit == 0 ? end_idx : std::min(end_idx, limit);

        while (read_idx < limit && !is_null_at(res[read_idx])) {
            ++read_idx;
            ++write_idx;
        }

        ++read_idx;

        /// Invariants:
        ///  write_idx < read_idx
        ///  write_idx points to NULL
        ///  read_idx will be incremented to position of next not-NULL
        ///  there are range of NULLs between write_idx and read_idx - 1,
        /// We are moving elements from end to begin of this range,
        ///  so range will "bubble" towards the end.
        /// Relative order of NULL elements could be changed,
        ///  but relative order of non-NULLs is preserved.

        while (read_idx < end_idx && write_idx < limit) {
            if (!is_null_at(res[read_idx])) {
                std::swap(res[read_idx], res[write_idx]);
                ++write_idx;
            }
            ++read_idx;
        }
    } else {
        /// Shift all NULL values to the beginning.

        ssize_t read_idx = res.size() - 1;
        ssize_t write_idx = res.size() - 1;

        while (read_idx >= 0 && !is_null_at(res[read_idx])) {
            --read_idx;
            --write_idx;
        }

        --read_idx;

        while (read_idx >= 0 && write_idx >= 0) {
            if (!is_null_at(res[read_idx])) {
                std::swap(res[read_idx], res[write_idx]);
                --write_idx;
            }
            --read_idx;
        }
    }
}

void ColumnNullable::reserve(size_t n) {
    get_nested_column().reserve(n);
    get_null_map_data().reserve(n);
}

void ColumnNullable::resize(size_t n) {
    auto& null_map_data = get_null_map_data();
    get_nested_column().resize(n);
    null_map_data.resize(n);
}

size_t ColumnNullable::byte_size() const {
    return get_nested_column().byte_size() + get_null_map_column().byte_size();
}

size_t ColumnNullable::allocated_bytes() const {
    return get_nested_column().allocated_bytes() + get_null_map_column().allocated_bytes();
}

bool ColumnNullable::has_enough_capacity(const IColumn& src) const {
    const auto& src_concrete = assert_cast<const ColumnNullable&>(src);
    return get_nested_column().has_enough_capacity(src_concrete.get_nested_column()) &&
           get_null_map_column().has_enough_capacity(src_concrete.get_null_map_column());
}

template <bool negative>
void ColumnNullable::apply_null_map_impl(const ColumnUInt8& map) {
    NullMap& arr1 = get_null_map_data();
    const NullMap& arr2 = map.get_data();

    if (arr1.size() != arr2.size()) {
        throw doris::Exception(ErrorCode::INTERNAL_ERROR,
                               "Inconsistent sizes of ColumnNullable objects. Self: {}. Expect: {}",
                               arr1.size(), arr2.size());
    }

    for (size_t i = 0, size = arr1.size(); i < size; ++i) {
        arr1[i] |= negative ^ arr2[i];
    }
}

void ColumnNullable::apply_null_map(const ColumnUInt8& map) {
    apply_null_map_impl<false>(map);
}

void ColumnNullable::apply_negated_null_map(const ColumnUInt8& map) {
    apply_null_map_impl<true>(map);
}

void ColumnNullable::apply_null_map(const ColumnNullable& other) {
    apply_null_map(other.get_null_map_column());
}

void ColumnNullable::check_consistency() const {
    if (get_null_map_column().size() != get_nested_column().size()) {
        throw Exception(ErrorCode::INTERNAL_ERROR,
                        "Sizes of nested column and null map of Nullable column are not equal");
    }
}

void ColumnNullable::sort_column(const ColumnSorter* sorter, EqualFlags& flags,
                                 IColumn::Permutation& perms, EqualRange& range,
                                 bool last_column) const {
    sorter->sort_column(static_cast<const ColumnNullable&>(*this), flags, perms, range,
                        last_column);
}

bool ColumnNullable::only_null() const {
    return !simd::contain_zero(get_null_map_data().data(), size());
}

ColumnNullable::NullMapState ColumnNullable::get_null_map_state() const {
    const auto& null_map = get_null_map_data();
    if (null_map.empty()) {
        return {.has_null = false, .only_null = true};
    }

    if (null_map[0]) {
        return {.has_null = true,
                .only_null = !simd::contain_zero(null_map.data() + 1, null_map.size() - 1)};
    }
    return {.has_null = simd::contain_one(null_map.data() + 1, null_map.size() - 1),
            .only_null = false};
}

bool ColumnNullable::try_replace_null_payload_with_default_without_cow() const {
    if (!is_exclusive()) {
        return false;
    }

    const_cast<IColumn&>(get_nested_column()).replace_column_null_data(get_null_map_data().data());
    return true;
}

bool ColumnNullable::has_null(size_t begin, size_t end) const {
    return simd::contain_one(get_null_map_data().data() + begin, end - begin);
}

bool ColumnNullable::has_null() const {
    return has_null(0, size());
}

ColumnPtr make_nullable(const ColumnPtr& column, bool is_nullable) {
    if (is_column_nullable(*column)) {
        return column;
    }

    if (is_column_const(*column)) {
        return ColumnConst::create(
                make_nullable(assert_cast<const ColumnConst&>(*column).get_data_column_ptr(),
                              is_nullable),
                column->size());
    }

    return ColumnNullable::create(column, ColumnUInt8::create(column->size(), is_nullable ? 1 : 0));
}

ColumnPtr remove_nullable(const ColumnPtr& column) {
    if (is_column_nullable(*column)) {
        return assert_cast<const ColumnNullable*, TypeCheckOnRelease::DISABLE>(column.get())
                ->get_nested_column_ptr();
    }

    if (is_column_const(*column)) {
        const auto& column_nested =
                assert_cast<const ColumnConst&, TypeCheckOnRelease::DISABLE>(*column)
                        .get_data_column_ptr();
        if (is_column_nullable(*column_nested)) {
            return ColumnConst::create(
                    assert_cast<const ColumnNullable&, TypeCheckOnRelease::DISABLE>(*column_nested)
                            .get_nested_column_ptr(),
                    column->size());
        }
    }

    return column;
}

const IColumn& peel_nullable(const IColumn& column, size_t row_pos, const uint8_t** null_map) {
    DORIS_CHECK(!is_column_const(column));
    *null_map = nullptr;
    if (const auto* nullable = check_and_get_column<ColumnNullable>(&column)) {
        *null_map = nullable->get_null_map_data().data() + row_pos;
        return nullable->get_nested_column();
    }
    return column;
}

} // namespace doris
