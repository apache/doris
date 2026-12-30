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

#include "core/data_type/data_type_fixed_length_object.h"

#include <glog/logging.h>
#include <streamvbyte.h>
#include <string.h>

#include <ostream>

#include "agent/be_exec_version_manager.h"
#include "common/cast_set.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/data_type/fixed_object_layout.h"
#include "core/types.h"

namespace doris {

namespace {

template <bool to_legacy>
MutableColumnPtr convert_fixed_column(const FixedObjectLayout& layout, const IColumn& column) {
    if (is_column_const(column)) {
        const auto& nested = assert_cast<const ColumnConst&>(column).get_data_column();
        return ColumnConst::create(convert_fixed_column<to_legacy>(layout, nested), column.size());
    }
    if (is_column_nullable(column)) {
        const auto& nullable = assert_cast<const ColumnNullable&>(column);
        return ColumnNullable::create(
                convert_fixed_column<to_legacy>(layout, nullable.get_nested_column()),
                nullable.get_null_map_column().clone_resized(column.size()));
    }
    const auto& src = assert_cast<const ColumnFixedLengthObject&>(column);
    DORIS_CHECK_EQ(src.item_size(), to_legacy ? layout.packed_size : layout.legacy_size);
    auto dst = ColumnFixedLengthObject::create(to_legacy ? layout.legacy_size : layout.packed_size);
    dst->resize(src.size());
    const auto* in = reinterpret_cast<const char*>(src.get_data().data());
    auto* out = reinterpret_cast<char*>(dst->get_data().data());
    if constexpr (to_legacy) {
        layout.to_legacy(in, out, src.size());
    } else {
        layout.to_packed(in, out, src.size());
    }
    return dst;
}

const ColumnFixedLengthObject& fixed_data(const IColumn& column) {
    const auto& data = is_column_const(column)
                               ? assert_cast<const ColumnConst&>(column).get_data_column()
                               : column;
    return assert_cast<const ColumnFixedLengthObject&>(data);
}

} // namespace

MutableColumnPtr FixedObjectLayout::to_legacy_column(const IColumn& column) const {
    return convert_fixed_column<true>(*this, column);
}

MutableColumnPtr FixedObjectLayout::to_packed_column(const IColumn& column) const {
    return convert_fixed_column<false>(*this, column);
}

char* DataTypeFixedLengthObject::serialize(const IColumn& column, char* buf,
                                           int be_exec_version) const {
    // Explicit AGG_STATE delegates its wire codec to this typed object. Opaque
    // intermediate columns are already encoded by the evaluator and have no layout.
    if (_layout && be_exec_version < USE_PACKED_AGG_STATE_VERSION) {
        auto legacy = _layout->to_legacy_column(column);
        return DataTypeFixedLengthObject().serialize(*legacy, buf, be_exec_version);
    }
    if (be_exec_version >= USE_NEW_FIXED_OBJECT_SERIALIZATION_VERSION) {
        // New serialization with streamvbyte encoding for large data
        const auto* data_column = &column;
        size_t real_need_copy_num = 0;
        buf = serialize_const_flag_and_row_num(&data_column, buf, &real_need_copy_num);

        const auto& src_col = assert_cast<const ColumnType&>(*data_column);
        DCHECK(src_col.item_size() > 0)
                << "[serialize]item size of DataTypeFixedLengthObject should be greater than 0";

        // item size
        unaligned_store<size_t>(buf, src_col.item_size());
        buf += sizeof(size_t);

        auto mem_size = real_need_copy_num * src_col.item_size();
        const auto* origin_data = src_col.get_data().data();

        // column data
        if (mem_size <= SERIALIZED_MEM_SIZE_LIMIT) {
            memcpy(buf, origin_data, mem_size);
            return buf + mem_size;
        } else {
            // Throw exception if mem_size is large than UINT32_MAX
            auto encode_size = streamvbyte_encode(reinterpret_cast<const uint32_t*>(origin_data),
                                                  cast_set<UInt32>(upper_int32(mem_size)),
                                                  (uint8_t*)(buf + sizeof(size_t)));
            unaligned_store<size_t>(buf, encode_size);
            buf += sizeof(size_t);
            return buf + encode_size;
        }
    }

    // Old serialization: const flag | row num | item size | data (memcpy)
    bool is_const_column = is_column_const(column);
    unaligned_store<bool>(buf, is_const_column);
    buf += sizeof(bool);

    const auto row_num = column.size();
    unaligned_store<size_t>(buf, row_num);
    buf += sizeof(size_t);
    auto real_need_copy_num = is_const_column ? 1 : row_num;

    const IColumn* data_column = &column;
    if (is_const_column) {
        const auto& const_column = assert_cast<const ColumnConst&>(column);
        data_column = &(const_column.get_data_column());
    }
    const auto& src_col = assert_cast<const ColumnType&>(*data_column);
    DCHECK(src_col.item_size() > 0)
            << "[serialize]item size of DataTypeFixedLengthObject should be greater than 0";

    unaligned_store<size_t>(buf, src_col.item_size());
    buf += sizeof(size_t);

    const auto* origin_data = src_col.get_data().data();
    memcpy(buf, origin_data, real_need_copy_num * src_col.item_size());
    buf += real_need_copy_num * src_col.item_size();
    return buf;
}

const char* DataTypeFixedLengthObject::deserialize(const char* buf, MutableColumnPtr* column,
                                                   int be_exec_version) const {
    if (_layout && be_exec_version < USE_PACKED_AGG_STATE_VERSION) {
        MutableColumnPtr decoded = ColumnType::create(0);
        const auto* end = DataTypeFixedLengthObject().deserialize(buf, &decoded, be_exec_version);
        *column = _layout->to_packed_column(*decoded);
        return end;
    }
    if (be_exec_version >= USE_NEW_FIXED_OBJECT_SERIALIZATION_VERSION) {
        // New deserialization with streamvbyte decoding for large data
        size_t real_have_saved_num = 0;
        // deserialize_const_flag_and_row_num may wrap the original destination.
        auto& dst_col = assert_cast<ColumnType&>(**column);
        buf = deserialize_const_flag_and_row_num(buf, column, &real_have_saved_num);
        auto item_size = unaligned_load<size_t>(buf);
        buf += sizeof(size_t);
        if (_layout && item_size != _layout->packed_size) {
            throw Exception(ErrorCode::CORRUPTION, "Expected packed width {}, got {}",
                            _layout->packed_size, item_size);
        }
        dst_col.set_item_size(item_size);

        auto mem_size = real_have_saved_num * item_size;
        dst_col.resize(real_have_saved_num);
        if (mem_size <= SERIALIZED_MEM_SIZE_LIMIT) {
            memcpy(dst_col.get_data().data(), buf, mem_size);
            buf = buf + mem_size;
        } else {
            auto encode_size = unaligned_load<size_t>(buf);
            buf += sizeof(size_t);
            streamvbyte_decode((const uint8_t*)buf, (uint32_t*)(dst_col.get_data().data()),
                               cast_set<UInt32>(upper_int32(mem_size)));
            buf = buf + encode_size;
        }
        return buf;
    }

    // Old deserialization
    bool is_const_column = unaligned_load<bool>(buf);
    buf += sizeof(bool);

    size_t row_num = unaligned_load<size_t>(buf);
    buf += sizeof(size_t);

    size_t item_size = unaligned_load<size_t>(buf);
    buf += sizeof(size_t);

    DCHECK(item_size > 0)
            << "[deserialize]item size of DataTypeFixedLengthObject should be greater than 0";

    auto& dst_col = static_cast<ColumnType&>(*(column->get()));
    dst_col.set_item_size(item_size);

    auto real_copy_num = is_const_column ? 1 : row_num;
    dst_col.resize(real_copy_num);
    memcpy(dst_col.get_data().data(), buf, real_copy_num * item_size);
    buf += real_copy_num * item_size;

    if (is_const_column) {
        auto const_column = ColumnConst::create((*column)->get_ptr(), row_num);
        *column = const_column->get_ptr();
    }
    return buf;
}

// binary: const flag | row num | item size| data
// data  : item data1 | item data2...
int64_t DataTypeFixedLengthObject::get_uncompressed_serialized_bytes(const IColumn& column,
                                                                     int be_exec_version) const {
    const size_t width = _layout && be_exec_version < USE_PACKED_AGG_STATE_VERSION
                                 ? _layout->legacy_size
                                 : fixed_data(column).item_size();
    const size_t mem_size = width * (is_column_const(column) ? 1 : column.size());
    if (be_exec_version >= USE_NEW_FIXED_OBJECT_SERIALIZATION_VERSION) {
        auto size = sizeof(bool) + sizeof(size_t) * 3;
        if (mem_size <= SERIALIZED_MEM_SIZE_LIMIT) {
            return size + mem_size;
        } else {
            // Throw exception if mem_size is large than UINT32_MAX
            return size + sizeof(size_t) +
                   std::max(mem_size, streamvbyte_max_compressedbytes(
                                              cast_set<UInt32>(upper_int32(mem_size))));
        }
    }

    return sizeof(bool) + sizeof(size_t) * 2 + mem_size;
}

MutableColumnPtr DataTypeFixedLengthObject::create_column() const {
    return ColumnType::create(_layout ? _layout->packed_size : 0);
}

Status DataTypeFixedLengthObject::check_column(const IColumn& column) const {
    return check_column_non_nested_type<ColumnType>(column);
}

} // namespace doris