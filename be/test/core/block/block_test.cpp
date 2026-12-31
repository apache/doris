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

#include "core/block/block.h"

#include <concurrentqueue.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Metrics_types.h>
#include <gen_cpp/data.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/object_pool.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_dummy.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/types.h"
#include "core/value/bitmap_value.h"
#include "core/value/vdatetime_value.h"
#include "exec/common/sip_hash.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "testutil/column_helper.h"
#include "testutil/datetime_ut_util.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

namespace {

static constexpr auto CONVERT_COLUMN_IF_OVERFLOW_DEBUG_POINT =
        "ColumnStr.convert_column_if_overflow.max_string_size";

class ThrowOnCloneColumn final : public COWHelper<IColumnDummy, ThrowOnCloneColumn> {
private:
    friend class COWHelper<IColumnDummy, ThrowOnCloneColumn>;

    ThrowOnCloneColumn(size_t size, bool throw_on_clone, bool throw_on_clone_empty)
            : _throw_on_clone(throw_on_clone), _throw_on_clone_empty(throw_on_clone_empty) {
        s = size;
    }

    ThrowOnCloneColumn(const ThrowOnCloneColumn&) = default;

    MutableColumnPtr clone() const override {
        if (_throw_on_clone) {
            throw Exception(ErrorCode::INTERNAL_ERROR, "injected clone failure");
        }
        return MutableColumnPtr(new ThrowOnCloneColumn(*this));
    }

public:
    std::string get_name() const override { return "ThrowOnClone"; }

    MutableColumnPtr clone_dummy(size_t size) const override {
        if (_throw_on_clone_empty) {
            throw Exception(ErrorCode::INTERNAL_ERROR, "injected clone_empty failure");
        }
        return ThrowOnCloneColumn::create(size, _throw_on_clone, _throw_on_clone_empty);
    }

    bool structure_equals(const IColumn& rhs) const override {
        return typeid(rhs) == typeid(ThrowOnCloneColumn);
    }

private:
    bool _throw_on_clone = false;
    bool _throw_on_clone_empty = false;
};

} // namespace

void block_to_pb(
        const Block& block, PBlock* pblock,
        segment_v2::CompressionTypePB compression_type = segment_v2::CompressionTypePB::SNAPPY) {
    size_t uncompressed_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compress_time = 0;
    Status st =
            block.serialize(BeExecVersionManager::get_newest_version(), pblock, &uncompressed_bytes,
                            &compressed_bytes, &compress_time, compression_type);
    EXPECT_TRUE(st.ok());
    // const column maybe uncompressed_bytes<compressed_bytes
    // as the serialize_bytes add some additional byets: STREAMVBYTE_PADDING=16;
    // EXPECT_TRUE(uncompressed_bytes >= compressed_bytes);
    EXPECT_EQ(compressed_bytes, pblock->column_values().size());

    const ColumnWithTypeAndName& type_and_name = block.get_columns_with_type_and_name()[0];
    EXPECT_EQ(type_and_name.name, pblock->column_metas()[0].name());
}

static void fill_block_with_array_int(Block& block) {
    auto off_column = ColumnOffset64::create();
    auto data_column = ColumnInt32::create();
    // init column array with [[1,2,3],[],[4],[5,6]]
    std::vector<ColumnArray::Offset64> offs = {0, 3, 3, 4, 6};
    std::vector<int32_t> vals = {1, 2, 3, 4, 5, 6};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), 0);
    }

    auto column_array_ptr =
            ColumnArray::create(make_nullable(std::move(data_column)), std::move(off_column));
    DataTypePtr nested_type(std::make_shared<DataTypeInt32>());
    DataTypePtr array_type(std::make_shared<DataTypeArray>(nested_type));
    ColumnWithTypeAndName test_array_int(std::move(column_array_ptr), array_type, "test_array_int");
    block.insert(test_array_int);
}

static void fill_block_with_array_string(Block& block) {
    auto off_column = ColumnOffset64::create();
    auto data_column = ColumnString::create();
    // init column array with [["abc","de"],["fg"],[], [""]];
    std::vector<ColumnArray::Offset64> offs = {0, 2, 3, 3, 4};
    std::vector<std::string> vals = {"abc", "de", "fg", ""};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    for (auto& v : vals) {
        data_column->insert_data(v.data(), v.size());
    }

    auto column_array_ptr =
            ColumnArray::create(make_nullable(std::move(data_column)), std::move(off_column));
    DataTypePtr nested_type(std::make_shared<DataTypeString>());
    DataTypePtr array_type(std::make_shared<DataTypeArray>(nested_type));
    ColumnWithTypeAndName test_array_string(std::move(column_array_ptr), array_type,
                                            "test_array_string");
    block.insert(test_array_string);
}

void serialize_and_deserialize_test(segment_v2::CompressionTypePB compression_type) {
    // int
    {
        auto vec = ColumnInt32::create();
        auto& data = vec->get_data();
        for (int i = 0; i < 1024; ++i) {
            data.push_back(i);
        }
        DataTypePtr data_type(std::make_shared<DataTypeInt32>());
        ColumnWithTypeAndName type_and_name(vec->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // string
    {
        auto strcol = ColumnString::create();
        for (int i = 0; i < 1024; ++i) {
            std::string is = std::to_string(i);
            strcol->insert_data(is.c_str(), is.size());
        }
        DataTypePtr data_type(std::make_shared<DataTypeString>());
        ColumnWithTypeAndName type_and_name(strcol->get_ptr(), data_type, "test_string");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // decimal
    {
        DataTypePtr decimal_data_type(doris::create_decimal(27, 9, true));
        auto decimal_column = decimal_data_type->create_column();
        auto& data = ((ColumnDecimal128V2*)decimal_column.get())->get_data();
        for (int i = 0; i < 1024; ++i) {
            __int128_t value = __int128_t(i * pow(10, 9) + i * pow(10, 8));
            data.push_back(value);
        }
        ColumnWithTypeAndName type_and_name(decimal_column->get_ptr(), decimal_data_type,
                                            "test_decimal");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // bitmap
    {
        DataTypePtr bitmap_data_type(std::make_shared<DataTypeBitMap>());
        auto bitmap_column = bitmap_data_type->create_column();
        std::vector<BitmapValue>& container = ((ColumnBitmap*)bitmap_column.get())->get_data();
        for (int i = 0; i < 1024; ++i) {
            BitmapValue bv;
            for (int j = 0; j <= i; ++j) {
                bv.add(j);
            }
            container.push_back(bv);
        }
        ColumnWithTypeAndName type_and_name(bitmap_column->get_ptr(), bitmap_data_type,
                                            "test_bitmap");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // nullable string
    {
        DataTypePtr string_data_type(std::make_shared<DataTypeString>());
        DataTypePtr nullable_data_type(std::make_shared<DataTypeNullable>(string_data_type));
        auto nullable_column = nullable_data_type->create_column();
        ((ColumnNullable*)nullable_column.get())->insert_many_defaults(1024);
        ColumnWithTypeAndName type_and_name(nullable_column->get_ptr(), nullable_data_type,
                                            "test_nullable");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // nullable decimal
    {
        DataTypePtr decimal_data_type(doris::create_decimal(27, 9, true));
        DataTypePtr nullable_data_type(std::make_shared<DataTypeNullable>(decimal_data_type));
        auto nullable_column = nullable_data_type->create_column();
        ((ColumnNullable*)nullable_column.get())->insert_many_defaults(1024);
        ColumnWithTypeAndName type_and_name(nullable_column->get_ptr(), nullable_data_type,
                                            "test_nullable_decimal");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        EXPECT_EQ(1, pblock.column_metas_size());
        EXPECT_TRUE(pblock.column_metas()[0].has_decimal_param());
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // int with 4096 batch size
    {
        auto column_vector_int32 = ColumnInt32::create();
        auto column_nullable_vector = make_nullable(std::move(column_vector_int32));
        auto mutable_nullable_vector = std::move(*column_nullable_vector).mutate();
        for (int i = 0; i < 4096; i++) {
            mutable_nullable_vector->insert(Field::create_field<TYPE_INT>(i));
        }
        auto data_type = make_nullable(std::make_shared<DataTypeInt32>());
        ColumnWithTypeAndName type_and_name(mutable_nullable_vector->get_ptr(), data_type,
                                            "test_nullable_int32");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // array int and array string
    {
        Block block;
        fill_block_with_array_int(block);
        fill_block_with_array_string(block);
        PBlock pblock;
        block_to_pb(block, &pblock, compression_type);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, compression_type);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
        EXPECT_GT(block.dump_data_json().size(), 1);
    }
}

void serialize_and_deserialize_test_one() {
    // const int
    {
        auto vec = ColumnInt32::create();
        auto& data = vec->get_data();
        data.push_back(111);
        auto const_column = ColumnConst::create(vec->get_ptr(), 1);
        DataTypePtr data_type(std::make_shared<DataTypeInt32>());
        ColumnWithTypeAndName type_and_name(const_column->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }
}

void serialize_and_deserialize_test_int() {
    // const int
    {
        auto vec = ColumnInt32::create();
        auto& data = vec->get_data();
        data.push_back(111);
        auto const_column = ColumnConst::create(vec->get_ptr(), 10);
        DataTypePtr data_type(std::make_shared<DataTypeInt32>());
        ColumnWithTypeAndName type_and_name(const_column->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }

    // int
    {
        auto vec = ColumnInt32::create();
        auto& data = vec->get_data();
        for (int i = 0; i < 1024; ++i) {
            data.push_back(i);
        }
        DataTypePtr data_type(std::make_shared<DataTypeInt32>());
        ColumnWithTypeAndName type_and_name(vec->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }
}
void serialize_and_deserialize_test_long() {
    // const long
    {
        auto vec = ColumnInt64::create();
        auto& data = vec->get_data();
        data.push_back(111);
        auto const_column = ColumnConst::create(vec->get_ptr(), 10);
        DataTypePtr data_type(std::make_shared<DataTypeInt64>());
        ColumnWithTypeAndName type_and_name(const_column->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }

    // long
    {
        auto vec = ColumnInt64::create();
        auto& data = vec->get_data();
        for (int i = 0; i < 1024; ++i) {
            data.push_back(i);
        }
        DataTypePtr data_type(std::make_shared<DataTypeInt64>());
        ColumnWithTypeAndName type_and_name(vec->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }
}
void serialize_and_deserialize_test_string() {
    // const_string
    {
        auto strcol = ColumnString::create();
        std::string val = "doris";
        strcol->insert_data(val.c_str(), val.size());
        auto const_column = ColumnConst::create(strcol->get_ptr(), 10);
        DataTypePtr data_type(std::make_shared<DataTypeString>());
        ColumnWithTypeAndName type_and_name(const_column->get_ptr(), data_type, "test_string");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::SNAPPY);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::SNAPPY);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }

    // string
    {
        auto strcol = ColumnString::create();
        for (int i = 0; i < 1024; ++i) {
            std::string is = std::to_string(i);
            strcol->insert_data(is.c_str(), is.size());
        }
        DataTypePtr data_type(std::make_shared<DataTypeString>());
        ColumnWithTypeAndName type_and_name(strcol->get_ptr(), data_type, "test_string");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::SNAPPY);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::SNAPPY);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }
}

void serialize_and_deserialize_test_nullable() {
    // nullable(const int)
    {
        auto vec = ColumnInt32::create();
        auto& data = vec->get_data();
        data.push_back(111);
        auto nullable_column = make_nullable(vec->get_ptr());
        auto const_column = ColumnConst::create(nullable_column, 10);
        DataTypePtr data_type(std::make_shared<DataTypeInt32>());
        auto nullable_data_type = make_nullable(data_type);
        ColumnWithTypeAndName type_and_name(const_column->get_ptr(), nullable_data_type,
                                            "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }

    // nullable(int)
    {
        auto vec = ColumnInt32::create();
        auto& data = vec->get_data();
        for (int i = 0; i < 1024; ++i) {
            data.push_back(i);
        }
        DataTypePtr data_type(std::make_shared<DataTypeInt32>());
        ColumnWithTypeAndName type_and_name(make_nullable(vec->get_ptr()), make_nullable(data_type),
                                            "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }

    // nullable(const_string)
    {
        auto strcol = ColumnString::create();
        std::string val = "doris";
        strcol->insert_data(val.c_str(), val.size());
        auto const_column = ColumnConst::create(strcol->get_ptr(), 10);
        DataTypePtr data_type(std::make_shared<DataTypeString>());
        ColumnWithTypeAndName type_and_name(make_nullable(const_column->get_ptr()),
                                            make_nullable(data_type), "test_string");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::SNAPPY);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::SNAPPY);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
    // nullable(string)
    {
        auto strcol = ColumnString::create();
        for (int i = 0; i < 1024; ++i) {
            std::string is = std::to_string(i);
            strcol->insert_data(is.c_str(), is.size());
        }
        DataTypePtr data_type(std::make_shared<DataTypeString>());
        ColumnWithTypeAndName type_and_name(make_nullable(strcol->get_ptr()),
                                            make_nullable(data_type), "test_string");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::SNAPPY);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::SNAPPY);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }
}

void serialize_and_deserialize_test_decimal() {
    // const decimal
    {
        auto vec = ColumnDecimal32::create(0, 3);
        Decimal<int> value = 111234;
        vec->insert_value(value);
        auto const_column = ColumnConst::create(vec->get_ptr(), 10);
        DataTypePtr data_type(std::make_shared<DataTypeDecimal32>(6, 3));
        ColumnWithTypeAndName type_and_name(const_column->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }

    // decimal
    {
        auto vec = ColumnDecimal32::create(0, 3);
        for (int i = 0; i < 1024; ++i) {
            Decimal<int> value = 111000 + i;
            vec->insert_value(value);
        }
        DataTypePtr data_type(std::make_shared<DataTypeDecimal32>(6, 3));
        ColumnWithTypeAndName type_and_name(vec->get_ptr(), data_type, "test_int");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();

        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(block.dump_data(), block2.dump_data());
        EXPECT_EQ(block.dump_data_json(), block2.dump_data_json());
        EXPECT_EQ(s1, s2);
    }
}

void serialize_and_deserialize_test_bitmap() {
    // const bitmap
    {
        DataTypePtr bitmap_data_type(std::make_shared<DataTypeBitMap>());
        auto bitmap_column = bitmap_data_type->create_column();
        std::vector<BitmapValue>& container = ((ColumnBitmap*)bitmap_column.get())->get_data();
        BitmapValue bv;
        for (int j = 0; j <= 2; ++j) {
            bv.add(j);
        }
        container.push_back(bv);
        auto const_column = ColumnConst::create(bitmap_column->get_ptr(), 10);

        ColumnWithTypeAndName type_and_name(const_column->get_ptr(), bitmap_data_type,
                                            "test_bitmap");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();
        std::string bb1 = block.dump_data(0, 1024);
        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        std::string bb2 = block2.dump_data(0, 1024);
        EXPECT_EQ(bb1, bb2);
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }

    // bitmap
    {
        DataTypePtr bitmap_data_type(std::make_shared<DataTypeBitMap>());
        auto bitmap_column = bitmap_data_type->create_column();
        std::vector<BitmapValue>& container = ((ColumnBitmap*)bitmap_column.get())->get_data();
        for (int i = 0; i < 1024; ++i) {
            BitmapValue bv;
            for (int j = 0; j <= i; ++j) {
                bv.add(j);
            }
            container.push_back(bv);
        }
        ColumnWithTypeAndName type_and_name(bitmap_column->get_ptr(), bitmap_data_type,
                                            "test_bitmap");
        Block block({type_and_name});
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::LZ4);
        std::string s1 = pblock.DebugString();
        std::string bb1 = block.dump_data(0, 1024);
        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        std::string bb2 = block2.dump_data(0, 1024);
        EXPECT_EQ(bb1, bb2);
        EXPECT_EQ(block.dump_data_json(0, 1024), block2.dump_data_json(0, 1024));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::LZ4);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
    }
}

void serialize_and_deserialize_test_array() {
    // array int and array string
    {
        Block block;
        fill_block_with_array_int(block);
        fill_block_with_array_string(block);
        PBlock pblock;
        block_to_pb(block, &pblock, segment_v2::CompressionTypePB::SNAPPY);
        std::string s1 = pblock.DebugString();
        Block block2;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        static_cast<void>(block2.deserialize(pblock, &uncompress_size, &uncompressed_time));
        PBlock pblock2;
        block_to_pb(block2, &pblock2, segment_v2::CompressionTypePB::SNAPPY);
        std::string s2 = pblock2.DebugString();
        EXPECT_EQ(s1, s2);
        EXPECT_GT(block.dump_data_json().size(), 1);
    }
}

static void expect_snappy_query_limit(const Status& status) {
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    EXPECT_NE(status.to_string().find("Allocator mem tracker check failed"), std::string::npos)
            << status;
    EXPECT_NE(status.to_string().find("tracker label:snappy"), std::string::npos) << status;
}

static void check_snappy_bitmap_budget(PrimitiveType type) {
    SCOPED_TRACE(static_cast<int>(type));
    const auto version = BeExecVersionManager::get_newest_version();
    for (bool already_optimized : {false, true}) {
        SCOPED_TRACE(already_optimized);
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "snappy");
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        const bool saved_wait_gc = memory.wait_gc();
        Defer restore_wait([&] {
            if (saved_wait_gc) {
                memory.enable_wait_gc();
            } else {
                memory.disable_wait_gc();
            }
        });
        {
            auto bitmaps = ColumnBitmap::create();
            BitmapValue bitmap;
            for (uint64_t id = 0; id < 8192; ++id) {
                bitmap.add(id);
            }
            if (already_optimized) {
                bitmap.getSizeInBytes();
            }
            bitmaps->insert_value(std::move(bitmap));
            auto strings = ColumnString::create();
            // Keep the string below the column compression threshold, but make
            // Snappy's output buffer larger than the initial headroom.
            const std::string payload(240, 'x');
            strings->insert_data(payload.data(), payload.size());
            Block block;
            auto bitmap_type = std::make_shared<DataTypeBitMap>();
            if (type == PrimitiveType::TYPE_ARRAY) {
                auto offsets = ColumnOffset64::create();
                offsets->insert_value(1);
                block.insert(
                        {ColumnArray::create(make_nullable(std::move(bitmaps)), std::move(offsets)),
                         std::make_shared<DataTypeArray>(bitmap_type), "b"});
            } else if (type == PrimitiveType::TYPE_AGG_STATE) {
                auto state = std::make_shared<DataTypeAggState>(
                        DataTypes {bitmap_type}, false, "bitmap_union", version, bitmap_type);
                block.insert({std::move(bitmaps), state, "b"});
            } else {
                block.insert({std::move(bitmaps), bitmap_type, "b"});
            }
            block.insert({std::move(strings), std::make_shared<DataTypeString>(), "s"});

            memory.flush_untracked_mem();
            const auto before = tracker->consumption();
            tracker->set_limit(before + 256);
            tracker->set_enable_check_limit(true);
            PBlock output;
            size_t uncompressed = 0;
            size_t compressed = 0;
            int64_t elapsed = 0;
            auto status = block.serialize(version, &output, &uncompressed, &compressed, &elapsed,
                                          segment_v2::SNAPPY);
            memory.flush_untracked_mem();
            if (already_optimized) {
                expect_snappy_query_limit(status);
            } else {
                EXPECT_LT(tracker->consumption() + 4096, before);
                EXPECT_TRUE(status.ok()) << status;
                EXPECT_TRUE(output.compressed());
            }
        }
        memory.flush_untracked_mem();
        EXPECT_EQ(tracker->consumption(), 0);
    }
}

TEST(BlockTest, SnappyUsesMemoryReleasedByBitmap) {
    check_snappy_bitmap_budget(PrimitiveType::TYPE_BITMAP);
    check_snappy_bitmap_budget(PrimitiveType::TYPE_ARRAY);
    check_snappy_bitmap_budget(PrimitiveType::TYPE_AGG_STATE);
}

TEST(BlockTest, BitmapSizingChargesSharedCopyOnlyOnce) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-sizing");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    {
        BitmapValue source;
        for (uint64_t id = 0; id < 8192; ++id) {
            source.add(2 * id);
        }
        memory.flush_untracked_mem();
        for (bool reserve : {false, true}) {
            SCOPED_TRACE(reserve);
            auto input = ColumnBitmap::create();
            input->insert_value(source);
            if (reserve) {
                ASSERT_TRUE(memory.try_reserve(32768,
                                               ThreadMemTrackerMgr::TryReserveChecker::CHECK_TASK)
                                    .ok());
            }
            const auto before = tracker->consumption();
            const auto reserved = memory.reserved_mem();
            // Sizing detaches the shared bitset. Output buffers should see the copy's charge
            // unless the thread already paid for it through its reservation.
            DataTypeBitMap type;
            type.get_uncompressed_serialized_bytes(*input,
                                                   BeExecVersionManager::get_newest_version());
            if (reserve) {
                EXPECT_EQ(tracker->consumption(), before);
                EXPECT_LT(memory.reserved_mem() + 4096, reserved);
                memory.shrink_reserved();
            } else {
                EXPECT_GT(tracker->consumption(), before + 4096);
            }
        }
    }
    memory.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_EQ(tracker->reserved_consumption(), 0);
}

TEST(BlockTest, SerializeAndDeserializeBlock) {
    serialize_and_deserialize_test(segment_v2::CompressionTypePB::SNAPPY);
    serialize_and_deserialize_test(segment_v2::CompressionTypePB::LZ4);
    serialize_and_deserialize_test_string();
    serialize_and_deserialize_test_int();
    serialize_and_deserialize_test_nullable();
    serialize_and_deserialize_test_decimal();
    serialize_and_deserialize_test_bitmap();
    serialize_and_deserialize_test_array();
    serialize_and_deserialize_test_long();
    serialize_and_deserialize_test_one();
}

TEST(BlockTest, dump_data) {
    auto vec = ColumnInt32::create();
    auto& int32_data = vec->get_data();
    for (int i = 0; i < 1024; ++i) {
        int32_data.push_back(i);
    }
    DataTypePtr int32_type(std::make_shared<DataTypeInt32>());
    ColumnWithTypeAndName test_int(vec->get_ptr(), int32_type, "test_int");

    auto strcol = ColumnString::create();
    for (int i = 0; i < 1024; ++i) {
        std::string is = std::to_string(i);
        strcol->insert_data(is.c_str(), is.size());
    }
    DataTypePtr string_type(std::make_shared<DataTypeString>());
    ColumnWithTypeAndName test_string(strcol->get_ptr(), string_type, "test_string");

    DataTypePtr decimal_data_type(doris::create_decimal(27, 9, true));
    auto decimal_column = decimal_data_type->create_column();
    auto& decimal_data = ((ColumnDecimal128V2*)decimal_column.get())->get_data();
    for (int i = 0; i < 1024; ++i) {
        __int128_t value = __int128_t(i * pow(10, 9) + i * pow(10, 8));
        decimal_data.push_back(value);
    }
    ColumnWithTypeAndName test_decimal(decimal_column->get_ptr(), decimal_data_type,
                                       "test_decimal");

    auto column_vector_int32 = ColumnInt32::create();
    auto column_nullable_vector = make_nullable(std::move(column_vector_int32));
    auto mutable_nullable_vector = std::move(*column_nullable_vector).mutate();
    for (int i = 0; i < 4096; i++) {
        mutable_nullable_vector->insert(Field::create_field<TYPE_INT>(i));
    }
    auto nint32_type = make_nullable(std::make_shared<DataTypeInt32>());
    ColumnWithTypeAndName test_nullable_int32(mutable_nullable_vector->get_ptr(), nint32_type,
                                              "test_nullable_int32");

    auto column_vector_date = ColumnDate::create();
    auto& date_data = column_vector_date->get_data();
    for (int i = 0; i < 1024; ++i) {
        date_data.push_back(make_date_v1(2021, 5, 1));
    }
    DataTypePtr date_type(std::make_shared<DataTypeDate>());
    ColumnWithTypeAndName test_date(column_vector_date->get_ptr(), date_type, "test_date");

    auto column_vector_datetime = ColumnDateTime::create();
    auto& datetime_data = column_vector_datetime->get_data();
    for (int i = 0; i < 1024; ++i) {
        datetime_data.push_back(make_datetime_v1(2021, 5, 1, 8, 9, 10));
    }
    DataTypePtr datetime_type(std::make_shared<DataTypeDateTime>());
    ColumnWithTypeAndName test_datetime(column_vector_datetime->get_ptr(), datetime_type,
                                        "test_datetime");

    auto column_vector_date_v2 = ColumnDateV2::create();
    auto& date_v2_data = column_vector_date_v2->get_data();
    for (int i = 0; i < 1024; ++i) {
        DateV2Value<DateV2ValueType> value;
        value.unchecked_set_time(2022, 6, 6, 0, 0, 0, 0);
        date_v2_data.push_back(*reinterpret_cast<UInt32*>(&value));
    }
    DataTypePtr date_v2_type(std::make_shared<DataTypeDateV2>());
    ColumnWithTypeAndName test_date_v2(column_vector_date_v2->get_ptr(), date_v2_type,
                                       "test_datev2");

    Block block({test_int, test_string, test_decimal, test_nullable_int32, test_date, test_datetime,
                 test_date_v2});
    EXPECT_GT(block.dump_data().size(), 1);
    EXPECT_GT(block.dump_data_json().size(), 1);

    // test dump array int and array string
    Block block1;
    fill_block_with_array_int(block1);
    fill_block_with_array_string(block1);
    // Note: here we should set 'row_num' in dump_data
    EXPECT_GT(block1.dump_data(10).size(), 1);
    EXPECT_GT(block.dump_data_json(10).size(), 1);

    IColumn::Filter filter;
    int size = block1.rows() / 2;
    for (int i = 0; i < block1.rows(); i++) {
        filter.push_back(i % 2);
    }
    Block::filter_block_internal(&block1, filter, block1.columns());
    EXPECT_EQ(size, block1.rows());
}

TEST(BlockTest, merge_with_shared_columns) {
    auto vec = ColumnInt32::create();
    auto& int32_data = vec->get_data();
    for (int i = 0; i < 1024; ++i) {
        int32_data.push_back(i);
    }
    DataTypePtr int32_type(std::make_shared<DataTypeInt32>());
    ColumnWithTypeAndName test_k1(vec->get_ptr(), int32_type, "k1");

    auto strcol = ColumnString::create();
    for (int i = 0; i < 1024; ++i) {
        std::string is = std::to_string(i);
        strcol->insert_data(is.c_str(), is.size());
    }
    DataTypePtr string_type(std::make_shared<DataTypeString>());
    ColumnWithTypeAndName test_v1(strcol->get_ptr(), string_type, "v1");

    ColumnWithTypeAndName test_v2(strcol->get_ptr(), string_type, "v2");

    Block src_block({test_k1, test_v1, test_v2});

    auto vec_temp = ColumnInt32::create();
    auto& int32_data_temp = vec_temp->get_data();
    for (int i = 0; i < 10; ++i) {
        int32_data_temp.push_back(i);
    }

    ColumnWithTypeAndName test_k1_temp(vec_temp->get_ptr(), int32_type, "k1");

    auto strcol_temp = ColumnString::create();
    for (int i = 0; i < 10; ++i) {
        std::string is = std::to_string(i);
        strcol_temp->insert_data(is.c_str(), is.size());
    }

    ColumnWithTypeAndName test_v1_temp(strcol_temp->get_ptr(), string_type, "v1");
    ColumnWithTypeAndName test_v2_temp(strcol_temp->get_ptr(), string_type, "v2");

    Block temp_block({test_k1_temp, test_v1_temp, test_v2_temp});

    ScopedMutableBlock scoped_mutable_block(&src_block);
    auto& mutable_block = scoped_mutable_block.mutable_block();
    auto status = mutable_block.merge(temp_block);
    ASSERT_TRUE(status.ok());
    scoped_mutable_block.restore();

    for (auto& column : src_block.get_columns()) {
        EXPECT_EQ(1034, column->size());
    }
    EXPECT_EQ(1034, src_block.rows());
}

template <typename T>
void clear_blocks(moodycamel::ConcurrentQueue<T>& blocks,
                  RuntimeProfile::Counter* memory_used_counter = nullptr);

TEST(BlockTest, clear_blocks) {
    {
        moodycamel::ConcurrentQueue<Block> queue;

        RuntimeProfile::Counter counter(TUnit::BYTES);
        auto block1 = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
        auto block2 = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});

        counter.update(block1.allocated_bytes());
        counter.update(block2.allocated_bytes());

        ASSERT_EQ(counter.value(), block1.allocated_bytes() + block2.allocated_bytes());

        queue.enqueue(std::move(block1));
        queue.enqueue(std::move(block2));

        clear_blocks(queue, &counter);
        EXPECT_EQ(counter.value(), 0);

        ASSERT_FALSE(queue.try_dequeue(block1));
    }

    {
        moodycamel::ConcurrentQueue<std::unique_ptr<Block>> queue;

        RuntimeProfile::Counter counter(TUnit::BYTES);
        auto block1 = std::make_unique<Block>(ColumnHelper::create_block<DataTypeInt32>({1, 2, 3}));
        auto block2 = std::make_unique<Block>(ColumnHelper::create_block<DataTypeInt32>({4, 5, 6}));

        counter.update(block1->allocated_bytes());
        counter.update(block2->allocated_bytes());

        ASSERT_EQ(counter.value(), block1->allocated_bytes() + block2->allocated_bytes());

        queue.enqueue(std::move(block1));
        queue.enqueue(std::move(block2));

        clear_blocks(queue, &counter);
        EXPECT_EQ(counter.value(), 0);

        ASSERT_FALSE(queue.try_dequeue(block1));
    }
}

TEST(BlockTest, merge_returns_error_and_restores_output_block) {
    auto input_block =
            ColumnHelper::create_block<DataTypeString>(std::vector<std::string> {"abcde", "fghij"});
    input_block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({1, 2}));
    auto output_block = ColumnHelper::create_block<DataTypeString>(std::vector<std::string> {});

    auto status = [&]() {
        ScopedMutableBlock scoped_mutable_block(&output_block);
        return scoped_mutable_block.mutable_block().merge(input_block);
    }();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Merge block not match"), std::string::npos)
            << status.to_string();

    ASSERT_EQ(output_block.rows(), 0);
    ASSERT_FALSE(output_block.get_by_position(0).column->is_column_string64());
}

TEST(BlockTest, merge_ignore_overflow_keeps_owned_accumulation_convertible) {
    auto input_block =
            ColumnHelper::create_block<DataTypeString>(std::vector<std::string> {"abcde", "fghij"});
    auto output_block = ColumnHelper::create_block<DataTypeString>(std::vector<std::string> {});

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add_with_params(CONVERT_COLUMN_IF_OVERFLOW_DEBUG_POINT,
                                             {{"max_string_size", "9"}});
    Defer defer([]() { DebugPoints::instance()->remove(CONVERT_COLUMN_IF_OVERFLOW_DEBUG_POINT); });

    ColumnPtr converted_column;
    {
        ScopedMutableBlock scoped_mutable_block(&output_block);
        auto& mutable_block = scoped_mutable_block.mutable_block();
        auto status = mutable_block.merge_ignore_overflow(input_block);
        ASSERT_TRUE(status.ok()) << status.to_string();
        converted_column = mutable_block.get_column_by_position(0)->convert_column_if_overflow();
    }
    ASSERT_TRUE(converted_column->is_column_string64());
    ASSERT_EQ(converted_column->size(), 2);
    EXPECT_EQ(converted_column->get_data_at(0).to_string(), "abcde");
    EXPECT_EQ(converted_column->get_data_at(1).to_string(), "fghij");
}

TEST(BlockTest, replace_by_position) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    block.insert(0, ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c"}));

    auto col = ColumnHelper::create_column<DataTypeInt32>({4, 5, 6});
    block.replace_by_position(0, std::move(col));

    ASSERT_EQ(block.get_by_position(0).column->get_int(0), 4);
    ASSERT_EQ(block.get_by_position(0).column->get_int(1), 5);
    ASSERT_EQ(block.get_by_position(0).column->get_int(2), 6);
}

TEST(BlockTest, compare_at) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    auto ret = block.compare_at(0, 0, block, -1);
    ASSERT_EQ(ret, 0);

    ret = block.compare_at(0, 1, block, -1);
    ASSERT_LT(ret, 0);

    ret = block.compare_at(2, 1, block, -1);
    ASSERT_GT(ret, 0);

    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({2, 2, 1}));
    std::vector<uint32_t> compare_columns {1, 0};

    ret = block.compare_at(0, 1, &compare_columns, block, -1);
    ASSERT_LT(ret, 0);

    ret = block.compare_at(1, 2, &compare_columns, block, -1);
    ASSERT_GT(ret, 0);
}

TEST(BlockTest, dump) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({});
    auto types = block.dump_types();
    ASSERT_TRUE(types.find("INT") != std::string::npos);

    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({}));
    types = block.dump_types();
    ASSERT_TRUE(types.find("String") != std::string::npos);

    block.insert(ColumnHelper::create_column_with_name<DataTypeFloat64>({}));
    types = block.dump_types();
    ASSERT_TRUE(types.find("DOUBLE") != std::string::npos);

    auto names = block.get_names();
    for (const auto& name : names) {
        ASSERT_EQ(name, "column");
    }

    auto dumped_names = block.dump_names();
    ASSERT_TRUE(dumped_names.find(", ") != std::string::npos);
    ASSERT_TRUE(dumped_names.find("column") != std::string::npos);

    block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c"}));

    auto dumped_line = block.dump_one_line(1, 2);
    ASSERT_EQ(dumped_line, "2 b");
}

TEST(BlockTest, merge_impl_ignore_overflow) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({});
    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({}));
    block.insert(ColumnHelper::create_column_with_name<DataTypeFloat64>({}));
    auto block2 = ColumnHelper::create_block<DataTypeInt32>({});

    auto mutable_block = MutableBlock::build_mutable_block(std::move(block));

    auto st = mutable_block.merge_ignore_overflow(std::move(block2));
    ASSERT_FALSE(st.ok());

    block2 = ColumnHelper::create_block<DataTypeInt32>({});
    block2.insert(ColumnHelper::create_column_with_name<DataTypeString>({}));
    block2.insert(ColumnHelper::create_column_with_name<DataTypeFloat32>({}));

    EXPECT_ANY_THROW(st = mutable_block.merge_impl_ignore_overflow(std::move(block2)));
}

TEST(BlockTest, merge_impl) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({});
    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({}));
    block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeFloat64>({1.0}, {0}));

    block.get_by_position(2).column = nullptr;

    auto mutable_block = MutableBlock::build_mutable_block(nullptr);

    auto st = mutable_block.merge(std::move(block));
    ASSERT_TRUE(st.ok()) << st.to_string();

    auto block2 = ColumnHelper::create_block<DataTypeInt32>({});
    block2.insert(ColumnHelper::create_column_with_name<DataTypeString>({}));

    st = mutable_block.merge_impl(std::move(block2));
    ASSERT_FALSE(st);

    block2 = ColumnHelper::create_block<DataTypeInt32>({1});
    block2.insert(ColumnHelper::create_column_with_name<DataTypeString>({"a"}));
    block2.insert(ColumnHelper::create_column_with_name<DataTypeFloat64>({}));

    EXPECT_ANY_THROW(st = mutable_block.merge_impl(std::move(block2)));
}

TEST(BlockTest, MergeMaterializesConstNullableDestination) {
    for (bool ignore_overflow : {false, true}) {
        auto nullable_type = make_nullable(std::make_shared<DataTypeInt64>());

        auto const_data = nullable_type->create_column();
        const_data->insert_default();
        Block destination;
        destination.insert(
                {ColumnConst::create(std::move(const_data), 2), nullable_type, "lineage"});

        auto source_column = nullable_type->create_column();
        source_column->insert_default();
        Block source;
        source.insert({std::move(source_column), nullable_type, "lineage"});

        {
            ScopedMutableBlock scoped_destination(&destination);
            auto status = ignore_overflow
                                  ? scoped_destination.mutable_block().merge_ignore_overflow(source)
                                  : scoped_destination.mutable_block().merge(source);
            ASSERT_TRUE(status.ok()) << status.to_string();
        }

        ASSERT_EQ(destination.rows(), 3);
        EXPECT_FALSE(is_column_const(*destination.get_by_position(0).column));
        for (size_t i = 0; i < destination.rows(); ++i) {
            EXPECT_TRUE(destination.get_by_position(0).column->is_null_at(i));
        }
    }
}

TEST(BlockTest, ctor) {
    TDescriptorTableBuilder builder;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder
            .add_slot(
                    TSlotDescriptorBuilder().type(PrimitiveType::TYPE_INT).nullable(false).build())
            .add_slot(TSlotDescriptorBuilder().type(PrimitiveType::TYPE_STRING).build());
    tuple_builder.build(&builder);

    auto t_table = builder.desc_tbl();

    ObjectPool pool;
    DescriptorTbl* tbl;
    auto st = DescriptorTbl::create(&pool, t_table, &tbl);
    ASSERT_TRUE(st.ok()) << st.to_string();

    auto slots = tbl->get_tuple_descriptor(0)->slots();

    std::vector<SlotDescriptor> slot_descs;
    for (auto* slot : slots) {
        slot_descs.push_back(*slot);
    }

    Block block(slot_descs, 1);
    ASSERT_EQ(block.columns(), 2);
    ASSERT_EQ(block.get_by_position(0).type->get_primitive_type(), TYPE_INT);
    ASSERT_TRUE(block.get_by_position(1).type->is_nullable());
}

TEST(BlockTest, insert_erase) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({});

    auto column_with_name = ColumnHelper::create_column_with_name<DataTypeString>({});
    EXPECT_ANY_THROW(block.insert(2, column_with_name));
    block.insert(0, column_with_name);

    ASSERT_EQ(block.columns(), 2);
    ASSERT_EQ(block.get_by_position(0).type->get_primitive_type(), TYPE_STRING);

    EXPECT_ANY_THROW(block.insert(3, std::move(column_with_name)));

    column_with_name = ColumnHelper::create_column_with_name<DataTypeFloat64>({});
    block.insert(0, std::move(column_with_name));
    ASSERT_EQ(block.columns(), 3);
    ASSERT_EQ(block.get_by_position(0).type->get_primitive_type(), TYPE_DOUBLE);

    std::set<size_t> positions = {0, 2};
    block.erase(positions);

    ASSERT_EQ(block.columns(), 1);
    ASSERT_EQ(block.get_by_position(0).type->get_primitive_type(), TYPE_STRING);

    block.erase_tail(0);
    ASSERT_EQ(block.columns(), 0);

    column_with_name = ColumnHelper::create_column_with_name<DataTypeString>({});
    block.insert(0, column_with_name);
    ASSERT_EQ(block.columns(), 1);

    block.insert(0, column_with_name);

    EXPECT_EQ(block.get_position_by_name("column"), 0);

    {
        // test const block
        const auto const_block = block;
        EXPECT_EQ(const_block.get_position_by_name("column2"), -1);

        EXPECT_EQ(const_block.get_position_by_name("column"), 0);
    }

    block = ColumnHelper::create_block<DataTypeInt32>({});
    block.insert({nullptr, std::make_shared<DataTypeString>(), "col1"});

    block.insert({nullptr, std::make_shared<DataTypeString>(), "col2"});

    ASSERT_EQ(block.columns(), 3);
}

TEST(BlockTest, check_number_of_rows) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({});

    block.insert({nullptr, nullptr, "null_col"});
    EXPECT_NO_THROW(block.check_number_of_rows(true));
    EXPECT_ANY_THROW(block.check_number_of_rows(false));

    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"abc"}));
    EXPECT_ANY_THROW(block.check_number_of_rows(true));

    ASSERT_GT(block.allocated_bytes(), 0);
}

TEST(BlockTest, clear_column_mem_not_keep) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"abc", "efg", "hij"}));

    std::vector<bool> column_keep_flags {false, true};

    auto block2 = block;
    block2.clear_column_mem_not_keep(column_keep_flags, false);
    ASSERT_EQ(block2.get_by_position(0).column->size(), 0);
    ASSERT_EQ(block2.get_by_position(1).column->size(), 3);

    block.clear_column_mem_not_keep(column_keep_flags, true);
    ASSERT_EQ(block.get_by_position(0).column->size(), 3);
    ASSERT_EQ(block.get_by_position(1).column->size(), 3);
}

TEST(BlockTest, filter) {
    {
        // normal filter
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
        block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"abc", "efg", "hij"}));

        block.insert(ColumnHelper::create_column_with_name<DataTypeUInt8>({1, 1, 1}));
        auto st = Block::filter_block(&block, {0, 1}, 2, 2);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(block.rows(), 3);

        block.insert(ColumnHelper::create_column_with_name<DataTypeUInt8>({0, 1, 0}));
        st = Block::filter_block(&block, {0, 1}, 2, 2);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(block.rows(), 1);

        block.insert(ColumnHelper::create_column_with_name<DataTypeUInt8>({0}));
        auto block2 = block;
        st = Block::filter_block(&block2, {0, 1}, 2, 2);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(block2.rows(), 0);
    }

    {
        // nullable filter column
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
        block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"abc", "efg", "hij"}));

        block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeUInt8>({1, 1, 1},
                                                                                   {0, 1, 0}));
        const auto shared_filter = block.get_by_position(2).column;
        auto st = Block::filter_block(&block, {0, 1}, 2, 2);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(block.rows(), 2);
        EXPECT_EQ(block.get_by_position(0).column->get_int(1), 3);
        EXPECT_EQ(assert_cast<const ColumnNullable&>(*shared_filter).get_nested_column().get_int(1),
                  1);
    }

    {
        // const filter column
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
        block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"abc", "efg", "hij"}));

        block.insert({ColumnConst::create(ColumnUInt8::create(1, 1), 3),
                      std::make_shared<DataTypeUInt8>(), "filter"});
        auto st = Block::filter_block(&block, {0, 1}, 2, 2);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(block.rows(), 3);

        block.insert({ColumnConst::create(ColumnUInt8::create(1, 0), 3),
                      std::make_shared<DataTypeUInt8>(), "filter2"});
        st = Block::filter_block(&block, {0, 1}, 2, 2);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(block.rows(), 0);
    }

    {
        // append_to_block_by_selector
        auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
        block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"abc", "efg", "hij"}));

        IColumn::Selector selector(2);
        selector[0] = 0;
        selector[1] = 2;

        MutableBlock mutable_block(block.clone_empty());
        auto st = block.append_to_block_by_selector(&mutable_block, selector);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(mutable_block.rows(), 2);
        ASSERT_EQ(mutable_block.mutable_columns()[0]->get_int(0), 1);
        ASSERT_EQ(mutable_block.mutable_columns()[0]->get_int(1), 3);
    }
}

TEST(BlockTest, others) {
    auto block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"abc", "efg", "hij"}));

    SipHash hash;
    block.update_hash(hash);

    auto hash_value = hash.get64();
    ASSERT_EQ(hash_value, 15311230698310402164ULL);

    auto column = ColumnHelper::create_column<DataTypeString>({"lmn", "opq", "rst"});

    block.replace_by_position(1, std::move(column));
    SipHash hash2;
    block.update_hash(hash2);
    hash_value = hash2.get64();
    ASSERT_EQ(hash_value, 16980601693179295243ULL);

    std::vector<int> result_column_ids = {0, 1};
    block.shuffle_columns(result_column_ids);
    ASSERT_EQ(block.get_by_position(0).type->get_primitive_type(), TYPE_INT);
    ASSERT_EQ(block.get_by_position(1).type->get_primitive_type(), TYPE_STRING);

    result_column_ids = {1, 0};
    block.shuffle_columns(result_column_ids);
    ASSERT_EQ(block.get_by_position(1).type->get_primitive_type(), TYPE_INT);
    ASSERT_EQ(block.get_by_position(0).type->get_primitive_type(), TYPE_STRING);

    result_column_ids = {1};
    block.shuffle_columns(result_column_ids);
    ASSERT_EQ(block.get_by_position(0).type->get_primitive_type(), TYPE_INT);
    ASSERT_EQ(block.columns(), 1);

    ScopedMutableBlock scoped_mutable_block(&block);
    auto& mutable_block = scoped_mutable_block.mutable_block();
    auto dumped = mutable_block.dump_data();
    ASSERT_GT(dumped.size(), 0) << "Dumped data size: " << dumped.size();
    auto dumped_json = mutable_block.dump_data_json();
    ASSERT_GT(dumped_json.size(), 0) << "Dumped data json size: " << dumped_json.size();

    mutable_block.clear_column_data();
    ASSERT_EQ(mutable_block.get_column_by_position(0)->size(), 0);

    auto dumped_names = mutable_block.dump_names();
    ASSERT_TRUE(dumped_names.find("column") != std::string::npos);

    block.clear_names();
    dumped_names = block.dump_names();
    ASSERT_TRUE(dumped_names.empty()) << "Dumped names: " << dumped_names;
}

TEST(BlockTest, ClearSelectedColumnDataClonesSharedColumn) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col0 = ColumnInt32::create();
    mutable_col0->insert_value(1);
    mutable_col0->insert_value(2);
    ColumnPtr old_col0 = mutable_col0->get_ptr();

    auto mutable_col1 = ColumnInt32::create();
    mutable_col1->insert_value(10);
    mutable_col1->insert_value(20);
    ColumnPtr old_col1 = mutable_col1->get_ptr();

    Block block;
    block.insert({std::move(mutable_col0), type, "c0"});
    block.insert({std::move(mutable_col1), type, "c1"});

    block.clear_column_data(std::vector<uint32_t> {0});

    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
    EXPECT_EQ(old_col0->size(), 2);
    EXPECT_NE(block.get_by_position(0).column.get(), old_col0.get());
    EXPECT_EQ(block.get_by_position(1).column->size(), 2);
    EXPECT_EQ(block.get_by_position(1).column.get(), old_col1.get());
}

TEST(BlockTest, ClearColumnDataPropagatesSharedCloneEmptyFailure) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ThrowOnCloneColumn::create(2, false, true);
    ColumnPtr old_col = mutable_col->get_ptr();

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});

    EXPECT_THROW(block.clear_column_data(), Exception);
    ASSERT_NE(block.get_by_position(0).column.get(), nullptr);
    EXPECT_EQ(block.get_by_position(0).column.get(), old_col.get());
    EXPECT_EQ(block.get_by_position(0).column->size(), 2);
    EXPECT_EQ(old_col->size(), 2);
}

TEST(BlockTest, ClearSelectedColumnDataPropagatesSharedCloneEmptyFailure) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ThrowOnCloneColumn::create(2, false, true);
    ColumnPtr old_col = mutable_col->get_ptr();

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});

    EXPECT_THROW(block.clear_column_data(std::vector<uint32_t> {0}), Exception);
    ASSERT_NE(block.get_by_position(0).column.get(), nullptr);
    EXPECT_EQ(block.get_by_position(0).column.get(), old_col.get());
    EXPECT_EQ(block.get_by_position(0).column->size(), 2);
    EXPECT_EQ(old_col->size(), 2);
}

TEST(BlockTest, ScopedMutableColumnsRestoreOnErrorAndDetachSharedColumn) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ColumnInt32::create();
    mutable_col->insert_value(1);
    mutable_col->insert_value(2);
    ColumnPtr old_col = mutable_col->get_ptr();

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});

    auto status = [&]() -> Status {
        auto columns_guard = block.mutate_columns_scoped();
        columns_guard.mutable_columns()[0]->insert(Field::create_field<TYPE_INT>(3));
        return Status::InternalError("force early return");
    }();

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(block.rows(), 3);
    EXPECT_EQ(old_col->size(), 2);
    EXPECT_NE(block.get_by_position(0).column.get(), old_col.get());
}

TEST(BlockTest, ScopedMutableColumnsReadSchemaFromLiveBlock) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ColumnInt32::create();
    mutable_col->insert_value(1);

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});

    auto columns_guard = block.mutate_columns_scoped();
    EXPECT_EQ(block.get_by_position(0).column.get(), nullptr);
    EXPECT_EQ(&columns_guard.get_datatype_by_position(0), &block.get_by_position(0).type);
    EXPECT_EQ(&columns_guard.get_name_by_position(0), &block.get_by_position(0).name);
    EXPECT_EQ(columns_guard.get_datatype_by_position(0).get(), type.get());
    EXPECT_EQ(columns_guard.get_name_by_position(0), "c0");
}

TEST(BlockTest, ScopedMutableColumnsConstructorFailureRestoresAcquiredColumns) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ColumnInt32::create();
    mutable_col->insert_value(1);
    mutable_col->insert_value(2);
    const IColumn* old_col = mutable_col.get();

    auto throwing_col = ThrowOnCloneColumn::create(2, true, false);
    ColumnPtr old_throwing_col = throwing_col->get_ptr();

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});
    block.insert({std::move(throwing_col), type, "throwing"});

    EXPECT_THROW(
            [&]() {
                auto columns_guard = block.mutate_columns_scoped();
                static_cast<void>(columns_guard);
            }(),
            Exception);

    ASSERT_NE(block.get_by_position(0).column.get(), nullptr);
    ASSERT_NE(block.get_by_position(1).column.get(), nullptr);
    EXPECT_EQ(block.get_by_position(0).column.get(), old_col);
    EXPECT_EQ(block.get_by_position(0).column->size(), 2);
    EXPECT_EQ(block.get_by_position(1).column.get(), old_throwing_col.get());
    EXPECT_EQ(block.get_by_position(1).column->size(), 2);
}

TEST(BlockTest, ScopedMutableColumnRestoreOnErrorDetachSharedAndCreateMissingColumn) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ColumnInt32::create();
    mutable_col->insert_value(1);
    mutable_col->insert_value(2);
    ColumnPtr old_col = mutable_col->get_ptr();

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});
    block.insert({nullptr, type, "empty"});

    auto status = [&]() -> Status {
        auto column_guard = block.mutate_column_scoped(0);
        EXPECT_EQ(block.get_by_position(0).column.get(), nullptr);
        column_guard.mutable_column()->insert(Field::create_field<TYPE_INT>(3));
        return Status::InternalError("force early return");
    }();

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(block.get_by_position(0).column->size(), 3);
    EXPECT_EQ(old_col->size(), 2);
    EXPECT_NE(block.get_by_position(0).column.get(), old_col.get());

    {
        auto column_guard = block.mutate_column_scoped(1);
        EXPECT_EQ(block.get_by_position(1).column.get(), nullptr);
        column_guard.mutable_column()->insert(Field::create_field<TYPE_INT>(10));
    }

    ASSERT_NE(block.get_by_position(1).column.get(), nullptr);
    EXPECT_EQ(block.get_by_position(1).column->size(), 1);
}

TEST(BlockTest, ScopedMutableColumnConstructorFailureKeepsOriginalColumn) {
    auto type = std::make_shared<DataTypeInt32>();
    auto throwing_col = ThrowOnCloneColumn::create(2, true, false);
    ColumnPtr old_throwing_col = throwing_col->get_ptr();

    Block block;
    block.insert({std::move(throwing_col), type, "throwing"});

    EXPECT_THROW(
            [&]() {
                auto column_guard = block.mutate_column_scoped(0);
                static_cast<void>(column_guard);
            }(),
            Exception);

    ASSERT_NE(block.get_by_position(0).column.get(), nullptr);
    EXPECT_EQ(block.get_by_position(0).column.get(), old_throwing_col.get());
    EXPECT_EQ(block.get_by_position(0).column->size(), 2);
}

TEST(BlockTest, ScopedMutableBlockRestoreOnErrorAndDetachSharedColumn) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ColumnInt32::create();
    mutable_col->insert_value(1);
    mutable_col->insert_value(2);
    ColumnPtr old_col = mutable_col->get_ptr();

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});

    auto status = [&]() -> Status {
        ScopedMutableBlock scoped_block(&block);
        scoped_block.mutable_columns()[0]->insert(Field::create_field<TYPE_INT>(3));
        return Status::InternalError("force early return");
    }();

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(block.rows(), 3);
    EXPECT_EQ(old_col->size(), 2);
    EXPECT_NE(block.get_by_position(0).column.get(), old_col.get());
}

TEST(BlockTest, ScopedMutableBlockConstructorFailureRestoresBlockColumns) {
    auto type = std::make_shared<DataTypeInt32>();
    auto mutable_col = ColumnInt32::create();
    mutable_col->insert_value(1);
    mutable_col->insert_value(2);
    const IColumn* old_col = mutable_col.get();

    auto throwing_col = ThrowOnCloneColumn::create(2, true, false);
    ColumnPtr old_throwing_col = throwing_col->get_ptr();

    Block block;
    block.insert({std::move(mutable_col), type, "c0"});
    block.insert({std::move(throwing_col), type, "throwing"});

    EXPECT_THROW(
            [&]() {
                ScopedMutableBlock scoped_block(&block);
                static_cast<void>(scoped_block);
            }(),
            Exception);

    ASSERT_NE(block.get_by_position(0).column.get(), nullptr);
    ASSERT_NE(block.get_by_position(1).column.get(), nullptr);
    EXPECT_EQ(block.get_by_position(0).column.get(), old_col);
    EXPECT_EQ(block.get_by_position(0).column->size(), 2);
    EXPECT_EQ(block.get_by_position(1).column.get(), old_throwing_col.get());
    EXPECT_EQ(block.get_by_position(1).column->size(), 2);
}

TEST(BlockTest, IteratorRowRefDefaultInitialized) {
    IteratorRowRef ref;
    EXPECT_EQ(ref.block, nullptr);
    EXPECT_EQ(ref.row_pos, -1);
    EXPECT_FALSE(ref.is_same);

    ref.row_pos = 7;
    ref.is_same = true;
    ref.reset();
    EXPECT_EQ(ref.block, nullptr);
    EXPECT_EQ(ref.row_pos, -1);
    EXPECT_FALSE(ref.is_same);
}

} // namespace doris
