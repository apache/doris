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

#include <gen_cpp/data.pb.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "agent/be_exec_version_manager.h"
#include "core/block/block.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "util/unaligned.h"

namespace doris {
namespace {

Status serialize_variant_block(const DataTypePtr& type, int exec_version,
                               segment_v2::CompressionTypePB compression, PBlock* wire) {
    auto column = type->create_column();
    column->insert_many_defaults(64);
    Block block({{std::move(column), type, "v"}});
    size_t uncompressed_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compression_time = 0;
    return block.serialize(exec_version, wire, &uncompressed_bytes, &compressed_bytes,
                           &compression_time, compression);
}

Status deserialize_variant_block(const PBlock& wire, Block* block) {
    size_t uncompressed_bytes = 0;
    int64_t decompression_time = 0;
    return block->deserialize(wire, &uncompressed_bytes, &decompression_time);
}

} // namespace

TEST(BlockVariantWireFormatTest, ReadsPreDocValueVariantInsideStruct) {
    constexpr int version = 8;
    auto variant = std::make_shared<DataTypeVariant>();
    auto number = std::make_shared<DataTypeInt64>();
    const DataTypeStruct type(DataTypes {variant, number}, Strings {"v", "tail"});
    auto frame = type.create_column();
    frame->insert_many_defaults(2);
    auto keys = std::make_shared<DataTypeString>();
    const DataTypeMap map_type(keys, keys);
    auto sparse = map_type.create_column();
    sparse->insert_many_defaults(2);
    auto tail = ColumnInt64::create();
    tail->insert_value(42);
    tail->insert_value(7);

    // A 4.0 Variant with no subcolumns carries the row count and sparse map.
    // The next byte starts the struct's BIGINT field.
    std::string bytes(sizeof(bool) + 2 * sizeof(size_t) + 2 * sizeof(uint32_t) +
                              map_type.get_uncompressed_serialized_bytes(*sparse, version) +
                              number->get_uncompressed_serialized_bytes(*tail, version),
                      '\0');
    const IColumn* struct_rows = frame.get();
    size_t saved_rows = 0;
    char* cursor = serialize_const_flag_and_row_num(&struct_rows, bytes.data(), &saved_rows);
    unaligned_store<uint32_t>(cursor, 0);
    cursor += sizeof(uint32_t);
    unaligned_store<uint32_t>(cursor, 2);
    cursor += sizeof(uint32_t);
    cursor = map_type.serialize(*sparse, cursor, version);
    cursor = number->serialize(*tail, cursor, version);

    PBlock wire;
    wire.set_be_exec_version(version);
    type.to_pb_column_meta(wire.add_column_metas());
    auto* legacy_meta = wire.mutable_column_metas(0)->mutable_children(0);
    legacy_meta->clear_variant_enable_doc_mode();
    legacy_meta->clear_variant_is_v2();
    wire.set_column_values(bytes.data(), cursor - bytes.data());

    Block result;
    const auto status = deserialize_variant_block(wire, &result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(result.rows(), 2);
    const auto& decoded = assert_cast<const ColumnStruct&>(*result.get_by_position(0).column);
    EXPECT_EQ(variant->to_string(decoded.get_column(0), 0), "{}");
    EXPECT_EQ(variant->to_string(decoded.get_column(0), 1), "{}");
    EXPECT_EQ(number->to_string(decoded.get_column(1), 0), "42");
    EXPECT_EQ(number->to_string(decoded.get_column(1), 1), "7");
}

TEST(BlockVariantWireFormatTest, RoundTripsCurrentVariantFormats) {
    const DataTypes types {std::make_shared<DataTypeVariant>(0, false),
                           std::make_shared<DataTypeVariant>(0, true),
                           std::make_shared<DataTypeVariantV2>()};
    for (const auto& type : types) {
        SCOPED_TRACE(type->get_name());
        PBlock wire;
        ASSERT_TRUE(serialize_variant_block(type, BeExecVersionManager::get_newest_version(),
                                            segment_v2::NO_COMPRESSION, &wire)
                            .ok());
        const auto& meta = wire.column_metas(0);
        ASSERT_TRUE(meta.has_variant_enable_doc_mode());
        EXPECT_EQ(meta.variant_is_v2(),
                  dynamic_cast<const DataTypeVariantV2*>(type.get()) != nullptr);

        Block decoded;
        const Status status = deserialize_variant_block(wire, &decoded);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(decoded.rows(), 64);
        EXPECT_TRUE(decoded.get_by_position(0).type->equals(*type));
    }
}

} // namespace doris
