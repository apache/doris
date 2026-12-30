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

#include "core/data_type/data_type_file.h"

#include <gen_cpp/data.pb.h>
#include <gen_cpp/types.pb.h>
#include <gtest/gtest.h>

#include <limits>
#include <utility>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_file.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_varbinary.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"

namespace doris {

TEST(DataTypeFileTest, CanonicalIdentityAndMetadata) {
    DataTypeFile type;
    EXPECT_EQ(type.get_primitive_type(), TYPE_FILE);
    EXPECT_EQ(type.get_element_names(),
              (Strings {"uri", "offset", "size", "content_type", "checksum", "inline"}));
    ASSERT_EQ(type.get_elements().size(), 6);
    for (const auto& child : type.get_elements()) {
        EXPECT_TRUE(child->is_nullable());
    }
    for (const auto index : {0, 3, 4}) {
        EXPECT_EQ(remove_nullable(type.get_element(index))->get_primitive_type(), TYPE_STRING);
    }
    EXPECT_EQ(remove_nullable(type.get_element(5))->get_primitive_type(), TYPE_VARBINARY);
    EXPECT_FALSE(type.equals(DataTypeStruct(type.get_elements(), type.get_element_names())));
    EXPECT_EQ(type.try_get_position_by_name("URI"), 0);

    PColumnMeta meta;
    type.to_pb_column_meta(&meta);
    EXPECT_EQ(meta.type(), PGenericType::FILE);
    EXPECT_EQ(meta.children_size(), 6);
    EXPECT_TRUE(type.equals(*DataTypeFactory::instance().create_data_type(meta)));
    TTypeDesc thrift;
    type.to_thrift(thrift);
    ASSERT_EQ(thrift.types.size(), 7);
    EXPECT_EQ(thrift.types[0].type, TTypeNodeType::FILE);
    EXPECT_TRUE(type.equals(*DataTypeFactory::instance().create_data_type(thrift, false)));
    PTypeDesc proto;
    static_cast<const IDataType&>(type).to_protobuf(&proto);
    EXPECT_TRUE(type.equals(*DataTypeFactory::instance().create_data_type(proto, false)));
    // FILE metadata must agree with FE's canonical inline VARBINARY length.
    EXPECT_EQ(proto.types(6).scalar_type().len(), std::numeric_limits<int32_t>::max());
}

TEST(DataTypeFileTest, LegacyVarcharDescriptorsNormalizeToString) {
    DataTypeFile type;
    TTypeDesc thrift;
    type.to_thrift(thrift);
    PTypeDesc proto;
    static_cast<const IDataType&>(type).to_protobuf(&proto);
    for (const int index : {1, 4, 5}) {
        const int length = index == 1 ? 65533 : 1024;
        thrift.types[index].scalar_type.__set_type(TPrimitiveType::VARCHAR);
        thrift.types[index].scalar_type.__set_len(length);
        proto.mutable_types(index)->mutable_scalar_type()->set_type(TPrimitiveType::VARCHAR);
        proto.mutable_types(index)->mutable_scalar_type()->set_len(length);
    }
    for (const auto& restored : {
                 DataTypeFactory::instance().create_data_type(thrift, false),
                 DataTypeFactory::instance().create_data_type(proto, false),
         }) {
        const auto& file = assert_cast<const DataTypeFile&>(*restored);
        for (const size_t index : {0, 3, 4}) {
            const auto child = remove_nullable(file.get_element(index));
            EXPECT_EQ(child->get_primitive_type(), TYPE_STRING);
            EXPECT_EQ(assert_cast<const DataTypeString&>(*child).len(), -1);
        }
        TTypeDesc output;
        file.to_thrift(output);
        for (const int index : {1, 4, 5}) {
            EXPECT_EQ(output.types[index].scalar_type.type, TPrimitiveType::STRING);
        }
    }
}

TEST(DataTypeFileTest, RejectMalformedTypeDescriptors) {
    DataTypeFile type;
    TTypeDesc original;
    type.to_thrift(original);
    auto malformed = original;
    malformed.types.pop_back();
    EXPECT_THROW(DataTypeFactory::instance().create_data_type(malformed, false), Exception);
    malformed = original;
    malformed.types[1].type = TTypeNodeType::ARRAY;
    EXPECT_THROW(DataTypeFactory::instance().create_data_type(malformed, false), Exception);
    malformed = original;
    malformed.types[1].scalar_type.__set_type(TPrimitiveType::BIGINT);
    EXPECT_THROW(DataTypeFactory::instance().create_data_type(malformed, false), Exception);
    malformed = original;
    malformed.types[0].struct_fields[0].__set_contains_null(false);
    EXPECT_THROW(DataTypeFactory::instance().create_data_type(malformed, false), Exception);
    malformed = original;
    malformed.types[0].struct_fields[5].__set_name("payload");
    EXPECT_THROW(DataTypeFactory::instance().create_data_type(malformed, false), Exception);

    PTypeDesc proto;
    static_cast<const IDataType&>(type).to_protobuf(&proto);
    proto.mutable_types(6)->mutable_scalar_type()->set_type(TPrimitiveType::VARCHAR);
    EXPECT_THROW(DataTypeFactory::instance().create_data_type(proto, false), Exception);
}

TEST(DataTypeFileTest, SerializationRetainsBinaryInlineAndNulls) {
    DataTypeFile type;
    auto column = type.create_column();
    const std::string bytes("\0\xff\0", 3);
    const std::string uri = "s3://bucket/object?versionId=" + std::string(70000, 'a');
    const std::string content_type = "application/x-example;profile=" + std::string(70000, 'a');
    const std::string checksum = "ETAG:" + std::string(70000, 'A');
    column->insert(Field::create_field<TYPE_FILE>(
            File {Field::create_field<TYPE_STRING>(uri), Field(),
                  Field::create_field<TYPE_BIGINT>(Int64 {0}),
                  Field::create_field<TYPE_STRING>(content_type),
                  Field::create_field<TYPE_STRING>(checksum),
                  Field::create_field<TYPE_VARBINARY>(StringView(bytes))}));
    column->insert(Field::create_field<TYPE_FILE>(
            File {Field::create_field<TYPE_STRING>(String {"hdfs://host/a"}), Field(), Field(),
                  Field(), Field(), Field()}));
    column->insert(Field::create_field<TYPE_FILE>(
            File {Field(), Field(), Field(), Field(), Field(),
                  Field::create_field<TYPE_VARBINARY>(StringView(bytes))}));
    for (int version : {BeExecVersionManager::get_newest_version() - 1,
                        BeExecVersionManager::get_newest_version()}) {
        const auto size = type.get_uncompressed_serialized_bytes(*column, version);
        std::string buffer(size, '\0');
        const char* end = type.serialize(*column, buffer.data(), version);
        auto restored = type.create_column();
        EXPECT_EQ(type.deserialize(buffer.data(), &restored, version), end);
        ASSERT_EQ(restored->size(), 3);
        auto value = (*restored)[0];
        EXPECT_EQ(value.get<TYPE_FILE>()[0].get<TYPE_STRING>(), uri);
        EXPECT_EQ(value.get<TYPE_FILE>()[3].get<TYPE_STRING>(), content_type);
        EXPECT_EQ(value.get<TYPE_FILE>()[4].get<TYPE_STRING>(), checksum);
        const auto& inline_value = value.get<TYPE_FILE>()[5].get<TYPE_VARBINARY>();
        EXPECT_EQ(std::string(inline_value.data(), inline_value.size()), bytes);
        EXPECT_TRUE((*restored)[1].get<TYPE_FILE>()[5].is_null());
        EXPECT_TRUE((*restored)[2].get<TYPE_FILE>()[0].is_null());
        EXPECT_EQ((*restored)[2].get<TYPE_FILE>()[5].as_string_view(), bytes);
    }
}

TEST(DataTypeFileTest, BlockRoundTripPreservesBlobSourceAndRowIds) {
    for (int version : {BeExecVersionManager::get_newest_version() - 1,
                        BeExecVersionManager::get_newest_version()}) {
        const auto type = std::make_shared<DataTypeFile>();
        auto values = type->create_column();
        for (uint64_t row_id : {91, 3, 91}) {
            File value(DataTypeFile::FIELD_COUNT);
            value[DataTypeFile::URI_FIELD_INDEX] =
                    Field::create_field<TYPE_STRING>("lance-blob://row");
            value.blob_source_id = 7;
            value.blob_row_id = row_id;
            values->insert(Field::create_field<TYPE_FILE>(std::move(value)));
        }
        Block source {{std::move(values), type, "blob"}};
        PBlock wire;
        size_t uncompressed_bytes = 0;
        size_t compressed_bytes = 0;
        int64_t codec_time = 0;
        ASSERT_TRUE(source.serialize(version, &wire, &uncompressed_bytes, &compressed_bytes,
                                     &codec_time, segment_v2::NO_COMPRESSION)
                            .ok());
        Block restored;
        ASSERT_TRUE(restored.deserialize(wire, &uncompressed_bytes, &codec_time).ok());
        const auto& files = assert_cast<const ColumnFile&>(*restored.get_by_position(0).column);
        ASSERT_EQ(files.size(), 3);
        for (size_t row = 0; row < files.size(); ++row) {
            EXPECT_EQ(files.blob_source_id_at(row), 7);
            EXPECT_EQ(files.blob_row_id_at(row), row == 1 ? 3 : 91);
        }
    }
}

TEST(DataTypeFileTest, BlockRoundTripPreservesNestedAndConstantFileValues) {
    const auto file = make_nullable(std::make_shared<DataTypeFile>());
    const auto array = std::make_shared<DataTypeArray>(file);
    const std::string bytes(4096, '\xff');
    const auto value = [&bytes](bool empty_inline) {
        File fields(6);
        fields[0] = Field::create_field<TYPE_STRING>("s3://bucket/object?versionId=v1");
        fields[1] = Field::create_field<TYPE_BIGINT>(Int64 {7});
        fields[2] = Field::create_field<TYPE_BIGINT>(Int64 {11});
        fields[3] = Field::create_field<TYPE_STRING>("application/octet-stream");
        fields[4] = Field::create_field<TYPE_STRING>("ETAG:opaque");
        fields[5] = Field::create_field<TYPE_VARBINARY>(empty_inline ? StringView("", 0)
                                                                     : StringView(bytes));
        return Field::create_field<TYPE_FILE>(std::move(fields));
    };

    auto files = file->create_column();
    files->insert_default();
    files->insert(value(true));
    files->insert(value(false));
    auto arrays = array->create_column();
    arrays->insert(Field::create_field<TYPE_ARRAY>(Array {value(false), Field()}));
    arrays->insert_default();
    arrays->insert(Field::create_field<TYPE_ARRAY>(Array {value(true), value(false)}));
    auto constant_data = file->create_column();
    constant_data->insert(value(false));
    auto constant = ColumnConst::create(std::move(constant_data), 3);
    Block source {{std::move(files), file, "file"},
                  {std::move(arrays), array, "nested"},
                  {std::move(constant), file, "constant"}};

    for (const auto compression : {segment_v2::NO_COMPRESSION, segment_v2::SNAPPY}) {
        PBlock wire;
        size_t uncompressed_bytes = 0;
        size_t compressed_bytes = 0;
        int64_t codec_time = 0;
        ASSERT_TRUE(source.serialize(BeExecVersionManager::get_newest_version(), &wire,
                                     &uncompressed_bytes, &compressed_bytes, &codec_time,
                                     compression)
                            .ok());
        Block restored;
        ASSERT_TRUE(restored.deserialize(wire, &uncompressed_bytes, &codec_time).ok());
        ASSERT_EQ(restored.rows(), 3);
        ASSERT_EQ(restored.columns(), 3);
        EXPECT_TRUE(restored.get_by_position(0).type->equals(*file));
        EXPECT_TRUE(restored.get_by_position(1).type->equals(*array));
        EXPECT_TRUE(is_column_const(*restored.get_by_position(2).column));

        const auto& restored_files = *restored.get_by_position(0).column;
        EXPECT_TRUE(restored_files.is_null_at(0));
        const auto empty = restored_files[1];
        EXPECT_FALSE(empty.get<TYPE_FILE>()[5].is_null());
        EXPECT_EQ(empty.get<TYPE_FILE>()[5].get<TYPE_VARBINARY>().size(), 0);
        const auto populated = restored_files[2];
        const auto& inline_value = populated.get<TYPE_FILE>()[5].get<TYPE_VARBINARY>();
        EXPECT_EQ(std::string(inline_value.data(), inline_value.size()), bytes);

        PBlock second_wire;
        ASSERT_TRUE(restored.serialize(BeExecVersionManager::get_newest_version(), &second_wire,
                                       &uncompressed_bytes, &compressed_bytes, &codec_time,
                                       compression)
                            .ok());
        EXPECT_EQ(wire.SerializeAsString(), second_wire.SerializeAsString());
    }
}

TEST(DataTypeFileTest, BlockDeserializePreservesValuesWithoutRevalidating) {
    const auto file = std::make_shared<DataTypeFile>();
    const auto parent =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {file}, Strings {"file"}));
    auto column = parent->create_column();
    column->insert(
            Field::create_field<TYPE_STRUCT>(Struct {Field::create_field<TYPE_FILE>(File(6))}));
    auto& null_map = assert_cast<ColumnNullable&>(*column).get_null_map_data();
    for (const bool parent_is_null : {true, false}) {
        null_map[0] = parent_is_null;
        Block source {{column->get_ptr(), parent, "parent"}};
        PBlock wire;
        size_t uncompressed_bytes = 0;
        size_t compressed_bytes = 0;
        int64_t codec_time = 0;
        ASSERT_TRUE(source.serialize(BeExecVersionManager::get_newest_version(), &wire,
                                     &uncompressed_bytes, &compressed_bytes, &codec_time,
                                     segment_v2::SNAPPY)
                            .ok());
        Block restored;
        const auto status = restored.deserialize(wire, &uncompressed_bytes, &codec_time);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(restored.get_by_position(0).column->is_null_at(0), parent_is_null);
    }
}

} // namespace doris
