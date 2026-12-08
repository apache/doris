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

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <utility>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_variant.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_variant_v2.h"
#include "load/group_commit/wal/wal_file_reader.h"
#include "storage/olap_common.h"
#include "testutil/scoped_temp_dir.h"
#include "util/unaligned.h"

namespace doris {
namespace {

void expect_wal_values(const char* fixture, int exec_version, int first_key, int first_id,
                       const char* note, bool has_doc_value, bool is_v2 = false,
                       const char* first_path = "k", int first_path_value = 0) {
    SCOPED_TRACE(fixture);
    // A VARCHAR after the first Variant and a BIGINT after the last check the
    // cursor at both boundaries.
    const test::ScopedTempDirectory temp_dir("variant_legacy_wal");
    const auto path = temp_dir.path() / "1" / "2" / fixture;
    std::filesystem::create_directories(path.parent_path());
    std::filesystem::copy_file(std::filesystem::path("be/test/format/wal/test_data") / fixture,
                               path);
    WalFileReader reader(path.string());
    ASSERT_TRUE(reader.init().ok());
    uint32_t wal_version = 0;
    std::string column_ids;
    ASSERT_TRUE(reader.read_header(wal_version, column_ids).ok());

    PBlock wire;
    const auto read_status = reader.read_block(wire);
    ASSERT_TRUE(read_status.ok()) << read_status;
    ASSERT_EQ(wire.be_exec_version(), exec_version);
    ASSERT_GE(wire.column_metas_size(), 8);
    ASSERT_EQ(wire.column_metas(2).type(), PGenericType::VARIANT);
    ASSERT_EQ(wire.column_metas(2).has_variant_enable_doc_mode(), has_doc_value);
    ASSERT_EQ(wire.column_metas(2).variant_is_v2(), is_v2);

    Block block;
    size_t uncompressed_bytes = 0;
    int64_t decompress_time = 0;
    const auto status = block.deserialize(wire, &uncompressed_bytes, &decompress_time);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 2);
    ASSERT_GE(block.columns(), 8);
    const auto value = [&](size_t column, size_t row) {
        const auto& entry = block.get_by_position(column);
        return entry.type->to_string(*entry.column, row);
    };
    for (size_t row = 0; row < block.rows(); ++row) {
        const auto key = std::to_string(first_key + row);
        EXPECT_EQ(value(0, row), key);
        EXPECT_EQ(value(1, row), std::to_string(first_id + row));
        const auto first_value =
                first_path_value == 0 ? key : std::to_string(first_path_value + row);
        EXPECT_EQ(value(2, row), std::string("{\"") + first_path + "\":" + first_value + "}");
        EXPECT_EQ(value(3, row), note);
        EXPECT_EQ(value(4, row), "{\"p\":" + key + "}");
        EXPECT_EQ(value(5, row), "{\"q\":" + key + "}");
        EXPECT_EQ(value(6, row), "{\"r\":" + key + "}");
        EXPECT_EQ(value(7, row), key);
    }
    EXPECT_TRUE(reader.read_block(wire).is<ErrorCode::END_OF_FILE>());
}

TEST(WalVariantWireCompatTest, DistinguishesIncompleteVariantPayloadFromIncompleteChecksum) {
    const std::filesystem::path fixture = "be/test/format/wal/test_data/wal_variant_v1_40.wal";
    const test::ScopedTempDirectory temp_dir("variant_wal_tail");
    const auto path = temp_dir.path() / "1" / "2" / fixture.filename();
    std::filesystem::create_directories(path.parent_path());
    std::string intact;
    for (size_t missing : {0, 1, 5}) {
        SCOPED_TRACE(missing);
        std::filesystem::copy_file(fixture, path,
                                   std::filesystem::copy_options::overwrite_existing);
        std::filesystem::resize_file(path, std::filesystem::file_size(fixture) - missing);
        WalFileReader reader(path.string());
        ASSERT_TRUE(reader.init().ok());
        uint32_t version = 0;
        std::string ids;
        ASSERT_TRUE(reader.read_header(version, ids).ok());
        PBlock wire;
        auto st = reader.read_block(wire);
        if (missing == 5) { // The four checksum bytes and one payload byte are missing.
            EXPECT_TRUE(st.is<ErrorCode::END_OF_FILE>()) << st;
        } else {
            ASSERT_TRUE(st.ok()) << st;
            if (missing == 0) {
                intact = wire.SerializeAsString();
                ASSERT_FALSE(intact.empty());
            } else {
                EXPECT_EQ(wire.SerializeAsString(), intact);
            }
            EXPECT_TRUE(reader.read_block(wire).is<ErrorCode::END_OF_FILE>());
        }
    }
}

TEST(WalVariantWireCompatTest, RejectsIncorrectChecksumOnLegacyVariantBlock) {
    const std::filesystem::path fixture = "be/test/format/wal/test_data/wal_variant_v1_40.wal";
    const test::ScopedTempDirectory temp_dir("variant_wal_checksum");
    const auto path = temp_dir.path() / "1" / "2" / fixture.filename();
    std::filesystem::create_directories(path.parent_path());
    std::filesystem::copy_file(fixture, path);
    {
        std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
        file.seekg(-1, std::ios::end);
        char byte;
        ASSERT_TRUE(file.get(byte));
        file.seekp(-1, std::ios::end);
        ASSERT_TRUE(file.put(static_cast<char>(byte ^ 1)));
    }
    WalFileReader reader(path.string());
    ASSERT_TRUE(reader.init().ok());
    uint32_t version = 0;
    std::string ids;
    ASSERT_TRUE(reader.read_header(version, ids).ok());
    PBlock wire;
    const auto st = reader.read_block(wire);
    EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
    EXPECT_NE(st.to_string().find("checksum failed"), std::string::npos);
}

TEST(WalVariantWireCompatTest, ReadsDoris31VariantWal) {
    expect_wal_values("wal_variant_v1_31.wal", 9, 101, 1001, "wal31", false);
}

TEST(WalVariantWireCompatTest, ReadsDoris40VariantWal) {
    expect_wal_values("wal_variant_v1_40.wal", 8, 91, 901, "wal40", false);
}

TEST(WalVariantWireCompatTest, ReadsDoris42VariantWal) {
    expect_wal_values("wal_variant_v1_42.wal", 14, 81, 801, "wal42", true);
}

TEST(WalVariantWireCompatTest, ReadsDoris41RcBeforeDocValueMap) {
    expect_wal_values("wal_variant_v1_legacy.wal", 8, 51, 501, "kill_window4", false);
}

TEST(WalVariantWireCompatTest, ReadsDoris41WithDocValueMap) {
    expect_wal_values("wal_variant_v1_doc_value.wal", 13, 71, 701, "current_wal", true, false,
                      "cur", 1);
}

TEST(WalVariantWireCompatTest, ReadsNonemptyV1DocValueMap) {
    constexpr int version = 13;
    auto string_type = std::make_shared<DataTypeString>();
    const DataTypeMap map_type(string_type, string_type);
    auto sparse = map_type.create_column();
    sparse->insert_many_defaults(2);
    auto keys = ColumnString::create();
    auto values = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (int32_t value : {20, 30}) {
        keys->insert_data("d", 1);
        // A V1 integer cell stores a FieldType byte followed by its value.
        char cell[1 + sizeof(value)] {static_cast<char>(FieldType::OLAP_FIELD_TYPE_INT)};
        unaligned_store<int32_t>(cell + 1, value);
        values->insert_data(cell, sizeof(cell));
        offsets->insert_value(keys->size());
    }
    const auto doc = ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
    const DataTypeInt64 tail_type;
    auto tail = ColumnInt64::create();
    tail->insert_value(101);
    tail->insert_value(102);
    std::string bytes(2 * sizeof(uint32_t) +
                              map_type.get_uncompressed_serialized_bytes(*sparse, version) +
                              map_type.get_uncompressed_serialized_bytes(*doc, version) +
                              tail_type.get_uncompressed_serialized_bytes(*tail, version),
                      '\0');
    // The original 4.1 fixtures have an empty doc-value map. Encode the
    // historical layout here so one row must consume an actual doc cell.
    char* cursor = bytes.data();
    unaligned_store<uint32_t>(cursor, 0);
    unaligned_store<uint32_t>(cursor + sizeof(uint32_t), 2);
    cursor += 2 * sizeof(uint32_t);
    cursor = map_type.serialize(*sparse, cursor, version);
    cursor = map_type.serialize(*doc, cursor, version);
    cursor = tail_type.serialize(*tail, cursor, version);

    PBlock wire;
    wire.set_be_exec_version(version);
    auto* meta = wire.add_column_metas();
    meta->set_name("payload");
    meta->set_type(PGenericType::VARIANT);
    meta->set_variant_enable_doc_mode(true);
    auto* tail_meta = wire.add_column_metas();
    tail_meta->set_name("tail");
    tail_type.to_pb_column_meta(tail_meta);
    wire.set_column_values(bytes.data(), cursor - bytes.data());

    Block block;
    size_t uncompressed_bytes = 0;
    int64_t decompress_time = 0;
    const auto status = block.deserialize(wire, &uncompressed_bytes, &decompress_time);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 2);
    ASSERT_EQ(block.columns(), 2);
    const auto& variant = block.get_by_position(0);
    const auto& trailing = block.get_by_position(1);
    EXPECT_EQ(variant.type->to_string(*variant.column, 0), R"({"d":20})");
    EXPECT_EQ(variant.type->to_string(*variant.column, 1), R"({"d":30})");
    EXPECT_EQ(trailing.type->to_string(*trailing.column, 0), "101");
    EXPECT_EQ(trailing.type->to_string(*trailing.column, 1), "102");
}

// Captured from async Group Commit on a 4.1.5 V1 backend. The table enabled doc mode.
TEST(WalVariantWireCompatTest, ReadsDocModeTableWalWithDottedInputKeys) {
    const test::ScopedTempDirectory dir("variant_doc_order_wal");
    const auto path = dir.path() / "1" / "2" / "pending.wal";
    std::filesystem::create_directories(path.parent_path());
    std::filesystem::copy_file("be/test/format/wal/test_data/wal_variant_v1_doc_order.wal", path);
    WalFileReader reader(path.string());
    ASSERT_TRUE(reader.init().ok());
    uint32_t version = 0;
    std::string ids;
    ASSERT_TRUE(reader.read_header(version, ids).ok());
    ASSERT_EQ(ids, "0,1,2");
    PBlock wire;
    ASSERT_TRUE(reader.read_block(wire).ok());
    ASSERT_EQ(wire.column_metas_size(), 3);
    ASSERT_EQ(wire.column_metas(1).type(), PGenericType::VARIANT);
    ASSERT_FALSE(wire.column_metas(1).variant_is_v2());
    EXPECT_EQ(wire.be_exec_version(), 13);
    EXPECT_TRUE(wire.column_metas(1).variant_enable_doc_mode());
    size_t bytes = 0;
    int64_t time = 0;
    Block legacy;
    const auto legacy_status = legacy.deserialize(wire, &bytes, &time);
    ASSERT_TRUE(legacy_status.ok()) << legacy_status;
    ASSERT_EQ(legacy.rows(), 1);
    const auto source = remove_nullable(legacy.get_by_position(1).column);
    const auto& v1 = assert_cast<const ColumnVariant&>(*source);
    ASSERT_EQ(v1.get_subcolumns().size(), 1);
    ASSERT_EQ(remove_nullable(v1.get_root_type())->get_primitive_type(), TYPE_STRING);
    EXPECT_EQ(v1.get_root()->get_data_at(0).to_string_view(), R"({"a.b":1,"z":3,"a.c":2})");
    EXPECT_EQ(assert_cast<const ColumnMap&>(*v1.get_sparse_column()).size_at(0), 0);
    EXPECT_EQ(assert_cast<const ColumnMap&>(*v1.get_doc_value_column()).size_at(0), 0);

    const DataTypes preferred {nullptr, std::make_shared<DataTypeVariantV2>(), nullptr};
    Block decoded;
    const auto status = decoded.deserialize(wire, &bytes, &time, preferred);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(decoded.rows(), 1);
    ASSERT_EQ(decoded.columns(), 3);
    const auto as_text = [&](size_t i) {
        const auto& col = decoded.get_by_position(i);
        return col.type->to_string(*col.column, 0);
    };
    EXPECT_EQ(as_text(0), "11");
    EXPECT_EQ(as_text(2), "211");
    const auto nested = remove_nullable(decoded.get_by_position(1).column);
    const auto& variant = assert_cast<const ColumnVariantV2&>(*nested);
    const auto view = variant.read_view();
    const auto root = view.value_at(0);
    ASSERT_EQ(root.basic_type(), VariantBasicType::OBJECT);
    ASSERT_EQ(root.num_elements(), 3);
    VariantRef field;
    for (const auto& [key, value] : {std::pair {"a.b", 1}, {"z", 3}, {"a.c", 2}}) {
        ASSERT_TRUE(root.object_find(StringRef(key), &field)) << key;
        EXPECT_EQ(field.get_int(), value) << key;
    }
    EXPECT_TRUE(reader.read_block(wire).is<ErrorCode::END_OF_FILE>());
}

// Captured from an async Group Commit on 4.0.8-rc02 with replay paused.
TEST(WalVariantWireCompatTest, ReadsDoris40PendingGroupCommitWal) {
    const test::ScopedTempDirectory temp_dir("variant_legacy_group_commit");
    const auto path = temp_dir.path() / "1" / "2" / "pending.wal";
    std::filesystem::create_directories(path.parent_path());
    std::filesystem::copy_file("be/test/format/wal/test_data/wal_variant_v1_40_rich.wal", path);
    WalFileReader reader(path.string());
    ASSERT_TRUE(reader.init().ok());
    uint32_t version = 0;
    std::string ids;
    ASSERT_TRUE(reader.read_header(version, ids).ok());
    ASSERT_EQ(ids, "0,1,2");

    PBlock wire;
    ASSERT_TRUE(reader.read_block(wire).ok());
    ASSERT_EQ(wire.column_metas_size(), 3);
    EXPECT_EQ(wire.column_metas(1).type(), PGenericType::VARIANT);
    EXPECT_FALSE(wire.column_metas(1).has_variant_enable_doc_mode());
    Block block;
    size_t uncompressed_bytes = 0;
    int64_t decompress_time = 0;
    const auto status = block.deserialize(wire, &uncompressed_bytes, &decompress_time);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 4);
    ASSERT_EQ(block.columns(), 3);
    const auto value = [&](size_t column, size_t row) {
        const auto& entry = block.get_by_position(column);
        return entry.type->to_string(*entry.column, row);
    };
    // Group Commit stores the root input text. The replayed load parses it
    // using the table schema, which the mixed-version test verifies.
    const char* const payloads[] = {
            R"({"hot":11,"deep":{"rare":"w11"},"arr":[4,5]})",
            R"({"hot":12,"other":true})",
            "null",
            "{}",
    };
    for (size_t row = 0; row < block.rows(); ++row) {
        EXPECT_EQ(value(0, row), std::to_string(11 + row));
        EXPECT_EQ(value(1, row), payloads[row]);
        EXPECT_EQ(value(2, row), std::to_string(2011 + row));
    }
    EXPECT_TRUE(reader.read_block(wire).is<ErrorCode::END_OF_FILE>());
}

} // namespace
} // namespace doris
