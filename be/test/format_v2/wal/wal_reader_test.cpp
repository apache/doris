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

#include "format_v2/wal/wal_reader.h"

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/block/block.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_variant.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/data_type_serde/data_type_serde.h"
#include "exec/scan/access_path_parser.h"
#include "format_v2/column_mapper.h"
#include "format_v2/table_reader.h"
#include "io/fs/local_file_system.h"
#include "load/group_commit/wal/wal_file_reader.h"
#include "load/group_commit/wal/wal_writer.h"
#include "storage/olap_common.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/variant_v1_wire_test_util.h"
#include "util/coding.h"

namespace doris::format::wal {
namespace {

std::string temporary_wal_path(const std::filesystem::path& root) {
    const auto path = root / "1" / "2" / "1_1_1_test";
    std::filesystem::create_directories(path.parent_path());
    return path.string();
}

std::string temporary_wal_path() {
    return temporary_wal_path(
            std::filesystem::temp_directory_path() /
            ("doris-wal-v2-" +
             std::to_string(std::chrono::steady_clock::now().time_since_epoch().count())));
}

PBlock serialize_block(const Block& block,
                       segment_v2::CompressionTypePB compression = segment_v2::SNAPPY) {
    PBlock pblock;
    size_t uncompressed_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compress_time = 0;
    EXPECT_TRUE(block.serialize(BeExecVersionManager::get_newest_version(), &pblock,
                                &uncompressed_bytes, &compressed_bytes, &compress_time, compression)
                        .ok());
    return pblock;
}

void expect_current_wire_round_trip(const Block& legacy, size_t variant_position, bool expect_v2,
                                    std::string_view first_row_key = {}) {
    Block source = legacy;
    // Force the compressed path without changing the columns read from the old WAL.
    auto padding = ColumnString::create();
    const std::string repeated(512, 'x');
    for (size_t row = 0; row < source.rows(); ++row) {
        padding->insert_data(repeated.data(), repeated.size());
    }
    source.insert({std::move(padding), std::make_shared<DataTypeString>(), "compression_padding"});

    for (bool compressed : {false, true}) {
        SCOPED_TRACE(compressed);
        auto wire = serialize_block(source,
                                    compressed ? segment_v2::SNAPPY : segment_v2::NO_COMPRESSION);
        ASSERT_EQ(wire.compressed(), compressed);
        ASSERT_EQ(wire.be_exec_version(), BeExecVersionManager::get_newest_version());
        ASSERT_EQ(wire.column_metas_size(), source.columns());
        const auto& marker = wire.column_metas(variant_position);
        EXPECT_TRUE(marker.has_variant_enable_doc_mode());
        EXPECT_EQ(marker.variant_is_v2(), expect_v2);
        if (!expect_v2) {
            const auto type = remove_nullable(source.get_by_position(variant_position).type);
            EXPECT_EQ(marker.variant_enable_doc_mode(),
                      assert_cast<const DataTypeVariant&>(*type).enable_doc_mode());
        }
        EXPECT_EQ(marker.is_nullable(),
                  source.get_by_position(variant_position).type->is_nullable());

        Block result;
        size_t bytes = 0;
        int64_t time = 0;
        const auto status = result.deserialize(wire, &bytes, &time);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(result.rows(), source.rows());
        ASSERT_EQ(result.columns(), source.columns());
        for (size_t column = 0; column < source.columns(); ++column) {
            const auto& expected = source.get_by_position(column);
            const auto& actual = result.get_by_position(column);
            ASSERT_TRUE(expected.type->equals(*actual.type)) << expected.name;
            for (size_t row = 0; row < source.rows(); ++row) {
                const bool is_null = expected.column->is_null_at(row);
                ASSERT_EQ(actual.column->is_null_at(row), is_null) << expected.name;
                if (!is_null) {
                    EXPECT_EQ(actual.type->to_string(*actual.column, row),
                              expected.type->to_string(*expected.column, row))
                            << expected.name << " row " << row;
                    if (expect_v2 && column == variant_position) {
                        const auto expected_value = (*expected.column)[row];
                        const auto actual_value = (*actual.column)[row];
                        const auto expected_ref = expected_value.get<TYPE_VARIANT>().ref();
                        const auto actual_ref = actual_value.get<TYPE_VARIANT>().ref();
                        ASSERT_EQ(actual_ref.basic_type(), expected_ref.basic_type());
                        if (row == 0 && !first_row_key.empty()) {
                            const StringRef key(first_row_key.data(), first_row_key.size());
                            VariantRef expected_leaf;
                            VariantRef actual_leaf;
                            ASSERT_TRUE(expected_ref.object_find(key, &expected_leaf));
                            ASSERT_TRUE(actual_ref.object_find(key, &actual_leaf));
                            ASSERT_EQ(actual_leaf.basic_type(), expected_leaf.basic_type());
                            EXPECT_EQ(actual_leaf.primitive_id(), expected_leaf.primitive_id());
                        }
                    }
                }
            }
        }
    }
}

ColumnDefinition wal_projection(int32_t uid, const char* name, const DataTypePtr& type) {
    ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_INT>(uid);
    column.name = name;
    column.type = type;
    return column;
}

// Build the old Variant payload using the ordinary serializers for its maps and
// neighboring columns. The old block has zero materialized subcolumns.
PBlock legacy_variant_boundary_block(bool with_doc) {
    const int version = with_doc ? 13 : 8;
    const uint32_t rows = with_doc ? 3 : 1;
    const DataTypeInt64 int_type;
    auto before = ColumnInt64::create();
    auto after = ColumnInt64::create();
    for (uint32_t row = 0; row < rows; ++row) {
        before->insert_value(11 + row);
        after->insert_value(101 + row);
    }
    const auto doc =
            with_doc ? test::legacy_variant_wire_map(rows, "d", 20) : ColumnMap::MutablePtr {};
    const auto sparse = test::legacy_variant_wire_map(rows);
    const auto body = test::legacy_variant_wire_body(version, rows, *sparse, doc.get());

    constexpr std::array<uint8_t, 3> nulls {0, 1, 0};
    const size_t nullable_header = sizeof(bool) + 2 * sizeof(size_t) + rows;
    const size_t size = int_type.get_uncompressed_serialized_bytes(*before, version) +
                        nullable_header + body.size() +
                        int_type.get_uncompressed_serialized_bytes(*after, version);
    std::string bytes(size, '\0');
    char* cursor = int_type.serialize(*before, bytes.data(), version);
    const IColumn* row_shape = before.get();
    size_t saved_rows = 0;
    cursor = serialize_const_flag_and_row_num(&row_shape, cursor, &saved_rows);
    std::memcpy(cursor, nulls.data(), saved_rows);
    cursor += saved_rows;
    std::memcpy(cursor, body.data(), body.size());
    cursor += body.size();
    cursor = int_type.serialize(*after, cursor, version);

    PBlock wire;
    wire.set_be_exec_version(version);
    int_type.to_pb_column_meta(wire.add_column_metas());
    auto* variant = wire.add_column_metas();
    variant->set_type(PGenericType::VARIANT);
    variant->set_is_nullable(true);
    if (with_doc) {
        variant->set_variant_enable_doc_mode(true);
    }
    int_type.to_pb_column_meta(wire.add_column_metas());
    wire.set_column_values(bytes.data(), cursor - bytes.data());
    return wire;
}

void expect_wal_column(const IColumn& column, const std::string& name, size_t expected_rows,
                       size_t offset) {
    ASSERT_EQ(column.size(), expected_rows);
    for (size_t row = 0; row < expected_rows; ++row) {
        EXPECT_EQ(column.get_data_at(row).to_string(), name + std::to_string(offset + row));
    }
}

void expect_wal_batch(WalReader* reader, Block* output, size_t expected_columns,
                      size_t expected_rows, size_t offset) {
    output->clear_column_data();
    size_t rows = 0;
    bool eof = true;
    ASSERT_TRUE(reader->get_block(output, &rows, &eof).ok());
    // Projection can remove every output column while the WAL block still contributes rows.
    EXPECT_EQ(rows, expected_rows);
    EXPECT_FALSE(eof);
    ASSERT_EQ(output->columns(), expected_columns);
    for (const auto& column : output->get_columns_with_type_and_name()) {
        ASSERT_NO_FATAL_FAILURE(
                expect_wal_column(*column.column, column.name, expected_rows, offset));
    }
}

void initialize_wal_reader(WalReader* reader, const std::string& path, bool discover_schema) {
    reader->_wal_reader = std::make_shared<WalFileReader>(path);
    ASSERT_TRUE(reader->_wal_reader->init().ok());
    std::string encoded_ids;
    ASSERT_TRUE(reader->_wal_reader->read_header(reader->_version, encoded_ids).ok());
    ASSERT_TRUE(parse_wal_column_ids(encoded_ids, &reader->_column_ids).ok());
    if (discover_schema) {
        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        ASSERT_EQ(schema.size(), 2);
    }
}

void expect_wal_eof(WalReader* reader, Block* output) {
    output->clear_column_data();
    size_t rows = 99;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(output, &rows, &eof).ok());
    EXPECT_EQ(rows, 0);
    EXPECT_TRUE(eof);
    EXPECT_EQ(output->rows(), 0);
}

class WalReaderV2ProjectionTest
        : public testing::TestWithParam<std::tuple<std::vector<int>, bool>> {
protected:
    void SetUp() override {
        _wal_path = temporary_wal_path();
        const auto type = std::make_shared<DataTypeString>();
        WalWriter writer(_wal_path);
        ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
        ASSERT_TRUE(writer.append_header("17,4").ok());
        size_t offset = 0;
        for (const size_t batch_rows : {3, 2}) {
            Block source;
            for (const auto& name : {"left_value", "right_value"}) {
                auto column = type->create_column();
                for (size_t row = 0; row < batch_rows; ++row) {
                    const auto value = std::string(name) + std::to_string(offset + row);
                    column->insert_data(value.data(), value.size());
                }
                source.insert({std::move(column), type, name});
            }
            auto pblock = serialize_block(source);
            ASSERT_TRUE(writer.append_blocks({&pblock}).ok());
            offset += batch_rows;
        }
        ASSERT_TRUE(writer.finalize().ok());
    }

    void TearDown() override {
        std::filesystem::remove_all(
                std::filesystem::path(_wal_path).parent_path().parent_path().parent_path());
    }

    std::string _wal_path;
};

} // namespace

TEST_P(WalReaderV2ProjectionTest, PreservesRowsAcrossBlocksAndEof) {
    const auto& [projected_columns, discover_schema] = GetParam();
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, {});
    ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, _wal_path, discover_schema));

    auto request = std::make_shared<FileScanRequest>();
    Block output;
    const auto type = std::make_shared<DataTypeString>();
    const std::vector<std::string> names {"left_value", "right_value"};
    for (size_t position = 0; position < projected_columns.size(); ++position) {
        const auto source_position = projected_columns[position];
        request->local_positions.emplace(LocalColumnId(source_position), LocalIndex(position));
        output.insert({type->create_column(), type, names[source_position]});
    }
    ASSERT_TRUE(reader.open(std::move(request)).ok());

    size_t offset = 0;
    for (const size_t expected_rows : {3, 2}) {
        ASSERT_NO_FATAL_FAILURE(expect_wal_batch(&reader, &output, projected_columns.size(),
                                                 expected_rows, offset));
        offset += expected_rows;
    }
    for (int attempt = 0; attempt < 2; ++attempt) {
        ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
    }
    ASSERT_TRUE(reader.close().ok());
}

INSTANTIATE_TEST_SUITE_P(WriterBacked, WalReaderV2ProjectionTest,
                         testing::Combine(testing::Values(std::vector<int> {}, std::vector<int> {0},
                                                          std::vector<int> {1},
                                                          std::vector<int> {1, 0}),
                                          testing::Bool()));

TEST(WalReaderV2Test, ParseColumnIdsPreservesHeaderOrder) {
    std::vector<int32_t> column_ids;
    ASSERT_TRUE(parse_wal_column_ids("17,4,99", &column_ids).ok());
    EXPECT_EQ(column_ids, (std::vector<int32_t> {17, 4, 99}));
}

TEST(WalReaderV2Test, ParseColumnIdsRejectsMalformedHeaders) {
    std::vector<int32_t> column_ids;
    EXPECT_FALSE(parse_wal_column_ids("", &column_ids).ok());
    EXPECT_FALSE(parse_wal_column_ids("17,,99", &column_ids).ok());
    EXPECT_FALSE(parse_wal_column_ids("17,nope,99", &column_ids).ok());
}

TEST(WalReaderV2Test, SchemaChangeDuplicateIdsKeepBaseColumnAndPhysicalPositions) {
    const auto wal_path = temporary_wal_path();
    const auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto bigint_type = make_nullable(std::make_shared<DataTypeInt64>());
    Block source;
    auto base = int_type->create_column();
    base->insert(Field::create_field<TYPE_INT>(20));
    source.insert({std::move(base), int_type, "v"});
    auto shadow = bigint_type->create_column();
    shadow->insert(Field::create_field<TYPE_BIGINT>(200));
    source.insert({std::move(shadow), bigint_type, "__doris_shadow_v"});
    auto trailing = int_type->create_column();
    trailing->insert(Field::create_field<TYPE_INT>(30));
    source.insert({std::move(trailing), int_type, "other"});
    auto pblock = serialize_block(source);

    WalWriter writer(wal_path);
    ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
    ASSERT_TRUE(writer.append_header("15,15,17").ok());
    ASSERT_TRUE(writer.append_blocks({&pblock}).ok());
    ASSERT_TRUE(writer.finalize().ok());

    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, {});
    reader._wal_reader = std::make_shared<WalFileReader>(wal_path);
    ASSERT_TRUE(reader._wal_reader->init().ok());
    std::string encoded_ids;
    ASSERT_TRUE(reader._wal_reader->read_header(reader._version, encoded_ids).ok());
    ASSERT_TRUE(parse_wal_column_ids(encoded_ids, &reader._column_ids).ok());
    EXPECT_EQ(reader._column_ids, (std::vector<int32_t> {15, 15, 17}));

    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    // The ALTER has finished: the table expects BIGINT, but replay must read the base INT.
    auto changed = schema[0];
    changed.type = bigint_type;
    const std::vector<ColumnDefinition> projected {schema[2], changed};
    auto mapper = reader.create_column_mapper({});
    ASSERT_TRUE(mapper->create_mapping(projected, {}, schema).ok());
    ASSERT_EQ(mapper->mappings().size(), 2);
    EXPECT_EQ(mapper->mappings()[0].file_local_id, 2);
    EXPECT_EQ(mapper->mappings()[1].file_local_id, 0);
    EXPECT_TRUE(mapper->mappings()[1].file_type->equals(*int_type));
    EXPECT_TRUE(mapper->mappings()[1].table_type->equals(*bigint_type));

    auto request = std::make_shared<FileScanRequest>();
    ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
    const auto other_position = request->local_positions.at(LocalColumnId(2));
    const auto base_position = request->local_positions.at(LocalColumnId(0));
    ASSERT_TRUE(reader.open(std::move(request)).ok());
    Block output({{int_type->create_column(), int_type, "first"},
                  {int_type->create_column(), int_type, "second"}});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader.get_block(&output, &rows, &eof).ok());
    EXPECT_EQ(rows, 1);
    EXPECT_EQ((*output.get_by_position(other_position.value()).column)[0].get<TYPE_INT>(), 30);
    EXPECT_EQ((*output.get_by_position(base_position.value()).column)[0].get<TYPE_INT>(), 20);
    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(
            std::filesystem::path(wal_path).parent_path().parent_path().parent_path());
}

TEST(WalReaderV2Test, WriterBackedReaderPreservesNestedSchemaAndMovesFirstPayload) {
    const auto wal_path = temporary_wal_path();
    const auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto array_type = make_nullable(std::make_shared<DataTypeArray>(int_type));
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto map_type = make_nullable(std::make_shared<DataTypeMap>(string_type, int_type));
    const auto struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {int_type, array_type}, Strings {"id", "nested_items"}));

    Block source;
    auto array_column = array_type->create_column();
    array_column->insert_default();
    source.insert({std::move(array_column), array_type, "items"});
    auto string_column = string_type->create_column();
    string_column->insert_data("value", 5);
    source.insert({std::move(string_column), string_type, "renamed_later"});
    auto map_column = map_type->create_column();
    map_column->insert_default();
    source.insert({std::move(map_column), map_type, "properties"});
    auto struct_column = struct_type->create_column();
    struct_column->insert_default();
    source.insert({std::move(struct_column), struct_type, "record"});
    auto pblock = serialize_block(source);

    WalWriter writer(wal_path);
    ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
    ASSERT_TRUE(writer.append_header("17,4,88,99").ok());
    ASSERT_TRUE(writer.append_blocks({&pblock}).ok());
    ASSERT_TRUE(writer.finalize().ok());

    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, {});
    reader._wal_reader = std::make_shared<WalFileReader>(wal_path);
    ASSERT_TRUE(reader._wal_reader->init().ok());
    std::string encoded_ids;
    ASSERT_TRUE(reader._wal_reader->read_header(reader._version, encoded_ids).ok());
    ASSERT_TRUE(parse_wal_column_ids(encoded_ids, &reader._column_ids).ok());

    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 4);
    ASSERT_EQ(schema[0].children.size(), 1);
    EXPECT_TRUE(schema[0].children[0].type->is_nullable());
    ASSERT_EQ(schema[2].children.size(), 2);
    EXPECT_TRUE(schema[2].children[0].type->is_nullable());
    EXPECT_TRUE(schema[2].children[1].type->is_nullable());
    ASSERT_EQ(schema[3].children.size(), 2);
    EXPECT_EQ(schema[3].children[0].name, "id");
    EXPECT_EQ(schema[3].children[1].name, "nested_items");
    ASSERT_EQ(schema[3].children[1].children.size(), 1);

    auto request = std::make_shared<FileScanRequest>();
    request->local_positions.emplace(LocalColumnId(1), LocalIndex(0));
    request->local_positions.emplace(LocalColumnId(0), LocalIndex(1));
    ASSERT_TRUE(reader.open(std::move(request)).ok());
    Block output({
            {string_type->create_column(), string_type, "renamed"},
            {array_type->create_column(), array_type, "items"},
    });
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader.get_block(&output, &rows, &eof).ok());
    EXPECT_EQ(rows, 1);
    EXPECT_FALSE(eof);
    EXPECT_EQ(reader._first_block.ByteSizeLong(), 0);
    EXPECT_EQ(output.get_by_position(0).column->get_data_at(0).to_string(), "value");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(
            std::filesystem::path(wal_path).parent_path().parent_path().parent_path());
}

class LegacyVariantWalProjectionTest : public testing::TestWithParam<bool> {};

namespace {

struct LegacyVariantWalFixture {
    const char* file;
    int first_key;
    const char* note;
    int max_subcolumns;
};

constexpr LegacyVariantWalFixture doris31_wal {"wal_variant_v1_31.wal", 101, "wal31", 0};

void expect_legacy_variant_projection(const std::string& wal_path,
                                      std::span<const LegacyVariantWalFixture> fixtures,
                                      bool expect_v2) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    const auto v2_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    std::vector<ColumnDefinition> variant_projection;
    if (expect_v2) {
        variant_projection.push_back(wal_projection(2, "payload", v2_type));
    }
    WalReader reader(properties, description, nullptr, nullptr, variant_projection);
    ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, wal_path, false));
    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 10);
    if (expect_v2) {
        EXPECT_TRUE(schema[2].type->equals(*v2_type));
    } else {
        const auto type = remove_nullable(schema[2].type);
        EXPECT_EQ(assert_cast<const DataTypeVariant&>(*type).variant_max_subcolumns_count(),
                  fixtures.front().max_subcolumns);
    }
    std::vector<ColumnDefinition> projected {schema[7], schema[2], schema[3]};
    projected[0].name = "tail";
    projected[1].name = "payload";
    projected[2].name = "note";
    auto mapper = reader.create_column_mapper({});
    ASSERT_TRUE(mapper->create_mapping(projected, {}, schema).ok());
    ASSERT_EQ(mapper->mappings().size(), 3);
    EXPECT_EQ(mapper->mappings()[0].file_local_id, 7);
    EXPECT_EQ(mapper->mappings()[1].file_local_id, 2);
    EXPECT_EQ(mapper->mappings()[2].file_local_id, 3);
    auto request = std::make_shared<FileScanRequest>();
    ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
    const auto tail = request->local_positions.at(LocalColumnId(7)).value();
    const auto payload = request->local_positions.at(LocalColumnId(2)).value();
    const auto note = request->local_positions.at(LocalColumnId(3)).value();
    ASSERT_TRUE(reader.open(std::move(request)).ok());

    Block output;
    for (const auto& column : projected) {
        output.insert({column.type->create_column(), column.type, column.name});
    }
    const auto value = [&](size_t index, size_t row) {
        const auto& entry = output.get_by_position(index);
        return entry.type->to_string(*entry.column, row);
    };
    for (const auto& fixture : fixtures) {
        SCOPED_TRACE(fixture.file);
        output.clear_column_data();
        size_t rows = 0;
        bool eof = true;
        const auto status = reader.get_block(&output, &rows, &eof);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows, 2);
        EXPECT_FALSE(eof);
        for (size_t row = 0; row < rows; ++row) {
            const auto key = std::to_string(fixture.first_key + row);
            EXPECT_EQ(value(tail, row), key);
            EXPECT_EQ(value(payload, row), "{\"k\":" + key + "}");
            EXPECT_EQ(value(note, row), fixture.note);
        }
        ASSERT_NO_FATAL_FAILURE(expect_current_wire_round_trip(output, payload, expect_v2));
    }
    ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
    ASSERT_TRUE(reader.close().ok());
}

} // namespace

TEST_P(LegacyVariantWalProjectionTest, ReplaysLegacyVariantAcrossProjectedBlocks) {
    const doris::test::ScopedTempDirectory temp_dir("wal_legacy_variant_projection");
    const auto wal_path = temporary_wal_path(temp_dir.path());
    const std::array fixtures {
            LegacyVariantWalFixture {"wal_variant_v1_40.wal", 91, "wal40", 2048},
            LegacyVariantWalFixture {"wal_variant_v1_legacy.wal", 51, "kill_window4", 2048},
            doris31_wal,
    };
    constexpr auto ids = "0,1,2,3,4,5,6,7,8,9";
    WalWriter writer(wal_path);
    ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
    ASSERT_TRUE(writer.append_header(ids).ok());

    // Keep original PBlocks from #71029, including their execution versions.
    for (const auto& sample : fixtures) {
        const auto* file = sample.file;
        SCOPED_TRACE(file);
        const auto fixture = std::filesystem::path("be/test/format/wal/test_data") / file;
        const auto staged = std::filesystem::path(wal_path).parent_path() / file;
        std::filesystem::copy_file(fixture, staged);
        WalFileReader legacy(staged.string());
        ASSERT_TRUE(legacy.init().ok());
        uint32_t version = 0;
        std::string column_ids;
        ASSERT_TRUE(legacy.read_header(version, column_ids).ok());
        ASSERT_EQ(column_ids, ids);
        PBlock block;
        ASSERT_TRUE(legacy.read_block(block).ok());
        ASSERT_TRUE(writer.append_blocks({&block}).ok());
        ASSERT_TRUE(legacy.finalize().ok());
    }
    ASSERT_TRUE(writer.finalize().ok());

    ASSERT_NO_FATAL_FAILURE(expect_legacy_variant_projection(wal_path, fixtures, GetParam()));
}

TEST_P(LegacyVariantWalProjectionTest, ReadsDoris31WalWithItsOwnSchema) {
    const test::ScopedTempDirectory temp_dir("wal_doris31_schema");
    const auto wal_path = temporary_wal_path(temp_dir.path());
    const auto fixture = std::filesystem::path("be/test/format/wal/test_data") / doris31_wal.file;
    // Keep the real WAL header as well as the PBlock used for schema discovery.
    std::filesystem::copy_file(fixture, wal_path);
    const std::array fixtures {doris31_wal};
    ASSERT_NO_FATAL_FAILURE(expect_legacy_variant_projection(wal_path, fixtures, GetParam()));
}

TEST_P(LegacyVariantWalProjectionTest, ReplaysNullableLegacyVariantBoundaryBlocks) {
    const bool expect_v2 = GetParam();
    const auto int_type = make_nullable(std::make_shared<DataTypeInt64>());
    for (bool with_doc : {false, true}) {
        SCOPED_TRACE(with_doc);
        DataTypePtr variant_type =
                expect_v2 ? DataTypePtr(std::make_shared<DataTypeVariantV2>())
                          : DataTypePtr(std::make_shared<DataTypeVariant>(0, with_doc));
        variant_type = make_nullable(variant_type);
        const std::vector<ColumnDefinition> projected {
                wal_projection(9, "tail", int_type),
                wal_projection(7, "payload", variant_type),
                wal_projection(2, "head", int_type),
        };
        const test::ScopedTempDirectory temp_dir("wal_variant_boundary");
        const auto path = temporary_wal_path(temp_dir.path());
        auto wire = legacy_variant_boundary_block(with_doc);
        {
            WalWriter writer(path);
            ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
            ASSERT_TRUE(writer.append_header("2,7,9").ok());
            ASSERT_TRUE(writer.append_blocks({&wire}).ok());
            ASSERT_TRUE(writer.finalize().ok());
        }

        std::shared_ptr<io::FileSystemProperties> properties;
        std::unique_ptr<io::FileDescription> description;
        WalReader reader(properties, description, nullptr, nullptr, projected);
        ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));
        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader.get_schema(&schema).ok());
        auto mapper = reader.create_column_mapper({});
        ASSERT_TRUE(mapper->create_mapping(projected, {}, schema).ok());
        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
        const auto head = request->local_positions.at(LocalColumnId(0)).value();
        const auto payload = request->local_positions.at(LocalColumnId(1)).value();
        const auto tail = request->local_positions.at(LocalColumnId(2)).value();
        ASSERT_TRUE(reader.open(std::move(request)).ok());

        Block output;
        for (const auto& column : projected) {
            output.insert({column.type->create_column(), column.type, column.name});
        }
        size_t rows = 0;
        bool eof = true;
        const auto read = reader.get_block(&output, &rows, &eof);
        ASSERT_TRUE(read.ok()) << read;
        ASSERT_EQ(rows, with_doc ? 3 : 1);
        EXPECT_FALSE(eof);
        const auto* nullable =
                check_and_get_column<ColumnNullable>(*output.get_by_position(payload).column);
        ASSERT_NE(nullable, nullptr);
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_EQ(int_type->to_string(*output.get_by_position(head).column, row),
                      std::to_string(11 + row));
            EXPECT_EQ(int_type->to_string(*output.get_by_position(tail).column, row),
                      std::to_string(101 + row));
            EXPECT_EQ(nullable->is_null_at(row), with_doc && row == 1);
        }
        const size_t empty_row = with_doc ? 2 : 0;
        EXPECT_EQ(variant_type->to_string(*nullable, empty_row), "{}");
        if (expect_v2) {
            const auto* variant =
                    check_and_get_column<ColumnVariantV2>(nullable->get_nested_column());
            ASSERT_NE(variant, nullptr);
            const auto values = variant->read_view();
            ASSERT_EQ(values.value_at(empty_row).basic_type(), VariantBasicType::OBJECT);
            EXPECT_EQ(values.value_at(empty_row).num_elements(), 0);
            if (with_doc) {
                VariantRef value;
                ASSERT_TRUE(values.value_at(0).object_find(StringRef("d", 1), &value));
                EXPECT_EQ(value.get_int(), 20);
            }
        } else {
            const auto* variant =
                    check_and_get_column<ColumnVariant>(nullable->get_nested_column());
            ASSERT_NE(variant, nullptr);
            EXPECT_EQ(variant->enable_doc_mode(), with_doc);
            if (with_doc) {
                EXPECT_EQ(variant_type->to_string(*nullable, 0), R"({"d":20})");
            }
        }
        ASSERT_NO_FATAL_FAILURE(
                expect_current_wire_round_trip(output, payload, expect_v2, with_doc ? "d" : ""));
        ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
        ASSERT_TRUE(reader.close().ok());
    }
}

INSTANTIATE_TEST_SUITE_P(OutputModes, LegacyVariantWalProjectionTest, testing::Bool());

TEST(WalReaderV2Test, ReplaysLegacyDottedPathsWithDifferentProjections) {
    const auto int_type = make_nullable(std::make_shared<DataTypeInt64>());
    const auto variant_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    // Keep the legacy PBlocks intact and append a block emitted by this branch's V2 writer.
    // Different IDs expose payload replay using a stale block or physical position.
    constexpr const char* current_payload = R"({"a":{"b":17},"a.b":19})";
    Block current;
    auto head_value = int_type->create_column();
    head_value->insert(Field::create_field<TYPE_BIGINT>(101));
    current.insert({std::move(head_value), int_type, "head"});
    auto value = variant_type->create_column();
    auto json = Slice(current_payload, std::strlen(current_payload));
    DataTypeSerDe::FormatOptions options;
    ASSERT_TRUE(
            variant_type->get_serde()->deserialize_one_cell_from_json(*value, json, options).ok());
    current.insert({std::move(value), variant_type, "payload"});
    auto tail_value = int_type->create_column();
    tail_value->insert(Field::create_field<TYPE_BIGINT>(201));
    current.insert({std::move(tail_value), int_type, "tail"});
    auto current_wire = serialize_block(current);
    ASSERT_EQ(current_wire.be_exec_version(), BeExecVersionManager::get_newest_version());
    ASSERT_TRUE(current_wire.column_metas(1).variant_is_v2());

    const auto tail = wal_projection(9, "tail", int_type);
    const std::array<std::vector<ColumnDefinition>, 3> projections {
            {{tail, wal_projection(7, "payload", variant_type),
              wal_projection(2, "head", int_type)},
             {tail},
             {}}};

    for (bool with_doc : {false, true}) {
        SCOPED_TRACE(with_doc);
        const test::ScopedTempDirectory temp_dir("wal_legacy_dotted_paths");
        const auto path = temporary_wal_path(temp_dir.path());
        auto single = test::legacy_variant_dotted_path_block(with_doc, false);
        auto shared = test::legacy_variant_dotted_path_block(with_doc, true);
        {
            WalWriter writer(path);
            ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
            ASSERT_TRUE(writer.append_header("2,7,9").ok());
            ASSERT_TRUE(writer.append_blocks({&single, &shared, &current_wire}).ok());
            ASSERT_TRUE(writer.finalize().ok());
        }

        for (const auto& projected : projections) {
            SCOPED_TRACE(projected.size());
            std::shared_ptr<io::FileSystemProperties> properties;
            std::unique_ptr<io::FileDescription> description;
            WalReader reader(properties, description, nullptr, nullptr, projected);
            ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));
            std::vector<ColumnDefinition> schema;
            ASSERT_TRUE(reader.get_schema(&schema).ok());
            auto mapper = reader.create_column_mapper({});
            ASSERT_TRUE(mapper->create_mapping(projected, {}, schema).ok());
            auto request = std::make_shared<FileScanRequest>();
            ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
            const auto positions = request->local_positions;
            ASSERT_EQ(positions.size(), projected.size());
            if (!projected.empty()) {
                EXPECT_EQ(positions.at(LocalColumnId(2)).value(), 0);
            }
            ASSERT_TRUE(reader.open(std::move(request)).ok());

            Block output;
            for (const auto& definition : projected) {
                output.insert({definition.type->create_column(), definition.type, definition.name});
            }
            const std::array<std::array<const char*, 3>, 3> expected_rows {{
                    {"100", R"({"a":{"b":7}})", "200"},
                    {"100", R"({"a":{"b":1,"c":2}})", "200"},
                    {"101", current_payload, "201"},
            }};
            for (const auto& expected : expected_rows) {
                output.clear_column_data();
                size_t rows = 0;
                bool eof = true;
                const auto status = reader.get_block(&output, &rows, &eof);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(rows, 1);
                EXPECT_FALSE(eof);
                ASSERT_EQ(output.columns(), projected.size());
                for (const auto& [local_id, position] : positions) {
                    const auto& column = output.get_by_position(position.value());
                    EXPECT_EQ(column.type->to_string(*column.column, 0),
                              expected.at(local_id.value()));
                }
            }
            ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
            ASSERT_TRUE(reader.close().ok());
        }
    }
}

TEST(WalReaderV2Test, ReadsHeaderOnlyVariantWal) {
    const test::ScopedTempDirectory temp_dir("wal_variant_header_only");
    const auto path = temporary_wal_path(temp_dir.path());
    {
        WalWriter writer(path);
        ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
        ASSERT_TRUE(writer.append_header("2,7").ok());
        ASSERT_TRUE(writer.finalize().ok());
    }

    const auto v2_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    const std::vector<ColumnDefinition> projected {wal_projection(7, "payload", v2_type)};
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, projected);
    ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));
    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 1);
    EXPECT_EQ(schema[0].local_id, 1);
    EXPECT_EQ(schema[0].get_identifier_field_id(), 7);
    EXPECT_TRUE(schema[0].type->equals(*v2_type));
    auto mapper = reader.create_column_mapper({});
    ASSERT_TRUE(mapper->create_mapping(projected, {}, schema).ok());
    auto request = std::make_shared<FileScanRequest>();
    ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
    ASSERT_TRUE(reader.open(std::move(request)).ok());

    Block output({{v2_type->create_column(), v2_type, "payload"}});
    ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
    EXPECT_TRUE(output.get_by_position(0).type->equals(*v2_type));
    ASSERT_TRUE(reader.close().ok());
}

TEST(WalReaderV2Test, ReplaysDoris40WalIntoV2Projection) {
    const doris::test::ScopedTempDirectory temp_dir("wal_legacy_v2_projection");
    const auto path = temporary_wal_path(temp_dir.path());
    std::filesystem::copy_file("be/test/format/wal/test_data/wal_variant_v1_40_rich.wal", path);

    const auto v2_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    ColumnDefinition payload;
    payload.identifier = Field::create_field<TYPE_INT>(1);
    payload.name = "payload";
    payload.type = v2_type;
    const std::vector<ColumnDefinition> projected {payload};

    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, projected);
    ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));
    std::vector<ColumnDefinition> file_schema;
    ASSERT_TRUE(reader.get_schema(&file_schema).ok());
    auto mapper = reader.create_column_mapper({});
    ASSERT_TRUE(mapper->create_mapping(projected, {}, file_schema).ok());
    auto request = std::make_shared<FileScanRequest>();
    ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
    ASSERT_TRUE(reader.open(std::move(request)).ok());

    Block output({{v2_type->create_column(), v2_type, payload.name}});
    size_t rows = 0;
    bool eof = true;
    const auto status = reader.get_block(&output, &rows, &eof);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows, 4);
    EXPECT_FALSE(eof);
    ASSERT_EQ(mapper->mappings().size(), 1);
    const auto& file_type = mapper->mappings().front().file_type;
    EXPECT_TRUE(v2_type->equals(*file_type)) << file_type->get_name();
    const auto& nullable = assert_cast<const ColumnNullable&>(*output.get_by_position(0).column);
    const auto* variant = check_and_get_column<ColumnVariantV2>(nullable.get_nested_column());
    ASSERT_NE(variant, nullptr) << nullable.get_nested_column().get_name();
    const auto values = variant->read_view();
    auto first = values.value_at(0);
    VariantRef deep;
    ASSERT_TRUE(first.object_find(StringRef("deep", 4), &deep));
    VariantRef rare;
    ASSERT_TRUE(deep.object_find(StringRef("rare", 4), &rare));
    EXPECT_EQ(rare.get_string().to_string_view(), "w11");
    VariantRef other;
    ASSERT_TRUE(values.value_at(1).object_find(StringRef("other", 5), &other));
    EXPECT_EQ(other.primitive_id(), VariantPrimitiveId::TRUE_VALUE);
    EXPECT_FALSE(nullable.is_null_at(2));
    EXPECT_TRUE(values.value_at(2).is_null());
    EXPECT_EQ(values.value_at(3).basic_type(), VariantBasicType::OBJECT);
    EXPECT_EQ(v2_type->to_string(nullable, 3), "{}");
    ASSERT_NO_FATAL_FAILURE(expect_current_wire_round_trip(output, 0, true));
    ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
}

TEST(WalReaderV2Test, MaterializationTransfersColumnOwnership) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, {});
    reader._request = std::make_shared<FileScanRequest>();
    reader._request->local_positions.emplace(LocalColumnId(0), LocalIndex(0));

    const auto type = std::make_shared<DataTypeString>();
    auto source_column = ColumnString::create();
    source_column->insert_data("payload", 7);
    const auto* original = source_column.get();
    Block source({{std::move(source_column), type, "value"}});
    Block output({{type->create_column(), type, "value"}});

    ASSERT_TRUE(reader._materialize_requested_columns(&source, &output).ok());
    EXPECT_FALSE(static_cast<bool>(source.get_by_position(0).column));
    EXPECT_EQ(output.get_by_position(0).column.get(), original);
}

TEST(WalReaderV2Test, ReadsHeaderOnlyComplexTypesWal) {
    const test::ScopedTempDirectory temp_dir("wal_complex_header_only");
    const auto path = temporary_wal_path(temp_dir.path());
    {
        WalWriter writer(path);
        ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
        ASSERT_TRUE(writer.append_header("1,2,3,4,5,6,7,8,9,10,11,12,1000").ok());
        ASSERT_TRUE(writer.finalize().ok());
    }

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int = make_nullable(int_type);
    const auto nullable_string = make_nullable(std::make_shared<DataTypeString>());
    const auto nullable_array = make_nullable(std::make_shared<DataTypeArray>(nullable_string));
    const auto non_null_array = std::make_shared<DataTypeArray>(int_type);
    const auto nested_int_array = make_nullable(std::make_shared<DataTypeArray>(nullable_int));
    const auto map_of_array =
            make_nullable(std::make_shared<DataTypeMap>(nullable_string, nested_int_array));
    const auto struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {nullable_int, nullable_array}, Strings {"id", "tags"}));

    auto make_projected = [&](int32_t uid, const char* name, const DataTypePtr& type,
                              const std::vector<TColumnAccessPath>& access_paths = {}) {
        auto column = wal_projection(uid, name, type);
        EXPECT_TRUE(
                AccessPathParser::build_nested_children(&column, access_paths, nullptr, true).ok());
        return column;
    };

    // Full complex projections built through AccessPathParser (matching FileScannerV2).
    {
        const std::vector<ColumnDefinition> projected {
                make_projected(2, "note", nullable_string),
                make_projected(1000, "child_order_ids", nullable_array),
                make_projected(5, "dense_ids", non_null_array),
                make_projected(7, "attrs", map_of_array),
                make_projected(9, "record", struct_type),
        };
        std::shared_ptr<io::FileSystemProperties> properties;
        std::unique_ptr<io::FileDescription> description;
        WalReader reader(properties, description, nullptr, nullptr, projected);
        ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));

        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader.get_schema(&schema).ok());
        ASSERT_EQ(schema.size(), projected.size());
        EXPECT_EQ(schema[4].local_id, 12);
        EXPECT_EQ(schema[4].get_identifier_field_id(), 1000);
        ASSERT_EQ(schema[4].children.size(), 1);
        EXPECT_EQ(schema[4].children[0].local_id, 0);

        auto mapper = reader.create_column_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        const auto map_st = mapper->create_mapping(projected, {}, schema);
        ASSERT_TRUE(map_st.ok()) << map_st;
        ASSERT_EQ(mapper->mappings().size(), projected.size());
        EXPECT_EQ(mapper->mappings()[1].file_local_id, 12);
        EXPECT_TRUE(mapper->mappings()[1].is_trivial);
        ASSERT_EQ(mapper->mappings()[1].child_mappings.size(), 1);
        EXPECT_EQ(mapper->mappings()[1].child_mappings[0].file_local_id, 0);
        EXPECT_TRUE(mapper->mappings()[3].is_trivial);
        ASSERT_EQ(mapper->mappings()[3].child_mappings.size(), 2);
        EXPECT_EQ(mapper->mappings()[3].child_mappings[0].file_local_id, 0);
        EXPECT_EQ(mapper->mappings()[3].child_mappings[1].file_local_id, 1);
        EXPECT_TRUE(mapper->mappings()[4].is_trivial);
        ASSERT_EQ(mapper->mappings()[4].child_mappings.size(), 2);
        EXPECT_EQ(mapper->mappings()[4].child_mappings[0].file_local_id, 0);
        EXPECT_EQ(mapper->mappings()[4].child_mappings[1].file_local_id, 1);

        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
        ASSERT_TRUE(reader.open(std::move(request)).ok());

        Block output;
        for (const auto& column : projected) {
            output.insert({column.type->create_column(), column.type, column.name});
        }
        for (int attempt = 0; attempt < 2; ++attempt) {
            ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
        }
        ASSERT_TRUE(reader.close().ok());
    }

    // Partial STRUCT access-path projection must still pass full file-schema child validation.
    {
        TColumnAccessPath struct_tags_path;
        struct_tags_path.__set_type(TAccessPathType::DATA);
        TDataAccessPath data_path;
        data_path.__set_path({"record", "tags"});
        struct_tags_path.__set_data_access_path(data_path);

        const std::vector<ColumnDefinition> projected {
                make_projected(9, "record", struct_type, {struct_tags_path}),
        };
        ASSERT_EQ(projected[0].children.size(), 1);

        std::shared_ptr<io::FileSystemProperties> properties;
        std::unique_ptr<io::FileDescription> description;
        WalReader reader(properties, description, nullptr, nullptr, projected);
        ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));

        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader.get_schema(&schema).ok());
        ASSERT_EQ(schema.size(), 1);
        ASSERT_EQ(schema[0].children.size(), 2);

        auto mapper = reader.create_column_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        const auto map_st = mapper->create_mapping(projected, {}, schema);
        ASSERT_TRUE(map_st.ok()) << map_st;
        ASSERT_EQ(mapper->mappings()[0].child_mappings.size(), 1);
        EXPECT_EQ(mapper->mappings()[0].child_mappings[0].file_local_id, 1);

        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
        ASSERT_TRUE(reader.open(std::move(request)).ok());

        Block output({{struct_type->create_column(), struct_type, "record"}});
        ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
        ASSERT_TRUE(reader.close().ok());
    }

    // Missing UID in header must still fail mapping on a header-only WAL.
    {
        const std::vector<ColumnDefinition> projected {
                make_projected(9999, "missing_array", nullable_array),
        };
        std::shared_ptr<io::FileSystemProperties> properties;
        std::unique_ptr<io::FileDescription> description;
        WalReader reader(properties, description, nullptr, nullptr, projected);
        ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));

        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader.get_schema(&schema).ok());
        EXPECT_TRUE(schema.empty());
        auto mapper = reader.create_column_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        const auto map_st = mapper->create_mapping(projected, {}, schema);
        EXPECT_FALSE(map_st.ok());
        EXPECT_NE(map_st.to_string().find("WAL does not contain column unique id 9999"),
                  std::string::npos)
                << map_st;
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST(WalReaderV2Test, ReadsHeaderOnlySchemaChangeDuplicateIdsComplexWal) {
    const test::ScopedTempDirectory temp_dir("wal_complex_dup_ids_header_only");
    const auto path = temporary_wal_path(temp_dir.path());
    {
        WalWriter writer(path);
        ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
        ASSERT_TRUE(writer.append_header("15,15,17").ok());
        ASSERT_TRUE(writer.finalize().ok());
    }

    const auto nullable_string = make_nullable(std::make_shared<DataTypeString>());
    const auto nullable_array = make_nullable(std::make_shared<DataTypeArray>(nullable_string));
    auto projected_col = wal_projection(15, "arr", nullable_array);
    ASSERT_TRUE(AccessPathParser::build_nested_children(
                        &projected_col, std::vector<TColumnAccessPath> {}, nullptr, true)
                        .ok());
    const std::vector<ColumnDefinition> projected {projected_col};

    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, projected);
    ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));

    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(schema[0].local_id, 0);
    EXPECT_EQ(schema[1].local_id, 1);

    auto mapper = reader.create_column_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping(projected, {}, schema).ok());
    EXPECT_EQ(mapper->mappings()[0].file_local_id, 0);

    auto request = std::make_shared<FileScanRequest>();
    ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
    ASSERT_TRUE(reader.open(std::move(request)).ok());
    Block output({{nullable_array->create_column(), nullable_array, "arr"}});
    ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
    ASSERT_TRUE(reader.close().ok());
}

TEST(WalReaderV2Test, ReadsTruncatedFirstBlockComplexWalAsEof) {
    const auto nullable_string = make_nullable(std::make_shared<DataTypeString>());
    const auto nullable_array = make_nullable(std::make_shared<DataTypeArray>(nullable_string));
    auto projected_col = wal_projection(1000, "child_order_ids", nullable_array);
    ASSERT_TRUE(AccessPathParser::build_nested_children(
                        &projected_col, std::vector<TColumnAccessPath> {}, nullptr, true)
                        .ok());
    const std::vector<ColumnDefinition> projected {projected_col};

    const std::array<std::string, 2> trailing_payloads = {
            std::string(1, '\x05'),
            []() {
                std::string bytes(WalWriter::LENGTH_SIZE + 20, '\x2a');
                encode_fixed64_le(reinterpret_cast<uint8_t*>(bytes.data()), 64);
                return bytes;
            }(),
    };

    for (size_t idx = 0; idx < trailing_payloads.size(); ++idx) {
        SCOPED_TRACE(idx);
        const test::ScopedTempDirectory temp_dir("wal_truncated_first_block");
        const auto path = temporary_wal_path(temp_dir.path());
        {
            WalWriter writer(path);
            ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
            ASSERT_TRUE(writer.append_header("1,1000").ok());
            ASSERT_TRUE(writer.finalize().ok());
        }
        {
            std::ofstream out(path, std::ios::binary | std::ios::app);
            ASSERT_TRUE(out.is_open());
            out.write(trailing_payloads[idx].data(),
                      static_cast<std::streamsize>(trailing_payloads[idx].size()));
            ASSERT_TRUE(out.good());
        }

        std::shared_ptr<io::FileSystemProperties> properties;
        std::unique_ptr<io::FileDescription> description;
        WalReader reader(properties, description, nullptr, nullptr, projected);
        ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));

        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader.get_schema(&schema).ok());
        auto mapper = reader.create_column_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        ASSERT_TRUE(mapper->create_mapping(projected, {}, schema).ok());
        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
        ASSERT_TRUE(reader.open(std::move(request)).ok());

        Block output({{nullable_array->create_column(), nullable_array, "child_order_ids"}});
        for (int attempt = 0; attempt < 2; ++attempt) {
            ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
        }
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST(WalReaderV2Test, MapsNestedComplexColumnsInNonEmptyWalByFieldId) {
    const test::ScopedTempDirectory temp_dir("wal_non_empty_complex_field_id");
    const auto path = temporary_wal_path(temp_dir.path());
    const auto nullable_int = make_nullable(std::make_shared<DataTypeInt32>());
    const auto nullable_string = make_nullable(std::make_shared<DataTypeString>());
    const auto nullable_array = make_nullable(std::make_shared<DataTypeArray>(nullable_string));
    const auto struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {nullable_int, nullable_string}, Strings {"id", "label"}));

    Block source;
    {
        auto array_col = nullable_array->create_column();
        Array row0;
        row0.push_back(Field::create_field<TYPE_STRING>("a"));
        row0.push_back(Field::create_field<TYPE_STRING>("b"));
        array_col->insert(Field::create_field<TYPE_ARRAY>(row0));
        array_col->insert(Field::create_field<TYPE_ARRAY>(Array {}));
        source.insert({std::move(array_col), nullable_array, "child_order_ids"});

        auto struct_col = struct_type->create_column();
        Struct s0;
        s0.push_back(Field::create_field<TYPE_INT>(42));
        s0.push_back(Field::create_field<TYPE_STRING>("hello"));
        struct_col->insert(Field::create_field<TYPE_STRUCT>(s0));
        Struct s1;
        s1.push_back(Field::create_field<TYPE_INT>(7));
        s1.push_back(Field::create_field<TYPE_STRING>("world"));
        struct_col->insert(Field::create_field<TYPE_STRUCT>(s1));
        source.insert({std::move(struct_col), struct_type, "record"});
    }
    auto pblock = serialize_block(source);
    {
        WalWriter writer(path);
        ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
        ASSERT_TRUE(writer.append_header("10,20").ok());
        ASSERT_TRUE(writer.append_blocks({&pblock}).ok());
        ASSERT_TRUE(writer.finalize().ok());
    }

    auto arr_proj = wal_projection(10, "child_order_ids", nullable_array);
    auto struct_proj = wal_projection(20, "record", struct_type);
    ASSERT_TRUE(AccessPathParser::build_nested_children(
                        &arr_proj, std::vector<TColumnAccessPath> {}, nullptr, true)
                        .ok());
    ASSERT_TRUE(AccessPathParser::build_nested_children(
                        &struct_proj, std::vector<TColumnAccessPath> {}, nullptr, true)
                        .ok());
    const std::vector<ColumnDefinition> projected {arr_proj, struct_proj};

    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    WalReader reader(properties, description, nullptr, nullptr, projected);
    ASSERT_NO_FATAL_FAILURE(initialize_wal_reader(&reader, path, false));

    std::vector<ColumnDefinition> schema;
    ASSERT_TRUE(reader.get_schema(&schema).ok());
    auto mapper = reader.create_column_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    const auto map_st = mapper->create_mapping(projected, {}, schema);
    ASSERT_TRUE(map_st.ok()) << map_st;
    ASSERT_EQ(mapper->mappings().size(), 2);
    EXPECT_TRUE(mapper->mappings()[0].is_trivial);
    EXPECT_TRUE(mapper->mappings()[1].is_trivial);
    ASSERT_EQ(mapper->mappings()[1].child_mappings.size(), 2);
    EXPECT_EQ(mapper->mappings()[1].child_mappings[0].file_local_id, 0);
    EXPECT_EQ(mapper->mappings()[1].child_mappings[1].file_local_id, 1);

    auto request = std::make_shared<FileScanRequest>();
    ASSERT_TRUE(mapper->create_scan_request({}, projected, request.get()).ok());
    const auto arr_pos = request->local_positions.at(LocalColumnId(0)).value();
    const auto struct_pos = request->local_positions.at(LocalColumnId(1)).value();
    ASSERT_TRUE(reader.open(std::move(request)).ok());

    Block output({
            {nullable_array->create_column(), nullable_array, "child_order_ids"},
            {struct_type->create_column(), struct_type, "record"},
    });
    size_t rows = 0;
    bool eof = true;
    const auto read_st = reader.get_block(&output, &rows, &eof);
    ASSERT_TRUE(read_st.ok()) << read_st;
    ASSERT_EQ(rows, 2);
    EXPECT_FALSE(eof);
    EXPECT_EQ(nullable_array->to_string(*output.get_by_position(arr_pos).column, 0),
              R"(["a", "b"])");
    EXPECT_EQ(nullable_array->to_string(*output.get_by_position(arr_pos).column, 1), "[]");
    EXPECT_EQ(struct_type->to_string(*output.get_by_position(struct_pos).column, 0),
              R"({"id":42, "label":"hello"})");
    EXPECT_EQ(struct_type->to_string(*output.get_by_position(struct_pos).column, 1),
              R"({"id":7, "label":"world"})");
    ASSERT_NO_FATAL_FAILURE(expect_wal_eof(&reader, &output));
    ASSERT_TRUE(reader.close().ok());
}

} // namespace doris::format::wal
