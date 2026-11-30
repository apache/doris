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

#include <array>
#include <memory>
#include <string>

#include "agent/be_exec_version_manager.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant_v2.h"
#include "testutil/variant_v1_wire_test_util.h"
#include "util/jsonb_writer.h"
#include "util/unaligned.h"

namespace doris {
namespace {

PBlock serialize_block(const Block& block, segment_v2::CompressionTypePB compression) {
    PBlock wire;
    size_t uncompressed_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compression_time = 0;
    EXPECT_TRUE(block.serialize(BeExecVersionManager::get_newest_version(), &wire,
                                &uncompressed_bytes, &compressed_bytes, &compression_time,
                                compression)
                        .ok());
    return wire;
}

Block variant_block(bool nullable) {
    auto numbers = ColumnInt32::create();
    numbers->insert_value(42);
    numbers->insert_value(7);
    ColumnPtr column = ColumnVariantV2::create_typed(make_nullable(std::move(numbers)),
                                                     std::make_shared<DataTypeInt32>());
    DataTypePtr type = std::make_shared<DataTypeVariantV2>();
    if (nullable) {
        column = make_nullable(column);
        type = make_nullable(type);
    }
    return Block({{std::move(column), type, "v"}});
}

Status deserialize_block(const PBlock& wire, Block& block) {
    size_t uncompressed_bytes = 0;
    int64_t decompression_time = 0;
    return block.deserialize(wire, &uncompressed_bytes, &decompression_time);
}

PBlock variant_with_sentinels(std::string_view body, uint32_t rows, bool with_doc,
                              std::string_view outer_nulls = {}) {
    const DataTypeInt64 bigint;
    auto head = ColumnInt64::create();
    auto tail = ColumnInt64::create();
    for (uint32_t row = 0; row < rows; ++row) {
        head->insert_value(100 + row);
        tail->insert_value(200 + row);
    }
    constexpr int version = 13;
    const auto nullable_size = outer_nulls.empty() ? 0 : sizeof(bool) + 2 * sizeof(size_t) + rows;
    std::string bytes(bigint.get_uncompressed_serialized_bytes(*head, version) + nullable_size +
                              body.size() +
                              bigint.get_uncompressed_serialized_bytes(*tail, version),
                      '\0');
    char* cursor = bigint.serialize(*head, bytes.data(), version);
    if (!outer_nulls.empty()) {
        const IColumn* row_shape = head.get();
        size_t saved_rows = 0;
        cursor = serialize_const_flag_and_row_num(&row_shape, cursor, &saved_rows);
        std::memcpy(cursor, outer_nulls.data(), saved_rows);
        cursor += saved_rows;
    }
    std::memcpy(cursor, body.data(), body.size());
    cursor += body.size();
    cursor = bigint.serialize(*tail, cursor, version);

    PBlock wire;
    wire.set_be_exec_version(version);
    bigint.to_pb_column_meta(wire.add_column_metas());
    auto* variant = wire.add_column_metas();
    variant->set_type(PGenericType::VARIANT);
    variant->set_is_nullable(!outer_nulls.empty());
    if (with_doc) {
        variant->set_variant_enable_doc_mode(false);
    }
    bigint.to_pb_column_meta(wire.add_column_metas());
    wire.set_column_values(bytes.data(), cursor - bytes.data());
    return wire;
}

Status decode_as_variant_v2(const PBlock& wire, Block& block) {
    size_t bytes = 0;
    int64_t time = 0;
    return block.deserialize(wire, &bytes, &time);
}

ColumnPtr strings(std::initializer_list<std::string_view> values) {
    auto column = ColumnString::create();
    for (const auto value : values) {
        column->insert_data(value.data(), value.size());
    }
    return column->get_ptr();
}

const ColumnVariantV2& variant_at(const Block& block) {
    const auto& column = *block.get_by_position(1).column;
    const auto* nullable = check_and_get_column<ColumnNullable>(column);
    return assert_cast<const ColumnVariantV2&>(nullable ? nullable->get_nested_column() : column);
}

} // namespace

TEST(BlockVariantWireFormatTest, ReadsPreDocValueVariantInsideStruct) {
    constexpr int version = 8;
    auto variant = std::make_shared<DataTypeVariantV2>();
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
    const auto status = deserialize_block(wire, result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(result.rows(), 2);
    const auto& decoded = assert_cast<const ColumnStruct&>(*result.get_by_position(0).column);
    EXPECT_EQ(variant->to_string(decoded.get_column(0), 0), "{}");
    EXPECT_EQ(variant->to_string(decoded.get_column(0), 1), "{}");
    EXPECT_EQ(number->to_string(decoded.get_column(1), 0), "42");
    EXPECT_EQ(number->to_string(decoded.get_column(1), 1), "7");
}

TEST(BlockVariantWireFormatTest, RoundTripsVariantV2) {
    for (bool nullable : {false, true}) {
        const Block source = variant_block(nullable);
        for (auto compression : {segment_v2::NO_COMPRESSION, segment_v2::SNAPPY}) {
            PBlock wire = serialize_block(source, compression);
            ASSERT_TRUE(wire.column_metas(0).variant_is_v2());
            Block decoded;
            ASSERT_TRUE(deserialize_block(wire, decoded).ok());
            ASSERT_EQ(decoded.rows(), source.rows());
            for (size_t row = 0; row < source.rows(); ++row) {
                EXPECT_EQ(decoded.get_by_position(0).column->compare_at(
                                  row, row, *source.get_by_position(0).column, 1),
                          0);
            }
        }
    }
}

TEST(BlockVariantWireFormatTest, RoundTripsVariantV2InsideComplexTypes) {
    const DataTypePtr variant = std::make_shared<DataTypeVariantV2>();
    const DataTypes types = {
            std::make_shared<DataTypeArray>(make_nullable(variant)),
            std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(),
                                          make_nullable(variant)),
            std::make_shared<DataTypeStruct>(DataTypes {variant, std::make_shared<DataTypeInt32>()},
                                             Strings {"v", "n"})};
    for (const auto& type : types) {
        auto column = type->create_column();
        column->insert_default();
        Block source({{std::move(column), type, "nested_v2"}});
        PBlock wire = serialize_block(source, segment_v2::SNAPPY);
        Block decoded;
        ASSERT_TRUE(deserialize_block(wire, decoded).ok());
        ASSERT_EQ(decoded.rows(), 1);
        EXPECT_EQ(decoded.get_by_position(0).column->compare_at(
                          0, 0, *source.get_by_position(0).column, 1),
                  0);
    }
}

TEST(BlockVariantWireFormatTest, ParsesOnlyLegacyStringRootAndPreservesFraming) {
    const auto string_type = std::make_shared<DataTypeString>();
    auto values = strings({R"({"a":1})", "[2,3]", "123", "true", R"("123")", "null", "",
                           "invalid JSON", R"({"hidden":true})", "false"});
    auto root_nulls = ColumnUInt8::create();
    root_nulls->insert_many_defaults(values->size());
    root_nulls->get_data()[8] = 1;
    const ColumnPtr root = ColumnNullable::create(values, std::move(root_nulls));
    const auto map = test::legacy_variant_wire_map(root->size());
    std::string outer_nulls(root->size(), '\0');
    outer_nulls[9] = 1;
    for (bool with_doc : {false, true}) {
        SCOPED_TRACE(with_doc);
        constexpr int version = 13;
        const auto body = test::legacy_variant_wire_body(
                version, root->size(), *map, with_doc ? map.get() : nullptr,
                {{PathInData(), make_nullable(string_type), root}});
        const auto wire = variant_with_sentinels(body, root->size(), with_doc, outer_nulls);
        Block block;
        const auto status = decode_as_variant_v2(wire, block);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(block.rows(), root->size());
        const auto& column = *block.get_by_position(1).column;
        const auto view = variant_at(block).read_view();
        for (size_t row = 0; row < block.rows(); ++row) {
            EXPECT_EQ(block.get_by_position(0).column->get_int(row), 100 + row);
            EXPECT_EQ(block.get_by_position(2).column->get_int(row), 200 + row);
            EXPECT_EQ(column.is_null_at(row), row == 9);
        }
        VariantRef field;
        ASSERT_TRUE(view.value_at(0).object_find(StringRef("a", 1), &field));
        EXPECT_EQ(field.get_int(), 1);
        ASSERT_EQ(view.value_at(1).basic_type(), VariantBasicType::ARRAY);
        EXPECT_EQ(view.value_at(1).array_at(1).get_int(), 3);
        EXPECT_EQ(view.value_at(2).get_int(), 123);
        EXPECT_EQ(view.value_at(3).primitive_id(), VariantPrimitiveId::TRUE_VALUE);
        EXPECT_EQ(view.value_at(4).get_string().to_string_view(), "123");
        EXPECT_TRUE(view.value_at(5).is_null());
        EXPECT_TRUE(view.value_at(6).get_string().empty());
        EXPECT_EQ(view.value_at(7).get_string().to_string_view(), "invalid JSON");
        EXPECT_TRUE(view.value_at(8).is_null());

        for (int round = 0; round < 2; ++round) {
            auto v2_wire = serialize_block(block, segment_v2::NO_COMPRESSION);
            EXPECT_TRUE(v2_wire.column_metas(1).variant_is_v2());
            Block decoded;
            ASSERT_TRUE(decode_as_variant_v2(v2_wire, decoded).ok());
            EXPECT_EQ(variant_at(decoded).read_view().value_at(4).get_string().to_string_view(),
                      "123");
            block.swap(decoded);
        }
    }
}

TEST(BlockVariantWireFormatTest, KeepsTypedJsonbAndNamedLegacyStrings) {
    constexpr int version = 13;
    const auto map = test::legacy_variant_wire_map(1);
    const auto check = [&](std::initializer_list<test::LegacyVariantWirePath> paths,
                           const char* key) {
        const auto body = test::legacy_variant_wire_body(version, 1, *map, nullptr, paths);
        Block decoded;
        ASSERT_TRUE(decode_as_variant_v2(variant_with_sentinels(body, 1, false), decoded).ok());
        const auto view = variant_at(decoded).read_view();
        auto value = view.value_at(0);
        if (key != nullptr) {
            VariantRef field;
            ASSERT_TRUE(value.object_find(StringRef(key, std::strlen(key)), &field));
            value = field;
        }
        EXPECT_EQ(value.get_string().to_string_view(), "123");
    };

    const auto string_type = std::make_shared<DataTypeString>();
    const auto text = strings({"123"});
    check({{PathInData("key"), string_type, text}}, "key");
    check({{PathInData(PathInData::Parts {{"", false, 0}}), string_type, text}}, "");
    check({{PathInData(), string_type, text}, {PathInData("key"), string_type, text}}, "key");

    JsonbWriter writer;
    ASSERT_TRUE(writer.writeStartString());
    ASSERT_TRUE(writer.writeString("123", 3));
    ASSERT_TRUE(writer.writeEndString());
    const std::string_view jsonb(writer.getOutput()->getBuffer(), writer.getOutput()->getSize());
    check({{PathInData(), std::make_shared<DataTypeJsonb>(), strings({jsonb})}}, nullptr);
}

TEST(BlockVariantWireFormatTest, SparseAndDocEntriesDisableRootParsingForWholeColumn) {
    constexpr int version = 13;
    const auto string_type = std::make_shared<DataTypeString>();
    const auto text = strings({"123", "true"});
    const auto empty = test::legacy_variant_wire_map(2);
    const auto sparse = test::legacy_variant_wire_map(2, "s", 7);
    const auto doc = test::legacy_variant_wire_map(2, "d", 9);
    for (const ColumnMap* doc_map : std::array<const ColumnMap*, 2> {nullptr, doc.get()}) {
        const auto body =
                test::legacy_variant_wire_body(version, 2, doc_map != nullptr ? *empty : *sparse,
                                               doc_map, {{PathInData(), string_type, text}});
        Block decoded;
        ASSERT_TRUE(
                decode_as_variant_v2(variant_with_sentinels(body, 2, doc_map != nullptr), decoded)
                        .ok());
        const auto view = variant_at(decoded).read_view();
        VariantRef field;
        const auto key = doc_map != nullptr ? StringRef("d", 1) : StringRef("s", 1);
        ASSERT_TRUE(view.value_at(0).object_find(key, &field));
        EXPECT_EQ(field.get_int(), doc_map != nullptr ? 9 : 7);
        EXPECT_EQ(view.value_at(1).get_string().to_string_view(), "true");
    }
}

TEST(BlockVariantWireFormatTest, DoesNotParseNativeVariantV2Strings) {
    const auto text = strings({"123", "true", "null", R"({"a":1})"});
    auto values =
            ColumnVariantV2::create_typed(make_nullable(text), std::make_shared<DataTypeString>());
    Block source({{std::move(values), std::make_shared<DataTypeVariantV2>(), "v"}});
    const auto wire = serialize_block(source, segment_v2::NO_COMPRESSION);
    ASSERT_TRUE(wire.column_metas(0).variant_is_v2());
    Block decoded;
    size_t bytes = 0;
    int64_t time = 0;
    ASSERT_TRUE(decoded.deserialize(wire, &bytes, &time).ok());
    const auto& variant = assert_cast<const ColumnVariantV2&>(*decoded.get_by_position(0).column);
    for (size_t row = 0; row < text->size(); ++row) {
        const auto value = variant[row];
        EXPECT_EQ(value.get<TYPE_VARIANT>().ref().get_string().to_string_view(),
                  text->get_data_at(row).to_string_view());
    }
}

} // namespace doris
