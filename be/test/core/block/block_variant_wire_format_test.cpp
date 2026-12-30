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
#include <cstring>
#include <memory>
#include <string>
#include <utility>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_variant.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/value/variant/variant_parquet_encoding.h"
#include "exec/common/variant_util.h"
#include "testutil/variant_v1_wire_test_util.h"
#include "util/defer_op.h"
#include "util/json/json_parser.h"
#include "util/jsonb_writer.h"
#include "util/unaligned.h"

namespace doris {
namespace {
PBlock serialize_wire(const Block& block, segment_v2::CompressionTypePB compression,
                      int version = BeExecVersionManager::get_newest_version()) {
    PBlock wire;
    size_t uncompressed = 0;
    size_t compressed = 0;
    int64_t time = 0;
    EXPECT_TRUE(
            block.serialize(version, &wire, &uncompressed, &compressed, &time, compression).ok());
    return wire;
}
Status decode_wire(const PBlock& wire, Block& result) {
    size_t bytes = 0;
    int64_t time = 0;
    return result.deserialize(wire, &bytes, &time);
}

PBlock serialize_block(const Block& block, segment_v2::CompressionTypePB compression) {
    PBlock wire;
    size_t uncompressed = 0;
    size_t compressed = 0;
    int64_t time = 0;
    EXPECT_TRUE(block.serialize(BeExecVersionManager::get_newest_version(), &wire, &uncompressed,
                                &compressed, &time, compression)
                        .ok());
    return wire;
}

Status decode_as_variant_v2(const PBlock& wire, Block& block) {
    size_t bytes = 0;
    int64_t time = 0;
    const DataTypes preferred {nullptr, std::make_shared<DataTypeVariantV2>(), nullptr};
    return block.deserialize(wire, &bytes, &time, preferred);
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

void expect_legacy_doc_map(bool with_tail) {
    constexpr int version = 8;
    constexpr uint32_t rows = 1;
    const auto sparse = test::legacy_variant_wire_map(rows);
    const auto doc = test::legacy_variant_wire_map(rows, "doc", 20);
    const auto body = test::legacy_variant_wire_body(version, rows, *sparse, doc.get());

    PBlock wire;
    const int variant_position = with_tail ? 1 : 0;
    if (with_tail) {
        wire = test::legacy_variant_wire_with_sentinels(body, rows, true, {}, version);
    } else {
        wire.set_be_exec_version(version);
        wire.add_column_metas()->set_type(PGenericType::VARIANT);
        wire.set_column_values(body);
    }
    wire.mutable_column_metas(variant_position)->set_variant_enable_doc_mode(false);

    const auto check_decoded = [&](const Block& block) {
        ASSERT_EQ(block.columns(), wire.column_metas_size());
        ASSERT_EQ(block.rows(), rows);
        const auto& variant = block.get_by_position(variant_position);
        EXPECT_EQ(variant.type->to_string(*variant.column, 0), R"({"doc":20})");
        if (with_tail) {
            EXPECT_EQ(block.get_by_position(0).column->get_int(0), 100);
            const auto& tail = block.get_by_position(2).column;
            ASSERT_EQ(tail->size(), rows);
            EXPECT_EQ(tail->get_int(0), 200);
        }
    };

    for (bool prefer_v2 : {false, true}) {
        SCOPED_TRACE(prefer_v2);
        DataTypes preferred_types;
        if (prefer_v2) {
            preferred_types.resize(wire.column_metas_size());
            preferred_types[variant_position] = std::make_shared<DataTypeVariantV2>();
        }
        Block block;
        size_t bytes = 0;
        int64_t time = 0;
        const auto status = block.deserialize(wire, &bytes, &time, preferred_types);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(dynamic_cast<const DataTypeVariantV2*>(
                          block.get_by_position(variant_position).type.get()) != nullptr,
                  prefer_v2);
        ASSERT_NO_FATAL_FAILURE(check_decoded(block));
    }
}

void expect_dotted_payload(const Block& block, std::string_view expected) {
    ASSERT_EQ(block.columns(), 3);
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(0).column->get_int(0), 100);
    EXPECT_EQ(block.get_by_position(2).column->get_int(0), 200);
    const auto& payload = block.get_by_position(1);
    EXPECT_EQ(payload.type->to_string(*payload.column, 0), expected);
}

void expect_legacy_dotted_wire(bool shared_prefix, std::string_view expected) {
    for (bool with_doc : {false, true}) {
        SCOPED_TRACE(with_doc);
        const auto wire = test::legacy_variant_dotted_path_block(with_doc, shared_prefix);

        Block legacy;
        size_t legacy_bytes = 0;
        int64_t legacy_time = 0;
        const auto legacy_status = legacy.deserialize(wire, &legacy_bytes, &legacy_time);
        ASSERT_TRUE(legacy_status.ok()) << legacy_status;
        ASSERT_NE(dynamic_cast<const DataTypeVariant*>(legacy.get_by_position(1).type.get()),
                  nullptr);
        ASSERT_NO_FATAL_FAILURE(expect_dotted_payload(legacy, expected));

        Block decoded;
        const auto status = decode_as_variant_v2(wire, decoded);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_NO_FATAL_FAILURE(expect_dotted_payload(decoded, expected));

        const auto v2_wire = serialize_block(decoded, segment_v2::NO_COMPRESSION);
        ASSERT_TRUE(v2_wire.column_metas(1).variant_is_v2());
        Block round_trip;
        size_t bytes = 0;
        int64_t time = 0;
        const auto round_trip_status = round_trip.deserialize(v2_wire, &bytes, &time);
        ASSERT_TRUE(round_trip_status.ok()) << round_trip_status;
        ASSERT_NO_FATAL_FAILURE(expect_dotted_payload(round_trip, expected));
    }
}

using LegacyIntEntry = std::pair<std::string_view, int32_t>;

ColumnMap::MutablePtr legacy_int_map(
        std::initializer_list<std::initializer_list<LegacyIntEntry>> rows) {
    auto keys = ColumnString::create();
    auto values = ColumnString::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (const auto& row : rows) {
        for (const auto& [key, value] : row) {
            keys->insert_data(key.data(), key.size());
            char cell[1 + sizeof(value)] {static_cast<char>(FieldType::OLAP_FIELD_TYPE_INT)};
            unaligned_store<int32_t>(cell + 1, value);
            values->insert_data(cell, sizeof(cell));
        }
        offsets->insert_value(keys->size());
    }
    return ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
}

} // namespace

TEST(BlockVariantWireFormatTest, WritesVariantForLegacyExchangeReceiver) {
    auto variant = std::make_shared<DataTypeVariant>();
    auto v = variant->create_column();
    v->insert_many_defaults(2);
    auto tail = ColumnInt64::create();
    tail->insert_value(42);
    tail->insert_value(7);
    Block source({{std::move(v), variant, "v"},
                  {std::move(tail), std::make_shared<DataTypeInt64>(), "tail"}});

    for (int version : {8, 9, 10}) {
        SCOPED_TRACE(version);
        auto wire = serialize_wire(source, segment_v2::NO_COMPRESSION, version);
        EXPECT_EQ(wire.column_metas(0).has_variant_enable_doc_mode(), version >= 10);
        // Old readers always stop after sparse, regardless of the metadata.
        if (version < 10) {
            wire.mutable_column_metas(0)->clear_variant_enable_doc_mode();
        }
        Block result;
        const auto status = decode_wire(wire, result);
        ASSERT_TRUE(status.ok()) << status;
        const auto& decoded = result.get_by_position(1).column;
        ASSERT_EQ(decoded->size(), 2);
        EXPECT_EQ(decoded->get_int(0), 42);
        EXPECT_EQ(decoded->get_int(1), 7);
    }
}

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
    const auto status = decode_wire(wire, result);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(result.rows(), 2);
    const auto& decoded = assert_cast<const ColumnStruct&>(*result.get_by_position(0).column);
    EXPECT_EQ(variant->to_string(decoded.get_column(0), 0), "{}");
    EXPECT_EQ(variant->to_string(decoded.get_column(0), 1), "{}");
    EXPECT_EQ(number->to_string(decoded.get_column(1), 0), "42");
    EXPECT_EQ(number->to_string(decoded.get_column(1), 1), "7");

    const auto forwarded = serialize_wire(result, segment_v2::NO_COMPRESSION, version);
    EXPECT_FALSE(forwarded.column_metas(0).children(0).has_variant_enable_doc_mode());
}

TEST(BlockVariantWireFormatTest, RoundTripsSupportedV1AndV2) {
    for (bool v2 : {false, true}) {
        for (bool doc_mode : {false, true}) {
            for (bool nullable : {false, true}) {
                DataTypePtr type =
                        v2 ? DataTypePtr(std::make_shared<DataTypeVariantV2>(0, doc_mode))
                           : DataTypePtr(std::make_shared<DataTypeVariant>(0, doc_mode));
                if (nullable) {
                    type = make_nullable(type);
                }
                auto column = type->create_column();
                column->insert_default();
                Block source({{std::move(column), type, "v"}});
                for (auto compression : {segment_v2::NO_COMPRESSION, segment_v2::SNAPPY}) {
                    PBlock wire = serialize_wire(source, compression);
                    if (v2) {
                        // V2 has its own marker and does not require a V1 doc-value marker.
                        wire.mutable_column_metas(0)->clear_variant_enable_doc_mode();
                    }
                    Block decoded;
                    ASSERT_TRUE(decode_wire(wire, decoded).ok());
                    ASSERT_EQ(decoded.rows(), source.rows());
                    // 4.1 does not implement compare_at for Variant columns, so compare the
                    // re-serialized payload with the payload that was sent instead.
                    PBlock reserialized = serialize_wire(decoded, compression);
                    EXPECT_EQ(reserialized.column_values(), wire.column_values());
                }
            }
        }
    }
}

TEST(BlockVariantWireFormatTest, ParsesOnlyLegacyStringRootAndPreservesFraming) {
    const auto string_type = std::make_shared<DataTypeString>();
    auto values = strings({R"({"a":1})", "[2,3]", "123", "true", R"("123")", "null", "",
                           "invalid JSON", R"({"hidden":true})", "false", R"("")"});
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
        const auto wire =
                test::legacy_variant_wire_with_sentinels(body, root->size(), with_doc, outer_nulls);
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
        // The native 4.1 encoder maps empty input to an empty object.
        ASSERT_EQ(view.value_at(6).basic_type(), VariantBasicType::OBJECT);
        EXPECT_EQ(view.value_at(6).num_elements(), 0);
        EXPECT_TRUE(view.value_at(10).get_string().empty());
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

TEST(BlockVariantWireFormatTest, RejectsRepeatedLegacyObjectKeys) {
    constexpr int version = 13;
    const auto values = strings({R"({"ok":1})", R"({"a":{"b":5},"a":{"c":6}})"});
    const auto sparse = test::legacy_variant_wire_map(values->size());
    const auto body = test::legacy_variant_wire_body(
            version, values->size(), *sparse, nullptr,
            {{PathInData(), std::make_shared<DataTypeString>(), values}});
    const bool saved = config::variant_enable_duplicate_json_path_check;
    Defer restore([saved]() { config::variant_enable_duplicate_json_path_check = saved; });
    for (bool keep_first : {false, true}) {
        SCOPED_TRACE(keep_first);
        config::variant_enable_duplicate_json_path_check = keep_first;
        Block decoded;
        const auto status = decode_as_variant_v2(
                test::legacy_variant_wire_with_sentinels(body, values->size(), false), decoded);
        ASSERT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
        EXPECT_NE(status.to_string().find("Duplicate Variant object key"), std::string::npos);
    }
}

TEST(BlockVariantWireFormatTest, RejectsUnsupportedLegacyTypedRoots) {
    constexpr int version = 13;
    const auto int_type = std::make_shared<DataTypeInt32>();
    const std::array<DataTypePtr, 3> root_types {
            std::make_shared<DataTypeArray>(std::make_shared<DataTypeVariantV2>()),
            std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(), int_type),
            std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"a"})};
    const auto sparse = test::legacy_variant_wire_map(1);
    for (const auto& type : root_types) {
        SCOPED_TRACE(type->get_name());
        auto values = type->create_column();
        values->insert_default();
        const auto body = test::legacy_variant_wire_body(version, 1, *sparse, nullptr,
                                                         {{PathInData(), type, std::move(values)}});
        Block decoded;
        const auto status = decode_as_variant_v2(
                test::legacy_variant_wire_with_sentinels(body, 1, false), decoded);
        EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
    }
}

TEST(BlockVariantWireFormatTest, LegacyMaterializedPathDepthBoundary) {
    constexpr int version = 13;
    const auto sparse = test::legacy_variant_wire_map(1);
    const ColumnPtr values = ColumnInt32::create(1, 7);
    const auto type = std::make_shared<DataTypeInt32>();
    std::string path = "a";
    for (uint32_t depth = 1; depth < VARIANT_MAX_NESTING_DEPTH; ++depth) {
        path += ".a";
    }
    for (bool too_deep : {false, true}) {
        SCOPED_TRACE(too_deep);
        const auto body = test::legacy_variant_wire_body(
                version, 1, *sparse, nullptr,
                {{PathInData(too_deep ? path + ".a" : path), type, values}});
        Block decoded;
        const auto status = decode_as_variant_v2(
                test::legacy_variant_wire_with_sentinels(body, 1, false), decoded);
        if (too_deep) {
            EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(decoded.get_by_position(0).column->get_int(0), 100);
            EXPECT_EQ(decoded.get_by_position(2).column->get_int(0), 200);
            auto value = variant_at(decoded).read_view().value_at(0);
            for (uint32_t depth = 0; depth < VARIANT_MAX_NESTING_DEPTH; ++depth) {
                VariantRef child;
                ASSERT_TRUE(value.object_find(StringRef("a", 1), &child));
                value = child;
            }
            EXPECT_EQ(value.get_int(), 7);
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
        ASSERT_TRUE(decode_as_variant_v2(test::legacy_variant_wire_with_sentinels(body, 1, false),
                                         decoded)
                            .ok());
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
        ASSERT_TRUE(decode_as_variant_v2(
                            test::legacy_variant_wire_with_sentinels(body, 2, doc_map != nullptr),
                            decoded)
                            .ok());
        const auto view = variant_at(decoded).read_view();
        VariantRef field;
        const auto key = doc_map != nullptr ? StringRef("d", 1) : StringRef("s", 1);
        ASSERT_TRUE(view.value_at(0).object_find(key, &field));
        EXPECT_EQ(field.get_int(), doc_map != nullptr ? 9 : 7);
        EXPECT_EQ(view.value_at(1).get_string().to_string_view(), "true");
    }
}

TEST(BlockVariantWireFormatTest, ReadsMarkedLegacyDocMap) {
    for (bool with_tail : {false, true}) {
        SCOPED_TRACE(with_tail);
        ASSERT_NO_FATAL_FAILURE(expect_legacy_doc_map(with_tail));
    }
}

TEST(BlockVariantWireFormatTest, ReadsLegacyLiteralDottedPath) {
    expect_legacy_dotted_wire(false, R"({"a":{"b":7}})");
}

TEST(BlockVariantWireFormatTest, ReadsLegacyDottedPathsWithSharedPrefix) {
    expect_legacy_dotted_wire(true, R"({"a":{"b":1,"c":2}})");
}

TEST(BlockVariantWireFormatTest, ReadsSortedLegacyDocRow) {
    const std::initializer_list<LegacyIntEntry> entries {{"a.b", 1}, {"a.c", 2}, {"z", 3}};
    auto variant = ColumnVariant::create(0, true);
    variant->insert_many_defaults(1);
    variant->set_doc_value_column(legacy_int_map({entries}));
    Block source({{std::move(variant), std::make_shared<DataTypeVariant>(0, true), "v"}});
    // Keep the marker present to test ordering independently from doc-map framing.
    const auto wire = serialize_wire(source, segment_v2::NO_COMPRESSION, 8);
    ASSERT_TRUE(wire.column_metas(0).has_variant_enable_doc_mode());

    Block legacy;
    const auto legacy_status = decode_wire(wire, legacy);
    ASSERT_TRUE(legacy_status.ok()) << legacy_status;
    const auto& legacy_value = legacy.get_by_position(0);
    const auto& column = assert_cast<const ColumnVariant&>(*legacy_value.column);
    const auto& doc = assert_cast<const ColumnMap&>(*column.get_doc_value_column());
    ASSERT_EQ(doc.size_at(0), entries.size());
    size_t index = 0;
    for (const auto& entry : entries) {
        EXPECT_EQ(doc.get_keys().get_data_at(index++).to_string_view(), entry.first);
    }

    Block decoded;
    size_t bytes = 0;
    int64_t time = 0;
    const DataTypes preferred {std::make_shared<DataTypeVariantV2>()};
    const auto status = decoded.deserialize(wire, &bytes, &time, preferred);
    ASSERT_TRUE(status.ok()) << status;
    const auto& value = decoded.get_by_position(0);
    EXPECT_EQ(value.type->to_string(*value.column, 0), R"({"a":{"b":1,"c":2},"z":3})");
}

TEST(BlockVariantWireFormatTest, ReadsLegacyMaterializedPathsWithSameRawNameInSeparateRows) {
    const PathInData literal(PathInData::Parts {{"a.b", false, 0}});
    const PathInData nested("a.b");
    auto variant = ColumnVariant::create(0, false);
    JsonParser parser;
    for (std::string_view json : {R"({"a.b":1})", R"({"a":{"b":2}})"}) {
        variant_util::parse_json_to_variant(*variant, StringRef(json.data(), json.size()), &parser,
                                            ParseConfig {});
    }
    Block source({{std::move(variant), std::make_shared<DataTypeVariant>(), "v"}});
    const auto wire = serialize_wire(source, segment_v2::NO_COMPRESSION, 8);

    Block legacy;
    const auto legacy_status = decode_wire(wire, legacy);
    ASSERT_TRUE(legacy_status.ok()) << legacy_status;
    ASSERT_EQ(legacy.rows(), 2);
    const auto& legacy_value = assert_cast<const ColumnVariant&>(*legacy.get_by_position(0).column);
    const auto* literal_column = legacy_value.get_subcolumn(literal);
    const auto* nested_column = legacy_value.get_subcolumn(nested);
    ASSERT_NE(literal_column, nullptr);
    ASSERT_NE(nested_column, nullptr);
    EXPECT_FALSE(literal_column->is_null_at(0));
    EXPECT_TRUE(literal_column->is_null_at(1));
    EXPECT_TRUE(nested_column->is_null_at(0));
    EXPECT_FALSE(nested_column->is_null_at(1));

    Block decoded;
    size_t bytes = 0;
    int64_t time = 0;
    const DataTypes preferred {std::make_shared<DataTypeVariantV2>()};
    const auto status = decoded.deserialize(wire, &bytes, &time, preferred);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(decoded.rows(), 2);
    const auto& value = decoded.get_by_position(0);
    EXPECT_EQ(value.type->to_string(*value.column, 0), R"({"a":{"b":1}})");
    EXPECT_EQ(value.type->to_string(*value.column, 1), R"({"a":{"b":2}})");
}

TEST(BlockVariantWireFormatTest, ReadsDottedPathsWithDocAndSparseRowsInOneBlock) {
    constexpr int version = 8;
    constexpr uint32_t rows = 2;
    const auto sparse = legacy_int_map({{{"a.c", 10}, {"s", 11}}, {{"a.c", 20}, {"s", 21}}});
    const auto doc = legacy_int_map({{{"a.b", 40}, {"a.c", 50}}, {}});
    auto materialized = ColumnInt32::create();
    materialized->insert_value(1);
    materialized->insert_value(2);
    // The V2 decoder supports this mixed layout. V1 ColumnVariant rejects doc entries
    // alongside materialized non-root subcolumns, so construct the wire body directly.
    const auto body = test::legacy_variant_wire_body(
            version, rows, *sparse, doc.get(),
            {{PathInData(PathInData::Parts {{"a.b", false, 0}}), std::make_shared<DataTypeInt32>(),
              std::move(materialized)}});
    const auto wire = test::legacy_variant_wire_with_sentinels(body, rows, true, {}, version);
    const auto check = [&](const Block& block) {
        ASSERT_EQ(block.columns(), 3);
        ASSERT_EQ(block.rows(), rows);
        const auto& value = block.get_by_position(1);
        EXPECT_EQ(value.type->to_string(*value.column, 0), R"({"a":{"b":40,"c":50}})");
        EXPECT_EQ(value.type->to_string(*value.column, 1), R"({"a":{"b":2,"c":20},"s":21})");
        for (uint32_t row = 0; row < rows; ++row) {
            EXPECT_EQ(block.get_by_position(0).column->get_int(row), 100 + row);
            EXPECT_EQ(block.get_by_position(2).column->get_int(row), 200 + row);
        }
    };

    Block decoded;
    const auto status = decode_as_variant_v2(wire, decoded);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_NO_FATAL_FAILURE(check(decoded));

    const auto v2_wire = serialize_block(decoded, segment_v2::NO_COMPRESSION);
    ASSERT_TRUE(v2_wire.column_metas(1).variant_is_v2());
    Block round_trip;
    const auto round_trip_status = decode_wire(v2_wire, round_trip);
    ASSERT_TRUE(round_trip_status.ok()) << round_trip_status;
    ASSERT_NO_FATAL_FAILURE(check(round_trip));
}

TEST(BlockVariantWireFormatTest, RejectsMismatchedLegacyRowCounts) {
    constexpr int version = 13;
    constexpr uint32_t rows = 2;
    for (int bad_column = 0; bad_column < 3; ++bad_column) {
        SCOPED_TRACE(bad_column);
        const ColumnPtr values = ColumnInt32::create(bad_column == 0 ? 1 : rows, 7);
        const auto sparse = test::legacy_variant_wire_map(bad_column == 1 ? 1 : rows);
        const auto doc = test::legacy_variant_wire_map(bad_column == 2 ? 1 : rows);
        const auto body = test::legacy_variant_wire_body(
                version, rows, *sparse, doc.get(),
                {{PathInData("a"), std::make_shared<DataTypeInt32>(), values}});
        Block decoded;
        const auto status = decode_as_variant_v2(
                test::legacy_variant_wire_with_sentinels(body, rows, true, {}, version), decoded);
        EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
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
