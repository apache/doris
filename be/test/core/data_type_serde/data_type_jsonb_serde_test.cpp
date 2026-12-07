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

#include "core/data_type_serde/data_type_jsonb_serde.h"

#include <arrow/api.h>
#include <cctz/time_zone.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <lz4/lz4.h>
#include <streamvbyte.h>

#include <array>
#include <cstddef>
#include <cstring>
#include <iostream>
#include <limits>
#include <type_traits>

#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/data_type/common_data_type_serder_test.h"
#include "core/data_type/common_data_type_test.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/string_buffer.hpp"
#include "core/types.h"
#include "storage/olap_common.h"
#include "testutil/test_util.h"

namespace doris {
static std::string test_data_dir;

static auto serde_jsonb = std::make_shared<DataTypeJsonbSerDe>();

static ColumnString::MutablePtr column_jsonb;
class DataTypeJsonbSerDeTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        auto root_dir = std::string(getenv("ROOT"));
        test_data_dir = root_dir + "/be/test/data/vec/columns";

        column_jsonb = ColumnString::create();
        load_columns_data();
    }

    static void load_columns_data() {
        std::cout << "loading test dataset" << std::endl;
        {
            MutableColumns columns;
            columns.push_back(column_jsonb->get_ptr());
            DataTypeSerDeSPtrs serde = {serde_jsonb};
            std::string data_file = test_data_dir + "/JSONB.csv";
            load_columns_data_from_file(columns, serde, ';', {0}, data_file);
            EXPECT_TRUE(!column_jsonb->empty());
            column_jsonb->insert_default();
        }
        std::cout << "column jsonb size: " << column_jsonb->size() << std::endl;
    }
};

TEST_F(DataTypeJsonbSerDeTest, serdes) {
    auto test_func = [](const auto& serde, const auto& source_column) {
        using SerdeType = decltype(serde);
        using ColumnType = typename std::remove_reference<SerdeType>::type::ColumnStrType;

        auto row_count = source_column->size();
        auto option = DataTypeSerDe::FormatOptions();
        char field_delim = ';';
        option.field_delim = std::string(1, field_delim);

        {
            auto ser_col = ColumnString::create();
            ser_col->reserve(row_count);
            MutableColumnPtr deser_column = source_column->clone_empty();
            const auto* deser_col_with_type = assert_cast<const ColumnType*>(deser_column.get());

            VectorBufferWriter buffer_writer(*ser_col.get());
            for (size_t j = 0; j != row_count; ++j) {
                auto st =
                        serde.serialize_one_cell_to_json(*source_column, j, buffer_writer, option);
                EXPECT_TRUE(st.ok()) << "Failed to serialize column at row " << j << ": " << st;

                buffer_writer.commit();
                std::string actual_str_value = ser_col->get_data_at(j).to_string();
                Slice slice {actual_str_value.data(), actual_str_value.size()};
                st = serde.deserialize_one_cell_from_json(*deser_column, slice, option);
                if (j == row_count - 1) {
                    // last row will make simdjson parse error, because we use column_string insert_default with empty string, which is not invalid json string:
                    // [INTERNAL_ERROR]simdjson parse exception: The JSON document has an improper structure: missing or superfluous commas, braces, missing keys, etc.
                    EXPECT_TRUE(!st.ok());
                } else {
                    EXPECT_TRUE(st.ok())
                            << "Failed to deserialize column at row " << j << ": " << st;
                    EXPECT_EQ(deser_col_with_type->get_data_at(j), source_column->get_data_at(j));
                }
            }
        }

        // test serialize_column_to_json
        {
            auto ser_col = ColumnString::create();
            ser_col->reserve(row_count);

            VectorBufferWriter buffer_writer(*ser_col.get());
            auto st = serde.serialize_column_to_json(*source_column, 0, source_column->size() - 1,
                                                     buffer_writer, option);
            EXPECT_TRUE(st.ok()) << "Failed to serialize column to json: " << st;
            buffer_writer.commit();

            std::string json_data((char*)ser_col->get_chars().data(), ser_col->get_chars().size());
            std::vector<std::string> strs = doris::split(json_data, std::string(1, field_delim));
            std::vector<Slice> slices;
            for (const auto& s : strs) {
                Slice tmp_slice(s.data(), s.size());
                tmp_slice.trim_prefix();
                slices.emplace_back(tmp_slice);
            }

            MutableColumnPtr deser_column = source_column->clone_empty();
            const auto* deser_col_with_type = assert_cast<const ColumnType*>(deser_column.get());
            uint64_t num_deserialized = 0;
            st = serde.deserialize_column_from_json_vector(*deser_column, slices, &num_deserialized,
                                                           option);
            EXPECT_TRUE(st.ok()) << "Failed to deserialize column from json: " << st;
            EXPECT_EQ(num_deserialized, row_count - 1);
            for (size_t j = 0; j != row_count - 1; ++j) {
                EXPECT_EQ(deser_col_with_type->get_data_at(j), source_column->get_data_at(j));
            }
        }

        {
            // test write_column_to_pb/read_column_from_pb
            PValues pv = PValues();
            Status st = serde.write_column_to_pb(*source_column, pv, 0, row_count - 1);
            EXPECT_TRUE(st.ok()) << "Failed to write column to pb: " << st;

            MutableColumnPtr deser_column = source_column->clone_empty();
            const auto* deser_col_with_type = assert_cast<const ColumnType*>(deser_column.get());
            st = serde.read_column_from_pb(*deser_column, pv);
            EXPECT_TRUE(st.ok()) << "Failed to read column from pb: " << st;
            for (size_t j = 0; j != row_count - 1; ++j) {
                EXPECT_EQ(deser_col_with_type->get_data_at(j), source_column->get_data_at(j));
            }
        }
        {
            // test write_one_cell_to_jsonb/read_one_cell_from_jsonb
            JsonbWriterT<JsonbOutStream> jsonb_writer;
            jsonb_writer.writeStartObject();
            Arena pool;

            DataTypeSerDe::FormatOptions options;
            auto tz = cctz::utc_time_zone();
            options.timezone = &tz;
            for (size_t j = 0; j != row_count; ++j) {
                serde.write_one_cell_to_jsonb(*source_column, jsonb_writer, pool, 0, j, options);
            }
            jsonb_writer.writeEndObject();

            auto ser_col = ColumnString::create();
            ser_col->reserve(row_count);
            MutableColumnPtr deser_column = source_column->clone_empty();
            const auto* deser_col_with_type = assert_cast<const ColumnType*>(deser_column.get());
            const JsonbDocument* pdoc = nullptr;
            auto st = JsonbDocument::checkAndCreateDocument(jsonb_writer.getOutput()->getBuffer(),
                                                            jsonb_writer.getOutput()->getSize(),
                                                            &pdoc);
            EXPECT_TRUE(st.ok()) << "Failed to check and create jsonb document: " << st;
            const JsonbDocument& doc = *pdoc;
            for (auto it = doc->begin(); it != doc->end(); ++it) {
                serde.read_one_cell_from_jsonb(*deser_column, it->value());
            }
            for (size_t j = 0; j != row_count; ++j) {
                EXPECT_EQ(deser_col_with_type->get_data_at(j), source_column->get_data_at(j));
            }
        }
        {
            // test write_column_to_mysql with binary format
            MysqlRowBinaryBuffer mysql_rb;
            auto format_options = DataTypeSerDe::FormatOptions();
            for (int row_idx = 0; row_idx < row_count; ++row_idx) {
                auto st = serde.write_column_to_mysql_binary(*source_column, mysql_rb, row_idx,
                                                             false, format_options);
                EXPECT_TRUE(st.ok())
                        << "Failed to write column to mysql with binary format: " << st;
            }
        }
        {
            // test write_column_to_arrow
            auto arrow_builder = std::make_shared<arrow::StringBuilder>();
            cctz::time_zone ctz;
            auto st = serde.write_column_to_arrow(*source_column, nullptr, arrow_builder.get(), 0,
                                                  row_count - 1, ctz);
            EXPECT_TRUE(st.ok()) << "Failed to write column to arrow: " << st;
            auto result = arrow_builder->Finish();
            EXPECT_TRUE(result.ok());
        }
        {
            // test write_column_to_orc
            Arena arena;
            TimezoneUtils::load_timezones_to_cache();
            DataTypeSerDe::FormatOptions format_options;
            cctz::time_zone tz;
            ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("UTC", tz));
            format_options.timezone = &tz;
            auto orc_batch =
                    std::make_unique<orc::StringVectorBatch>(row_count, *orc::getDefaultPool());
            Status st = serde.write_column_to_orc("UTC", *source_column, nullptr, orc_batch.get(),
                                                  0, row_count - 1, arena, format_options);
            EXPECT_EQ(st, Status::OK()) << "Failed to write column to orc: " << st;
            EXPECT_EQ(orc_batch->numElements, row_count - 1);
        }
    };
    test_func(*serde_jsonb, column_jsonb);
}

// Run with UBSan enabled to catch misalignment errors.
TEST_F(DataTypeJsonbSerDeTest, ArrowMemNotAligned) {
    // 1.Prepare the data.
    std::vector<std::string> strings = {"{\"k1\":\"v1\"}", "{\"k2\":\"v2\"}", "{\"k3\":\"v3\"}",
                                        "{\"k4\":\"v4\"}", "{\"k5\":\"v5\"}"};

    int32_t total_length = 0;
    std::vector<int32_t> offsets = {0};
    for (const auto& str : strings) {
        total_length += static_cast<int32_t>(str.length());
        offsets.push_back(total_length);
    }

    // 2.Create an unaligned memory buffer.
    std::vector<uint8_t> value_storage(total_length + 10);
    std::vector<uint8_t> offset_storage((strings.size() + 1) * sizeof(int32_t) + 10);

    uint8_t* unaligned_value_data = value_storage.data() + 1;
    uint8_t* unaligned_offset_data = offset_storage.data() + 1;

    // 3. Copy data to unaligned memory
    int32_t current_pos = 0;
    for (size_t i = 0; i < strings.size(); ++i) {
        memcpy(unaligned_value_data + current_pos, strings[i].data(), strings[i].length());
        current_pos += strings[i].length();
    }

    for (size_t i = 0; i < offsets.size(); ++i) {
        memcpy(unaligned_offset_data + i * sizeof(int32_t), &offsets[i], sizeof(int32_t));
    }

    // 4. Create Arrow array with unaligned memory
    auto value_buffer = arrow::Buffer::Wrap(unaligned_value_data, total_length);
    auto offset_buffer =
            arrow::Buffer::Wrap(unaligned_offset_data, offsets.size() * sizeof(int32_t));
    auto arr = std::make_shared<arrow::StringArray>(strings.size(), offset_buffer, value_buffer);

    const auto* offsets_ptr = arr->raw_value_offsets();
    uintptr_t address = reinterpret_cast<uintptr_t>(offsets_ptr);
    EXPECT_EQ((reinterpret_cast<uintptr_t>(address) % 4), 1);

    // 5.Test read_column_from_arrow, into a column of its own: column_jsonb is the dataset the
    // whole suite shares, and the row this appended to it made serdes read past the end of its
    // round-tripped column (Check failed: n < size()) whenever gtest shuffled this test first.
    cctz::time_zone tz;
    auto column = ColumnString::create();
    auto st = serde_jsonb->read_column_from_arrow(*column, arr.get(), 0, 1, tz);
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(column->size(), 1);
}

TEST_F(DataTypeJsonbSerDeTest, FixedSizeBinaryReadColumnFromArrowWithNonZeroStart) {
    constexpr int64_t num_elements = 4;
    constexpr int byte_width = 7;
    auto data_buf_result = arrow::AllocateBuffer(num_elements * byte_width);
    ASSERT_TRUE(data_buf_result.ok());
    std::shared_ptr<arrow::Buffer> data_buf = std::move(data_buf_result.ValueOrDie());

    auto* data = data_buf->mutable_data();
    const std::array<std::string, num_elements> values = {"{\"a\":1}", "{\"b\":2}", "{\"c\":3}",
                                                          "{\"d\":4}"};
    for (int64_t i = 0; i < num_elements; ++i) {
        memcpy(data + i * byte_width, values[i].data(), byte_width);
    }

    auto null_bitmap_result = arrow::AllocateBuffer(1);
    ASSERT_TRUE(null_bitmap_result.ok());
    std::shared_ptr<arrow::Buffer> null_bitmap = std::move(null_bitmap_result.ValueOrDie());
    memset(null_bitmap->mutable_data(), 0, null_bitmap->size());
    arrow::bit_util::ClearBit(null_bitmap->mutable_data(), 0);
    arrow::bit_util::SetBit(null_bitmap->mutable_data(), 1);
    arrow::bit_util::SetBit(null_bitmap->mutable_data(), 2);
    arrow::bit_util::SetBit(null_bitmap->mutable_data(), 3);

    auto type = std::make_shared<arrow::FixedSizeBinaryType>(byte_width);
    auto arr = std::make_shared<arrow::FixedSizeBinaryArray>(type, num_elements, data_buf,
                                                             null_bitmap, 1);

    auto column = ColumnString::create();
    cctz::time_zone tz;
    auto st = serde_jsonb->read_column_from_arrow(*column, arr.get(), 1, 4, tz);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(column->size(), 3);

    DataTypeSerDe::FormatOptions options;
    for (size_t i = 0; i < column->size(); ++i) {
        auto serialized_column = ColumnString::create();
        VectorBufferWriter buffer_writer(*serialized_column);
        st = serde_jsonb->serialize_one_cell_to_json(*column, i, buffer_writer, options);
        ASSERT_TRUE(st.ok());
        buffer_writer.commit();
        EXPECT_EQ(serialized_column->get_data_at(0).to_string(), values[i + 1]);
    }
}

TEST(DataTypeJsonbNestedSerDeTest, JsonValuesKeepTheirOwnQuotesAtEveryNestingLevel) {
    const std::array<std::string, 6> values {R"({"a":1})", R"("x\"y")", "null",
                                             "[]",         "123.125",   "true"};
    DataTypeSerDe::FormatOptions options;
    for (int level : {1, 2, 3}) {
        DataTypeJsonbSerDe serde(level);
        for (const auto& text : values) {
            auto column = ColumnString::create();
            Slice slice(text.data(), text.size());
            const auto status = serde.deserialize_one_cell_from_json(*column, slice, options);
            ASSERT_TRUE(status.ok()) << status;
            auto output = ColumnString::create();
            BufferWritable writer(*output);
            serde.to_string(*column, 0, writer, options);
            writer.commit();
            EXPECT_EQ(output->get_data_at(0).to_string(), text) << "nesting level " << level;
        }
    }
}

TEST(DataTypeJsonbNestedSerDeTest, TypedComplexRoundTripPreservesJsonAndSqlNull) {
    auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    auto string = make_nullable(std::make_shared<DataTypeString>());
    const std::array<DataTypePtr, 3> types {
            std::make_shared<DataTypeArray>(json), std::make_shared<DataTypeMap>(string, json),
            std::make_shared<DataTypeStruct>(DataTypes {json}, Strings {"payload"})};
    const std::array<std::string, 11> values {R"({"a":[1,"two"]})",
                                              R"("text")",
                                              R"("123")",
                                              R"("null")",
                                              R"("true")",
                                              R"("x\"y\\z")",
                                              "null",
                                              "NULL",
                                              "[]",
                                              "123.125",
                                              "true"};
    DataTypeSerDe::FormatOptions options;
    for (size_t i = 0; i < types.size(); ++i) {
        const auto serde = types[i]->get_serde();
        for (const auto& value : values) {
            const auto text = i == 0   ? "[" + value + "]"
                              : i == 1 ? "{\"key\":" + value + "}"
                                       : "{\"payload\":" + value + "}";
            for (bool strict : {false, true}) {
                auto column = types[i]->create_column();
                StringRef input(text);
                const auto status = strict ? serde->from_string_strict_mode(input, *column, options)
                                           : serde->from_string(input, *column, options);
                ASSERT_TRUE(status.ok()) << status << ": " << text << ", strict=" << strict;
                auto output = ColumnString::create();
                BufferWritable writer(*output);
                serde->to_string(*column, 0, writer, options);
                writer.commit();
                EXPECT_EQ(output->get_data_at(0).to_string(), text)
                        << types[i]->get_name() << ", strict=" << strict;
            }
        }
    }
}

TEST(DataTypeJsonbNestedSerDeTest, MultipleNestingLevelsPreserveChildNullMarkers) {
    auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    auto string = make_nullable(std::make_shared<DataTypeString>());
    auto array = make_nullable(std::make_shared<DataTypeArray>(json));
    const std::array<DataTypePtr, 3> types {
            std::make_shared<DataTypeArray>(array), std::make_shared<DataTypeMap>(string, array),
            std::make_shared<DataTypeStruct>(DataTypes {array, string},
                                             Strings {"payload", "label"})};
    const std::string payload =
            R"(["123", "null", "true", null, NULL, {"a":[1,"two"]}, [], 123.125, true, "x\"y\\z"])";
    const std::array<std::string, 3> texts {
            "[" + payload + ", null, []]",
            "{\"key\":" + payload + ", \"missing\":null, \"empty\":[]}",
            "{\"payload\":" + payload + ", \"label\":\"null\"}"};
    DataTypeSerDe::FormatOptions options;
    for (size_t i = 0; i < types.size(); ++i) {
        const auto serde = types[i]->get_serde();
        for (bool strict : {false, true}) {
            auto column = types[i]->create_column();
            StringRef input(texts[i]);
            const auto status = strict ? serde->from_string_strict_mode(input, *column, options)
                                       : serde->from_string(input, *column, options);
            ASSERT_TRUE(status.ok()) << status << ", strict=" << strict;
            auto output = ColumnString::create();
            BufferWritable writer(*output);
            serde->to_string(*column, 0, writer, options);
            writer.commit();
            EXPECT_EQ(output->get_data_at(0).to_string(), texts[i])
                    << types[i]->get_name() << ", strict=" << strict;
        }
    }
}

TEST(DataTypeJsonbNestedSerDeTest, InvalidChildRespectsStrictMode) {
    auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    auto string = make_nullable(std::make_shared<DataTypeString>());
    const std::array<DataTypePtr, 3> types {
            std::make_shared<DataTypeArray>(json), std::make_shared<DataTypeMap>(string, json),
            std::make_shared<DataTypeStruct>(DataTypes {json}, Strings {"payload"})};
    const std::array<std::string, 3> inputs {"[invalid]", "{\"key\":invalid}",
                                             "{\"payload\":invalid}"};
    const std::array<std::string, 3> outputs {"[NULL]", "{\"key\":NULL}", "{\"payload\":NULL}"};
    DataTypeSerDe::FormatOptions options;
    for (size_t i = 0; i < types.size(); ++i) {
        const auto serde = types[i]->get_serde();
        for (bool strict : {false, true}) {
            auto column = types[i]->create_column();
            StringRef input(inputs[i]);
            const auto status = strict ? serde->from_string_strict_mode(input, *column, options)
                                       : serde->from_string(input, *column, options);
            ASSERT_EQ(status.ok(), !strict) << status << ": " << types[i]->get_name();
            if (!strict) {
                auto output = ColumnString::create();
                BufferWritable writer(*output);
                serde->to_string(*column, 0, writer, options);
                writer.commit();
                EXPECT_EQ(output->get_data_at(0).to_string(), outputs[i]) << types[i]->get_name();
            }
        }
    }
}

TEST(DataTypeJsonbNestedSerDeTest, SingleQuotedChildrenPreserveJsonSyntax) {
    auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    auto string = make_nullable(std::make_shared<DataTypeString>());
    const std::array<DataTypePtr, 3> types {
            std::make_shared<DataTypeArray>(json), std::make_shared<DataTypeMap>(string, json),
            std::make_shared<DataTypeStruct>(DataTypes {json}, Strings {"payload"})};
    const std::array<std::string, 8> values {
            R"({"a":[1,"two"]})", R"("123")", R"("null")", R"("true")",
            R"("x\"y\\z")",       "null",     "123.125",   "true"};
    DataTypeSerDe::FormatOptions options;
    for (size_t i = 0; i < types.size(); ++i) {
        const auto serde = types[i]->get_serde();
        const std::string prefix = i == 0 ? "[" : i == 1 ? "{\"key\":" : "{\"payload\":";
        const std::string suffix = i == 0 ? "]" : "}";
        for (const auto& value : values) {
            const auto text = prefix + "'" + value + "'" + suffix;
            for (bool strict : {false, true}) {
                auto column = types[i]->create_column();
                StringRef input(text);
                const auto status = strict ? serde->from_string_strict_mode(input, *column, options)
                                           : serde->from_string(input, *column, options);
                ASSERT_TRUE(status.ok()) << status << ": " << text << ", strict=" << strict;
                auto output = ColumnString::create();
                BufferWritable writer(*output);
                serde->to_string(*column, 0, writer, options);
                writer.commit();
                EXPECT_EQ(output->get_data_at(0).to_string(), prefix + value + suffix)
                        << types[i]->get_name() << ", strict=" << strict;
            }
        }
    }
}

} // namespace doris
