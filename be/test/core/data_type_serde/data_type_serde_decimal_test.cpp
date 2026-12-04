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

#include <arrow/api.h>
#include <cctz/time_zone.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <streamvbyte.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <limits>
#include <type_traits>

#include "common/config.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_decimal.h"
#include "core/data_type/common_data_type_serder_test.h"
#include "core/data_type/common_data_type_test.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type_serde/data_type_decimal_serde.h"
#include "core/types.h"
#include "testutil/test_config.h"
#include "testutil/test_util.h"
#include "util/slice.h"
#include "util/string_util.h"

namespace doris {
static std::string test_data_dir;

static auto serde_decimal32_1 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL32>>(1, 0);
static auto serde_decimal32_2 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL32>>(1, 1);
static auto serde_decimal32_3 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL32>>(8, 3);
static auto serde_decimal32_4 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL32>>(9, 0);
static auto serde_decimal32_5 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL32>>(9, 9);

static auto serde_decimal64_1 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL64>>(18, 0);
static auto serde_decimal64_2 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL64>>(18, 9);
static auto serde_decimal64_3 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL64>>(18, 18);

static auto serde_decimal128v2 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMALV2>>(27, 9);

static auto serde_decimal128v3_1 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL128I>>(38, 0);
static auto serde_decimal128v3_2 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL128I>>(38, 30);
static auto serde_decimal128v3_3 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL128I>>(38, 38);

static auto serde_decimal256_1 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL256>>(76, 0);
static auto serde_decimal256_2 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL256>>(76, 38);
static auto serde_decimal256_3 = std::make_shared<DataTypeDecimalSerDe<TYPE_DECIMAL256>>(76, 76);

static ColumnDecimal32::MutablePtr column_decimal32_1; // decimal32(1,0)
static ColumnDecimal32::MutablePtr column_decimal32_2; // decimal32(1,1)
static ColumnDecimal32::MutablePtr column_decimal32_3; // decimal32(8,3)
static ColumnDecimal32::MutablePtr column_decimal32_4; // decimal32(9,0)
static ColumnDecimal32::MutablePtr column_decimal32_5; // decimal32(9,9)

static ColumnDecimal64::MutablePtr column_decimal64_1; // decimal64(18,0)
static ColumnDecimal64::MutablePtr column_decimal64_2; // decimal64(18,9)
static ColumnDecimal64::MutablePtr column_decimal64_3; // decimal64(18,18)

static ColumnDecimal128V2::MutablePtr column_decimal128_v2;

static ColumnDecimal128V3::MutablePtr column_decimal128v3_1; // decimal128(38,0)
static ColumnDecimal128V3::MutablePtr column_decimal128v3_2; // decimal128(38,30)
static ColumnDecimal128V3::MutablePtr column_decimal128v3_3; // decimal128(38,38)

static ColumnDecimal256::MutablePtr column_decimal256_1; // decimal256(76,0)
static ColumnDecimal256::MutablePtr column_decimal256_2; // decimal256(76,38)
static ColumnDecimal256::MutablePtr column_decimal256_3; // decimal256(76,76)
class DataTypeDecimalSerDeTest : public ::testing::Test {
public:
    static void SetUpTestSuite() {
        auto root_dir = std::string(getenv("ROOT"));
        test_data_dir = root_dir + "/be/test/data/vec/columns";

        column_decimal32_1 = ColumnDecimal32::create(0, 0);
        column_decimal32_2 = ColumnDecimal32::create(0, 1);
        column_decimal32_3 = ColumnDecimal32::create(0, 3);
        column_decimal32_4 = ColumnDecimal32::create(0, 0);
        column_decimal32_5 = ColumnDecimal32::create(0, 9);

        column_decimal64_1 = ColumnDecimal64::create(0, 0);
        column_decimal64_2 = ColumnDecimal64::create(0, 9);
        column_decimal64_3 = ColumnDecimal64::create(0, 18);

        column_decimal128_v2 = ColumnDecimal128V2::create(0, 9);

        column_decimal128v3_1 = ColumnDecimal128V3::create(0, 0);
        column_decimal128v3_2 = ColumnDecimal128V3::create(0, 30);
        column_decimal128v3_3 = ColumnDecimal128V3::create(0, 38);

        column_decimal256_1 = ColumnDecimal256::create(0, 0);
        column_decimal256_2 = ColumnDecimal256::create(0, 38);
        column_decimal256_3 = ColumnDecimal256::create(0, 76);

        load_columns_data();
    }
    static void load_columns_data() {
        std::cout << "loading test dataset" << std::endl;
        auto load_data_func = [](auto& serde, auto& column, const std::string& data_file) {
            MutableColumns columns;
            columns.push_back(column->get_ptr());
            DataTypeSerDeSPtrs serdes = {serde};
            load_columns_data_from_file(columns, serdes, ';', {0}, data_file);
            EXPECT_TRUE(!column->empty());
        };
        load_data_func(serde_decimal128v2, column_decimal128_v2,
                       test_data_dir + "/DECIMALV2(27,9).csv");

        load_data_func(serde_decimal32_1, column_decimal32_1,
                       test_data_dir + "/DECIMALV3(1,0).csv");
        load_data_func(serde_decimal32_2, column_decimal32_2,
                       test_data_dir + "/DECIMALV3(1,1).csv");
        load_data_func(serde_decimal32_3, column_decimal32_3,
                       test_data_dir + "/DECIMALV3(8,3).csv");
        load_data_func(serde_decimal32_4, column_decimal32_4,
                       test_data_dir + "/DECIMALV3(9,0).csv");
        load_data_func(serde_decimal32_5, column_decimal32_5,
                       test_data_dir + "/DECIMALV3(9,9).csv");

        load_data_func(serde_decimal64_1, column_decimal64_1,
                       test_data_dir + "/DECIMALV3(18,0).csv");
        load_data_func(serde_decimal64_2, column_decimal64_2,
                       test_data_dir + "/DECIMALV3(18,9).csv");
        load_data_func(serde_decimal64_3, column_decimal64_3,
                       test_data_dir + "/DECIMALV3(18,18).csv");

        load_data_func(serde_decimal128v3_1, column_decimal128v3_1,
                       test_data_dir + "/DECIMALV3(38,0).csv");
        load_data_func(serde_decimal128v3_2, column_decimal128v3_2,
                       test_data_dir + "/DECIMALV3(38,30).csv");
        load_data_func(serde_decimal128v3_3, column_decimal128v3_3,
                       test_data_dir + "/DECIMALV3(38,38).csv");

        load_data_func(serde_decimal256_1, column_decimal256_1,
                       test_data_dir + "/DECIMALV3(76,0).csv");
        load_data_func(serde_decimal256_2, column_decimal256_2,
                       test_data_dir + "/DECIMALV3(76,38).csv");
        load_data_func(serde_decimal256_3, column_decimal256_3,
                       test_data_dir + "/DECIMALV3(76,76).csv");

        std::cout << "loading test dataset done" << std::endl;
    }
    void SetUp() override { helper = std::make_unique<CommonDataTypeTest>(); }
    std::unique_ptr<CommonDataTypeTest> helper;
};

class RowStoreCompactJsonbConfigGuard {
public:
    explicit RowStoreCompactJsonbConfigGuard(bool enabled)
            : _old_value(config::enable_row_store_compact_jsonb) {
        test::set_config(config::enable_row_store_compact_jsonb, enabled);
    }

    ~RowStoreCompactJsonbConfigGuard() {
        test::set_config(config::enable_row_store_compact_jsonb, _old_value);
    }

private:
    bool _old_value;
};

TEST_F(DataTypeDecimalSerDeTest, serdes) {
    auto test_func = [](const auto& serde, const auto& source_column) {
        using SerdeType = decltype(serde);
        using ColumnType = typename std::remove_reference<SerdeType>::type::ColumnType;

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
                EXPECT_TRUE(st.ok()) << "Failed to deserialize column at row " << j << ": " << st;
                EXPECT_EQ(deser_col_with_type->get_element(j), source_column->get_element(j));
            }
        }

        // test serialize_column_to_json
        {
            auto ser_col = ColumnString::create();
            ser_col->reserve(row_count);

            VectorBufferWriter buffer_writer(*ser_col.get());
            auto st = serde.serialize_column_to_json(*source_column, 0, source_column->size(),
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
            EXPECT_EQ(num_deserialized, row_count);
            for (size_t j = 0; j != row_count; ++j) {
                EXPECT_EQ(deser_col_with_type->get_element(j), source_column->get_element(j));
            }
        }

        {
            // test write_column_to_pb/read_column_from_pb
            PValues pv = PValues();
            Status st = serde.write_column_to_pb(*source_column, pv, 0, row_count);
            EXPECT_TRUE(st.ok()) << "Failed to write column to pb: " << st;

            MutableColumnPtr deser_column = source_column->clone_empty();
            const auto* deser_col_with_type = assert_cast<const ColumnType*>(deser_column.get());
            st = serde.read_column_from_pb(*deser_column, pv);
            EXPECT_TRUE(st.ok()) << "Failed to read column from pb: " << st;
            for (size_t j = 0; j != row_count; ++j) {
                EXPECT_EQ(deser_col_with_type->get_element(j), source_column->get_element(j));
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
            EXPECT_TRUE(st.ok()) << "Failed to create JsonbDocument: " << st;
            const JsonbDocument& doc = *pdoc;
            for (auto it = doc->begin(); it != doc->end(); ++it) {
                serde.read_one_cell_from_jsonb(*deser_column, it->value());
            }
            for (size_t j = 0; j != row_count; ++j) {
                EXPECT_EQ(deser_col_with_type->get_element(j), source_column->get_element(j));
            }
        }
    };
    test_func(*serde_decimal32_1, column_decimal32_1);
    test_func(*serde_decimal32_2, column_decimal32_2);
    test_func(*serde_decimal32_3, column_decimal32_3);
    test_func(*serde_decimal32_4, column_decimal32_4);
    test_func(*serde_decimal32_5, column_decimal32_5);

    test_func(*serde_decimal64_1, column_decimal64_1);
    test_func(*serde_decimal64_2, column_decimal64_2);
    test_func(*serde_decimal64_3, column_decimal64_3);

    test_func(*serde_decimal128v3_1, column_decimal128v3_1);
    test_func(*serde_decimal128v3_2, column_decimal128v3_2);
    test_func(*serde_decimal128v3_3, column_decimal128v3_3);

    test_func(*serde_decimal256_1, column_decimal256_1);
    test_func(*serde_decimal256_2, column_decimal256_2);
    test_func(*serde_decimal256_3, column_decimal256_3);

    test_func(*serde_decimal128v2, column_decimal128_v2);
}

// Run with UBSan enabled to catch misalignment errors.
TEST_F(DataTypeDecimalSerDeTest, ArrowMemNotAligned) {
    // 1.Prepare the data.
    arrow::Decimal128Builder builder(arrow::decimal128(38, 30));
    std::vector<std::string> decimal_strings = {"12345.67", "89.10", "1112.13", "1415.16",
                                                "1718.19"};

    for (const auto& str : decimal_strings) {
        EXPECT_TRUE(builder.Append(arrow::Decimal128(str)).ok());
    }

    std::shared_ptr<arrow::Array> aligned_array;
    EXPECT_TRUE(builder.Finish(&aligned_array).ok());
    auto decimal_array = std::static_pointer_cast<arrow::DecimalArray>(aligned_array);

    // 2.Create an unaligned memory buffer.
    const int64_t num_elements = decimal_array->length();
    const int64_t element_size = decimal_array->byte_width();

    std::vector<uint8_t> data_storage(num_elements * element_size + 10);
    uint8_t* unaligned_data = data_storage.data() + 1;

    // 3. Copy data to unaligned memory
    const uint8_t* original_data = decimal_array->raw_values();
    memcpy(unaligned_data, original_data, num_elements * element_size);

    // 4. Create Arrow array with unaligned memory
    auto unaligned_buffer = arrow::Buffer::Wrap(unaligned_data, num_elements * element_size);

    auto arr = std::make_shared<arrow::DecimalArray>(arrow::decimal128(38, 30), num_elements,
                                                     unaligned_buffer);

    const auto* raw_values_ptr = arr->raw_values();
    uintptr_t address = reinterpret_cast<uintptr_t>(raw_values_ptr);
    EXPECT_EQ(address % 4, 1);

    // 5.Test read_column_from_arrow
    cctz::time_zone tz;
    auto st = serde_decimal128v3_2->read_column_from_arrow(*column_decimal128v3_2, arr.get(), 0, 1,
                                                           tz);
    EXPECT_TRUE(st.ok());
}

TEST_F(DataTypeDecimalSerDeTest, JsonDeserializeKeepsUnderflowCompatibility) {
    DataTypeDecimal<TYPE_DECIMAL32> decimal_type(1, 0);
    Decimal32 expected {};
    ASSERT_TRUE(decimal_type.parse_from_string("-10", &expected));

    auto column = ColumnDecimal32::create(0, 0);
    DataTypeSerDe::FormatOptions options;

    std::string json_value = "-10";
    Slice slice(json_value.data(), json_value.size());
    auto st = serde_decimal32_1->deserialize_one_cell_from_json(*column, slice, options);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(column->size(), 1);
    EXPECT_EQ(column->get_element(0), expected);

    std::vector<Slice> slices;
    slices.emplace_back(json_value.data(), json_value.size());
    auto vector_column = ColumnDecimal32::create(0, 0);
    uint64_t num_deserialized = 0;
    st = serde_decimal32_1->deserialize_column_from_json_vector(*vector_column, slices,
                                                                &num_deserialized, options);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(num_deserialized, 1);
    ASSERT_EQ(vector_column->size(), 1);
    EXPECT_EQ(vector_column->get_element(0), expected);
}

TEST_F(DataTypeDecimalSerDeTest, ArrowMemNotAlignedDecimal256) {
    // 1.Prepare the data.
    arrow::Decimal256Builder builder(arrow::decimal256(76, 20));
    std::vector<std::string> decimal_strings = {"1.00000000000000000000",
                                                "-12345678901234567890.12345678901234567890"};

    for (const auto& str : decimal_strings) {
        EXPECT_TRUE(builder.Append(arrow::Decimal256(str)).ok());
    }

    std::shared_ptr<arrow::Array> aligned_array;
    EXPECT_TRUE(builder.Finish(&aligned_array).ok());
    auto decimal_array = std::static_pointer_cast<arrow::Decimal256Array>(aligned_array);

    // 2.Create an unaligned memory buffer.
    const int64_t num_elements = decimal_array->length();
    const int64_t element_size = decimal_array->byte_width();

    std::vector<uint8_t> data_storage(num_elements * element_size + 10);
    uint8_t* unaligned_data = data_storage.data() + 1;

    // 3.Copy data to unaligned memory.
    const uint8_t* original_data = decimal_array->raw_values();
    memcpy(unaligned_data, original_data, num_elements * element_size);

    // 4.Create Arrow array with unaligned memory.
    auto unaligned_buffer = arrow::Buffer::Wrap(unaligned_data, num_elements * element_size);
    auto arr = std::make_shared<arrow::Decimal256Array>(arrow::decimal256(76, 20), num_elements,
                                                        unaligned_buffer);

    const auto* raw_values_ptr = arr->raw_values();
    uintptr_t address = reinterpret_cast<uintptr_t>(raw_values_ptr);
    EXPECT_EQ(address % alignof(Decimal256), 1);

    // 5.Test read_column_from_arrow.
    cctz::time_zone tz;
    auto column = ColumnDecimal256::create(0, 20);
    auto st = serde_decimal256_2->read_column_from_arrow(*column, arr.get(), 0, num_elements, tz);
    EXPECT_TRUE(st.ok());
    ASSERT_EQ(column->size(), num_elements);
    EXPECT_EQ(column->get_element(0).to_string(20), decimal_strings[0]);
    EXPECT_EQ(column->get_element(1).to_string(20), decimal_strings[1]);
}

template <typename T>
uint8_t* find_misaligned_address(std::vector<uint8_t>& storage) {
    auto base = reinterpret_cast<uintptr_t>(storage.data());
    for (size_t offset = 1; offset <= alignof(T); ++offset) {
        if ((base + offset) % alignof(T) != 0) {
            return storage.data() + offset;
        }
    }
    return storage.data() + 1;
}

TEST_F(DataTypeDecimalSerDeTest, ArrowMemNotAlignedDecimalV2TypeAlignment) {
    arrow::Decimal128Builder builder(arrow::decimal128(27, 9));
    std::vector<std::string> decimal_strings = {"1.000000000", "-123456789012345678.123456789"};

    for (const auto& str : decimal_strings) {
        EXPECT_TRUE(builder.Append(arrow::Decimal128(str)).ok());
    }

    std::shared_ptr<arrow::Array> aligned_array;
    EXPECT_TRUE(builder.Finish(&aligned_array).ok());
    auto decimal_array = std::static_pointer_cast<arrow::DecimalArray>(aligned_array);

    const int64_t num_elements = decimal_array->length();
    const int64_t element_size = decimal_array->byte_width();

    std::vector<uint8_t> data_storage(num_elements * element_size + alignof(Decimal128V2) + 1);
    uint8_t* unaligned_data = find_misaligned_address<Decimal128V2>(data_storage);

    const uint8_t* original_data = decimal_array->raw_values();
    memcpy(unaligned_data, original_data, num_elements * element_size);

    auto unaligned_buffer = arrow::Buffer::Wrap(unaligned_data, num_elements * element_size);
    auto arr = std::make_shared<arrow::DecimalArray>(arrow::decimal128(27, 9), num_elements,
                                                     unaligned_buffer);

    const auto* raw_values_ptr = arr->raw_values();
    uintptr_t address = reinterpret_cast<uintptr_t>(raw_values_ptr);
    EXPECT_NE(address % alignof(Decimal128V2), 0);

    cctz::time_zone tz;
    auto column = ColumnDecimal128V2::create(0, 9);
    auto st = serde_decimal128v2->read_column_from_arrow(*column, arr.get(), 0, num_elements, tz);
    EXPECT_TRUE(st.ok());
    ASSERT_EQ(column->size(), num_elements);
    EXPECT_EQ(column->get_element(0).to_string(9), decimal_strings[0]);
    EXPECT_EQ(column->get_element(1).to_string(9), decimal_strings[1]);
}

TEST_F(DataTypeDecimalSerDeTest, ArrowMemNotAlignedDecimal256TypeAlignment) {
    arrow::Decimal256Builder builder(arrow::decimal256(76, 20));
    std::vector<std::string> decimal_strings = {"1.00000000000000000000",
                                                "-12345678901234567890.12345678901234567890"};

    for (const auto& str : decimal_strings) {
        EXPECT_TRUE(builder.Append(arrow::Decimal256(str)).ok());
    }

    std::shared_ptr<arrow::Array> aligned_array;
    EXPECT_TRUE(builder.Finish(&aligned_array).ok());
    auto decimal_array = std::static_pointer_cast<arrow::Decimal256Array>(aligned_array);

    const int64_t num_elements = decimal_array->length();
    const int64_t element_size = decimal_array->byte_width();

    std::vector<uint8_t> data_storage(num_elements * element_size + alignof(Decimal256) + 1);
    uint8_t* unaligned_data = find_misaligned_address<Decimal256>(data_storage);

    const uint8_t* original_data = decimal_array->raw_values();
    memcpy(unaligned_data, original_data, num_elements * element_size);

    auto unaligned_buffer = arrow::Buffer::Wrap(unaligned_data, num_elements * element_size);
    auto arr = std::make_shared<arrow::Decimal256Array>(arrow::decimal256(76, 20), num_elements,
                                                        unaligned_buffer);

    const auto* raw_values_ptr = arr->raw_values();
    uintptr_t address = reinterpret_cast<uintptr_t>(raw_values_ptr);
    EXPECT_NE(address % alignof(Decimal256), 0);

    cctz::time_zone tz;
    DataTypeDecimalSerDe<TYPE_DECIMAL256> serde_decimal256_20(76, 20);
    auto column = ColumnDecimal256::create(0, 20);
    auto st = serde_decimal256_20.read_column_from_arrow(*column, arr.get(), 0, num_elements, tz);
    EXPECT_TRUE(st.ok());
    ASSERT_EQ(column->size(), num_elements);
    EXPECT_EQ(column->get_element(0).to_string(20), decimal_strings[0]);
    EXPECT_EQ(column->get_element(1).to_string(20), decimal_strings[1]);
}

template <PrimitiveType T>
void check_decimal_row_store_jsonb_width(const DataTypeDecimalSerDe<T>& serde,
                                         typename PrimitiveTypeTraits<T>::CppType value, int scale,
                                         JsonbType expected_type) {
    using ColumnType = typename PrimitiveTypeTraits<T>::ColumnType;
    auto src = ColumnType::create(0, scale);
    src->insert_value(value);

    JsonbWriterT<JsonbOutStream> jsonb_writer;
    jsonb_writer.writeStartObject();
    Arena pool;
    DataTypeSerDe::FormatOptions options;
    auto tz = cctz::utc_time_zone();
    options.timezone = &tz;
    options.enable_row_store_compact_jsonb = config::enable_row_store_compact_jsonb;
    serde.write_one_cell_to_jsonb(*src, jsonb_writer, pool, 0, 0, options);
    jsonb_writer.writeEndObject();

    const JsonbDocument* pdoc = nullptr;
    auto st = JsonbDocument::checkAndCreateDocument(jsonb_writer.getOutput()->getBuffer(),
                                                    jsonb_writer.getOutput()->getSize(), &pdoc);
    ASSERT_TRUE(st.ok()) << "checkAndCreateDocument failed: " << st;
    const JsonbDocument& doc = *pdoc;
    auto it = doc->begin();
    ASSERT_TRUE(it != doc->end());
    ASSERT_EQ(it->value()->type, expected_type);

    auto dst = ColumnType::create(0, scale);
    serde.read_one_cell_from_jsonb(*dst, it->value());
    ASSERT_EQ(dst->size(), 1);
    EXPECT_EQ(dst->get_element(0), src->get_element(0));
}

template <PrimitiveType T>
void check_decimal_row_store_jsonb_read_compat(const DataTypeDecimalSerDe<T>& serde,
                                               const JsonbValue* value,
                                               typename PrimitiveTypeTraits<T>::CppType expected,
                                               int scale) {
    using ColumnType = typename PrimitiveTypeTraits<T>::ColumnType;
    auto dst = ColumnType::create(0, scale);
    serde.read_one_cell_from_jsonb(*dst, value);
    ASSERT_EQ(dst->size(), 1);
    EXPECT_EQ(dst->get_element(0), expected);
}

TEST_F(DataTypeDecimalSerDeTest, RowStoreDecimalJsonbWidth) {
    {
        RowStoreCompactJsonbConfigGuard guard(false);
        check_decimal_row_store_jsonb_width(*serde_decimal32_4, Decimal32(1), 0,
                                            JsonbType::T_Int32);
        check_decimal_row_store_jsonb_width(*serde_decimal64_1, Decimal64(1), 0,
                                            JsonbType::T_Int64);
        check_decimal_row_store_jsonb_width(*serde_decimal128v2,
                                            DecimalV2Value(static_cast<Int128>(1)), 9,
                                            JsonbType::T_Int128);
        check_decimal_row_store_jsonb_width(*serde_decimal128v3_1,
                                            Decimal128V3(static_cast<Int128>(1)), 0,
                                            JsonbType::T_Int128);
    }

    {
        RowStoreCompactJsonbConfigGuard guard(true);
        check_decimal_row_store_jsonb_width(*serde_decimal32_4, Decimal32(1), 0, JsonbType::T_Int8);
        check_decimal_row_store_jsonb_width(*serde_decimal32_4, Decimal32(128), 0,
                                            JsonbType::T_Int16);
        check_decimal_row_store_jsonb_width(*serde_decimal32_4, Decimal32(32768), 0,
                                            JsonbType::T_Int32);
        check_decimal_row_store_jsonb_width(*serde_decimal64_1, Decimal64(1), 0, JsonbType::T_Int8);
        check_decimal_row_store_jsonb_width(
                *serde_decimal64_1, Decimal64(static_cast<Int64>(1) << 40), 0, JsonbType::T_Int64);
        check_decimal_row_store_jsonb_width(
                *serde_decimal128v2, DecimalV2Value(static_cast<Int128>(1)), 9, JsonbType::T_Int8);
        check_decimal_row_store_jsonb_width(*serde_decimal128v2,
                                            DecimalV2Value(static_cast<Int128>(1) << 40), 9,
                                            JsonbType::T_Int64);
        check_decimal_row_store_jsonb_width(*serde_decimal128v2,
                                            DecimalV2Value(static_cast<Int128>(1) << 70), 9,
                                            JsonbType::T_Int128);
        check_decimal_row_store_jsonb_width(
                *serde_decimal128v3_1, Decimal128V3(static_cast<Int128>(1)), 0, JsonbType::T_Int8);
        check_decimal_row_store_jsonb_width(*serde_decimal128v3_1,
                                            Decimal128V3(static_cast<Int128>(1) << 40), 0,
                                            JsonbType::T_Int64);
        check_decimal_row_store_jsonb_width(*serde_decimal128v3_1,
                                            Decimal128V3(static_cast<Int128>(1) << 100), 0,
                                            JsonbType::T_Int128);
    }

    auto check_encoded_value = [](auto& serde, auto expected, int scale, JsonbType expected_type,
                                  auto write_value) {
        JsonbWriterT<JsonbOutStream> jsonb_writer;
        jsonb_writer.writeStartObject();
        jsonb_writer.writeKey(static_cast<JsonbKeyValue::keyid_type>(0));
        write_value(jsonb_writer);
        jsonb_writer.writeEndObject();

        const JsonbDocument* pdoc = nullptr;
        auto st = JsonbDocument::checkAndCreateDocument(jsonb_writer.getOutput()->getBuffer(),
                                                        jsonb_writer.getOutput()->getSize(), &pdoc);
        ASSERT_TRUE(st.ok()) << st;
        auto it = (*pdoc)->begin();
        ASSERT_TRUE(it != (*pdoc)->end());
        ASSERT_EQ(it->value()->type, expected_type);
        check_decimal_row_store_jsonb_read_compat(*serde, it->value(), expected, scale);
    };

    // Backward compatibility: existing row-store data may still contain fixed-width decimal tags.
    check_encoded_value(serde_decimal32_4, Decimal32(1), 0, JsonbType::T_Int32,
                        [](JsonbWriter& writer) { writer.writeInt32(1); });
    check_encoded_value(serde_decimal64_1, Decimal64(1), 0, JsonbType::T_Int64,
                        [](JsonbWriter& writer) { writer.writeInt64(1); });
    check_encoded_value(serde_decimal128v2, DecimalV2Value(static_cast<Int128>(1)), 9,
                        JsonbType::T_Int128, [](JsonbWriter& writer) { writer.writeInt128(1); });
    check_encoded_value(serde_decimal128v3_1, Decimal128V3(static_cast<Int128>(1)), 0,
                        JsonbType::T_Int128, [](JsonbWriter& writer) { writer.writeInt128(1); });

    // The reader accepts compact tags even when compact writes are disabled.
    RowStoreCompactJsonbConfigGuard guard(false);
    check_encoded_value(serde_decimal64_1, Decimal64(1), 0, JsonbType::T_Int8,
                        [](JsonbWriter& writer) { writer.writeInt8(1); });
    check_encoded_value(serde_decimal128v2, DecimalV2Value(static_cast<Int128>(1)), 9,
                        JsonbType::T_Int8, [](JsonbWriter& writer) { writer.writeInt8(1); });
    check_encoded_value(serde_decimal128v3_1, Decimal128V3(static_cast<Int128>(1)), 0,
                        JsonbType::T_Int8, [](JsonbWriter& writer) { writer.writeInt8(1); });
}
} // namespace doris
