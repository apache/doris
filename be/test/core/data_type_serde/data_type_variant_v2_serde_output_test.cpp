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

#include <arrow/array/array_nested.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_nested.h>
#include <gtest/gtest.h>

#include <array>
#include <limits>
#include <memory>
#include <optional>
#include <orc/Vector.hh>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/data_type_serde/data_type_nullable_serde.h"
#include "core/data_type_serde/data_type_variant_v2_serde.h"
#include "core/string_buffer.hpp"
#include "core/value/variant/variant_parquet_encoding.h"
#include "exprs/function/parse/variant_string_parse.h"
#include "format/table/paimon/paimon_arrow_block_convertor.h"
#include "util/mysql_row_buffer.h"

namespace doris {
namespace {

constexpr uint32_t pack_olap_date(uint32_t year, uint32_t month, uint32_t day) {
    return (year << 9) | (month << 5) | day;
}

ColumnPtr nullable(MutableColumnPtr nested, std::span<const uint8_t> nulls) {
    auto null_map = ColumnUInt8::create();
    null_map->get_data().insert(nulls.begin(), nulls.end());
    return ColumnNullable::create(std::move(nested), std::move(null_map));
}

ColumnVariantV2::MutablePtr typed_strings(
        std::initializer_list<std::optional<std::string_view>> values) {
    auto nested = ColumnString::create();
    std::vector<uint8_t> nulls;
    for (const auto& value : values) {
        if (value) {
            nested->insert_data(value->data(), value->size());
            nulls.push_back(0);
        } else {
            nested->insert_default();
            nulls.push_back(1);
        }
    }
    return ColumnVariantV2::create_typed(nullable(std::move(nested), nulls),
                                         std::make_shared<DataTypeString>());
}

ColumnVariantV2::MutablePtr typed_doubles(std::initializer_list<double> values) {
    auto nested = ColumnFloat64::create();
    for (double value : values) {
        nested->insert_value(value);
    }
    const std::vector<uint8_t> nulls(values.size(), 0);
    return ColumnVariantV2::create_typed(nullable(std::move(nested), nulls),
                                         std::make_shared<DataTypeFloat64>());
}

ColumnVariantV2::MutablePtr typed_floats(std::initializer_list<float> values) {
    auto nested = ColumnFloat32::create();
    for (float value : values) {
        nested->insert_value(value);
    }
    const std::vector<uint8_t> nulls(values.size(), 0);
    return ColumnVariantV2::create_typed(nullable(std::move(nested), nulls),
                                         std::make_shared<DataTypeFloat32>());
}

ColumnPtr encoded_copy(const ColumnVariantV2& typed) {
    ColumnPtr copy = typed.clone();
    MutableColumnPtr mutable_copy = IColumn::mutate(std::move(copy));
    assert_cast<ColumnVariantV2&>(*mutable_copy).ensure_encoded();
    return mutable_copy;
}

ColumnVariantV2::MutablePtr encoded_json(std::initializer_list<std::string_view> rows) {
    JsonStringToVariantEncoder encoder(
            {.max_json_key_length = 1024, .throw_on_invalid_json = true});
    for (std::string_view row : rows) {
        encoder.add_json({row.data(), row.size()});
    }
    VariantBatchBuilder block = encoder.finish_batch();
    auto result = ColumnVariantV2::create();
    result->insert_encoded_batch(block);
    return result;
}

std::string cell_json(const DataTypeVariantV2SerDe& serde, const IColumn& column, size_t row) {
    auto output = ColumnString::create();
    BufferWritable writer(*output);
    DataTypeSerDe::FormatOptions options;
    const Status status = serde.serialize_one_cell_to_json(column, row, writer, options);
    EXPECT_TRUE(status.ok()) << status;
    if (!status.ok()) {
        return {};
    }
    writer.commit();
    return output->get_data_at(0).to_string();
}

std::string to_string_value(const DataTypeVariantV2SerDe& serde, const IColumn& column,
                            size_t row) {
    auto output = ColumnString::create();
    BufferWritable writer(*output);
    DataTypeSerDe::FormatOptions options;
    serde.to_string(column, row, writer, options);
    writer.commit();
    return output->get_data_at(0).to_string();
}

std::string mysql_binary(const DataTypeVariantV2SerDe& serde, const IColumn& column, size_t row,
                         bool col_const = false) {
    MysqlRowBinaryBuffer buffer;
    DataTypeSerDe::FormatOptions options;
    const Status status =
            serde.write_column_to_mysql_binary(column, buffer, row, col_const, options);
    EXPECT_TRUE(status.ok()) << status;
    if (!status.ok() || buffer.length() == 0) {
        return {};
    }
    const auto length = static_cast<uint8_t>(buffer.buf()[0]);
    EXPECT_EQ(buffer.length(), static_cast<int64_t>(length) + 1);
    return {buffer.buf() + 1, length};
}

std::optional<std::string> mysql_text(const DataTypeSerDe& serde, const IColumn& column,
                                      size_t row) {
    auto output = ColumnString::create();
    BufferWritable writer(*output);
    DataTypeSerDe::FormatOptions options;
    if (!serde.write_column_to_mysql_text(column, writer, row, options)) {
        return std::nullopt;
    }
    writer.commit();
    return output->get_data_at(0).to_string();
}

template <typename Builder, typename Array>
std::vector<std::optional<std::string>> arrow_values(const DataTypeVariantV2SerDe& serde,
                                                     const IColumn& column,
                                                     const NullMap* null_map = nullptr) {
    Builder builder;
    const Status status = serde.write_column_to_arrow(column, null_map, &builder, 0, column.size(),
                                                      cctz::utc_time_zone());
    EXPECT_TRUE(status.ok()) << status;
    std::shared_ptr<arrow::Array> output;
    EXPECT_TRUE(builder.Finish(&output).ok());
    const auto& array = assert_cast<const Array&>(*output);
    std::vector<std::optional<std::string>> result;
    for (int64_t row = 0; row < array.length(); ++row) {
        if (array.IsNull(row)) {
            result.emplace_back();
        } else {
            const auto value = array.GetView(row);
            result.emplace_back(std::string(value.data(), value.size()));
        }
    }
    return result;
}

std::vector<std::optional<std::string>> orc_values(const DataTypeVariantV2SerDe& serde,
                                                   const IColumn& column,
                                                   const NullMap* null_map = nullptr) {
    Arena arena;
    auto batch = std::make_unique<orc::StringVectorBatch>(column.size(), *orc::getDefaultPool());
    DataTypeSerDe::FormatOptions options;
    const Status status = serde.write_column_to_orc("UTC", column, null_map, batch.get(), 0,
                                                    column.size(), arena, options);
    EXPECT_TRUE(status.ok()) << status;
    std::vector<std::optional<std::string>> result;
    for (size_t row = 0; row < column.size(); ++row) {
        if (batch->notNull[row] == 0) {
            result.emplace_back();
        } else {
            result.emplace_back(std::string(batch->data[row], batch->length[row]));
        }
    }
    return result;
}

std::shared_ptr<arrow::DataType> binary_variant_arrow_type() {
    return arrow::struct_({arrow::field("value", arrow::binary(), false),
                           arrow::field("metadata", arrow::binary(), false)});
}

std::unique_ptr<arrow::StructBuilder> binary_variant_arrow_builder() {
    return std::make_unique<arrow::StructBuilder>(
            binary_variant_arrow_type(), arrow::default_memory_pool(),
            std::vector<std::shared_ptr<arrow::ArrayBuilder>> {
                    std::make_shared<arrow::BinaryBuilder>(arrow::default_memory_pool()),
                    std::make_shared<arrow::BinaryBuilder>(arrow::default_memory_pool())});
}

// The struct<metadata, value> storage that Iceberg writes into Parquet.
std::unique_ptr<arrow::StructBuilder> parquet_variant_arrow_builder() {
    return std::make_unique<arrow::StructBuilder>(
            arrow::struct_({arrow::field("metadata", arrow::binary(), false),
                            arrow::field("value", arrow::binary(), false)}),
            arrow::default_memory_pool(),
            std::vector<std::shared_ptr<arrow::ArrayBuilder>> {
                    std::make_shared<arrow::BinaryBuilder>(arrow::default_memory_pool()),
                    std::make_shared<arrow::BinaryBuilder>(arrow::default_memory_pool())});
}

// The Variant rows that the Iceberg and the Paimon writer produce for `column`, as they write them.
std::vector<std::vector<std::pair<std::string, std::string>>> table_variant_rows(
        const IColumn& column) {
    DataTypeVariantV2SerDe serde;
    auto iceberg = parquet_variant_arrow_builder();
    Status status =
            serde.write_column_to_iceberg_arrow(nullptr, column, nullptr, nullptr, iceberg.get(), 0,
                                                column.size(), cctz::utc_time_zone());
    EXPECT_TRUE(status.ok()) << status;
    auto paimon = binary_variant_arrow_builder();
    status = serde.write_column_to_paimon_arrow(nullptr, column, nullptr, nullptr, paimon.get(), 0,
                                                column.size(), cctz::utc_time_zone());
    EXPECT_TRUE(status.ok()) << status;

    std::vector<std::vector<std::pair<std::string, std::string>>> writers;
    const std::array<std::pair<arrow::StructBuilder*, int>, 2> builders {
            {{iceberg.get(), 0}, {paimon.get(), 1}}};
    for (const auto& [builder, metadata_field] : builders) {
        std::shared_ptr<arrow::Array> output;
        EXPECT_TRUE(builder->Finish(&output).ok());
        const auto& array = assert_cast<const arrow::StructArray&>(*output);
        const auto& metadata = assert_cast<const arrow::BinaryArray&>(*array.field(metadata_field));
        const auto& values =
                assert_cast<const arrow::BinaryArray&>(*array.field(1 - metadata_field));
        auto& rows = writers.emplace_back();
        for (int64_t row = 0; row < array.length(); ++row) {
            rows.emplace_back(std::string(metadata.GetView(row)), std::string(values.GetView(row)));
        }
    }
    return writers;
}

void expect_binary_variant_bytes(const DataTypeVariantV2SerDe& serde, const IColumn& column,
                                 const ColumnVariantV2& encoded,
                                 const NullMap* null_map = nullptr) {
    auto builder = binary_variant_arrow_builder();
    const Status status = serde.write_column_to_arrow(column, null_map, builder.get(), 0,
                                                      column.size(), cctz::utc_time_zone());
    ASSERT_TRUE(status.ok()) << status;

    std::shared_ptr<arrow::Array> output;
    ASSERT_TRUE(builder->Finish(&output).ok());
    const auto& array = assert_cast<const arrow::StructArray&>(*output);
    const auto& values = assert_cast<const arrow::BinaryArray&>(*array.field(0));
    const auto& metadata = assert_cast<const arrow::BinaryArray&>(*array.field(1));
    ASSERT_EQ(array.length(), static_cast<int64_t>(column.size()));
    const auto view = encoded.read_view();
    for (size_t row = 0; row < column.size(); ++row) {
        const bool expected_null = null_map != nullptr && (*null_map)[row] != 0;
        EXPECT_EQ(array.IsNull(row), expected_null);
        if (expected_null) {
            continue;
        }
        const VariantRef expected = view.value_at(row);
        const auto actual_value = values.GetView(row);
        const auto actual_metadata = metadata.GetView(row);
        EXPECT_EQ(std::string_view(actual_value.data(), actual_value.size()),
                  std::string_view(expected.value.data, expected.value.size));
        EXPECT_EQ(std::string_view(actual_metadata.data(), actual_metadata.size()),
                  std::string_view(expected.metadata.data, expected.metadata.size));
    }
}

void expect_paimon_variant_bytes(const IColumn& column, const ColumnVariantV2& encoded,
                                 const NullMap* null_map = nullptr) {
    auto builder = binary_variant_arrow_builder();
    DataTypePtr type = std::make_shared<DataTypeVariantV2>();
    const auto serde = type->get_serde();
    const auto field = arrow::field("payload", binary_variant_arrow_type(), true);
    const Status status =
            paimon::PaimonArrowBlockConvertor(arrow::schema({field}), cctz::utc_time_zone())
                    .write_column(type, *serde, column, null_map, field, builder.get(), 0,
                                  column.size(), cctz::utc_time_zone());
    ASSERT_TRUE(status.ok()) << status;

    std::shared_ptr<arrow::Array> output;
    ASSERT_TRUE(builder->Finish(&output).ok());
    const auto& array = assert_cast<const arrow::StructArray&>(*output);
    const auto& values = assert_cast<const arrow::BinaryArray&>(*array.field(0));
    const auto& metadata = assert_cast<const arrow::BinaryArray&>(*array.field(1));
    ASSERT_EQ(array.length(), static_cast<int64_t>(column.size()));
    const auto view = encoded.read_view();
    for (size_t row = 0; row < column.size(); ++row) {
        const bool expected_null = null_map != nullptr && (*null_map)[row] != 0;
        EXPECT_EQ(array.IsNull(row), expected_null);
        if (expected_null) {
            continue;
        }
        const VariantRef expected = view.value_at(row);
        const auto actual_value = values.GetView(row);
        const auto actual_metadata = metadata.GetView(row);
        EXPECT_EQ(std::string_view(actual_value.data(), actual_value.size()),
                  std::string_view(expected.value.data, expected.value.size));
        EXPECT_EQ(std::string_view(actual_metadata.data(), actual_metadata.size()),
                  std::string_view(expected.metadata.data, expected.metadata.size));
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest macros inflate the matrix.
void expect_text_surfaces(const DataTypeVariantV2SerDe& serde, const IColumn& encoded,
                          const ColumnVariantV2& typed,
                          std::span<const std::string_view> expected_json,
                          std::span<const std::string_view> expected_sql) {
    ASSERT_EQ(encoded.size(), expected_json.size());
    ASSERT_EQ(typed.size(), expected_json.size());
    ASSERT_EQ(expected_json.size(), expected_sql.size());
    for (size_t row = 0; row < expected_json.size(); ++row) {
        EXPECT_EQ(cell_json(serde, encoded, row), expected_json[row]);
        EXPECT_EQ(cell_json(serde, typed, row), expected_json[row]);
        EXPECT_EQ(to_string_value(serde, encoded, row), expected_sql[row]);
        EXPECT_EQ(to_string_value(serde, typed, row), expected_sql[row]);
        EXPECT_EQ(mysql_binary(serde, encoded, row), expected_sql[row]);
        EXPECT_EQ(mysql_binary(serde, typed, row), expected_sql[row]);
        EXPECT_EQ(mysql_text(serde, encoded, row), expected_sql[row]);
        EXPECT_EQ(mysql_text(serde, typed, row), expected_sql[row]);
    }
    std::vector<std::optional<std::string>> expected_values;
    for (std::string_view value : expected_json) {
        expected_values.emplace_back(value);
    }
    EXPECT_EQ((arrow_values<arrow::StringBuilder, arrow::StringArray>(serde, encoded)),
              expected_values);
    EXPECT_EQ((arrow_values<arrow::StringBuilder, arrow::StringArray>(serde, typed)),
              expected_values);
    EXPECT_EQ((arrow_values<arrow::LargeStringBuilder, arrow::LargeStringArray>(serde, encoded)),
              expected_values);
    EXPECT_EQ((arrow_values<arrow::LargeStringBuilder, arrow::LargeStringArray>(serde, typed)),
              expected_values);
    EXPECT_EQ(orc_values(serde, encoded), expected_values);
    EXPECT_EQ(orc_values(serde, typed), expected_values);
    EXPECT_TRUE(typed.is_typed());
}

ColumnVariantV2::MutablePtr invalid_date_column() {
    auto dates = ColumnDateV2::create();
    DateV2Value<DateV2ValueType> invalid;
    dates->insert_value(invalid);
    dates->insert_value(
            DateV2Value<DateV2ValueType>::create_from_olap_date(pack_olap_date(1970, 1, 2)));
    const std::array<uint8_t, 2> nulls {0, 0};
    return ColumnVariantV2::create_typed(nullable(std::move(dates), nulls),
                                         std::make_shared<DataTypeDateV2>());
}

} // namespace

TEST(DataTypeVariantV2SerdeOutputTest, DormantDirectClassExists) {
    DataTypeVariantV2SerDe serde;
    EXPECT_EQ(serde.get_name(), "Variant");
}

TEST(DataTypeVariantV2SerdeOutputTest, SqlScalarsFollowLegacyOutputAndDataFormatsUseJson) {
    DataTypeVariantV2SerDe serde;
    auto strings = typed_strings({std::string_view("a\"\n"), std::string_view(""), std::nullopt,
                                  std::string_view(R"({"k":1})")});
    ColumnPtr encoded_strings = encoded_copy(*strings);
    const std::array<std::string_view, 4> string_json {R"("a\"\n")", R"("")", "null",
                                                       R"("{\"k\":1}")"};
    const std::array<std::string_view, 4> string_sql {"a\"\n", "", "null", R"({"k":1})"};
    expect_text_surfaces(serde, *encoded_strings, *strings, string_json, string_sql);

    auto doubles = typed_doubles({1.25, 1e100, std::numeric_limits<double>::quiet_NaN(),
                                  std::numeric_limits<double>::infinity(),
                                  -std::numeric_limits<double>::infinity()});
    ColumnPtr encoded_doubles = encoded_copy(*doubles);
    const std::array<std::string_view, 5> double_expected {"1.25", "1e+100", R"("NaN")",
                                                           R"("Infinity")", R"("-Infinity")"};
    expect_text_surfaces(serde, *encoded_doubles, *doubles, double_expected, double_expected);
}

// A double is rendered with its shortest round-trip form, never a fixed digit count: 16
// significant digits turned 0.30000000000000004 into 0.3 and 1997.6000000000001 into 1997.6,
// two different doubles, for every reader of the document text.
TEST(DataTypeVariantV2SerdeOutputTest, DoublesRenderWithTheirShortestRoundTripForm) {
    DataTypeVariantV2SerDe serde;
    // 8.12 is the other direction: 16 significant digits rendered it as 8.119999999999999, the
    // shortest form is the text it was parsed from. The three limits pin the range: the old
    // 1.797693134862316e+308 overflows to +inf on any correctly rounded reader.
    auto doubles = typed_doubles({0.30000000000000004, 1997.6000000000001, 1997.6, 0.1, 1e16,
                                  123456789012345680.0, -2.5e-7, 8.12,
                                  std::numeric_limits<double>::max(),
                                  std::numeric_limits<double>::min(),
                                  std::numeric_limits<double>::denorm_min()});
    ColumnPtr encoded_doubles = encoded_copy(*doubles);
    const std::array<std::string_view, 11> expected {"0.30000000000000004",
                                                     "1997.6000000000001",
                                                     "1997.6",
                                                     "0.1",
                                                     "1e+16",
                                                     "1.2345678901234568e+17",
                                                     "-2.5e-07",
                                                     "8.12",
                                                     "1.7976931348623157e+308",
                                                     "2.2250738585072014e-308",
                                                     "5e-324"};
    expect_text_surfaces(serde, *encoded_doubles, *doubles, expected, expected);

    auto documents = encoded_json({R"({"s":0.30000000000000004,"q":1997.6000000000001})"});
    EXPECT_EQ(cell_json(serde, *documents, 0),
              R"({"q":1997.6000000000001,"s":0.30000000000000004})");
}

// A float renders with its shortest round-trip form too: 7 significant digits (digits10 + 1) is
// up to two short of what a binary32 can need and moved the exponent threshold to 1e7, so
// 3.1415927f rendered as 3.141593 and 12345678f as 1.234568e+07 -- not the text the element's
// own cast produces, and not the stored float when parsed back.
TEST(DataTypeVariantV2SerdeOutputTest, FloatsRenderWithTheirShortestRoundTripForm) {
    DataTypeVariantV2SerDe serde;
    auto floats = typed_floats({3.1415927f, 12345678.0f, 8.12f, 0.1f, 1e-7f,
                                std::numeric_limits<float>::max(),
                                std::numeric_limits<float>::denorm_min()});
    ColumnPtr encoded_floats = encoded_copy(*floats);
    const std::array<std::string_view, 7> expected {"3.1415927", "12345678", "8.12", "0.1", "1e-07",
                                                    "3.4028235e+38", "1e-45"};
    expect_text_surfaces(serde, *encoded_floats, *floats, expected, expected);
}

TEST(DataTypeVariantV2SerdeOutputTest, NestedValuesUseJsonOutput) {
    DataTypeVariantV2SerDe nested_serde(2);
    auto strings = typed_strings({std::string_view("x"), std::string_view("a\"\n")});
    ColumnPtr encoded_strings = encoded_copy(*strings);

    EXPECT_EQ(to_string_value(nested_serde, *strings, 0), R"("x")");
    EXPECT_EQ(to_string_value(nested_serde, *encoded_strings, 0), R"("x")");
    EXPECT_EQ(to_string_value(nested_serde, *strings, 1), R"("a\"\n")");
    EXPECT_EQ(to_string_value(nested_serde, *encoded_strings, 1), R"("a\"\n")");
}

TEST(DataTypeVariantV2SerdeOutputTest, DocumentsTemporalAndColumnJsonAreExact) {
    DataTypeVariantV2SerDe serde;
    auto documents = encoded_json({R"({"a":[1,null,"x"]})", "[]", "null"});
    EXPECT_EQ(cell_json(serde, *documents, 0), R"({"a":[1,null,"x"]})");
    EXPECT_EQ(cell_json(serde, *documents, 1), "[]");
    EXPECT_EQ(cell_json(serde, *documents, 2), "null");
    const std::vector<std::optional<std::string>> document_expected {R"({"a":[1,null,"x"]})", "[]",
                                                                     "null"};
    for (size_t row = 0; row < documents->size(); ++row) {
        EXPECT_EQ(to_string_value(serde, *documents, row), document_expected[row]);
        EXPECT_EQ(mysql_text(serde, *documents, row), document_expected[row]);
        EXPECT_EQ(mysql_binary(serde, *documents, row), *document_expected[row]);
    }
    EXPECT_EQ((arrow_values<arrow::StringBuilder, arrow::StringArray>(serde, *documents)),
              document_expected);
    EXPECT_EQ(orc_values(serde, *documents), document_expected);

    auto date = ColumnDateV2::create();
    for (auto packed : {pack_olap_date(0, 1, 1), pack_olap_date(0, 2, 28), pack_olap_date(0, 3, 1),
                        pack_olap_date(1970, 1, 2)}) {
        date->insert_value(DateV2Value<DateV2ValueType>::create_from_olap_date(packed));
    }
    const std::array<uint8_t, 4> date_not_null {};
    auto typed_date = ColumnVariantV2::create_typed(nullable(std::move(date), date_not_null),
                                                    std::make_shared<DataTypeDateV2>());
    ColumnPtr encoded_date = encoded_copy(*typed_date);
    const std::array<std::string_view, 4> date_expected {R"("0000-01-01")", R"("0000-02-28")",
                                                         R"("0000-03-01")", R"("1970-01-02")"};
    const std::array<std::string_view, 4> date_sql {"0000-01-01", "0000-02-28", "0000-03-01",
                                                    "1970-01-02"};
    expect_text_surfaces(serde, *encoded_date, *typed_date, date_expected, date_sql);

    const std::array<uint8_t, 1> not_null {0};

    auto timestamp = ColumnDateTimeV2::create();
    timestamp->insert_value(
            DateV2Value<DateTimeV2ValueType>::create_from_olap_datetime(19700101000001ULL));
    auto typed_timestamp = ColumnVariantV2::create_typed(nullable(std::move(timestamp), not_null),
                                                         std::make_shared<DataTypeDateTimeV2>(6));
    ColumnPtr encoded_timestamp = encoded_copy(*typed_timestamp);
    const std::array<std::string_view, 1> timestamp_expected {R"("1970-01-01 00:00:01.000000")"};
    const std::array<std::string_view, 1> timestamp_sql {"1970-01-01 00:00:01.000000"};
    expect_text_surfaces(serde, *encoded_timestamp, *typed_timestamp, timestamp_expected,
                         timestamp_sql);

    auto output = ColumnString::create();
    BufferWritable writer(*output);
    DataTypeSerDe::FormatOptions options;
    options.field_delim = "|";
    ASSERT_TRUE(serde.serialize_column_to_json(*documents, 0, 3, writer, options).ok());
    writer.commit();
    EXPECT_EQ(output->get_data_at(0), StringRef("{\"a\":[1,null,\"x\"]}|[]|null"));
}

TEST(DataTypeVariantV2SerdeOutputTest, ConstNullableAndOuterMasksPreserveBoundaries) {
    DataTypeVariantV2SerDe serde;
    auto one = typed_strings({std::string_view("constant")});
    ColumnPtr constant = ColumnConst::create(one->get_ptr(), 3);
    EXPECT_EQ(cell_json(serde, *constant, 2), R"("constant")");
    EXPECT_EQ(mysql_binary(serde, *one, 99, true), "constant");
    const std::vector<std::optional<std::string>> constant_expected {
            R"("constant")", R"("constant")", R"("constant")"};
    EXPECT_EQ((arrow_values<arrow::StringBuilder, arrow::StringArray>(serde, *constant)),
              constant_expected);
    EXPECT_EQ(orc_values(serde, *constant), constant_expected);
    EXPECT_TRUE(one->is_typed());

    auto primitive_null = typed_strings({std::nullopt});
    EXPECT_EQ(cell_json(serde, *primitive_null, 0), "null");
    auto outer_nested = typed_strings({std::string_view("hidden"), std::string_view("shown")});
    auto outer_nulls = ColumnUInt8::create();
    outer_nulls->get_data().push_back(1);
    outer_nulls->get_data().push_back(0);
    MutableColumnPtr outer_values = std::move(outer_nested);
    ColumnPtr outer = ColumnNullable::create(std::move(outer_values), std::move(outer_nulls));
    DataTypeNullableSerDe nullable_serde(std::make_shared<DataTypeVariantV2SerDe>());
    EXPECT_FALSE(mysql_text(nullable_serde, *outer, 0).has_value());
    EXPECT_EQ(mysql_text(nullable_serde, *outer, 1), "shown");
    auto output = ColumnString::create();
    BufferWritable writer(*output);
    DataTypeSerDe::FormatOptions options;
    ASSERT_TRUE(nullable_serde.serialize_one_cell_to_json(*outer, 0, writer, options).ok());
    writer.commit();
    EXPECT_EQ(output->get_data_at(0), StringRef("\\N"));

    auto invalid_dates = invalid_date_column();
    NullMap mask {1, 0};
    const std::vector<std::optional<std::string>> expected {std::nullopt, R"("1970-01-02")"};
    EXPECT_EQ(
            (arrow_values<arrow::StringBuilder, arrow::StringArray>(serde, *invalid_dates, &mask)),
            expected);
    EXPECT_EQ(orc_values(serde, *invalid_dates, &mask), expected);
    EXPECT_TRUE(invalid_dates->is_typed());

    arrow::StringBuilder arrow_builder;
    Status status = serde.write_column_to_arrow(*invalid_dates, nullptr, &arrow_builder, 0, 2,
                                                cctz::utc_time_zone());
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    EXPECT_EQ(arrow_builder.length(), 0);
    Arena arena;
    auto batch = std::make_unique<orc::StringVectorBatch>(2, *orc::getDefaultPool());
    batch->numElements = 7;
    status = serde.write_column_to_orc("UTC", *invalid_dates, nullptr, batch.get(), 0, 2, arena,
                                       options);
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    EXPECT_EQ(batch->numElements, 7);

    MysqlRowBinaryBuffer mysql_buffer;
    ASSERT_EQ(mysql_buffer.push_string("sentinel", 8), 0);
    const int64_t mysql_length = mysql_buffer.length();
    status = serde.write_column_to_mysql_binary(*invalid_dates, mysql_buffer, 0, false, options);
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    EXPECT_EQ(mysql_buffer.length(), mysql_length);

    arrow::StringBuilder reversed_builder;
    status = serde.write_column_to_arrow(*invalid_dates, nullptr, &reversed_builder, 2, 1,
                                         cctz::utc_time_zone());
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    EXPECT_EQ(reversed_builder.length(), 0);
    EXPECT_TRUE(invalid_dates->is_typed());
}

TEST(DataTypeVariantV2SerdeOutputTest, BinaryStructPreservesEncodedAndTypedBytesAndOuterNulls) {
    DataTypeVariantV2SerDe serde;
    auto documents = encoded_json({R"({"a":[1,null,"x"]})", R"({"hidden":true})", "null"});
    NullMap mask {0, 1, 0};
    expect_binary_variant_bytes(serde, *documents, *documents, &mask);

    auto typed = typed_strings(
            {std::string_view("plain"), std::nullopt, std::string_view(R"({"text":"value"})")});
    ColumnPtr encoded = encoded_copy(*typed);
    expect_binary_variant_bytes(serde, *typed, assert_cast<const ColumnVariantV2&>(*encoded));
    EXPECT_TRUE(typed->is_typed());
}

TEST(DataTypeVariantV2SerdeOutputTest, PaimonKeepsItsOwnBinaryLayout) {
    DataTypeVariantV2SerDe serde;
    auto values = encoded_json({R"({"a":42})"});
    auto builder = binary_variant_arrow_builder();
    const auto status = serde.write_column_to_paimon_arrow(
            nullptr, *values, nullptr, nullptr, builder.get(), 0, 1, cctz::utc_time_zone());
    ASSERT_TRUE(status.ok()) << status;
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder->Finish(&array).ok());
    const auto& storage = assert_cast<const arrow::StructArray&>(*array);
    const auto& binary = assert_cast<const arrow::BinaryArray&>(*storage.field(0));
    auto expected = values->get_value_ref(0).value;
    EXPECT_EQ(binary.GetView(0), std::string_view(expected.data, expected.size));
}

TEST(DataTypeVariantV2SerdeOutputTest, TableWritersGiveRowsTheirOwnKeysInsteadOfALargeDictionary) {
    // parse_json() encodes a batch with one dictionary of all its keys: 256 rows with a distinct
    // 200-byte key share a 52 KiB dictionary. Copied into every row it would cost 13 MiB for 2 KiB of
    // values, and 4064 such rows overflow an Arrow binary array, so the Iceberg and the Paimon writer
    // give each row a dictionary of its own key; the row still decodes to its key and value. Row 0
    // holds a 64 KiB string, which the shared dictionary does not exceed by more than 1 KiB, so it
    // keeps that dictionary. MUTATION: keeping every shared dictionary, or giving row 0 its own key
    // -> red.
    constexpr size_t ROWS = 256;
    JsonStringToVariantEncoder encoder(
            {.max_json_key_length = 1024, .throw_on_invalid_json = true});
    std::vector<std::string> keys;
    for (size_t row = 0; row < ROWS; ++row) {
        keys.push_back("k" + std::to_string(row) + std::string(200, 'x'));
        const std::string value =
                row == 0 ? "\"" + std::string(64 * 1024, 'v') + "\"" : std::to_string(row);
        const std::string document = "{\"" + keys.back() + "\":" + value + "}";
        encoder.add_json({document.data(), document.size()});
    }
    VariantBatchBuilder batch = encoder.finish_batch();
    auto column = ColumnVariantV2::create();
    column->insert_encoded_batch(batch);
    const VariantRef shared = column->get_value_ref(1);
    ASSERT_EQ(shared.metadata.dict_size(), ROWS);

    for (const auto& rows : table_variant_rows(*column)) {
        ASSERT_EQ(rows.size(), ROWS);
        EXPECT_EQ(rows[0].first, std::string_view(shared.metadata.data, shared.metadata.size));
        for (size_t row = 0; row < ROWS; ++row) {
            const VariantRef value {
                    .metadata = {.data = rows[row].first.data(), .size = rows[row].first.size()},
                    .value = {rows[row].second.data(), rows[row].second.size()}};
            if (row != 0) {
                EXPECT_EQ(value.metadata.dict_size(), 1U) << row;
            }
            ASSERT_EQ(value.basic_type(), VariantBasicType::OBJECT) << row;
            ASSERT_EQ(value.num_elements(), 1U) << row;
            uint32_t field_id = 0;
            const VariantRef child = value.object_view().value_at(0, &field_id);
            EXPECT_EQ(value.metadata.key_at(field_id).to_string(), keys[row]);
            if (row == 0) {
                EXPECT_EQ(child.get_string().size, size_t {64 * 1024});
            } else {
                EXPECT_EQ(child.get_int(), static_cast<int64_t>(row));
            }
        }
    }
}

TEST(DataTypeVariantV2SerdeOutputTest, TableWritersKeepASmallSharedDictionary) {
    // A dictionary that exceeds a row's value by at most 1 KiB is written as the batch shares it:
    // Parquet dictionary-encodes the metadata the rows then have in common, and the row is not
    // re-encoded. MUTATION: giving every row its own keys, as Flight does -> red.
    auto column = encoded_json({R"({"a":1})", R"({"b":[true,"x"]})", R"({"a":{"b":2}})"});
    for (const auto& rows : table_variant_rows(*column)) {
        ASSERT_EQ(rows.size(), column->size());
        for (size_t row = 0; row < column->size(); ++row) {
            const VariantRef expected = column->get_value_ref(row);
            EXPECT_EQ(rows[row].first,
                      std::string_view(expected.metadata.data, expected.metadata.size));
            EXPECT_EQ(rows[row].second, std::string_view(expected.value.data, expected.value.size));
        }
    }
}

TEST(DataTypeVariantV2SerdeOutputTest, BinaryStructRejectsUnsupportedPrimitive) {
    DataTypeVariantV2SerDe serde;
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    auto row = builder.begin_row();
    row.add_time_ntz_micros(1'500'000);
    row.finish();
    auto encoded = ColumnVariantV2::create();
    encoded->insert_encoded_batch(builder.finish_batch());
    auto arrow_builder = binary_variant_arrow_builder();
    const Status status = serde.write_column_to_arrow(*encoded, nullptr, arrow_builder.get(), 0,
                                                      encoded->size(), cctz::utc_time_zone());
    EXPECT_EQ(status.code(), ErrorCode::NOT_IMPLEMENTED_ERROR);
    EXPECT_NE(status.to_string().find(
                      "Binary Variant V2 Arrow encoding does not support primitive id 17"),
              std::string::npos);
    EXPECT_EQ(arrow_builder->length(), 0);
}

TEST(PaimonArrowBlockConvertorTest, BinaryStructPreservesEncodedAndTypedBytesAndOuterNulls) {
    auto documents = encoded_json({R"({"a":[1,null,"x"]})", R"({"hidden":true})", "null"});
    NullMap mask {0, 1, 0};
    expect_paimon_variant_bytes(*documents, *documents, &mask);

    auto typed = typed_strings(
            {std::string_view("plain"), std::nullopt, std::string_view(R"({"text":"value"})")});
    ColumnPtr encoded = encoded_copy(*typed);
    expect_paimon_variant_bytes(*typed, assert_cast<const ColumnVariantV2&>(*encoded));
    EXPECT_TRUE(typed->is_typed());
}

TEST(PaimonArrowBlockConvertorTest, NestedArrayUsesPaimonSerdeRecursively) {
    auto variants = encoded_json({R"({"id":1})", R"({"hidden":true})", R"([true,"x"])", "null"});
    const auto expected = variants->read_view();
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({2, 4});
    // DataTypeArray always wraps its element type in Nullable, including VARIANT.
    auto nulls = ColumnUInt8::create(4, 0);
    nulls->get_data()[1] = 1;
    auto elements = ColumnNullable::create(std::move(variants), std::move(nulls));
    auto array = ColumnArray::create(std::move(elements), std::move(offsets));

    DataTypePtr variant_type = std::make_shared<DataTypeVariantV2>();
    DataTypePtr array_type = std::make_shared<DataTypeArray>(variant_type);
    auto arrow_type = arrow::list(binary_variant_arrow_type());
    auto field = arrow::field("payloads", arrow_type, false);
    std::unique_ptr<arrow::ArrayBuilder> builder;
    ASSERT_TRUE(arrow::MakeBuilder(arrow::default_memory_pool(), arrow_type, &builder).ok());

    const auto serde = array_type->get_serde();
    Status status = paimon::PaimonArrowBlockConvertor(arrow::schema({field}), cctz::utc_time_zone())
                            .write_column(array_type, *serde, *array, nullptr, field, builder.get(),
                                          0, array->size(), cctz::utc_time_zone());
    ASSERT_TRUE(status.ok()) << status;

    std::shared_ptr<arrow::Array> output;
    ASSERT_TRUE(builder->Finish(&output).ok());
    const auto& lists = assert_cast<const arrow::ListArray&>(*output);
    const auto& structs = assert_cast<const arrow::StructArray&>(*lists.values());
    const auto& values = assert_cast<const arrow::BinaryArray&>(*structs.field(0));
    const auto& metadata = assert_cast<const arrow::BinaryArray&>(*structs.field(1));
    ASSERT_TRUE(output->ValidateFull().ok());
    ASSERT_EQ(4, structs.length());
    EXPECT_TRUE(structs.IsNull(1));
    EXPECT_FALSE(structs.IsNull(3));
    for (size_t row : {0, 2, 3}) {
        const VariantRef value = expected.value_at(row);
        const auto actual_value = values.GetView(row);
        const auto actual_metadata = metadata.GetView(row);
        EXPECT_EQ(std::string_view(actual_value.data(), actual_value.size()),
                  std::string_view(value.value.data, value.value.size));
        EXPECT_EQ(std::string_view(actual_metadata.data(), actual_metadata.size()),
                  std::string_view(value.metadata.data, value.metadata.size));
    }
}

TEST(PaimonArrowBlockConvertorTest, BinaryStructRejectsUnsupportedPaimonPrimitive) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    auto row = builder.begin_row();
    row.add_time_ntz_micros(1'500'000);
    row.finish();
    auto encoded = ColumnVariantV2::create();
    encoded->insert_encoded_batch(builder.finish_batch());
    auto arrow_builder = binary_variant_arrow_builder();
    DataTypePtr type = std::make_shared<DataTypeVariantV2>();
    const auto serde = type->get_serde();
    const auto field = arrow::field("payload", binary_variant_arrow_type(), true);
    const Status status =
            paimon::PaimonArrowBlockConvertor(arrow::schema({field}), cctz::utc_time_zone())
                    .write_column(type, *serde, *encoded, nullptr, field, arrow_builder.get(), 0,
                                  encoded->size(), cctz::utc_time_zone());
    EXPECT_EQ(status.code(), ErrorCode::NOT_IMPLEMENTED_ERROR);
    EXPECT_NE(status.to_string().find(
                      "Binary Variant V2 Arrow encoding does not support primitive id 17"),
              std::string::npos);
    EXPECT_EQ(arrow_builder->length(), 0);
}

} // namespace doris
