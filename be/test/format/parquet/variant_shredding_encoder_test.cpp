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

#include "format/parquet/variant_shredding_encoder.h"

#include <arrow/api.h>
#include <gtest/gtest.h>

#include <array>

#include "core/column/variant_v2/column_variant_v2.h"
#include "exprs/function/parse/variant_string_parse.h"

namespace doris {
namespace {

MutableColumnPtr variants(std::initializer_list<std::string_view> json) {
    JsonStringToVariantEncoder encoder(
            {.max_json_key_length = 1024, .throw_on_invalid_json = true});
    for (auto value : json) {
        encoder.add_json({value.data(), value.size()});
    }
    auto column = ColumnVariantV2::create();
    column->insert_encoded_batch(encoder.finish_batch());
    return column;
}

std::shared_ptr<arrow::StructArray> finish(arrow::StructBuilder& builder) {
    auto output = builder.Finish().ValueOrDie();
    EXPECT_TRUE(output->ValidateFull().ok());
    return std::static_pointer_cast<arrow::StructArray>(output);
}

const arrow::StructArray& group(const arrow::StructArray& parent, int i) {
    return static_cast<const arrow::StructArray&>(*parent.field(i));
}

const arrow::BinaryArray& bytes(const arrow::StructArray& parent, int i) {
    return static_cast<const arrow::BinaryArray&>(*parent.field(i));
}

VariantRef fragment(const arrow::StructArray& root, const arrow::BinaryArray& residual, int row) {
    auto metadata = bytes(root, 0).GetView(row);
    auto value = residual.GetView(row);
    return {{metadata.data(), metadata.size()}, {value.data(), value.size()}};
}

void expect_shredded_metadata_keys(const arrow::StructArray& root, int row,
                                   std::initializer_list<std::string_view> keys) {
    const auto encoded = bytes(root, 0).GetView(row);
    const VariantMetadataRef metadata {encoded.data(), encoded.size()};
    EXPECT_TRUE(metadata.sorted_strings());
    ASSERT_EQ(metadata.dict_size(), keys.size());
    uint32_t index = 0;
    for (const auto key : keys) {
        EXPECT_EQ(metadata.key_at(index++), StringRef(key.data(), key.size()));
    }
}

TEST(VariantShreddingEncoderTest, ParsesExplicitSchemaAndRejectsInvalidLayouts) {
    std::shared_ptr<arrow::DataType> type;
    ASSERT_TRUE(
            ParquetVariantShreddingEncoder::parse_schema(
                    R"json({"id":"int64","nested":{"amount":"decimal(20,4)","when":"timestamp_ntz"}})json",
                    &type)
                    .ok());
    ASSERT_EQ(type->num_fields(), 3);
    EXPECT_FALSE(type->field(0)->nullable());
    EXPECT_TRUE(type->field(1)->nullable());
    EXPECT_TRUE(type->field(2)->nullable());
    const auto& fields = type->field(2)->type()->fields();
    ASSERT_EQ(fields.size(), 2);
    EXPECT_FALSE(fields[0]->nullable());
    EXPECT_FALSE(fields[1]->nullable());
    EXPECT_EQ(fields[0]->type()->field(1)->type()->id(), arrow::Type::INT64);
    EXPECT_EQ(fields[1]->type()->field(1)->type()->field(0)->type()->field(1)->type()->ToString(),
              "decimal128(20, 4)");
    std::shared_ptr<arrow::DataType> ddl;
    ASSERT_TRUE(
            ParquetVariantShreddingEncoder::parse_schema(" STRUCT<id:BIGINT, nested:struct<amount: "
                                                         "decimal(20, 4), when:timestamp_ntz>> ",
                                                         &ddl)
                    .ok());
    EXPECT_TRUE(type->Equals(*ddl));
    for (auto invalid : {"struct<>", "struct<a:int,a:int>", "struct<a:decimal(2,3)>", "[1]", "{}",
                         R"({"x":{}})", R"({"x":"missing"})", R"json({"x":"decimal(4,5)"})json",
                         R"({"x":"int8","x":"int64"})", R"({"x":1})", "{", R"({"":"string"})"}) {
        EXPECT_TRUE(ParquetVariantShreddingEncoder::parse_schema(invalid, &type)
                            .is<ErrorCode::INVALID_ARGUMENT>())
                << invalid;
    }
}

TEST(VariantShreddingEncoderTest, InfersWideIntegersAndRejectsConflictingOrSparseKeys) {
    auto column = variants({R"({"i":1,"mixed":"x","rare":1,"obj":{"leaf":3}})",
                            R"({"i":65536,"mixed":7,"obj":{"leaf":4}})",
                            R"({"i":9007199254740993,"obj":{"leaf":5}})"});
    std::shared_ptr<arrow::DataType> type;
    ASSERT_TRUE(ParquetVariantShreddingEncoder::infer_schema(*column, {}, &type).ok());
    ASSERT_NE(type, nullptr);
    const auto& object = *type->field(2)->type();
    ASSERT_EQ(object.num_fields(), 2);
    EXPECT_EQ(object.field(0)->name(), "i");
    EXPECT_EQ(object.field(0)->type()->field(1)->type()->id(), arrow::Type::INT64);
    EXPECT_EQ(object.field(1)->name(), "obj");
    EXPECT_EQ(object.field(1)->type()->field(1)->type()->field(0)->name(), "leaf");
}

TEST(VariantShreddingEncoderTest, EncodesMissingAndNullAndUsesOneDictionaryForNestedResiduals) {
    std::shared_ptr<arrow::DataType> type;
    ASSERT_TRUE(ParquetVariantShreddingEncoder::parse_schema(
                        R"({"k":"int64","object":{"n":"int64"}})", &type)
                        .ok());
    auto first = variants({R"({"k":4,"object":{"n":8}})", R"({})", R"({"k":null})", "null", "false",
                           R"([{"arrayKey":1}])"});
    auto second = variants({R"({"k":[{"arrayKey":2}],"object":{"n":{"deepKey":7},"r":6},"z":9})",
                            R"({"k":10})", R"({"object":{}})", R"({"k":11})"});
    auto builder = arrow::MakeBuilder(type).ValueOrDie();
    auto& values = static_cast<arrow::StructBuilder&>(*builder);
    ASSERT_TRUE(ParquetVariantShreddingEncoder::append(*first, {}, 0, first->size(), values).ok());
    const std::array<uint8_t, 4> nulls {0, 0, 0, 1};
    ASSERT_TRUE(
            ParquetVariantShreddingEncoder::append(*second, nulls, 0, second->size(), values).ok());
    auto result = finish(values);
    ASSERT_EQ(result->length(), 10);
    const auto& top = group(*result, 2);
    const auto& k = group(top, 0);
    const auto& nested = group(top, 1);
    const auto& nested_data = group(nested, 1);
    const auto& n = group(nested_data, 0);
    const auto& ints = static_cast<const arrow::Int64Array&>(*k.field(1));
    const auto empty =
            std::string_view(VARIANT_EMPTY_METADATA.data(), VARIANT_EMPTY_METADATA.size());

    EXPECT_EQ(ints.Value(0), 4);
    expect_shredded_metadata_keys(*result, 0, {"k", "n", "object"});
    EXPECT_TRUE(bytes(*result, 1).IsNull(0));
    EXPECT_EQ(bytes(*result, 0).GetView(1), empty);
    EXPECT_TRUE(bytes(*result, 1).IsNull(1)); // {} still has a present typed_value.
    EXPECT_TRUE(k.IsValid(1));
    EXPECT_TRUE(bytes(k, 0).IsNull(1));
    EXPECT_TRUE(ints.IsNull(1));
    expect_shredded_metadata_keys(*result, 2, {"k"});
    EXPECT_EQ(bytes(k, 0).GetView(2), std::string_view("\0", 1));
    EXPECT_TRUE(ints.IsNull(2));
    EXPECT_EQ(bytes(*result, 0).GetView(3), empty);
    EXPECT_EQ(bytes(*result, 1).GetView(3), std::string_view("\0", 1));
    EXPECT_TRUE(top.IsNull(3));
    EXPECT_EQ(bytes(*result, 0).GetView(4), empty);
    EXPECT_FALSE(fragment(*result, bytes(*result, 1), 4).get_bool());
    EXPECT_TRUE(top.IsNull(4));
    auto array = fragment(*result, bytes(*result, 1), 5);
    EXPECT_TRUE(top.IsNull(5));
    VariantRef member;
    ASSERT_TRUE(array.array_at(0).object_find(StringRef("arrayKey"), &member));
    EXPECT_EQ(member.get_int(), 1);

    auto residual = fragment(*result, bytes(*result, 1), 6);
    expect_shredded_metadata_keys(*result, 6,
                                  {"arrayKey", "deepKey", "k", "n", "object", "r", "z"});
    EXPECT_EQ(residual.num_elements(), 1);
    EXPECT_FALSE(residual.object_find(StringRef("k"), &member));
    EXPECT_FALSE(residual.object_find(StringRef("object"), &member));
    ASSERT_TRUE(residual.object_find(StringRef("z"), &member));
    EXPECT_EQ(member.get_int(), 9);
    ASSERT_TRUE(fragment(*result, bytes(k, 0), 6)
                        .array_at(0)
                        .object_find(StringRef("arrayKey"), &member));
    EXPECT_EQ(member.get_int(), 2);
    ASSERT_TRUE(fragment(*result, bytes(nested, 0), 6).object_find(StringRef("r"), &member));
    EXPECT_EQ(member.get_int(), 6);
    ASSERT_TRUE(fragment(*result, bytes(n, 0), 6).object_find(StringRef("deepKey"), &member));
    EXPECT_EQ(member.get_int(), 7);
    expect_shredded_metadata_keys(*result, 7, {"k"});
    EXPECT_EQ(ints.Value(7), 10);
    EXPECT_TRUE(nested_data.IsNull(7));
    expect_shredded_metadata_keys(*result, 8, {"object"});
    EXPECT_TRUE(nested_data.IsValid(8));
    EXPECT_TRUE(result->IsNull(9));
}

TEST(VariantShreddingEncoderTest, DeduplicatesNamesAcrossShreddedFieldsAndResiduals) {
    std::shared_ptr<arrow::DataType> type;
    ASSERT_TRUE(ParquetVariantShreddingEncoder::parse_schema(
                        R"({"k":"int64","object":{"k":"int64","n":"int64"}})", &type)
                        .ok());
    auto column = variants({R"({"k":4,"object":{"k":5,"n":{"k":6}}})"});
    auto builder = arrow::MakeBuilder(type).ValueOrDie();
    auto& values = static_cast<arrow::StructBuilder&>(*builder);
    ASSERT_TRUE(
            ParquetVariantShreddingEncoder::append(*column, {}, 0, column->size(), values).ok());
    auto result = finish(values);

    expect_shredded_metadata_keys(*result, 0, {"k", "n", "object"});
    const auto& top = group(*result, 2);
    const auto& nested = group(group(top, 1), 1);
    EXPECT_EQ(static_cast<const arrow::Int64Array&>(*group(top, 0).field(1)).Value(0), 4);
    EXPECT_EQ(static_cast<const arrow::Int64Array&>(*group(nested, 0).field(1)).Value(0), 5);
    auto residual = fragment(*result, bytes(group(nested, 1), 0), 0);
    VariantRef member;
    ASSERT_TRUE(residual.object_find(StringRef("k"), &member));
    EXPECT_EQ(member.get_int(), 6);
}

TEST(VariantShreddingEncoderTest, DoesNotInferForUnsupportedOrNullInput) {
    for (const auto& column :
         {variants({"null", "3", "[]", "{}"}), variants({R"({"k":1})", R"({"k":"x"})"}),
          variants({R"({"a":[]})", R"({"a":[2]})"})}) {
        std::shared_ptr<arrow::DataType> type;
        ASSERT_TRUE(ParquetVariantShreddingEncoder::infer_schema(*column, {}, &type).ok());
        EXPECT_EQ(type, nullptr);
    }
    auto sql_null = variants({R"({"ignored":7})"});
    const std::array<uint8_t, 1> nulls {1};
    std::shared_ptr<arrow::DataType> type;
    ASSERT_TRUE(ParquetVariantShreddingEncoder::infer_schema(*sql_null, nulls, &type).ok());
    EXPECT_EQ(type, nullptr);
}

} // namespace
} // namespace doris
