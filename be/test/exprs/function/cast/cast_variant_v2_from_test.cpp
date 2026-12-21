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

#include <array>
#include <limits>
#include <string_view>

#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_ipv6.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_time.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/field.h"
#include "core/value/uuid_value.h"
#include "core/value/variant/variant_batch_builder.h"
#include "core/value/vdatetime_value.h"
#include "exprs/function/cast/variant_v2/cast_variant_v2.h"
#include "exprs/function/cast/variant_v2/cast_variant_v2_internal.h"
#include "gtest/gtest.h"
#include "runtime/runtime_state.h"
#include "util/jsonb_utils.h"

namespace doris::CastWrapper {
namespace {

struct CastResult {
    Status status;
    ColumnPtr column;
    ColumnPtr initial_result;
};

CastResult execute_from_variant(const ColumnPtr& source, const DataTypePtr& target_type,
                                const NullMap::value_type* null_map = nullptr,
                                std::string_view timezone = "UTC") {
    auto variant_type = std::make_shared<DataTypeVariantV2>();
    ColumnPtr initial_result = target_type->create_column();
    Block block {{source, variant_type, "source"}, {initial_result, target_type, "result"}};
    RuntimeState state;
    state.set_timezone(std::string(timezone));
    Status status = create_cast_from_variant_v2_wrapper(target_type, CastOptions {})(
            &state, block.get_by_position(0), block.get_by_position(1), source->size(), null_map);
    return CastResult {.status = std::move(status),
                       .column = block.get_by_position(1).column,
                       .initial_result = std::move(initial_result)};
}

ColumnVariantV2::MutablePtr finish(VariantBatchBuilder* builder) {
    VariantBatchBuilder block = builder->finish_batch();
    auto result = ColumnVariantV2::create();
    result->insert_encoded_batch(block);
    return result;
}

ColumnVariantV2::MutablePtr mixed_scalar_values() {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 4});
    {
        auto row = builder.begin_row();
        row.add_string(StringRef("42"));
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_int(7);
        row.finish();
    }
    {
        auto row = builder.begin_row();
        auto object = row.start_object();
        object.add_key(StringRef("a"));
        row.add_int(1);
        object.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_null();
        row.finish();
    }
    return finish(&builder);
}

ColumnVariantV2::MutablePtr typed_ints() {
    auto values = ColumnInt32::create();
    values->get_data().push_back(42);
    values->get_data().push_back(0);
    values->get_data().push_back(-3);
    auto nulls = ColumnUInt8::create();
    nulls->get_data().push_back(0);
    nulls->get_data().push_back(1);
    nulls->get_data().push_back(0);
    return ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(nulls)),
            std::make_shared<DataTypeInt32>());
}

ColumnVariantV2::MutablePtr typed_strings() {
    auto values = ColumnString::create();
    values->insert_data("alice", 5);
    values->insert_data("bob", 3);
    values->insert_data("carol", 5);
    return ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), ColumnUInt8::create(3, 0)),
            std::make_shared<DataTypeString>());
}

const ColumnNullable& nullable_result(const ColumnPtr& column) {
    return assert_cast<const ColumnNullable&>(*column);
}

std::string jsonb_text(const IColumn& column, size_t row) {
    const StringRef document = column.get_data_at(row);
    return JsonbToJson::jsonb_to_json_string(document.data, document.size);
}

void expect_datetime(const ColumnDateTimeV2& values, size_t row, int year, int month, int day,
                     int hour, int minute, int second, int microsecond) {
    DateV2Value<DateTimeV2ValueType> value {values.get_data()[row]};
    EXPECT_EQ(value.year(), year) << row;
    EXPECT_EQ(value.month(), month) << row;
    EXPECT_EQ(value.day(), day) << row;
    EXPECT_EQ(value.hour(), hour) << row;
    EXPECT_EQ(value.minute(), minute) << row;
    EXPECT_EQ(value.second(), second) << row;
    EXPECT_EQ(value.microsecond(), microsecond) << row;
}

} // namespace

TEST(CastVariantV2FromTest, DormantFactoryExists) {
    EXPECT_TRUE(static_cast<bool>(create_cast_from_variant_v2_wrapper(
            std::make_shared<DataTypeInt32>(), CastOptions {})));
}

TEST(CastVariantV2FromTest, UnsupportedTargetReturnsAnErrorInsteadOfNullRows) {
    CastResult cast = execute_from_variant(typed_ints(), std::make_shared<DataTypeTimeV2>());
    EXPECT_TRUE(cast.status.is<ErrorCode::INVALID_ARGUMENT>()) << cast.status;
    EXPECT_EQ(cast.column.get(), cast.initial_result.get());
}

TEST(CastVariantV2FromTest, EncodedScalarGroupsRestoreInputOrderAndNullFailures) {
    ColumnPtr source = mixed_scalar_values();
    CastResult cast = execute_from_variant(source, std::make_shared<DataTypeInt32>());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    const auto& values = assert_cast<const ColumnInt32&>(nullable.get_nested_column());
    ASSERT_EQ(values.size(), 4);
    EXPECT_EQ(nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(values.get_data()[0], 42);
    EXPECT_EQ(nullable.get_null_map_data()[1], 0);
    EXPECT_EQ(values.get_data()[1], 7);
    EXPECT_EQ(nullable.get_null_map_data()[2], 1);
    EXPECT_EQ(nullable.get_null_map_data()[3], 1);
}

TEST(CastVariantV2FromTest, TypedScalarDelegatesToConcreteNonStrictCast) {
    ColumnPtr source = typed_ints();
    CastResult cast = execute_from_variant(source, std::make_shared<DataTypeInt64>());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    const auto& values = assert_cast<const ColumnInt64&>(nullable.get_nested_column());
    EXPECT_EQ(values.get_data()[0], 42);
    EXPECT_EQ(nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(nullable.get_null_map_data()[1], 1);
    EXPECT_EQ(values.get_data()[2], -3);
    EXPECT_EQ(nullable.get_null_map_data()[2], 0);
    EXPECT_TRUE(assert_cast<const ColumnVariantV2&>(*source).is_typed());

    constexpr std::array<NullMap::value_type, 3> FORCED_NULLS {1, 0, 0};
    CastResult masked =
            execute_from_variant(source, std::make_shared<DataTypeInt64>(), FORCED_NULLS.data());
    ASSERT_TRUE(masked.status.ok()) << masked.status;
    const auto& merged_nulls = nullable_result(masked.column).get_null_map_data();
    EXPECT_EQ(merged_nulls[0], 1);
    EXPECT_EQ(merged_nulls[1], 1);
    EXPECT_EQ(merged_nulls[2], 0);
}

TEST(CastVariantV2FromTest, IpTargetsDelegateToConcreteNonStrictCast) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 3});
    {
        auto row = builder.begin_row();
        row.add_string(StringRef("192.0.2.1"));
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_string(StringRef("2001:db8::1"));
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_string(StringRef("invalid"));
        row.finish();
    }
    ColumnPtr source = finish(&builder);

    CastResult ipv4_cast = execute_from_variant(source, std::make_shared<DataTypeIPv4>());
    ASSERT_TRUE(ipv4_cast.status.ok()) << ipv4_cast.status;
    const auto& ipv4_nullable = nullable_result(ipv4_cast.column);
    const auto& ipv4_values = assert_cast<const ColumnIPv4&>(ipv4_nullable.get_nested_column());
    IPv4 expected_ipv4 {};
    ASSERT_TRUE(IPv4Value::from_string(expected_ipv4, "192.0.2.1"));
    EXPECT_EQ(ipv4_values.get_data()[0], expected_ipv4);
    EXPECT_EQ(ipv4_nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(ipv4_nullable.get_null_map_data()[1], 1);
    EXPECT_EQ(ipv4_nullable.get_null_map_data()[2], 1);

    CastResult ipv6_cast = execute_from_variant(source, std::make_shared<DataTypeIPv6>());
    ASSERT_TRUE(ipv6_cast.status.ok()) << ipv6_cast.status;
    const auto& ipv6_nullable = nullable_result(ipv6_cast.column);
    const auto& ipv6_values = assert_cast<const ColumnIPv6&>(ipv6_nullable.get_nested_column());
    IPv6 expected_ipv6 {};
    ASSERT_TRUE(IPv6Value::from_string(expected_ipv6, "2001:db8::1"));
    EXPECT_EQ(ipv6_nullable.get_null_map_data()[0], 1);
    EXPECT_EQ(ipv6_values.get_data()[1], expected_ipv6);
    EXPECT_EQ(ipv6_nullable.get_null_map_data()[1], 0);
    EXPECT_EQ(ipv6_nullable.get_null_map_data()[2], 1);
}

TEST(CastVariantV2FromTest, StringUsesConcreteScalarsAndExplicitDocumentRules) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 5});
    {
        auto row = builder.begin_row();
        auto object = row.start_object();
        object.add_key(StringRef("a"));
        row.add_int(1);
        object.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_string(StringRef("raw"));
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_null();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_date(0);
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_int(-9);
        row.finish();
    }
    ColumnPtr source = finish(&builder);
    CastResult cast = execute_from_variant(source, std::make_shared<DataTypeString>());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    const auto& strings = assert_cast<const ColumnString&>(nullable.get_nested_column());
    ASSERT_EQ(strings.size(), 5);
    EXPECT_EQ(strings.get_data_at(0), StringRef(R"({"a":1})"));
    EXPECT_EQ(strings.get_data_at(1), StringRef("raw"));
    EXPECT_EQ(strings.get_data_at(2), StringRef("null"));
    EXPECT_EQ(strings.get_data_at(3), StringRef("1970-01-01"));
    EXPECT_EQ(strings.get_data_at(4), StringRef("-9"));
    EXPECT_FALSE(nullable.has_null());
}

TEST(CastVariantV2FromTest, TypedInnerNullStringifiesAsLiteralNull) {
    CastResult cast = execute_from_variant(typed_ints(), std::make_shared<DataTypeString>());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    const auto& strings = assert_cast<const ColumnString&>(nullable.get_nested_column());
    EXPECT_EQ(strings.get_data_at(0), StringRef("42"));
    EXPECT_EQ(strings.get_data_at(1), StringRef("null"));
    EXPECT_EQ(strings.get_data_at(2), StringRef("-3"));
    EXPECT_FALSE(nullable.has_null());
}

TEST(CastVariantV2FromTest, TypedStringIdentityReusesPayload) {
    ColumnPtr source = typed_strings();
    const auto& typed = assert_cast<const ColumnVariantV2&>(*source);
    const auto& source_nullable = assert_cast<const ColumnNullable&>(typed.typed_column());

    CastResult identity = execute_from_variant(source, std::make_shared<DataTypeString>());
    ASSERT_TRUE(identity.status.ok()) << identity.status;
    EXPECT_EQ(identity.column.get(), &typed.typed_column());

    constexpr std::array<NullMap::value_type, 3> FORCED_NULLS {0, 1, 0};
    CastResult masked =
            execute_from_variant(source, std::make_shared<DataTypeString>(), FORCED_NULLS.data());
    ASSERT_TRUE(masked.status.ok()) << masked.status;
    const auto& masked_nullable = nullable_result(masked.column);
    EXPECT_EQ(masked_nullable.get_nested_column_ptr().get(),
              source_nullable.get_nested_column_ptr().get());
    EXPECT_EQ(masked_nullable.get_null_map_data(), (NullMap {0, 1, 0}));
}

TEST(CastVariantV2FromTest, TypedStringPreservesForcedInnerNullSemantics) {
    auto values = ColumnString::create();
    values->insert_data("alice", 5);
    values->insert_default();
    values->insert_data("carol", 5);
    auto inner_nulls = ColumnUInt8::create();
    inner_nulls->insert_value(0);
    inner_nulls->insert_value(1);
    inner_nulls->insert_value(0);
    ColumnPtr source = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(inner_nulls)),
            std::make_shared<DataTypeString>());

    CastResult visible_null = execute_from_variant(source, std::make_shared<DataTypeString>());
    ASSERT_TRUE(visible_null.status.ok()) << visible_null.status;
    const auto& visible_nullable = nullable_result(visible_null.column);
    const auto& visible_strings =
            assert_cast<const ColumnString&>(visible_nullable.get_nested_column());
    EXPECT_EQ(visible_strings.get_data_at(1), StringRef("null"));
    EXPECT_FALSE(visible_nullable.has_null());

    constexpr std::array<NullMap::value_type, 3> FORCED_NULLS {0, 1, 0};
    CastResult masked =
            execute_from_variant(source, std::make_shared<DataTypeString>(), FORCED_NULLS.data());
    ASSERT_TRUE(masked.status.ok()) << masked.status;
    const auto& masked_nullable = nullable_result(masked.column);
    const auto& typed = assert_cast<const ColumnVariantV2&>(*source);
    const auto& source_nullable = assert_cast<const ColumnNullable&>(typed.typed_column());
    EXPECT_EQ(masked_nullable.get_nested_column_ptr().get(),
              source_nullable.get_nested_column_ptr().get());
    const auto& masked_strings =
            assert_cast<const ColumnString&>(masked_nullable.get_nested_column());
    EXPECT_EQ(masked_strings.get_data_at(0), StringRef("alice"));
    EXPECT_EQ(masked_strings.get_data_at(2), StringRef("carol"));
    EXPECT_EQ(masked_nullable.get_null_map_data(), (NullMap {0, 1, 0}));

    constexpr std::array<NullMap::value_type, 3> OTHER_NULLS {1, 0, 0};
    CastResult mixed =
            execute_from_variant(source, std::make_shared<DataTypeString>(), OTHER_NULLS.data());
    ASSERT_TRUE(mixed.status.ok()) << mixed.status;
    const auto& mixed_nullable = nullable_result(mixed.column);
    EXPECT_EQ(mixed_nullable.get_null_map_data(), (NullMap {1, 0, 0}));
    EXPECT_EQ(mixed_nullable.get_nested_column().get_data_at(1), StringRef("null"));
}

TEST(CastVariantV2FromTest, TypedStringDropsPayloadUnderMatchingNulls) {
    auto values = ColumnString::create();
    values->insert_data("hidden", 6);
    values->insert_data("alice", 5);
    values->insert_data("hidden", 6);
    constexpr std::array<NullMap::value_type, 3> NULLS {1, 0, 1};
    auto inner_nulls = ColumnUInt8::create();
    for (auto flag : NULLS) {
        inner_nulls->insert_value(flag);
    }
    ColumnPtr source = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(inner_nulls)),
            std::make_shared<DataTypeString>());

    CastResult result =
            execute_from_variant(source, std::make_shared<DataTypeString>(), NULLS.data());
    ASSERT_TRUE(result.status.ok()) << result.status;
    const auto& nullable = nullable_result(result.column);
    EXPECT_EQ(nullable.get_null_map_data(), (NullMap {1, 0, 1}));
    const auto& strings = assert_cast<const ColumnString&>(nullable.get_nested_column());
    EXPECT_EQ(strings.get_data_at(1), StringRef("alice"));
    EXPECT_EQ(strings.get_chars().size(), 5);
}

TEST(CastVariantV2FromTest, TypedStringDropsInvalidBytesUnderNonzeroNulls) {
    auto values = ColumnString::create();
    values->insert_data("ok", 2);
    values->insert_data("\xff", 1);
    values->insert_default();
    auto nulls = ColumnUInt8::create();
    constexpr std::array<uint8_t, 3> MASK {0, 2, 1};
    nulls->get_data().insert(MASK.begin(), MASK.end());
    ColumnPtr source = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(nulls)),
            std::make_shared<DataTypeString>());

    auto result = execute_from_variant(source, std::make_shared<DataTypeString>(), MASK.data());
    ASSERT_TRUE(result.status.ok()) << result.status;
    const auto& output = nullable_result(result.column);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_TRUE(output.is_null_at(2));
    EXPECT_EQ(assert_cast<const ColumnString&>(output.get_nested_column()).get_chars().size(), 2);
}

TEST(CastVariantV2FromTest, TypedStringReleasesFilteredPayload) {
    auto values = ColumnString::create();
    const std::string wide(1 << 20, 'x');
    values->insert_data(wide.data(), wide.size());
    values->insert_data("alice", 5);
    values->insert_default();
    IColumn::Filter keep {0, 1, 1};
    ASSERT_EQ(values->filter(keep), 2);
    ASSERT_GE(values->allocated_bytes(), wide.size());

    auto nulls = ColumnUInt8::create(2, 0);
    nulls->get_data()[1] = 1;
    ColumnPtr source = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(nulls)),
            std::make_shared<DataTypeString>());
    constexpr std::array<NullMap::value_type, 2> MASK {0, 1};
    CastResult result =
            execute_from_variant(source, std::make_shared<DataTypeString>(), MASK.data());
    ASSERT_TRUE(result.status.ok()) << result.status;
    const auto& nullable = nullable_result(result.column);
    EXPECT_EQ(nullable.get_null_map_data(), (NullMap {0, 1}));
    EXPECT_EQ(nullable.get_nested_column().get_data_at(0), StringRef("alice"));
    EXPECT_LT(nullable.allocated_bytes(), wide.size());
}

TEST(CastVariantV2FromTest, TypedStringUsesCanonicalTimestampScale) {
    DateV2Value<DateTimeV2ValueType> value;
    value.unchecked_set_time(2024, 1, 2, 3, 4, 5, 123000);
    auto values = ColumnDateTimeV2::create();
    values->insert_value(value);
    auto typed = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), ColumnUInt8::create(1, 0)),
            std::make_shared<DataTypeDateTimeV2>(3));
    MutableColumnPtr encoded = typed->clone();
    assert_cast<ColumnVariantV2&>(*encoded).ensure_encoded();

    CastResult typed_cast =
            execute_from_variant(typed->get_ptr(), std::make_shared<DataTypeString>());
    CastResult encoded_cast =
            execute_from_variant(encoded->get_ptr(), std::make_shared<DataTypeString>());
    ASSERT_TRUE(typed_cast.status.ok()) << typed_cast.status;
    ASSERT_TRUE(encoded_cast.status.ok()) << encoded_cast.status;
    const auto& typed_strings = assert_cast<const ColumnString&>(
            nullable_result(typed_cast.column).get_nested_column());
    const auto& encoded_strings = assert_cast<const ColumnString&>(
            nullable_result(encoded_cast.column).get_nested_column());
    EXPECT_EQ(typed_strings.get_data_at(0), StringRef("2024-01-02 03:04:05.123000"));
    EXPECT_EQ(typed_strings.get_data_at(0), encoded_strings.get_data_at(0));
}

TEST(CastVariantV2FromTest, TypedStringValidatesOnlyVisibleDateRows) {
    DateV2Value<DateV2ValueType> invalid;
    ASSERT_FALSE(invalid.is_valid_date());
    DateV2Value<DateV2ValueType> valid;
    valid.unchecked_set_time(2024, 1, 2, 0, 0, 0);
    ASSERT_TRUE(valid.is_valid_date());
    auto values = ColumnDateV2::create();
    values->insert_value(invalid);
    values->insert_value(invalid);
    values->insert_value(valid);
    auto inner_nulls = ColumnUInt8::create();
    inner_nulls->insert_value(0);
    inner_nulls->insert_value(1);
    inner_nulls->insert_value(0);
    auto typed = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(inner_nulls)),
            std::make_shared<DataTypeDateV2>());

    CastResult unmasked =
            execute_from_variant(typed->get_ptr(), std::make_shared<DataTypeString>());
    EXPECT_TRUE(unmasked.status.is<ErrorCode::INVALID_ARGUMENT>()) << unmasked.status;
    EXPECT_EQ(unmasked.column.get(), unmasked.initial_result.get());

    constexpr std::array<NullMap::value_type, 3> NULLS {1, 0, 0};
    CastResult masked = execute_from_variant(typed->get_ptr(), std::make_shared<DataTypeString>(),
                                             NULLS.data());
    ASSERT_TRUE(masked.status.ok()) << masked.status;
    EXPECT_EQ(nullable_result(masked.column).get_null_map_data()[0], 1);
    const auto& strings =
            assert_cast<const ColumnString&>(nullable_result(masked.column).get_nested_column());
    EXPECT_EQ(strings.get_data_at(1), StringRef("null"));
    EXPECT_EQ(strings.get_data_at(2), StringRef("2024-01-02"));
}

TEST(CastVariantV2FromTest, EOnlyScalarStringRulesStayJsonQuoted) {
    const std::array<char, 2> binary {0, 1};
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 2});
    {
        auto row = builder.begin_row();
        row.add_binary(StringRef(binary.data(), binary.size()));
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_time_ntz_micros(1);
        row.finish();
    }
    CastResult cast = execute_from_variant(finish(&builder), std::make_shared<DataTypeString>());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    const auto& strings = assert_cast<const ColumnString&>(nullable.get_nested_column());
    EXPECT_EQ(strings.get_data_at(0), StringRef(R"("AAE=")"));
    EXPECT_EQ(strings.get_data_at(1), StringRef(R"("00:00:00.000001")"));
    EXPECT_FALSE(nullable.has_null());
}

TEST(CastVariantV2FromTest, JsonbPreservesObjectAndInnerVariantNull) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 4});
    {
        auto row = builder.begin_row();
        auto object = row.start_object();
        object.add_key(StringRef("a"));
        row.add_int(1);
        object.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_null();
        row.finish();
    }
    for (size_t index = 0; index < 2; ++index) {
        auto row = builder.begin_row();
        auto object = row.start_object();
        object.finish();
        row.finish();
    }
    constexpr std::array<NullMap::value_type, 4> OUTER_NULLS {0, 0, 0, 1};
    CastResult cast = execute_from_variant(finish(&builder), std::make_shared<DataTypeJsonb>(),
                                           OUTER_NULLS.data());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    EXPECT_EQ(nullable.get_null_map_data(), (PaddedPODArray<uint8_t> {0, 0, 0, 1}));
    EXPECT_EQ(jsonb_text(nullable.get_nested_column(), 0), R"({"a":1})");
    EXPECT_EQ(jsonb_text(nullable.get_nested_column(), 1), "null");
    EXPECT_EQ(jsonb_text(nullable.get_nested_column(), 2), "{}");
}

TEST(CastVariantV2FromTest, YearZeroGregorianLeapDayCastsToNull) {
    VariantBatchBuilder builder;
    // Raw Gregorian epoch days from external Variant data, independent of the Doris encoder.
    for (int32_t days : {-719470, -719469, -719468}) {
        auto row = builder.begin_row();
        row.add_date(days);
        row.finish();
    }
    auto type = std::make_shared<DataTypeDateV2>();
    auto cast = execute_from_variant(finish(&builder), type);
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    ASSERT_EQ(nullable.get_null_map_data(), (PaddedPODArray<uint8_t> {0, 1, 0}));
    EXPECT_EQ(type->to_string(nullable.get_nested_column(), 0), "0000-02-28");
    EXPECT_EQ(type->to_string(nullable.get_nested_column(), 2), "0000-03-01");
}

TEST(CastVariantV2FromTest, NanosFloorToMicrosAndUtcUsesSessionTimezone) {
    constexpr std::array<int64_t, 6> NANOS {-1, -999, -1000, 0, 999, 1000};
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = NANOS.size() + 1});
    for (int64_t nanos : NANOS) {
        auto row = builder.begin_row();
        row.add_timestamp_nanos(nanos, false);
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_timestamp_nanos(0, true);
        row.finish();
    }
    CastResult cast = execute_from_variant(
            finish(&builder), std::make_shared<DataTypeDateTimeV2>(6), nullptr, "Asia/Shanghai");
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    const auto& values = assert_cast<const ColumnDateTimeV2&>(nullable.get_nested_column());
    for (size_t row : {size_t {0}, size_t {1}, size_t {2}}) {
        expect_datetime(values, row, 1969, 12, 31, 23, 59, 59, 999999);
    }
    for (size_t row : {size_t {3}, size_t {4}}) {
        expect_datetime(values, row, 1970, 1, 1, 0, 0, 0, 0);
    }
    expect_datetime(values, 5, 1970, 1, 1, 0, 0, 0, 1);
    expect_datetime(values, 6, 1970, 1, 1, 8, 0, 0, 0);
}

TEST(CastVariantV2FromTest, AdjustedNanosStringifiesBeyondLocalTimestampNsRange) {
    VariantBatchBuilder maximum_builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    {
        auto row = maximum_builder.begin_row();
        row.add_timestamp_nanos(std::numeric_limits<int64_t>::max(), true);
        row.finish();
    }
    ColumnPtr maximum = finish(&maximum_builder);
    CastResult maximum_string = execute_from_variant(maximum, std::make_shared<DataTypeString>(),
                                                     nullptr, "Asia/Shanghai");
    ASSERT_TRUE(maximum_string.status.ok()) << maximum_string.status;
    const auto& maximum_nullable = nullable_result(maximum_string.column);
    EXPECT_EQ(maximum_nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(assert_cast<const ColumnString&>(maximum_nullable.get_nested_column()).get_data_at(0),
              StringRef("2262-04-12 07:47:16.854775807"));

    CastResult maximum_timestamp = execute_from_variant(
            maximum, std::make_shared<DataTypeTimeStampNs>(), nullptr, "Asia/Shanghai");
    ASSERT_TRUE(maximum_timestamp.status.ok()) << maximum_timestamp.status;
    EXPECT_EQ(nullable_result(maximum_timestamp.column).get_null_map_data()[0], 1);

    VariantBatchBuilder minimum_builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    {
        auto row = minimum_builder.begin_row();
        row.add_timestamp_nanos(std::numeric_limits<int64_t>::min(), true);
        row.finish();
    }
    ColumnPtr minimum = finish(&minimum_builder);
    CastResult minimum_string =
            execute_from_variant(minimum, std::make_shared<DataTypeString>(), nullptr, "-08:00");
    ASSERT_TRUE(minimum_string.status.ok()) << minimum_string.status;
    const auto& minimum_nullable = nullable_result(minimum_string.column);
    EXPECT_EQ(minimum_nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(assert_cast<const ColumnString&>(minimum_nullable.get_nested_column()).get_data_at(0),
              StringRef("1677-09-20 16:12:43.145224192"));

    CastResult minimum_timestamp = execute_from_variant(
            minimum, std::make_shared<DataTypeTimeStampNs>(), nullptr, "-08:00");
    ASSERT_TRUE(minimum_timestamp.status.ok()) << minimum_timestamp.status;
    EXPECT_EQ(nullable_result(minimum_timestamp.column).get_null_map_data()[0], 1);
}

TEST(CastVariantV2FromTest, ArrayCastReusesNonStrictStringParser) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 3});
    {
        auto row = builder.begin_row();
        auto array = row.start_array();
        row.add_string(StringRef("one"));
        array.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_string(StringRef("[]"));
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_null();
        row.finish();
    }

    ColumnPtr encoded_source = finish(&builder);
    auto target = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
    CastResult encoded = execute_from_variant(encoded_source, target);
    ASSERT_TRUE(encoded.status.ok()) << encoded.status;
    const auto& encoded_outer = nullable_result(encoded.column);
    EXPECT_EQ(encoded_outer.get_null_map_data(), (PaddedPODArray<uint8_t> {0, 0, 1}));
    const auto& encoded_arrays = assert_cast<const ColumnArray&>(encoded_outer.get_nested_column());
    EXPECT_EQ(encoded_arrays.size_at(0), 1);
    EXPECT_EQ(encoded_arrays.size_at(1), 0);
    const auto& encoded_elements = assert_cast<const ColumnNullable&>(encoded_arrays.get_data());
    EXPECT_EQ(assert_cast<const ColumnString&>(encoded_elements.get_nested_column()).get_data_at(0),
              StringRef("one"));

    auto strings = ColumnString::create();
    strings->insert_data("[]", 2);
    auto typed = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(strings), ColumnUInt8::create(1, 0)),
            std::make_shared<DataTypeString>());
    CastResult typed_result = execute_from_variant(typed->get_ptr(), target);
    ASSERT_TRUE(typed_result.status.ok()) << typed_result.status;
    const auto& typed_outer = nullable_result(typed_result.column);
    EXPECT_EQ(typed_outer.get_null_map_data(), (PaddedPODArray<uint8_t> {0}));
    EXPECT_EQ(assert_cast<const ColumnArray&>(typed_outer.get_nested_column()).size_at(0), 0);

    auto variant_target = std::make_shared<DataTypeArray>(std::make_shared<DataTypeVariantV2>());
    CastResult variants = execute_from_variant(encoded_source, variant_target);
    ASSERT_TRUE(variants.status.ok()) << variants.status;
    const auto& variant_outer = nullable_result(variants.column);
    EXPECT_EQ(variant_outer.get_null_map_data(), (PaddedPODArray<uint8_t> {0, 0, 1}));
    const auto& variant_arrays = assert_cast<const ColumnArray&>(variant_outer.get_nested_column());
    EXPECT_EQ(variant_arrays.size_at(0), 1);
    EXPECT_EQ(variant_arrays.size_at(1), 0);
    const auto& variant_elements = assert_cast<const ColumnNullable&>(variant_arrays.get_data());
    EXPECT_EQ(assert_cast<const ColumnVariantV2&>(variant_elements.get_nested_column())
                      .get_value_ref(0)
                      .get_string(),
              StringRef("one"));

    constexpr std::array<NullMap::value_type, 3> FORCED_NULLS {0, 1, 0};
    CastResult masked = execute_from_variant(encoded_source, variant_target, FORCED_NULLS.data());
    ASSERT_TRUE(masked.status.ok()) << masked.status;
    EXPECT_EQ(nullable_result(masked.column).get_null_map_data(),
              (PaddedPODArray<uint8_t> {0, 1, 1}));
}

TEST(CastVariantV2FromTest, ArrayDimensionMismatchNullsTheElement) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 3});
    {
        auto row = builder.begin_row();
        auto array = row.start_array();
        row.add_int(1);
        array.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        auto array = row.start_array();
        row.add_null();
        array.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        auto outer = row.start_array();
        auto inner = row.start_array();
        row.add_int(1);
        inner.finish();
        outer.finish();
        row.finish();
    }

    auto target = std::make_shared<DataTypeArray>(
            std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>()));
    CastResult cast = execute_from_variant(finish(&builder), target);
    ASSERT_TRUE(cast.status.ok()) << cast.status;

    const auto& top_nullable = nullable_result(cast.column);
    EXPECT_EQ(top_nullable.get_null_map_data(), (PaddedPODArray<uint8_t> {0, 0, 0}));
    const auto& top = assert_cast<const ColumnArray&>(top_nullable.get_nested_column());
    EXPECT_EQ(top.size_at(0), 1);
    EXPECT_EQ(top.size_at(1), 1);
    EXPECT_EQ(top.size_at(2), 1);
    const auto& inner_nullable = assert_cast<const ColumnNullable&>(top.get_data());
    EXPECT_EQ(inner_nullable.get_null_map_data(), (PaddedPODArray<uint8_t> {1, 1, 0}));
}

TEST(CastVariantV2FromTest, DeeperArrayElementMismatchNullsTheElement) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    auto row = builder.begin_row();
    auto outer = row.start_array();
    auto middle = row.start_array();
    auto inner = row.start_array();
    row.add_int(1);
    inner.finish();
    middle.finish();
    outer.finish();
    row.finish();

    auto target = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    CastResult cast = execute_from_variant(finish(&builder), target);
    ASSERT_TRUE(cast.status.ok()) << cast.status;

    const auto& outer_nullable = nullable_result(cast.column);
    EXPECT_EQ(outer_nullable.get_null_map_data(), (PaddedPODArray<uint8_t> {0}));
    const auto& array = assert_cast<const ColumnArray&>(outer_nullable.get_nested_column());
    ASSERT_EQ(array.size_at(0), 1);
    EXPECT_EQ(assert_cast<const ColumnNullable&>(array.get_data()).get_null_map_data()[0], 1);
}

TEST(CastVariantV2FromTest, TypedArrayExtractionWithoutRuntimeStateRemainsNull) {
    auto strings = ColumnString::create();
    strings->insert_data("[]", 2);
    auto typed = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(strings), ColumnUInt8::create(1, 0)),
            std::make_shared<DataTypeString>());
    auto target = std::make_shared<DataTypeArray>(std::make_shared<DataTypeVariantV2>());

    ColumnPtr result;
    ASSERT_TRUE(variant_v2_internal::cast_variant_to_array(nullptr, *typed, target, 1, {}, &result)
                        .ok());
    EXPECT_EQ(nullable_result(result).get_null_map_data(), (PaddedPODArray<uint8_t> {1}));
}

TEST(CastVariantV2FromTest, ArrayLeafNullSemanticsAreTargetSpecific) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    auto row = builder.begin_row();
    auto array = row.start_array();
    row.add_null();
    array.finish();
    row.finish();
    ColumnPtr source = finish(&builder);

    auto string_array = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
    CastResult strings = execute_from_variant(source, string_array);
    ASSERT_TRUE(strings.status.ok()) << strings.status;
    const auto& string_outer = nullable_result(strings.column);
    const auto& string_values = assert_cast<const ColumnArray&>(string_outer.get_nested_column());
    const auto& string_elements = assert_cast<const ColumnNullable&>(string_values.get_data());
    EXPECT_EQ(string_elements.get_null_map_data()[0], 0);
    EXPECT_EQ(assert_cast<const ColumnString&>(string_elements.get_nested_column()).get_data_at(0),
              StringRef("null"));

    auto jsonb_array = std::make_shared<DataTypeArray>(std::make_shared<DataTypeJsonb>());
    CastResult jsonb = execute_from_variant(source, jsonb_array);
    ASSERT_TRUE(jsonb.status.ok()) << jsonb.status;
    const auto& jsonb_outer = nullable_result(jsonb.column);
    const auto& jsonb_values = assert_cast<const ColumnArray&>(jsonb_outer.get_nested_column());
    const auto& jsonb_elements = assert_cast<const ColumnNullable&>(jsonb_values.get_data());
    EXPECT_EQ(jsonb_elements.get_null_map_data()[0], 0);
    EXPECT_EQ(jsonb_text(jsonb_elements.get_nested_column(), 0), "null");

    auto variant_array = std::make_shared<DataTypeArray>(std::make_shared<DataTypeVariantV2>());
    CastResult variants = execute_from_variant(source, variant_array);
    ASSERT_TRUE(variants.status.ok()) << variants.status;
    const auto& variant_outer = nullable_result(variants.column);
    const auto& variant_values = assert_cast<const ColumnArray&>(variant_outer.get_nested_column());
    const auto& variant_elements = assert_cast<const ColumnNullable&>(variant_values.get_data());
    EXPECT_EQ(variant_elements.get_null_map_data()[0], 0);
    EXPECT_TRUE(assert_cast<const ColumnVariantV2&>(variant_elements.get_nested_column())
                        .get_value_ref(0)
                        .is_null());

    auto int_array = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    CastResult integers = execute_from_variant(source, int_array);
    ASSERT_TRUE(integers.status.ok()) << integers.status;
    const auto& int_outer = nullable_result(integers.column);
    const auto& int_values = assert_cast<const ColumnArray&>(int_outer.get_nested_column());
    EXPECT_EQ(assert_cast<const ColumnNullable&>(int_values.get_data()).get_null_map_data()[0], 1);
}

TEST(CastVariantV2FromTest, NestedArrayRoundTripPreservesNullAndEmptyArray) {
    auto inner_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    auto outer_type = std::make_shared<DataTypeArray>(inner_type);
    MutableColumnPtr source = outer_type->create_column();
    Array first_inner {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_NULL>(Null())};
    Array empty_inner;
    Array outer {Field::create_field<TYPE_ARRAY>(std::move(first_inner)),
                 Field::create_field<TYPE_ARRAY>(std::move(empty_inner))};
    source->insert(Field::create_field<TYPE_ARRAY>(std::move(outer)));

    auto variant_type = std::make_shared<DataTypeVariantV2>();
    Block to_block {{source->get_ptr(), outer_type, "source"},
                    {variant_type->create_column(), variant_type, "result"}};
    RuntimeState state;
    ASSERT_TRUE(create_cast_to_variant_v2_wrapper(outer_type)(&state, to_block.get_by_position(0),
                                                              to_block.get_by_position(1), 1,
                                                              nullptr)
                        .ok());
    ColumnPtr encoded = to_block.get_by_position(1).column;
    VariantRef root = assert_cast<const ColumnVariantV2&>(*encoded).get_value_ref(0);
    ASSERT_EQ(root.basic_type(), VariantBasicType::ARRAY);
    ASSERT_EQ(root.num_elements(), 2);
    EXPECT_EQ(root.array_at(0).num_elements(), 2);
    EXPECT_TRUE(root.array_at(0).array_at(1).is_null());
    EXPECT_EQ(root.array_at(1).num_elements(), 0);

    CastResult round_trip = execute_from_variant(encoded, outer_type);
    ASSERT_TRUE(round_trip.status.ok()) << round_trip.status;
    const auto& top_nullable = nullable_result(round_trip.column);
    const auto& top = assert_cast<const ColumnArray&>(top_nullable.get_nested_column());
    ASSERT_EQ(top.size(), 1);
    ASSERT_EQ(top.size_at(0), 2);
    const auto& inner_nullable = assert_cast<const ColumnNullable&>(top.get_data());
    EXPECT_EQ(inner_nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(inner_nullable.get_null_map_data()[1], 0);
    const auto& inner = assert_cast<const ColumnArray&>(inner_nullable.get_nested_column());
    EXPECT_EQ(inner.size_at(0), 2);
    EXPECT_EQ(inner.size_at(1), 0);
    const auto& values = assert_cast<const ColumnNullable&>(inner.get_data());
    EXPECT_EQ(values.get_null_map_data()[0], 0);
    EXPECT_EQ(values.get_null_map_data()[1], 1);
    EXPECT_EQ(assert_cast<const ColumnInt32&>(values.get_nested_column()).get_data()[0], 1);
}

TEST(CastVariantV2FromTest, NullOnlyArrayEncodesNonEmptyElements) {
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeNothing>());
    MutableColumnPtr source = array_type->create_column();
    Array values {Field::create_field<TYPE_NULL>(Null()), Field::create_field<TYPE_NULL>(Null())};
    source->insert(Field::create_field<TYPE_ARRAY>(std::move(values)));

    auto variant_type = std::make_shared<DataTypeVariantV2>();
    Block block {{source->get_ptr(), array_type, "source"},
                 {variant_type->create_column(), variant_type, "result"}};
    RuntimeState state;
    Status status = create_cast_to_variant_v2_wrapper(array_type)(
            &state, block.get_by_position(0), block.get_by_position(1), 1, nullptr);
    ASSERT_TRUE(status.ok()) << status;

    VariantRef encoded =
            assert_cast<const ColumnVariantV2&>(*block.get_by_position(1).column).get_value_ref(0);
    ASSERT_EQ(encoded.basic_type(), VariantBasicType::ARRAY);
    ASSERT_EQ(encoded.num_elements(), 2);
    EXPECT_TRUE(encoded.array_at(0).is_null());
    EXPECT_TRUE(encoded.array_at(1).is_null());
}

TEST(CastVariantV2FromTest, DecimalScale38CastsAndScale39IsRejectedAtEncodingBoundary) {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    auto row = builder.begin_row();
    row.add_decimal(1, 38);
    row.finish();
    CastResult cast =
            execute_from_variant(finish(&builder), std::make_shared<DataTypeDecimal128>(38, 38));
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    EXPECT_EQ(nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(assert_cast<const ColumnDecimal128V3&>(nullable.get_nested_column())
                      .get_data()[0]
                      .value,
              1);

    VariantBatchBuilder invalid_builder;
    auto invalid_row = invalid_builder.begin_row();
    EXPECT_THROW(invalid_row.add_decimal(1, 39), Exception);
}

TEST(CastVariantV2FromTest, OuterNullMapMasksValueAndConstContractIsExplicit) {
    ColumnPtr source = mixed_scalar_values();
    constexpr std::array<NullMap::value_type, 4> NULLS {1, 0, 0, 0};
    CastResult cast =
            execute_from_variant(source, std::make_shared<DataTypeString>(), NULLS.data());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    EXPECT_EQ(nullable_result(cast.column).get_null_map_data()[0], 1);

    ColumnPtr one = source->clone_resized(1);
    ColumnPtr constant = ColumnConst::create(IColumn::mutate(one), 3);
    CastResult const_result = execute_from_variant(constant, std::make_shared<DataTypeInt32>());
    EXPECT_TRUE(const_result.status.is<ErrorCode::INTERNAL_ERROR>());
    EXPECT_EQ(const_result.column.get(), const_result.initial_result.get());
}

TEST(CastVariantV2FromTest, EncodedUuidPreservesAllBitsAndNulls) {
    const std::array<uint8_t, 16> bytes {0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                         0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
    VariantBatchBuilder builder;
    {
        auto row = builder.begin_row();
        row.add_uuid(bytes);
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_null();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_string(StringRef("ffffffff-ffff-ffff-ffff-ffffffffffff"));
        row.finish();
    }
    ColumnPtr source = finish(&builder);
    auto type = std::make_shared<DataTypeUUID>();
    auto cast = execute_from_variant(source, type);
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& result = nullable_result(cast.column);
    ASSERT_EQ(result.size(), 3);
    EXPECT_FALSE(result.is_null_at(0));
    EXPECT_TRUE(result.is_null_at(1));
    EXPECT_FALSE(result.is_null_at(2));
    EXPECT_EQ(type->to_string(result.get_nested_column(), 0),
              "00112233-4455-6677-8899-aabbccddeeff");
    EXPECT_EQ(type->to_string(result.get_nested_column(), 2),
              "ffffffff-ffff-ffff-ffff-ffffffffffff");
    const NullMap nulls {1, 0, 0};
    cast = execute_from_variant(source, type, nulls.data());
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    EXPECT_TRUE(nullable_result(cast.column).is_null_at(0));
}

TEST(CastVariantV2FromTest, EncodedUuidStringMatchesTypedUuidString) {
    // UUID has a Doris type, so an encoded UUID converts to STRING through the concrete UUID cast,
    // as a typed UUID does, instead of keeping the JSON text of scalars that have no Doris type.
    const std::array<uint8_t, 16> bytes {0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                         0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
    const StringRef expected("00112233-4455-6677-8899-aabbccddeeff");
    const auto string_type = std::make_shared<DataTypeString>();

    auto values = ColumnUUID::create();
    values->insert_value(UUIDValue::from_big_endian(bytes.data()));
    ColumnPtr typed = ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), ColumnUInt8::create(1, 0)),
            std::make_shared<DataTypeUUID>());
    CastResult cast = execute_from_variant(typed, string_type);
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    EXPECT_EQ(nullable_result(cast.column).get_nested_column().get_data_at(0), expected);

    // An all-UUID column takes the whole-column concrete cast.
    VariantBatchBuilder uuid_only;
    {
        auto row = uuid_only.begin_row();
        row.add_uuid(bytes);
        row.finish();
    }
    cast = execute_from_variant(finish(&uuid_only), string_type);
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    EXPECT_EQ(nullable_result(cast.column).get_nested_column().get_data_at(0), expected);

    // A mixed column puts the concrete UUID rows back in order with the JSON fallback rows.
    VariantBatchBuilder mixed(VariantBatchBuilder::ReserveHint {.rows = 3});
    {
        auto row = mixed.begin_row();
        auto object = row.start_object();
        object.add_key(StringRef("a"));
        row.add_int(1);
        object.finish();
        row.finish();
    }
    {
        auto row = mixed.begin_row();
        row.add_uuid(bytes);
        row.finish();
    }
    {
        auto row = mixed.begin_row();
        row.add_null();
        row.finish();
    }
    cast = execute_from_variant(finish(&mixed), string_type);
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& nullable = nullable_result(cast.column);
    const auto& strings = assert_cast<const ColumnString&>(nullable.get_nested_column());
    ASSERT_EQ(strings.size(), 3);
    EXPECT_EQ(strings.get_data_at(0), StringRef(R"({"a":1})"));
    EXPECT_EQ(strings.get_data_at(1), expected);
    EXPECT_EQ(strings.get_data_at(2), StringRef("null"));
    EXPECT_FALSE(nullable.has_null());

    // ARRAY<STRING> converts its elements with the same rule.
    VariantBatchBuilder array_of_uuid;
    {
        auto row = array_of_uuid.begin_row();
        auto array = row.start_array();
        row.add_uuid(bytes);
        array.finish();
        row.finish();
    }
    cast = execute_from_variant(finish(&array_of_uuid),
                                std::make_shared<DataTypeArray>(string_type));
    ASSERT_TRUE(cast.status.ok()) << cast.status;
    const auto& arrays =
            assert_cast<const ColumnArray&>(nullable_result(cast.column).get_nested_column());
    ASSERT_EQ(arrays.size_at(0), 1);
    const auto& elements = assert_cast<const ColumnNullable&>(arrays.get_data());
    EXPECT_EQ(assert_cast<const ColumnString&>(elements.get_nested_column()).get_data_at(0),
              expected);
}

} // namespace doris::CastWrapper
