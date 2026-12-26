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

#include <cctz/time_zone.h>
#include <gtest/gtest.h>

#include <array>

#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type_serde/data_type_datetimev2_serde.h"
#include "core/data_type_serde/data_type_datev2_serde.h"
#include "core/data_type_serde/data_type_decimal_serde.h"
#include "core/data_type_serde/data_type_ipv4_serde.h"
#include "core/data_type_serde/data_type_number_serde.h"
#include "core/data_type_serde/data_type_uuid_serde.h"
#include "core/value/jsonb_value.h"
#include "exprs/function/cast/cast_test.h"
#include "exprs/function/simple_function_factory.h"
#include "testutil/function_utils.h"

namespace doris {

namespace {

template <typename CastFn>
void verify_cast_four_rows_null_0_2(FunctionContext* ctx, const CastFn& fn, const ColumnPtr& source,
                                    const DataTypePtr& from_type, const DataTypePtr& target) {
    ASSERT_NE(fn, nullptr);
    const auto to_type = make_nullable(target);
    Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(fn(ctx, block.get_by_position(0), block.get_by_position(1), block.rows()).ok());

    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    ASSERT_EQ(result.size(), 4);
    auto default_col = target->create_column();
    default_col->insert_default();
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_FALSE(result.is_null_at(3));
    EXPECT_EQ(result.get_nested_column().compare_at(0, 0, *default_col, 1), 0);
    EXPECT_EQ(result.get_nested_column().compare_at(2, 0, *default_col, 1), 0);
}

} // namespace

TEST_F(FunctionCastTest, cast_widening_and_bool_initializes_null_slots) {
    auto from_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto src_nested = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30, 40});
    auto src_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0, 1, 0});
    ColumnPtr source = ColumnNullable::create(src_nested, src_null);

    const DataTypes targets = {
            std::make_shared<DataTypeInt64>(),
            std::make_shared<DataTypeFloat64>(),
            std::make_shared<DataTypeBool>(),
            std::make_shared<DataTypeDecimal32>(9, 2),
    };
    for (const auto& target : targets) {
        for (bool strict : {false, true}) {
            auto ctx = create_context(strict);
            auto fn = get_cast_wrapper(ctx.get(), from_type, make_nullable(target));
            verify_cast_four_rows_null_0_2(ctx.get(), fn, source, from_type, target);
        }
    }
}

TEST_F(FunctionCastTest, cast_narrowing_overflow_initializes_null_slots) {
    auto from_type = make_nullable(std::make_shared<DataTypeInt64>());
    auto src_nested = ColumnHelper::create_column<DataTypeInt64>({999999, 10, 999999, 20});
    auto src_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0, 0, 0});
    ColumnPtr source = ColumnNullable::create(src_nested, src_null);

    const DataTypes targets = {
            std::make_shared<DataTypeInt8>(),
            std::make_shared<DataTypeDecimal32>(4, 0),
    };
    for (const auto& target : targets) {
        auto ctx = create_context(false);
        auto fn = get_cast_wrapper(ctx.get(), from_type, make_nullable(target));
        verify_cast_four_rows_null_0_2(ctx.get(), fn, source, from_type, target);
    }
}

TEST_F(FunctionCastTest, cast_non_nullable_narrowing_overflow_initializes_null_slots) {
    auto non_null_from = std::make_shared<DataTypeInt64>();
    auto non_null_src = ColumnHelper::create_column<DataTypeInt64>({999999, 10, -999999, 20});
    auto target = std::make_shared<DataTypeInt8>();
    auto ctx = create_context(false);
    auto fn = get_cast_wrapper(ctx.get(), non_null_from, make_nullable(target));
    verify_cast_four_rows_null_0_2(ctx.get(), fn, non_null_src, non_null_from, target);
}

TEST_F(FunctionCastTest, cast_datelike_preserves_valid_default_in_null_slots) {
    auto from_type = make_nullable(std::make_shared<DataTypeDateV2>());
    auto src_nested = ColumnDateV2::create(2);
    src_nested->get_data()[0] = DateV2Value<DateV2ValueType>();
    src_nested->get_data()[1] = DateV2Value<DateV2ValueType>(2025, 1, 2, 0, 0, 0, 0);
    auto src_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0});
    ColumnPtr source = ColumnNullable::create(std::move(src_nested), src_null);

    auto target = std::make_shared<DataTypeDateTimeV2>(0);
    auto to_type = make_nullable(target);
    auto ctx = create_context(true);
    auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
    ASSERT_NE(fn, nullptr);
    Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(
            fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows()).ok());

    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    ASSERT_EQ(result.size(), 2);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_FALSE(result.is_null_at(1));
    const auto& dt_col = assert_cast<const ColumnDateTimeV2&>(result.get_nested_column());
    EXPECT_EQ(dt_col.get_data()[0], ColumnDateTimeV2::default_value());
}

TEST(DataTypeSerDeNullSlotInitTest, strict_and_non_strict_batch_overwrite_sentinel_on_null) {
    auto tz = cctz::utc_time_zone();
    DataTypeSerDe::FormatOptions options;
    options.timezone = &tz;
    // Use an INT64_MAX + 1 overflow literal so StringParser::string_to_int writes INT64_MAX
    // on failure rather than 0, ensuring the batch fallback must overwrite it with default_value.
    ColumnPtr str_col = ColumnHelper::create_column<DataTypeString>({"9223372036854775808", "42"});
    ColumnPtr null_col = ColumnHelper::create_column<DataTypeUInt8>({1, 0});
    ColumnPtr nullable_str_col = ColumnNullable::create(str_col, null_col);

    // Number: strict mode (skipped NULL) and non-strict mode (parse failure to NULL).
    {
        auto col_strict = ColumnInt64::create(2, 0x123456789abcdefLL);
        col_strict->clear();
        DataTypeNumberSerDe<TYPE_BIGINT> serde;
        ASSERT_TRUE(
                serde.from_string_strict_mode_batch(nullable_str_col, *col_strict, options).ok());
        ASSERT_EQ(col_strict->size(), 2);
        EXPECT_EQ(col_strict->get_data()[0], ColumnInt64::default_value());
        EXPECT_EQ(col_strict->get_data()[1], 42);

        auto nested = ColumnInt64::create(2, 0x123456789abcdefLL);
        auto nulls = ColumnUInt8::create(2, 0);
        auto col_nullable = ColumnNullable::create(std::move(nested), std::move(nulls));
        col_nullable->clear();
        ASSERT_TRUE(serde.from_string_batch(str_col, *col_nullable, options).ok());
        ASSERT_EQ(col_nullable->size(), 2);
        EXPECT_TRUE(col_nullable->is_null_at(0));
        EXPECT_FALSE(col_nullable->is_null_at(1));
        EXPECT_EQ(assert_cast<const ColumnInt64&>(col_nullable->get_nested_column()).get_data()[0],
                  ColumnInt64::default_value());
        EXPECT_EQ(assert_cast<const ColumnInt64&>(col_nullable->get_nested_column()).get_data()[1],
                  42);
    }

    // Decimal: strict mode and non-strict mode.
    {
        auto col_strict = ColumnDecimal32::create(2, 0);
        col_strict->get_data()[0] = Decimal32(12345);
        col_strict->get_data()[1] = Decimal32(67890);
        col_strict->clear();
        DataTypeDecimalSerDe<TYPE_DECIMAL32> serde(9, 0);
        ASSERT_TRUE(
                serde.from_string_strict_mode_batch(nullable_str_col, *col_strict, options).ok());
        ASSERT_EQ(col_strict->size(), 2);
        EXPECT_EQ(col_strict->get_data()[0], Decimal32(0));
        EXPECT_EQ(col_strict->get_data()[1], Decimal32(42));

        auto nested = ColumnDecimal32::create(2, 0);
        nested->get_data()[0] = Decimal32(12345);
        nested->get_data()[1] = Decimal32(67890);
        auto nulls = ColumnUInt8::create(2, 0);
        auto col_nullable = ColumnNullable::create(std::move(nested), std::move(nulls));
        col_nullable->clear();
        ASSERT_TRUE(serde.from_string_batch(str_col, *col_nullable, options).ok());
        ASSERT_EQ(col_nullable->size(), 2);
        EXPECT_TRUE(col_nullable->is_null_at(0));
        EXPECT_FALSE(col_nullable->is_null_at(1));
        EXPECT_EQ(assert_cast<const ColumnDecimal32&>(col_nullable->get_nested_column())
                          .get_data()[0],
                  Decimal32(0));
        EXPECT_EQ(assert_cast<const ColumnDecimal32&>(col_nullable->get_nested_column())
                          .get_data()[1],
                  Decimal32(42));
    }

    // IPv4: strict mode and non-strict mode.
    {
        ColumnPtr ip_str_col = ColumnHelper::create_column<DataTypeString>({"bad_ip", "127.0.0.1"});
        ColumnPtr nullable_ip_str = ColumnNullable::create(ip_str_col, null_col);
        auto col_strict = ColumnIPv4::create(2, static_cast<IPv4>(0xdeadbeefU));
        col_strict->clear();
        DataTypeIPv4SerDe serde;
        ASSERT_TRUE(
                serde.from_string_strict_mode_batch(nullable_ip_str, *col_strict, options).ok());
        ASSERT_EQ(col_strict->size(), 2);
        EXPECT_EQ(col_strict->get_data()[0], ColumnIPv4::default_value());

        auto nested = ColumnIPv4::create(2, static_cast<IPv4>(0xdeadbeefU));
        auto nulls = ColumnUInt8::create(2, 0);
        auto col_nullable = ColumnNullable::create(std::move(nested), std::move(nulls));
        col_nullable->clear();
        ASSERT_TRUE(serde.from_string_batch(ip_str_col, *col_nullable, options).ok());
        EXPECT_TRUE(col_nullable->is_null_at(0));
        EXPECT_FALSE(col_nullable->is_null_at(1));
        EXPECT_EQ(assert_cast<const ColumnIPv4&>(col_nullable->get_nested_column()).get_data()[0],
                  ColumnIPv4::default_value());
    }

    // UUID: strict mode and non-strict mode.
    {
        ColumnPtr uuid_str_col = ColumnHelper::create_column<DataTypeString>(
                {"bad_uuid", "550e8400-e29b-41d4-a716-446655440000"});
        ColumnPtr nullable_uuid_str = ColumnNullable::create(uuid_str_col, null_col);
        auto col_strict = ColumnUUID::create(2, static_cast<UUIDValueType>(0xdeadbeefULL));
        col_strict->clear();
        DataTypeUUIDSerDe serde;
        ASSERT_TRUE(
                serde.from_string_strict_mode_batch(nullable_uuid_str, *col_strict, options).ok());
        ASSERT_EQ(col_strict->size(), 2);
        EXPECT_EQ(col_strict->get_data()[0], ColumnUUID::default_value());

        auto nested = ColumnUUID::create(2, static_cast<UUIDValueType>(0xdeadbeefULL));
        auto nulls = ColumnUInt8::create(2, 0);
        auto col_nullable = ColumnNullable::create(std::move(nested), std::move(nulls));
        col_nullable->clear();
        ASSERT_TRUE(serde.from_string_batch(uuid_str_col, *col_nullable, options).ok());
        EXPECT_TRUE(col_nullable->is_null_at(0));
        EXPECT_FALSE(col_nullable->is_null_at(1));
        EXPECT_EQ(assert_cast<const ColumnUUID&>(col_nullable->get_nested_column()).get_data()[0],
                  ColumnUUID::default_value());
    }

    // DateV2 & DateTimeV2: strict mode writes valid default date instead of sentinel.
    {
        ColumnPtr date_str_col =
                ColumnHelper::create_column<DataTypeString>({"bad_date", "2025-01-02"});
        ColumnPtr nullable_date_str = ColumnNullable::create(date_str_col, null_col);
        auto col_date = ColumnDateV2::create(2);
        col_date->get_data()[0] = DateV2Value<DateV2ValueType>(static_cast<uint32_t>(0x7fffffffU));
        col_date->get_data()[1] = DateV2Value<DateV2ValueType>(static_cast<uint32_t>(0x7fffffffU));
        col_date->clear();
        DataTypeDateV2SerDe date_serde;
        ASSERT_TRUE(date_serde.from_string_strict_mode_batch(nullable_date_str, *col_date, options)
                            .ok());
        ASSERT_EQ(col_date->size(), 2);
        EXPECT_EQ(col_date->get_data()[0], ColumnDateV2::default_value());

        ColumnPtr dt_str_col =
                ColumnHelper::create_column<DataTypeString>({"bad_dt", "2025-01-02 03:04:05"});
        ColumnPtr nullable_dt_str = ColumnNullable::create(dt_str_col, null_col);
        auto col_dt = ColumnDateTimeV2::create(2);
        col_dt->get_data()[0] =
                DateV2Value<DateTimeV2ValueType>(static_cast<uint64_t>(0x7fffffffffffffffULL));
        col_dt->get_data()[1] =
                DateV2Value<DateTimeV2ValueType>(static_cast<uint64_t>(0x7fffffffffffffffULL));
        col_dt->clear();
        DataTypeDateTimeV2SerDe dt_serde(0);
        ASSERT_TRUE(dt_serde.from_string_strict_mode_batch(nullable_dt_str, *col_dt, options).ok());
        ASSERT_EQ(col_dt->size(), 2);
        EXPECT_EQ(col_dt->get_data()[0], ColumnDateTimeV2::default_value());
    }
}

TEST_F(FunctionCastTest, cast_scale_zero_decimal_ignores_masked_null_payload) {
    auto from_type = make_nullable(std::make_shared<DataTypeInt8>());
    auto src_nested = ColumnHelper::create_column<DataTypeInt8>({77, 12, -55, 34});
    auto src_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0, 1, 0});
    ColumnPtr source = ColumnNullable::create(src_nested, src_null);
    auto to_type = make_nullable(std::make_shared<DataTypeDecimal32>(9, 0));

    auto ctx = create_context(false);
    auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
    ASSERT_NE(fn, nullptr);
    Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(
            fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows()).ok());

    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& out_data =
            assert_cast<const ColumnDecimal32&>(result.get_nested_column()).get_data();
    ASSERT_EQ(result.size(), 4);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_EQ(out_data[0].value, 0);
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_EQ(out_data[1].value, 12);
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_EQ(out_data[2].value, 0);
    EXPECT_FALSE(result.is_null_at(3));
    EXPECT_EQ(out_data[3].value, 34);
}

TEST_F(FunctionCastTest, cast_non_strict_int_to_date_and_ts_ignores_masked_payload) {
    auto from_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto src_nested = ColumnHelper::create_column<DataTypeInt32>({20240101, 20250102});
    auto src_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0});
    ColumnPtr source = ColumnNullable::create(src_nested, src_null);
    auto ctx = create_context(false);

    // Nullable(INT) -> Nullable(DATEV2)
    {
        auto to_type = make_nullable(std::make_shared<DataTypeDateV2>());
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        ASSERT_NE(fn, nullptr);
        Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& out_data =
                assert_cast<const ColumnDateV2&>(result.get_nested_column()).get_data();
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_EQ(out_data[0], ColumnDateV2::default_value());
        EXPECT_FALSE(result.is_null_at(1));
    }

    // Nullable(INT) -> Nullable(TIMESTAMP_NS)
    {
        auto to_type = make_nullable(std::make_shared<DataTypeTimeStampNs>());
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        ASSERT_NE(fn, nullptr);
        Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& out_data =
                assert_cast<const ColumnTimeStampNs&>(result.get_nested_column()).get_data();
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_EQ(out_data[0], ColumnTimeStampNs::default_value());
        EXPECT_FALSE(result.is_null_at(1));
    }
}

TEST_F(FunctionCastTest, cast_non_strict_string_batch_ignores_masked_payload) {
    auto from_type = make_nullable(std::make_shared<DataTypeString>());
    auto ctx = create_context(false);

    // Nullable(STRING) -> Nullable(INT)
    {
        auto src_nested = ColumnHelper::create_column<DataTypeString>({"42", "99"});
        auto src_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0});
        ColumnPtr source = ColumnNullable::create(src_nested, src_null);
        auto to_type = make_nullable(std::make_shared<DataTypeInt32>());
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        ASSERT_NE(fn, nullptr);
        Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& out_data =
                assert_cast<const ColumnInt32&>(result.get_nested_column()).get_data();
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_EQ(out_data[0], 0);
        EXPECT_FALSE(result.is_null_at(1));
        EXPECT_EQ(out_data[1], 99);
    }

    // Nullable(STRING) -> Nullable(DATEV2)
    {
        auto src_nested = ColumnHelper::create_column<DataTypeString>({"2024-01-01", "2025-01-02"});
        auto src_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0});
        ColumnPtr source = ColumnNullable::create(src_nested, src_null);
        auto to_type = make_nullable(std::make_shared<DataTypeDateV2>());
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        ASSERT_NE(fn, nullptr);
        Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& out_data =
                assert_cast<const ColumnDateV2&>(result.get_nested_column()).get_data();
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_EQ(out_data[0], ColumnDateV2::default_value());
        EXPECT_FALSE(result.is_null_at(1));
    }
}

TEST(DataTypeSerDeNullSlotInitTest, non_strict_batch_with_nullable_input_overwrites_sentinel) {
    ColumnPtr nullable_int =
            ColumnHelper::create_nullable_column<DataTypeInt32>({20240101, 20250102}, {1, 0});
    auto nested_date = ColumnDateV2::create(2);
    nested_date->get_data()[0] = DateV2Value<DateV2ValueType>(static_cast<uint32_t>(0x7fffffffU));
    nested_date->get_data()[1] = DateV2Value<DateV2ValueType>(static_cast<uint32_t>(0x7fffffffU));
    auto col_nullable = ColumnNullable::create(std::move(nested_date), ColumnUInt8::create(2, 0));
    col_nullable->clear();
    DataTypeDateV2SerDe date_serde;
    ASSERT_TRUE(date_serde.from_int_batch<DataTypeInt32>(nullable_int, *col_nullable).ok());
    EXPECT_TRUE(col_nullable->is_null_at(0));
    EXPECT_FALSE(col_nullable->is_null_at(1));
    EXPECT_EQ(assert_cast<const ColumnDateV2&>(col_nullable->get_nested_column()).get_data()[0],
              ColumnDateV2::default_value());
}

TEST_F(FunctionCastTest, jsonb_decode_failure_initializes_null_slots) {
    auto nested_jsonb = ColumnString::create();
    JsonBinaryValue jsonb;
    ASSERT_TRUE(jsonb.from_json_string(R"("bad")").ok());
    nested_jsonb->insert_data(jsonb.value(), jsonb.size());
    ASSERT_TRUE(jsonb.from_json_string("12").ok());
    nested_jsonb->insert_data(jsonb.value(), jsonb.size());

    auto from_type = make_nullable(std::make_shared<DataTypeJsonb>());
    ColumnPtr source = ColumnNullable::create(std::move(nested_jsonb),
                                              ColumnHelper::create_column<DataTypeUInt8>({0, 0}));
    auto ctx = create_context(false);

    // JSONB -> Int32
    {
        auto to_type = make_nullable(std::make_shared<DataTypeInt32>());
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        ASSERT_NE(fn, nullptr);
        Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& out_data =
                assert_cast<const ColumnInt32&>(result.get_nested_column()).get_data();
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_EQ(out_data[0], 0);
        EXPECT_FALSE(result.is_null_at(1));
        EXPECT_EQ(out_data[1], 12);
    }

    // JSONB -> Decimal32(9, 0)
    {
        auto to_type = make_nullable(std::make_shared<DataTypeDecimal32>(9, 0));
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        ASSERT_NE(fn, nullptr);
        Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& out_data =
                assert_cast<const ColumnDecimal32&>(result.get_nested_column()).get_data();
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_EQ(out_data[0].value, 0);
        EXPECT_FALSE(result.is_null_at(1));
        EXPECT_EQ(out_data[1].value, 12);
    }
}

TEST(ScalarNullSlotInitTest, divide_by_const_zero_initializes_null_slots) {
    auto float_type = std::make_shared<DataTypeFloat64>();
    auto ret_type = make_nullable(float_type);
    auto lhs = ColumnHelper::create_column<DataTypeFloat64>({10.0, 20.0, 30.0});
    auto rhs_scalar = ColumnHelper::create_column<DataTypeFloat64>({0.0});
    ColumnPtr rhs = ColumnConst::create(rhs_scalar, 3);

    ColumnsWithTypeAndName args {{lhs, float_type, "a"}, {rhs, float_type, "b"}};
    auto func = SimpleFunctionFactory::instance().get_function("divide", args, ret_type);
    ASSERT_NE(func, nullptr);

    FunctionUtils fn_utils(ret_type, {float_type, float_type}, false);
    auto* fn_ctx = fn_utils.get_fn_ctx();
    ASSERT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    Block block {{lhs, float_type, "a"}, {rhs, float_type, "b"}, {nullptr, ret_type, "res"}};
    ASSERT_TRUE(func->execute(fn_ctx, block, {0, 1}, 2, 3).ok());
    static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
    static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& out_data = assert_cast<const ColumnFloat64&>(result.get_nested_column()).get_data();
    ASSERT_EQ(result.size(), 3);
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_TRUE(result.is_null_at(i));
        EXPECT_EQ(out_data[i], 0.0);
    }
}

TEST(ScalarNullSlotInitTest, normal_cdf_invalid_sd_initializes_null_slot) {
    auto float_type = std::make_shared<DataTypeFloat64>();
    auto ret_type = make_nullable(float_type);
    auto mean = ColumnHelper::create_column<DataTypeFloat64>({0.0, 0.0});
    auto sd = ColumnHelper::create_column<DataTypeFloat64>({-1.0, 1.0});
    auto val = ColumnHelper::create_column<DataTypeFloat64>({0.0, 0.0});

    ColumnsWithTypeAndName args {
            {mean, float_type, "mean"}, {sd, float_type, "sd"}, {val, float_type, "val"}};
    auto func = SimpleFunctionFactory::instance().get_function("normal_cdf", args, ret_type);
    ASSERT_NE(func, nullptr);

    Block block {{mean, float_type, "mean"},
                 {sd, float_type, "sd"},
                 {val, float_type, "val"},
                 {nullptr, ret_type, "res"}};
    ASSERT_TRUE(func->execute(nullptr, block, {0, 1, 2}, 3, 2).ok());
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
    const auto& out_data = assert_cast<const ColumnFloat64&>(result.get_nested_column()).get_data();
    ASSERT_EQ(result.size(), 2);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_EQ(out_data[0], 0.0);
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_NEAR(out_data[1], 0.5, 1e-6);
}

TEST(ScalarNullSlotInitTest, in_without_set_initializes_null_slot) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto nullable_int = make_nullable(int_type);
    auto ret_type = make_nullable(std::make_shared<DataTypeUInt8>());

    auto lhs_nested = ColumnHelper::create_column<DataTypeInt32>({10, 20});
    auto lhs_null = ColumnHelper::create_column<DataTypeUInt8>({1, 0});
    ColumnPtr lhs = ColumnNullable::create(lhs_nested, lhs_null);
    auto rhs = ColumnHelper::create_column<DataTypeInt32>({10, 20});

    ColumnsWithTypeAndName args {{lhs, nullable_int, "lhs"}, {rhs, int_type, "rhs"}};
    auto func = SimpleFunctionFactory::instance().get_function("in", args, ret_type);
    ASSERT_NE(func, nullptr);

    FunctionUtils fn_utils(ret_type, {nullable_int, int_type}, false);
    auto* fn_ctx = fn_utils.get_fn_ctx();
    ASSERT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok());
    ASSERT_TRUE(func->open(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL).ok());
    Block block {{lhs, nullable_int, "lhs"}, {rhs, int_type, "rhs"}, {nullptr, ret_type, "res"}};
    ASSERT_TRUE(func->execute(fn_ctx, block, {0, 1}, 2, 2).ok());
    static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::THREAD_LOCAL));
    static_cast<void>(func->close(fn_ctx, FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& out_data = assert_cast<const ColumnUInt8&>(result.get_nested_column()).get_data();
    ASSERT_EQ(result.size(), 2);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_EQ(out_data[0], 0);
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_EQ(out_data[1], 1);
}

TEST(ScalarNullSlotInitTest, hamming_distance_const_null_initializes_null_slots) {
    auto str_type = std::make_shared<DataTypeString>();
    auto nullable_str = make_nullable(str_type);
    auto ret_type = make_nullable(std::make_shared<DataTypeInt64>());

    auto vec_col = ColumnHelper::create_column<DataTypeString>({"abc", "def", "ghi"});
    ColumnPtr const_null = ColumnConst::create(
            ColumnNullable::create(ColumnHelper::create_column<DataTypeString>({""}),
                                   ColumnHelper::create_column<DataTypeUInt8>({1})),
            3);

    // Left constant NULL
    {
        ColumnsWithTypeAndName args {{const_null, nullable_str, "lhs"}, {vec_col, str_type, "rhs"}};
        auto func =
                SimpleFunctionFactory::instance().get_function("hamming_distance", args, ret_type);
        ASSERT_NE(func, nullptr);
        Block block {{const_null, nullable_str, "lhs"},
                     {vec_col, str_type, "rhs"},
                     {nullptr, ret_type, "res"}};
        ASSERT_TRUE(func->execute(nullptr, block, {0, 1}, 2, 3).ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& out_data =
                assert_cast<const ColumnInt64&>(result.get_nested_column()).get_data();
        ASSERT_EQ(result.size(), 3);
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_TRUE(result.is_null_at(i));
            EXPECT_EQ(out_data[i], 0);
        }
    }

    // Right constant NULL
    {
        ColumnsWithTypeAndName args {{vec_col, str_type, "lhs"}, {const_null, nullable_str, "rhs"}};
        auto func =
                SimpleFunctionFactory::instance().get_function("hamming_distance", args, ret_type);
        ASSERT_NE(func, nullptr);
        Block block {{vec_col, str_type, "lhs"},
                     {const_null, nullable_str, "rhs"},
                     {nullptr, ret_type, "res"}};
        ASSERT_TRUE(func->execute(nullptr, block, {0, 1}, 2, 3).ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
        const auto& out_data =
                assert_cast<const ColumnInt64&>(result.get_nested_column()).get_data();
        ASSERT_EQ(result.size(), 3);
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_TRUE(result.is_null_at(i));
            EXPECT_EQ(out_data[i], 0);
        }
    }
}

namespace {

void verify_nullable_array_to_int8(FunctionContext* ctx, const DataTypePtr& from_type,
                                   const ColumnPtr& from_col) {
    auto to_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt8>())));
    auto fn = get_cast_wrapper(ctx, from_type, to_type);
    ASSERT_NE(fn, nullptr);
    Block block {{from_col, from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(fn(ctx, block.get_by_position(0), block.get_by_position(1), block.rows()).ok());

    const auto& outer = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    ASSERT_EQ(outer.size(), 2);
    EXPECT_TRUE(outer.is_null_at(0));
    EXPECT_FALSE(outer.is_null_at(1));

    const auto& arr = assert_cast<const ColumnArray&>(outer.get_nested_column());
    const auto& inner_nullable = assert_cast<const ColumnNullable&>(arr.get_data());
    const auto& inner_data =
            assert_cast<const ColumnInt8&>(inner_nullable.get_nested_column()).get_data();
    ASSERT_EQ(inner_nullable.size(), 3);
    EXPECT_TRUE(inner_nullable.is_null_at(0));
    EXPECT_EQ(inner_data[0], ColumnInt8::default_value());
    EXPECT_FALSE(inner_nullable.is_null_at(1));
    EXPECT_EQ(inner_data[1], 1);
    EXPECT_EQ(inner_data[2], 2);
}

void verify_map_non_null_children_to_nullable(FunctionContext* ctx, const DataTypePtr& from_type,
                                              const DataTypePtr& to_type, const ColumnPtr& col) {
    auto fn = get_cast_wrapper(ctx, from_type, to_type);
    Block block {{col, from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(fn(ctx, block.get_by_position(0), block.get_by_position(1), block.rows()).ok());

    const auto& outer = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& res_map = assert_cast<const ColumnMap&>(outer.get_nested_column());
    const auto& res_keys = assert_cast<const ColumnNullable&>(res_map.get_keys());
    const auto& res_vals = assert_cast<const ColumnNullable&>(res_map.get_values());
    EXPECT_TRUE(res_keys.is_null_at(0));
    EXPECT_EQ(assert_cast<const ColumnInt8&>(res_keys.get_nested_column()).get_data()[0],
              ColumnInt8::default_value());
    EXPECT_TRUE(res_vals.is_null_at(0));
    EXPECT_EQ(assert_cast<const ColumnInt8&>(res_vals.get_nested_column()).get_data()[0],
              ColumnInt8::default_value());
    EXPECT_FALSE(res_keys.is_null_at(1));
    EXPECT_EQ(assert_cast<const ColumnInt8&>(res_keys.get_nested_column()).get_data()[1], 1);
    EXPECT_EQ(assert_cast<const ColumnInt8&>(res_vals.get_nested_column()).get_data()[1], 10);
}

} // namespace

TEST(DataTypeSerDeNullSlotInitTest, from_string_batch_nullable_column_view) {
    DataTypeSerDe::FormatOptions options;
    auto tz = cctz::utc_time_zone();
    options.timezone = &tz;
    DataTypeNumberSerDe<TYPE_BIGINT> num_serde;

    ColumnPtr nullable_str = ColumnHelper::create_nullable_column<DataTypeString>(
            {"999", "42", "not_a_num"}, {1, 0, 1});
    auto out_non_strict = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    ASSERT_TRUE(num_serde.from_string_batch(nullable_str, *out_non_strict, options).ok());
    const auto& vals =
            assert_cast<const ColumnInt64&>(out_non_strict->get_nested_column()).get_data();
    EXPECT_TRUE(out_non_strict->is_null_at(0));
    EXPECT_EQ(vals[0], 0);
    EXPECT_FALSE(out_non_strict->is_null_at(1));
    EXPECT_EQ(vals[1], 42);
    EXPECT_TRUE(out_non_strict->is_null_at(2));
    EXPECT_EQ(vals[2], 0);

    auto out_strict = ColumnInt64::create();
    ASSERT_TRUE(num_serde.from_string_strict_mode_batch(nullable_str, *out_strict, options).ok());
    EXPECT_EQ(out_strict->get_data()[0], 0);
    EXPECT_EQ(out_strict->get_data()[1], 42);
    EXPECT_EQ(out_strict->get_data()[2], 0);
}

TEST(DataTypeSerDeNullSlotInitTest, from_string_batch_const_and_empty_column_view) {
    DataTypeSerDe::FormatOptions options;
    auto tz = cctz::utc_time_zone();
    options.timezone = &tz;
    DataTypeNumberSerDe<TYPE_BIGINT> num_serde;

    ColumnPtr const_str =
            ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"77"}), 3);
    auto out_non_strict = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    ASSERT_TRUE(num_serde.from_string_batch(const_str, *out_non_strict, options).ok());
    const auto& vals =
            assert_cast<const ColumnInt64&>(out_non_strict->get_nested_column()).get_data();
    EXPECT_EQ(vals[0], 77);
    EXPECT_EQ(vals[2], 77);

    auto out_strict = ColumnInt64::create();
    ASSERT_TRUE(num_serde.from_string_strict_mode_batch(const_str, *out_strict, options).ok());
    EXPECT_EQ(out_strict->get_data()[0], 77);

    ColumnPtr const_null = ColumnConst::create(
            ColumnHelper::create_nullable_column<DataTypeString>({"bad_int"}, {1}), 3);
    ASSERT_TRUE(num_serde.from_string_batch(const_null, *out_non_strict, options).ok());
    EXPECT_TRUE(out_non_strict->is_null_at(0));
    EXPECT_EQ(vals[0], 0);

    auto out_strict_null = ColumnInt64::create(3, 999);
    out_strict_null->clear();
    ASSERT_TRUE(
            num_serde.from_string_strict_mode_batch(const_null, *out_strict_null, options).ok());
    EXPECT_EQ(out_strict_null->get_data()[0], 0);

    ColumnPtr empty_str = ColumnString::create();
    ASSERT_TRUE(num_serde.from_string_batch(empty_str, *out_non_strict, options).ok());
    EXPECT_EQ(out_non_strict->size(), 0);
}

TEST_F(FunctionCastTest, cast_array_outer_null_marks_inner_nullable_and_inits_value) {
    auto str_from_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>())));
    ColumnPtr str_col = ColumnNullable::create(
            ColumnArray::create(ColumnHelper::create_nullable_column<DataTypeString>(
                                        {"abc", "1", "2"}, {0, 0, 0}),
                                ColumnHelper::create_column_offsets<TYPE_UINT64>({1, 3})),
            ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

    auto int_from_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>())));
    ColumnPtr int_col = ColumnNullable::create(
            ColumnArray::create(
                    ColumnHelper::create_nullable_column<DataTypeInt32>({128, 1, 2}, {0, 0, 0}),
                    ColumnHelper::create_column_offsets<TYPE_UINT64>({1, 3})),
            ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

    for (bool strict_mode : {false, true}) {
        auto ctx = create_context(strict_mode);
        verify_nullable_array_to_int8(ctx.get(), str_from_type, str_col);
        verify_nullable_array_to_int8(ctx.get(), int_from_type, int_col);
    }
}

TEST_F(FunctionCastTest, cast_map_non_null_children_to_nullable_propagates_outer_null) {
    auto from_type = make_nullable(std::make_shared<DataTypeMap>(
            std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>()));
    auto to_type = make_nullable(
            std::make_shared<DataTypeMap>(make_nullable(std::make_shared<DataTypeInt8>()),
                                          make_nullable(std::make_shared<DataTypeInt8>())));
    ColumnPtr col = ColumnNullable::create(
            ColumnMap::create(ColumnHelper::create_column<DataTypeString>({"abc", "1", "2"}),
                              ColumnHelper::create_column<DataTypeInt32>({128, 10, 20}),
                              ColumnHelper::create_column_offsets<TYPE_UINT64>({1, 3})),
            ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

    for (bool strict_mode : {false, true}) {
        auto ctx = create_context(strict_mode);
        verify_map_non_null_children_to_nullable(ctx.get(), from_type, to_type, col);
    }
}

TEST_F(FunctionCastTest, cast_nested_array_and_struct_propagate_outer_null) {
    // 1. Nullable(STRUCT<NOT NULL Int32>) -> Nullable(STRUCT<Nullable(Int32)>):
    // wrap_cast_result_with_null_map propagates outer NULL into the new nullable wrapper without
    // mutating or cloning the unchanged non-nullable underlying Int32 column.
    {
        auto from_type = make_nullable(
                std::make_shared<DataTypeStruct>(DataTypes {std::make_shared<DataTypeInt32>()}));
        auto to_type = make_nullable(std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(std::make_shared<DataTypeInt32>())}));
        auto src_field = ColumnHelper::create_column<DataTypeInt32>({128, 1});
        auto st = ColumnStruct::create(Columns {src_field});
        ColumnPtr from_col = ColumnNullable::create(
                std::move(st), ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

        auto ctx = create_context(true);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        Block block {{from_col, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());

        const auto& outer = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& res_st = assert_cast<const ColumnStruct&>(outer.get_nested_column());
        const auto& inner = assert_cast<const ColumnNullable&>(res_st.get_column(0));
        const auto& inner_data =
                assert_cast<const ColumnInt32&>(inner.get_nested_column()).get_data();
        EXPECT_TRUE(inner.is_null_at(0));
        EXPECT_FALSE(inner.is_null_at(1));
        EXPECT_EQ(inner_data[1], 1);
        EXPECT_EQ(inner.get_nested_column_ptr().get(), src_field.get());
    }

    // 2. Multi-level nested: Nullable(ARRAY<Nullable(ARRAY<Nullable(Int32)>)>) -> Int8.
    {
        auto from_type = make_nullable(std::make_shared<DataTypeArray>(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>()))));
        auto to_type = make_nullable(std::make_shared<DataTypeArray>(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt8>()))));
        auto leaf = ColumnHelper::create_nullable_column<DataTypeInt32>({128, 1, 2}, {0, 0, 0});
        auto inner_arr =
                ColumnArray::create(leaf, ColumnHelper::create_column_offsets<TYPE_UINT64>({1, 3}));
        ColumnPtr nullable_inner_arr = ColumnNullable::create(
                std::move(inner_arr), ColumnHelper::create_column<DataTypeUInt8>({0, 0}));
        auto outer_arr = ColumnArray::create(
                nullable_inner_arr, ColumnHelper::create_column_offsets<TYPE_UINT64>({1, 2}));
        ColumnPtr from_col = ColumnNullable::create(
                std::move(outer_arr), ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

        auto ctx = create_context(true);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        Block block {{from_col, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());

        const auto& outer = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& res_outer_arr = assert_cast<const ColumnArray&>(outer.get_nested_column());
        const auto& res_inner_nullable =
                assert_cast<const ColumnNullable&>(res_outer_arr.get_data());
        EXPECT_TRUE(res_inner_nullable.is_null_at(0));
        EXPECT_FALSE(res_inner_nullable.is_null_at(1));
        const auto& res_inner_arr =
                assert_cast<const ColumnArray&>(res_inner_nullable.get_nested_column());
        const auto& res_leaf = assert_cast<const ColumnNullable&>(res_inner_arr.get_data());
        const auto& res_leaf_data =
                assert_cast<const ColumnInt8&>(res_leaf.get_nested_column()).get_data();
        ASSERT_EQ(res_leaf.size(), 3);
        EXPECT_TRUE(res_leaf.is_null_at(0));
        EXPECT_EQ(res_leaf_data[0], ColumnInt8::default_value());
        EXPECT_FALSE(res_leaf.is_null_at(1));
        EXPECT_EQ(res_leaf_data[1], 1);
        EXPECT_FALSE(res_leaf.is_null_at(2));
        EXPECT_EQ(res_leaf_data[2], 2);
    }
}

TEST_F(FunctionCastTest, cast_map_and_struct_converted_children_init_outer_null_slots) {
    // 1. MAP: unchanged Nullable(Int32) key passed through + converted Nullable(Int32 -> Int8) val.
    {
        auto from_key = ColumnHelper::create_nullable_column<DataTypeInt32>({5, 1}, {0, 0});
        auto from_val = ColumnHelper::create_nullable_column<DataTypeInt32>({128, 2}, {0, 0});
        auto from_map = ColumnMap::create(from_key, from_val,
                                          ColumnHelper::create_column_offsets<TYPE_UINT64>({1, 2}));
        ColumnPtr from_col = ColumnNullable::create(
                std::move(from_map), ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

        auto from_type = make_nullable(
                std::make_shared<DataTypeMap>(make_nullable(std::make_shared<DataTypeInt32>()),
                                              make_nullable(std::make_shared<DataTypeInt32>())));
        auto to_type = make_nullable(
                std::make_shared<DataTypeMap>(make_nullable(std::make_shared<DataTypeInt32>()),
                                              make_nullable(std::make_shared<DataTypeInt8>())));
        auto ctx = create_context(true);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        Block block {{from_col, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());

        const auto& outer = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& res_map = assert_cast<const ColumnMap&>(outer.get_nested_column());
        const auto& res_val = assert_cast<const ColumnNullable&>(res_map.get_values());
        EXPECT_EQ(res_map.get_keys_ptr().get(), from_key.get());
        EXPECT_TRUE(res_val.is_null_at(0));
        EXPECT_EQ(assert_cast<const ColumnInt8&>(res_val.get_nested_column()).get_data()[0],
                  ColumnInt8::default_value());
        EXPECT_FALSE(res_val.is_null_at(1));
        EXPECT_EQ(assert_cast<const ColumnInt8&>(res_val.get_nested_column()).get_data()[1], 2);
    }

    // 2. STRUCT: unchanged field passed through + converted Nullable(Int32 -> Int8) field.
    {
        ColumnPtr f1 = ColumnHelper::create_nullable_column<DataTypeInt32>({99, 7}, {0, 0});
        ColumnPtr f2 = ColumnHelper::create_nullable_column<DataTypeInt32>({128, 2}, {0, 0});
        auto from_struct = ColumnStruct::create(Columns {f1, f2});
        ColumnPtr from_col = ColumnNullable::create(
                std::move(from_struct), ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

        auto from_type = make_nullable(std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(std::make_shared<DataTypeInt32>()),
                           make_nullable(std::make_shared<DataTypeInt32>())},
                Strings {"f1", "f2"}));
        auto to_type = make_nullable(std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(std::make_shared<DataTypeInt32>()),
                           make_nullable(std::make_shared<DataTypeInt8>())},
                Strings {"f1", "f2"}));
        auto ctx = create_context(true);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        Block block {{from_col, from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows())
                            .ok());

        const auto& outer = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& res_struct = assert_cast<const ColumnStruct&>(outer.get_nested_column());
        EXPECT_EQ(res_struct.get_column_ptr(0).get(), f1.get());
        const auto& res_f2 = assert_cast<const ColumnNullable&>(res_struct.get_column(1));
        EXPECT_TRUE(res_f2.is_null_at(0));
        EXPECT_EQ(assert_cast<const ColumnInt8&>(res_f2.get_nested_column()).get_data()[0],
                  ColumnInt8::default_value());
        EXPECT_FALSE(res_f2.is_null_at(1));
        EXPECT_EQ(assert_cast<const ColumnInt8&>(res_f2.get_nested_column()).get_data()[1], 2);
    }
}

TEST_F(FunctionCastTest, cast_nullable_struct_non_null_string_to_non_null_int_strict) {
    auto from_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeString>()}, Strings {"s"}));
    auto to_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeInt32>()}, Strings {"s"}));

    ColumnPtr src_str = ColumnHelper::create_column<DataTypeString>({"not_an_int", "42"});
    auto from_struct = ColumnStruct::create(Columns {src_str});
    ColumnPtr from_col = ColumnNullable::create(std::move(from_struct),
                                                ColumnHelper::create_column<DataTypeUInt8>({1, 0}));

    auto ctx = create_context(true);
    auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
    ASSERT_NE(fn, nullptr);
    Block block {{from_col, from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(
            fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows()).ok());

    const auto& outer = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    EXPECT_TRUE(outer.is_null_at(0));
    EXPECT_FALSE(outer.is_null_at(1));
    const auto& res_struct = assert_cast<const ColumnStruct&>(outer.get_nested_column());
    ASSERT_FALSE(res_struct.get_column(0).is_nullable());
    const auto& res_data = assert_cast<const ColumnInt32&>(res_struct.get_column(0)).get_data();
    EXPECT_EQ(res_data[0], ColumnInt32::default_value());
    EXPECT_EQ(res_data[1], 42);
}

} // namespace doris
