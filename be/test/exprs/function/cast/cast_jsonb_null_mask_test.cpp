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

#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_struct.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/data_type_ipv6.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_time.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/value/jsonb_value.h"
#include "exprs/function/cast/cast_test.h"
#include "runtime/runtime_state.h"

namespace doris {

static ColumnPtr make_nullable_jsonb_column(const std::vector<std::string>& values,
                                            const std::vector<UInt8>& null_map) {
    auto nested = ColumnString::create();
    JsonBinaryValue jsonb;
    for (const auto& value : values) {
        EXPECT_TRUE(jsonb.from_json_string(value).ok());
        nested->insert_data(jsonb.value(), jsonb.size());
    }
    return ColumnNullable::create(std::move(nested),
                                  ColumnHelper::create_column<DataTypeUInt8>(null_map));
}

TEST_F(FunctionCastTest, jsonb_source_skips_null_rows) {
    const auto from_type = make_nullable(std::make_shared<DataTypeJsonb>());
    const DataTypes targets = {
            std::make_shared<DataTypeInt8>(), std::make_shared<DataTypeDecimal32>(9, 0),
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt8>()))};
    for (const auto& target : targets) {
        const auto to_type = make_nullable(target);
        const auto valid = target->get_primitive_type() == TYPE_ARRAY ? "[1]" : "1";
        for (bool strict : {false, true}) {
            SCOPED_TRACE(target->get_name() + (strict ? " strict" : " non-strict"));
            auto ctx = create_context(strict);
            auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
            // The invalid JSONB strings are hidden. The valid rows must keep their positions.
            Block block {{make_nullable_jsonb_column({R"("bad")", valid, R"("bad")", valid},
                                                     {1, 0, 1, 0}),
                          from_type, "from"},
                         {nullptr, to_type, "to"}};
            ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1),
                           block.rows(), nullptr)
                                .ok());
            const auto& result =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
            ASSERT_EQ(result.size(), 4);
            for (size_t i = 0; i < 4; ++i) {
                EXPECT_EQ(result.is_null_at(i), i % 2 == 0);
            }
            EXPECT_EQ(target->to_string(result.get_nested_column(), 1), valid);
            EXPECT_EQ(target->to_string(result.get_nested_column(), 3), valid);
            auto default_value = target->create_column();
            default_value->insert_default();
            EXPECT_EQ(result.get_nested_column().compare_at(0, 0, *default_value, 1), 0);
            EXPECT_EQ(result.get_nested_column().compare_at(2, 0, *default_value, 1), 0);

            // Reveal one invalid row. Strict mode must fail. Non-strict mode must return NULL.
            Block invalid {{make_nullable_jsonb_column({R"("bad")", valid, R"("bad")", valid},
                                                       {1, 0, 0, 0}),
                            from_type, "from"},
                           {nullptr, to_type, "to"}};
            auto st = fn(ctx.get(), invalid.get_by_position(0), invalid.get_by_position(1),
                         invalid.rows(), nullptr);
            if (strict) {
                EXPECT_FALSE(st.ok());
            } else {
                ASSERT_TRUE(st.ok());
                const auto& invalid_result =
                        assert_cast<const ColumnNullable&>(*invalid.get_by_position(1).column);
                ASSERT_EQ(invalid_result.size(), 4);
                EXPECT_TRUE(invalid_result.is_null_at(2));
                EXPECT_EQ(target->to_string(invalid_result.get_nested_column(), 3), valid);
            }
        }
    }
}

TEST_F(FunctionCastTest, jsonb_source_string_skips_null_rows) {
    const auto from_type = make_nullable(std::make_shared<DataTypeJsonb>());
    const auto to_type = make_nullable(std::make_shared<DataTypeString>());
    RuntimeState state;
    for (bool string_as_string : {false, true}) {
        auto ctx = FunctionContext::create_context(&state, to_type, {from_type});
        ctx->set_jsonb_string_as_string(string_as_string);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        Block block {
                {make_nullable_jsonb_column({R"("bad")", R"("ok")"}, {1, 0}), from_type, "from"},
                {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows(),
                       nullptr)
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        ASSERT_EQ(result.size(), 2);
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_FALSE(result.is_null_at(1));
        EXPECT_EQ(result.get_nested_column().get_data_at(0).size, 0);
        EXPECT_EQ(result.get_nested_column().get_data_at(1).to_string(), "ok");
    }
}

TEST_F(FunctionCastTest, jsonb_destination_skips_null_struct_rows) {
    const auto struct_type = std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeInt32>()}, Strings {std::string(256, 'k')});
    const auto from_type = make_nullable(struct_type);
    const auto to_type = make_nullable(std::make_shared<DataTypeJsonb>());
    for (bool strict : {false, true}) {
        auto ctx = create_context(strict);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        const auto build_source = [](const std::vector<UInt8>& null_map) {
            auto nested = ColumnStruct::create(
                    Columns {ColumnHelper::create_column<DataTypeInt32>({1, 2})});
            return ColumnNullable::create(std::move(nested),
                                          ColumnHelper::create_column<DataTypeUInt8>(null_map));
        };
        Block block {{build_source({1, 1}), from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows(),
                       nullptr)
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        ASSERT_EQ(result.size(), 2);
        EXPECT_TRUE(result.is_null_at(0));
        EXPECT_TRUE(result.is_null_at(1));
        EXPECT_EQ(result.get_nested_column().get_data_at(0).size, 0);
        EXPECT_EQ(result.get_nested_column().get_data_at(1).size, 0);

        // The same field name must cause an error when its row is visible, in either mode.
        for (const auto& mask : {std::vector<UInt8> {1, 0}, std::vector<UInt8> {0, 0}}) {
            Block invalid {{build_source(mask), from_type, "from"}, {nullptr, to_type, "to"}};
            auto st = fn(ctx.get(), invalid.get_by_position(0), invalid.get_by_position(1),
                         invalid.rows(), nullptr);
            EXPECT_FALSE(st.ok());
            EXPECT_NE(st.to_string().find("key size exceeds max limit"), std::string::npos);
        }
    }
}

TEST_F(FunctionCastTest, jsonb_destination_skips_hidden_struct_and_keeps_visible_array) {
    const auto struct_type = std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeInt32>()}, Strings {std::string(256, 'k')});
    const auto from_type =
            make_nullable(std::make_shared<DataTypeArray>(make_nullable(struct_type)));
    const auto to_type = make_nullable(std::make_shared<DataTypeJsonb>());
    for (bool strict : {false, true}) {
        auto ctx = create_context(strict);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        const auto build_source = [](const std::vector<UInt8>& null_map) {
            auto structs = ColumnStruct::create(
                    Columns {ColumnHelper::create_column<DataTypeInt32>({1, 2})});
            auto elements = ColumnNullable::create(std::move(structs), ColumnUInt8::create(2, 0));
            auto arrays = ColumnArray::create(
                    std::move(elements),
                    ColumnHelper::create_column_offsets<TYPE_UINT64>({1, 1, 2, 2}));
            return ColumnNullable::create(std::move(arrays),
                                          ColumnHelper::create_column<DataTypeUInt8>(null_map));
        };
        Block block {{build_source({1, 0, 1, 0}), from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows(),
                       nullptr)
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        ASSERT_EQ(result.size(), 4);
        for (size_t i = 0; i < 4; ++i) {
            EXPECT_EQ(result.is_null_at(i), i % 2 == 0);
        }
        EXPECT_EQ(to_type->to_string(result, 1), "[]");
        EXPECT_EQ(to_type->to_string(result, 3), "[]");
        EXPECT_EQ(result.get_nested_column().get_data_at(0).size, 0);
        EXPECT_EQ(result.get_nested_column().get_data_at(2).size, 0);

        Block invalid {{build_source({1, 0, 0, 0}), from_type, "from"}, {nullptr, to_type, "to"}};
        auto st = fn(ctx.get(), invalid.get_by_position(0), invalid.get_by_position(1),
                     invalid.rows(), nullptr);
        EXPECT_FALSE(st.ok());
        EXPECT_NE(st.to_string().find("key size exceeds max limit"), std::string::npos);
    }
}

TEST_F(FunctionCastTest, jsonb_destination_numeric_skips_null_rows) {
    const DataTypes targets = {std::make_shared<DataTypeInt32>(),
                               std::make_shared<DataTypeDecimal32>(9, 0)};
    for (const auto& nested_type : targets) {
        auto nested = nested_type->create_column();
        nested->insert_default();
        nested->insert_default();
        const auto from_type = make_nullable(nested_type);
        const auto to_type = make_nullable(std::make_shared<DataTypeJsonb>());
        ColumnPtr source = ColumnNullable::create(
                std::move(nested), ColumnHelper::create_column<DataTypeUInt8>({1, 0}));
        for (bool strict : {false, true}) {
            auto ctx = create_context(strict);
            auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
            Block block {{source, from_type, "from"}, {nullptr, to_type, "to"}};
            ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1),
                           block.rows(), nullptr)
                                .ok());
            const auto& result =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
            ASSERT_EQ(result.size(), 2);
            EXPECT_TRUE(result.is_null_at(0));
            EXPECT_FALSE(result.is_null_at(1));
            EXPECT_EQ(result.get_nested_column().get_data_at(0).size, 0);
            EXPECT_EQ(to_type->to_string(result, 1), "0");
        }
    }
}

TEST_F(FunctionCastTest, jsonb_destination_reuses_parser_across_string_rows) {
    const auto from_type = make_nullable(std::make_shared<DataTypeString>());
    const auto to_type = make_nullable(std::make_shared<DataTypeJsonb>());
    const std::string large_json = "\"" + std::string(8192, 'x') + "\"";
    const std::vector<std::string> values = {
            R"({"id":1})", large_json, "bad",  R"({"nested":["a\nb",null]})",
            "null",        "[]",       "true", "18446744073709551616"};
    for (bool strict : {false, true}) {
        auto ctx = create_context(strict);
        auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
        const auto build_source = [&](const std::vector<UInt8>& null_map) {
            auto nested = ColumnString::create();
            for (const auto& value : values) {
                nested->insert_data(value.data(), value.size());
            }
            return ColumnNullable::create(std::move(nested),
                                          ColumnHelper::create_column<DataTypeUInt8>(null_map));
        };
        // Hide malformed input, then verify both modes preserve every valid row, even
        // after growing the parser for a large string and returning to small documents.
        std::vector<UInt8> null_map(values.size(), 0);
        null_map[2] = 1;
        Block block {{build_source(null_map), from_type, "from"}, {nullptr, to_type, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows(),
                       nullptr)
                            .ok());
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        ASSERT_EQ(result.size(), values.size());
        for (size_t i = 0; i < values.size(); ++i) {
            EXPECT_EQ(result.is_null_at(i), i == 2);
            if (i == 2) {
                continue;
            }
            JsonBinaryValue expected;
            ASSERT_TRUE(expected.from_json_string(values[i]).ok());
            EXPECT_EQ(result.get_nested_column().get_data_at(i).to_string(),
                      std::string(expected.value(), expected.size()));
        }

        // Reveal the malformed row. Non-strict CAST must recover for later rows;
        // strict CAST must still report the parse error.
        null_map[2] = 0;
        Block invalid {{build_source(null_map), from_type, "from"}, {nullptr, to_type, "to"}};
        auto status = fn(ctx.get(), invalid.get_by_position(0), invalid.get_by_position(1),
                         invalid.rows(), nullptr);
        if (strict) {
            EXPECT_FALSE(status.ok());
        } else {
            ASSERT_TRUE(status.ok());
            const auto& recovered =
                    assert_cast<const ColumnNullable&>(*invalid.get_by_position(1).column);
            ASSERT_EQ(recovered.size(), values.size());
            EXPECT_TRUE(recovered.is_null_at(2));
            for (size_t i = 3; i < values.size(); ++i) {
                EXPECT_FALSE(recovered.is_null_at(i));
                EXPECT_EQ(recovered.get_nested_column().get_data_at(i).to_string(),
                          result.get_nested_column().get_data_at(i).to_string());
            }
        }
    }
}

namespace cast_null_mask_test_detail {

void check_all_null_string_cast(FunctionContext* ctx,
                                const CastWrapper::FunctionContextWrapperType& fn,
                                const DataTypePtr& from_type, const DataTypePtr& to_type) {
    auto all_null_col = ColumnHelper::create_nullable_column<DataTypeString>(
            {"not_valid", "{bad", "99999999999999999999", ""}, {1, 1, 1, 1});
    Block block = {{std::move(all_null_col), from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(fn(ctx, block.get_by_position(0), block.get_by_position(1), block.rows(), nullptr)
                        .ok());
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    ASSERT_EQ(result.size(), 4);
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_TRUE(result.is_null_at(i));
    }
}

void check_sparse_valid_string_cast(FunctionContext* ctx,
                                    const CastWrapper::FunctionContextWrapperType& fn,
                                    const DataTypePtr& from_type, const DataTypePtr& to_type,
                                    const std::string& valid_input) {
    auto sparse_valid_col = ColumnHelper::create_nullable_column<DataTypeString>(
            {"not_valid", valid_input, "{bad_long_hidden_payload", valid_input}, {1, 0, 1, 0});
    Block block = {{std::move(sparse_valid_col), from_type, "from"}, {nullptr, to_type, "to"}};
    ASSERT_TRUE(fn(ctx, block.get_by_position(0), block.get_by_position(1), block.rows(), nullptr)
                        .ok());
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    ASSERT_EQ(result.size(), 4);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_FALSE(result.is_null_at(3));
    EXPECT_EQ(result.get_nested_column().compare_at(1, 3, result.get_nested_column(), 1), 0);
}

void check_mixed_invalid_string_cast(FunctionContext* ctx,
                                     const CastWrapper::FunctionContextWrapperType& fn,
                                     const DataTypePtr& from_type, const DataTypePtr& to_type,
                                     bool strict) {
    auto mixed_invalid_col = ColumnHelper::create_nullable_column<DataTypeString>(
            {"not_valid", "{bad", "99999999999999999999", "not_valid"}, {1, 1, 1, 0});
    Block block = {{std::move(mixed_invalid_col), from_type, "from"}, {nullptr, to_type, "to"}};
    auto st = fn(ctx, block.get_by_position(0), block.get_by_position(1), block.rows(), nullptr);
    if (strict) {
        EXPECT_FALSE(st.ok());
    } else {
        ASSERT_TRUE(st.ok()) << st;
        const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        ASSERT_EQ(result.size(), 4);
        EXPECT_TRUE(result.is_null_at(3));
    }
}

void verify_string_cast_null_mask_mode(RuntimeState* state, const DataTypePtr& from_type,
                                       const DataTypePtr& target, const std::string& valid_input,
                                       bool strict) {
    const auto to_type = make_nullable(target);
    SCOPED_TRACE(from_type->get_name() + " -> " + target->get_name() +
                 (strict ? " strict" : " non-strict"));
    auto ctx = FunctionContext::create_context(state, to_type, {from_type});
    ctx->set_enable_strict_mode(strict);
    auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
    ASSERT_TRUE(fn != nullptr);
    check_all_null_string_cast(ctx.get(), fn, from_type, to_type);
    check_sparse_valid_string_cast(ctx.get(), fn, from_type, to_type, valid_input);
    check_mixed_invalid_string_cast(ctx.get(), fn, from_type, to_type, strict);
}

void verify_string_cast_null_mask_case(RuntimeState* state, const DataTypePtr& from_type,
                                       const DataTypePtr& target, const std::string& valid_input) {
    for (bool strict : {false, true}) {
        verify_string_cast_null_mask_mode(state, from_type, target, valid_input, strict);
    }
}

void verify_serde_from_string_batch_null_map(const DataTypePtr& target, const std::string& valid_a,
                                             const std::string& valid_b,
                                             const DataTypeSerDe::FormatOptions& options) {
    SCOPED_TRACE(target->get_name());
    auto serde = target->get_serde();

    auto expected_input = ColumnString::create();
    expected_input->insert_data(valid_a.data(), valid_a.size());
    expected_input->insert_data(valid_b.data(), valid_b.size());
    auto expected_col = create_empty_nullable_column(target);
    ASSERT_TRUE(serde->from_string_batch(*expected_input, *expected_col, options).ok());
    ASSERT_FALSE(expected_col->is_null_at(0));
    ASSERT_FALSE(expected_col->is_null_at(1));

    // Interleave masked valid rows, unmasked valid rows, masked invalid rows of different length,
    // and unmasked invalid rows so offset tracking and null-map skipping are both exercised.
    auto sparse_input = ColumnString::create();
    const std::vector<std::string> rows = {valid_a, valid_a, "not_a_valid_value_payload", "bad",
                                           valid_b};
    for (const auto& s : rows) {
        sparse_input->insert_data(s.data(), s.size());
    }
    const NullMap sparse_mask = {1, 0, 1, 0, 0};
    auto sparse_col = create_empty_nullable_column(target);
    ASSERT_TRUE(
            serde->from_string_batch(*sparse_input, *sparse_col, options, sparse_mask.data()).ok());
    ASSERT_EQ(sparse_col->size(), 5);
    EXPECT_TRUE(sparse_col->is_null_at(0));
    EXPECT_FALSE(sparse_col->is_null_at(1));
    EXPECT_TRUE(sparse_col->is_null_at(2));
    EXPECT_TRUE(sparse_col->is_null_at(3));
    EXPECT_FALSE(sparse_col->is_null_at(4));
    EXPECT_EQ(
            sparse_col->get_nested_column().compare_at(1, 0, expected_col->get_nested_column(), 1),
            0);
    EXPECT_EQ(
            sparse_col->get_nested_column().compare_at(4, 1, expected_col->get_nested_column(), 1),
            0);

    // All-NULL mask over valid strings must produce all NULL rows without parsing them.
    const NullMap all_null_mask = {1, 1, 1, 1, 1};
    auto all_null_col = create_empty_nullable_column(target);
    ASSERT_TRUE(
            serde->from_string_batch(*sparse_input, *all_null_col, options, all_null_mask.data())
                    .ok());
    ASSERT_EQ(all_null_col->size(), 5);
    for (size_t i = 0; i < 5; ++i) {
        EXPECT_TRUE(all_null_col->is_null_at(i));
    }
}

} // namespace cast_null_mask_test_detail

TEST_F(FunctionCastTest, from_string_batch_respects_null_map_for_all_serdes) {
    RuntimeState state;
    DataTypeSerDe::FormatOptions options;
    options.timezone = &state.timezone_obj();
    options.converted_from_string = true;

    struct SerdeCase {
        DataTypePtr target;
        std::string valid_a;
        std::string valid_b;
    };
    const std::vector<SerdeCase> cases = {
            {std::make_shared<DataTypeBool>(), "true", "false"},
            {std::make_shared<DataTypeInt32>(), "42", "-7"},
            {std::make_shared<DataTypeFloat64>(), "3.5", "-1.25"},
            {std::make_shared<DataTypeDecimal32>(9, 2), "12.34", "56.78"},
            {std::make_shared<DataTypeDate>(), "2024-01-15", "2024-02-20"},
            {std::make_shared<DataTypeDateTime>(), "2024-01-15 10:20:30", "2024-02-20 11:22:33"},
            {std::make_shared<DataTypeDateV2>(), "2024-01-15", "2024-02-20"},
            {std::make_shared<DataTypeDateTimeV2>(6), "2024-01-15 10:20:30.123456",
             "2024-02-20 11:22:33.654321"},
            {std::make_shared<DataTypeTimeV2>(6), "10:20:30.123456", "11:22:33.654321"},
            {std::make_shared<DataTypeTimeStampTz>(6), "2024-01-15 10:20:30+00:00",
             "2024-02-20 11:22:33+00:00"},
            {std::make_shared<DataTypeTimeStampNs>(), "2024-01-15 10:20:30.123456789",
             "2024-02-20 11:22:33.987654321"},
            {std::make_shared<DataTypeIPv4>(), "127.0.0.1", "10.0.0.1"},
            {std::make_shared<DataTypeIPv6>(), "::1", "2001:db8::1"},
            {std::make_shared<DataTypeUUID>(), "00000000-0000-0000-0000-000000000001",
             "00000000-0000-0000-0000-000000000002"},
    };
    for (const auto& tc : cases) {
        ASSERT_NO_FATAL_FAILURE(cast_null_mask_test_detail::verify_serde_from_string_batch_null_map(
                tc.target, tc.valid_a, tc.valid_b, options));
    }
}

TEST_F(FunctionCastTest, string_cast_null_mask_scalar_jsonb_and_complex_targets) {
    const auto str_type = std::make_shared<DataTypeString>();
    const auto from_type = make_nullable(str_type);
    const auto int_nullable = make_nullable(std::make_shared<DataTypeInt32>());
    const auto str_nullable = make_nullable(str_type);
    struct TargetCase {
        DataTypePtr target;
        std::string valid_input;
    };
    const std::vector<TargetCase> cases = {
            {std::make_shared<DataTypeInt32>(), "42"},
            {std::make_shared<DataTypeFloat64>(), "3.5"},
            {std::make_shared<DataTypeDecimal32>(9, 2), "12.34"},
            {std::make_shared<DataTypeDateV2>(), "2024-01-15"},
            {std::make_shared<DataTypeDateTimeV2>(6), "2024-01-15 10:20:30.123456"},
            {std::make_shared<DataTypeTimeV2>(6), "10:20:30.123456"},
            {std::make_shared<DataTypeTimeStampTz>(6), "2024-01-15 10:20:30+00:00"},
            {std::make_shared<DataTypeTimeStampNs>(), "2024-01-15 10:20:30.123456789"},
            {std::make_shared<DataTypeIPv4>(), "127.0.0.1"},
            {std::make_shared<DataTypeUUID>(), "00000000-0000-0000-0000-000000000001"},
            {std::make_shared<DataTypeJsonb>(), R"({"k":1})"},
            {std::make_shared<DataTypeArray>(int_nullable), "[1,2]"},
            {std::make_shared<DataTypeMap>(str_nullable, int_nullable), R"({"k":1})"},
            {std::make_shared<DataTypeStruct>(DataTypes {int_nullable, str_nullable},
                                              Strings {"f1", "f2"}),
             R"({1,"abc"})"},
    };
    RuntimeState state;
    for (const auto& tc : cases) {
        ASSERT_NO_FATAL_FAILURE(cast_null_mask_test_detail::verify_string_cast_null_mask_case(
                &state, from_type, tc.target, tc.valid_input));
    }
}

TEST_F(FunctionCastTest, all_null_string_cast_rejects_file_complex_targets) {
    const auto from_type = make_nullable(std::make_shared<DataTypeString>());
    const auto file_nullable = make_nullable(std::make_shared<DataTypeFile>());
    const DataTypes unsupported_targets = {
            std::make_shared<DataTypeArray>(file_nullable),
            std::make_shared<DataTypeStruct>(DataTypes {file_nullable}, Strings {"f"})};
    RuntimeState state;
    for (const auto& target : unsupported_targets) {
        const auto to_type = make_nullable(target);
        for (bool strict : {false, true}) {
            SCOPED_TRACE(target->get_name() + (strict ? " strict" : " non-strict"));
            auto ctx = FunctionContext::create_context(&state, to_type, {from_type});
            ctx->set_enable_strict_mode(strict);
            auto fn = get_cast_wrapper(ctx.get(), from_type, to_type);
            ASSERT_TRUE(fn != nullptr);
            auto all_null_col =
                    ColumnHelper::create_nullable_column<DataTypeString>({"not_valid", ""}, {1, 1});
            Block block = {{std::move(all_null_col), from_type, "from"}, {nullptr, to_type, "to"}};
            auto st = fn(ctx.get(), block.get_by_position(0), block.get_by_position(1),
                         block.rows(), nullptr);
            EXPECT_TRUE(st.is<ErrorCode::INVALID_ARGUMENT>()) << st;
        }
    }
}

TEST_F(FunctionCastTest, string_cast_null_mask_const_and_char_varchar_sources) {
    const auto str_from = make_nullable(std::make_shared<DataTypeString>());
    const auto int_target = std::make_shared<DataTypeInt32>();
    const auto int_to = make_nullable(int_target);
    RuntimeState state;

    // All-NULL ColumnConst(ColumnNullable(STRING)) must return an all-NULL ColumnConst.
    for (bool strict : {false, true}) {
        auto ctx = FunctionContext::create_context(&state, int_to, {str_from});
        ctx->set_enable_strict_mode(strict);
        auto fn = get_cast_wrapper(ctx.get(), str_from, int_to);
        ASSERT_TRUE(fn != nullptr);
        auto const_null = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeString>({"not_valid"}, {1}), 4);
        Block block = {{std::move(const_null), str_from, "from"}, {nullptr, int_to, "to"}};
        ASSERT_TRUE(fn(ctx.get(), block.get_by_position(0), block.get_by_position(1), block.rows(),
                       nullptr)
                            .ok());
        const auto& out = block.get_by_position(1).column;
        EXPECT_TRUE(is_column_const(*out));
        EXPECT_EQ(out->size(), 4);
        EXPECT_TRUE(out->only_null());
    }

    // CHAR and VARCHAR sources share the same non-strict/strict null_map skipping path.
    const DataTypes string_sources = {
            make_nullable(std::make_shared<DataTypeString>(16, TYPE_CHAR)),
            make_nullable(std::make_shared<DataTypeString>(16, TYPE_VARCHAR))};
    for (const auto& from_type : string_sources) {
        ASSERT_NO_FATAL_FAILURE(cast_null_mask_test_detail::verify_string_cast_null_mask_case(
                &state, from_type, int_target, "42"));
    }
}

} // namespace doris
