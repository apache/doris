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

#include "format_v2/expr/cast.h"

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/field.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptors.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris::format {

class CastTest : public testing::Test {
protected:
    void SetUp() override { state.set_enable_strict_cast(true); }

    static VExprContextSPtr create_context(const DataTypePtr& return_type,
                                           const DataTypePtr& child_type, int child_column_id = 0) {
        auto cast = Cast::create_shared(return_type);
        cast->add_child(VSlotRef::create_shared(child_column_id, child_column_id, -1, child_type,
                                                "source_column"));
        return VExprContext::create_shared(cast);
    }

    Status prepare_open_execute(VExprContext* context, Block* block, int* result_column_id) {
        RETURN_IF_ERROR(context->prepare(&state, RowDescriptor()));
        RETURN_IF_ERROR(context->open(&state));
        return context->execute(block, result_column_id);
    }

    void expect_nullable_binary_wkb_to_spatial(PrimitiveType primitive);

    MockRuntimeState state;
};

TEST_F(CastTest, CastIntSlotToBigInt) {
    auto source_type = std::make_shared<DataTypeInt32>();
    auto return_type = std::make_shared<DataTypeInt64>();
    auto context = create_context(return_type, source_type);
    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({1, -2, 3}));

    int result_column_id = -1;
    auto status = prepare_open_execute(context.get(), &block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;

    ASSERT_EQ(result_column_id, 1);
    ASSERT_EQ(block.columns(), 2);
    EXPECT_EQ(block.get_by_position(result_column_id).type, return_type);
    const auto& result_column =
            assert_cast<const ColumnInt64&>(*block.get_by_position(result_column_id).column);
    EXPECT_EQ(result_column.get_data()[0], 1);
    EXPECT_EQ(result_column.get_data()[1], -2);
    EXPECT_EQ(result_column.get_data()[2], 3);

    context->close();
}

TEST_F(CastTest, CastStringSlotToNullableInt) {
    state.set_enable_strict_cast(false);
    auto source_type = std::make_shared<DataTypeString>();
    auto return_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    auto context = create_context(return_type, source_type);
    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"10", "bad", "-3"}));

    int result_column_id = -1;
    auto status = prepare_open_execute(context.get(), &block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;

    const auto& nullable_column =
            assert_cast<const ColumnNullable&>(*block.get_by_position(result_column_id).column);
    const auto& result_column =
            assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
    const auto& null_map = nullable_column.get_null_map_data();
    EXPECT_EQ(result_column.get_data()[0], 10);
    EXPECT_EQ(result_column.get_data()[2], -3);
    EXPECT_EQ(null_map[0], 0);
    EXPECT_EQ(null_map[1], 1);
    EXPECT_EQ(null_map[2], 0);

    context->close();
}

TEST_F(CastTest, BinaryFileValuesCastToStringWithoutTextEncoding) {
    const std::string bytes("a\0\xff", 3);
    const auto source_type = make_nullable(std::make_shared<DataTypeVarbinary>());
    const auto return_type = make_nullable(std::make_shared<DataTypeString>());
    auto input = source_type->create_column();
    input->insert(Field::create_field<TYPE_VARBINARY>(StringView(bytes)));
    input->insert(Field::create_field<TYPE_VARBINARY>(StringView("", 0)));
    input->insert_default();
    Block block;
    block.insert({std::move(input), source_type, "raw_value"});
    auto context = create_context(return_type, source_type);
    int result_column_id = -1;
    const auto status = prepare_open_execute(context.get(), &block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;
    const auto* result = check_and_get_column<ColumnNullable>(
            block.get_by_position(result_column_id).column.get());
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->get_data_at(0), StringRef(bytes));
    EXPECT_EQ(result->get_data_at(1), StringRef("", 0));
    EXPECT_TRUE(result->is_null_at(2));
    context->close();
}

void CastTest::expect_nullable_binary_wkb_to_spatial(PrimitiveType primitive) {
    const std::string wkb(
            "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@", 21);
    const auto source_type = make_nullable(std::make_shared<DataTypeVarbinary>());
    const auto spatial_type = std::make_shared<DataTypeSpatial>(
            primitive, primitive == TYPE_GEOMETRY ? "EPSG:3857" : "OGC:CRS84",
            primitive == TYPE_GEOGRAPHY ? "vincenty" : "");
    const auto return_type = make_nullable(spatial_type);
    auto source = source_type->create_column();
    auto& nullable = assert_cast<ColumnNullable&>(*source);
    nullable.get_nested_column().insert_data(wkb.data(), wkb.size());
    nullable.get_nested_column().insert_default();
    nullable.get_nested_column().insert_data(wkb.data(), wkb.size());
    nullable.get_null_map_data().assign({0, 1, 0});
    Block block;
    block.insert({std::move(source), source_type, "wkb"});
    auto context = create_context(return_type, source_type);
    int result_column_id = -1;
    const auto status = prepare_open_execute(context.get(), &block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;
    const auto& result = block.get_by_position(result_column_id);
    ASSERT_TRUE(result.type->equals(*return_type));
    const auto& result_nullable = assert_cast<const ColumnNullable&>(*result.column);
    const auto& values = result_nullable.get_nested_column();
    ASSERT_TRUE(spatial_type->check_column(values).ok());
    EXPECT_EQ(result_nullable.get_null_map_data()[1], 1);
    EXPECT_EQ(result_nullable.get_null_map_data()[0], 0);
    EXPECT_EQ(result_nullable.get_null_map_data()[2], 0);
    for (const auto row : {0, 2}) {
        const auto value = values.get_data_at(row);
        EXPECT_EQ(std::string(value.data, value.size), wkb);
    }
    context->close();
}

TEST_F(CastTest, CastNullableBinaryWkbToSpatial) {
    for (const auto primitive : {TYPE_GEOMETRY, TYPE_GEOGRAPHY}) {
        expect_nullable_binary_wkb_to_spatial(primitive);
    }
}

TEST_F(CastTest, CastBinaryToSpatialRejectsInvalidWkb) {
    const auto source_type = std::make_shared<DataTypeVarbinary>();
    const auto target_type = std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY);
    for (const auto& wkb : {std::string(), std::string("\x01\x01\x00\x00\x00", 5)}) {
        auto source = source_type->create_column();
        source->insert_data(wkb.data(), wkb.size());
        Block block;
        block.insert({std::move(source), source_type, "invalid_wkb"});
        auto context = create_context(target_type, source_type);
        int result_column_id = -1;
        const auto status = prepare_open_execute(context.get(), &block, &result_column_id);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Invalid WKB"), std::string::npos);
        context->close();
    }
}

TEST_F(CastTest, CastSpatialRejectsMetadataChange) {
    const auto source_type = std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY, "EPSG:3857");
    for (const auto target_primitive : {TYPE_GEOMETRY, TYPE_GEOGRAPHY}) {
        const auto target_type = std::make_shared<DataTypeSpatial>(target_primitive);
        Block block;
        auto source = source_type->create_column();
        source->insert_default();
        block.insert({std::move(source), source_type, "geometry"});
        auto context = create_context(target_type, source_type);
        int result_column_id = -1;
        const auto status = prepare_open_execute(context.get(), &block, &result_column_id);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("only supports raw Varbinary WKB"), std::string::npos);
        context->close();
    }
}

TEST_F(CastTest, CastLiteralToString) {
    auto source_type = std::make_shared<DataTypeInt32>();
    auto return_type = std::make_shared<DataTypeString>();
    auto cast = Cast::create_shared(return_type);
    cast->add_child(VLiteral::create_shared(source_type, Field::create_field<TYPE_INT>(123)));
    auto context = VExprContext::create_shared(cast);
    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({1, 2, 3}));

    int result_column_id = -1;
    auto status = prepare_open_execute(context.get(), &block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;

    const auto& result = block.get_by_position(result_column_id);
    EXPECT_EQ(result.type->to_string(*result.column, 0), "123");
    EXPECT_EQ(result.type->to_string(*result.column, 1), "123");
    EXPECT_EQ(result.type->to_string(*result.column, 2), "123");

    context->close();
}

TEST_F(CastTest, EmptyBlockAppendsEmptyResultColumn) {
    auto source_type = std::make_shared<DataTypeInt32>();
    auto return_type = std::make_shared<DataTypeInt64>();
    auto context = create_context(return_type, source_type);
    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({}));

    int result_column_id = -1;
    auto status = prepare_open_execute(context.get(), &block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;

    ASSERT_EQ(result_column_id, 1);
    EXPECT_EQ(block.get_by_position(result_column_id).column->size(), 0);

    context->close();
}

TEST_F(CastTest, CloneKeepsBoundCastAfterOriginalContextCloses) {
    auto source_type = std::make_shared<DataTypeString>();
    auto return_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto context = create_context(return_type, source_type);
    ASSERT_TRUE(context->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(context->open(&state).ok());
    VExprContextSPtr cloned_context;
    ASSERT_TRUE(context->clone(&state, cloned_context).ok());
    context->close();
    context.reset();

    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"10", "-3"}));
    int result_column_id = -1;
    auto status = cloned_context->execute(&block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;
    const auto& result =
            assert_cast<const ColumnNullable&>(*block.get_by_position(result_column_id).column);
    EXPECT_FALSE(result.is_null_at(0));
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_EQ(result.get_nested_column().get_int(0), 10);
    EXPECT_EQ(result.get_nested_column().get_int(1), -3);

    Block invalid_block;
    invalid_block.insert(ColumnHelper::create_column_with_name<DataTypeString>({"bad"}));
    status = cloned_context->execute(&invalid_block, &result_column_id);
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    cloned_context->close();
}

TEST_F(CastTest, PrepareRejectsMissingChild) {
    auto cast = Cast::create_shared(std::make_shared<DataTypeInt64>());
    VExprContext context(cast);

    auto status = context.prepare(&state, RowDescriptor());
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("exactly 1 child expr"), std::string::npos);
}

TEST_F(CastTest, PrepareRejectsMultipleChildren) {
    auto child_type = std::make_shared<DataTypeInt32>();
    auto cast = Cast::create_shared(std::make_shared<DataTypeInt64>());
    cast->add_child(VSlotRef::create_shared(0, 0, -1, child_type, "c0"));
    cast->add_child(VSlotRef::create_shared(1, 1, -1, child_type, "c1"));
    VExprContext context(cast);

    auto status = context.prepare(&state, RowDescriptor());
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("exactly 1 child expr"), std::string::npos);
}

} // namespace doris::format
