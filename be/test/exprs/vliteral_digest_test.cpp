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

#include <gtest/gtest.h>

#include <utility>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "exprs/vliteral.h"
#include "testutil/mock/mock_fn_call.h"

namespace doris {

TEST(VLiteralDigestTest, TypedNullDoesNotAliasScalarValues) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto string_type = std::make_shared<DataTypeString>();
    auto int_null = VLiteral::create_shared(make_nullable(int_type), Field());
    auto string_null = VLiteral::create_shared(make_nullable(string_type), Field());
    auto zero = VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(0));
    auto nullable_zero =
            VLiteral::create_shared(make_nullable(int_type), Field::create_field<TYPE_INT>(0));
    auto empty = VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(String("")));

    for (uint64_t seed : {0ULL, 1ULL, 42ULL, 0x123456789abcdef0ULL}) {
        SCOPED_TRACE(seed);
        auto digest = int_null->get_digest(seed);
        EXPECT_NE(digest, 0);
        EXPECT_NE(digest, zero->get_digest(seed));
        EXPECT_EQ(zero->get_digest(seed), nullable_zero->get_digest(seed));
        EXPECT_NE(digest, string_null->get_digest(seed));
        EXPECT_NE(string_null->get_digest(seed), empty->get_digest(seed));
    }

    auto type_id = VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(TYPE_INT));
    // Moving NULL past the values 0 and its primitive type ID must change the parent digest.
    auto first = MockFnCall::create("array");
    first->add_child(int_null);
    first->add_child(zero);
    first->add_child(type_id);
    auto last = MockFnCall::create("array");
    last->add_child(zero);
    last->add_child(type_id);
    last->add_child(int_null);
    EXPECT_NE(first->get_digest(42), last->get_digest(42));
}

TEST(VLiteralDigestTest, ComplexNullDisablesParentDigest) {
    for (auto type : {TYPE_BITMAP, TYPE_HLL, TYPE_QUANTILE_STATE, TYPE_VARBINARY}) {
        SCOPED_TRACE(type_to_string(type));
        auto data_type = DataTypeFactory::instance().create_data_type(type, true);
        auto literal = VLiteral::create_shared(data_type, Field());
        EXPECT_EQ(literal->get_digest(42), 0);

        // A later scalar child must not revive a digest disabled by the complex literal.
        auto parent = MockFnCall::create("if");
        parent->add_child(literal);
        parent->add_child(VLiteral::create_shared(std::make_shared<DataTypeInt32>(),
                                                  Field::create_field<TYPE_INT>(1)));
        EXPECT_EQ(parent->get_digest(42), 0);
    }
}

TEST(VLiteralDigestTest, NonNullComplexValuesDisableDigest) {
    auto bitmap = VLiteral::create_shared(
            DataTypeFactory::instance().create_data_type(TYPE_BITMAP, false),
            Field::create_field<TYPE_BITMAP>(BitmapValue(1)));
    auto hll =
            VLiteral::create_shared(DataTypeFactory::instance().create_data_type(TYPE_HLL, false),
                                    Field::create_field<TYPE_HLL>(HyperLogLog()));
    auto quantile = VLiteral::create_shared(
            DataTypeFactory::instance().create_data_type(TYPE_QUANTILE_STATE, false),
            Field::create_field<TYPE_QUANTILE_STATE>(QuantileState()));
    EXPECT_EQ(bitmap->get_digest(42), 0);
    EXPECT_EQ(hll->get_digest(42), 0);
    EXPECT_EQ(quantile->get_digest(42), 0);

    auto binary = VLiteral::create_shared(
            DataTypeFactory::instance().create_data_type(TYPE_VARBINARY, false),
            Field::create_field<TYPE_VARBINARY>(StringView("a", 1)));
    EXPECT_EQ(binary->get_digest(42), 0);
}

TEST(VLiteralDigestTest, NestedUnsupportedColumnsDisableDigest) {
    auto bitmap_type = DataTypeFactory::instance().create_data_type(TYPE_BITMAP, true);
    auto int_type = std::make_shared<DataTypeInt32>();
    auto array_type = std::make_shared<DataTypeArray>(bitmap_type);
    auto array = Field::create_field<TYPE_ARRAY>(
            Array {Field::create_field<TYPE_BITMAP>(BitmapValue(1)), Field()});
    auto nested_array_type = std::make_shared<DataTypeArray>(array_type);
    auto nested_array = Field::create_field<TYPE_ARRAY>(Array {array});
    auto map_type = std::make_shared<DataTypeMap>(int_type, array_type);
    auto map = Field::create_field<TYPE_MAP>(
            Map {Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_INT>(1)}),
                 Field::create_field<TYPE_ARRAY>(Array {array})});
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, map_type});
    auto structure =
            Field::create_field<TYPE_STRUCT>(Struct {Field::create_field<TYPE_INT>(1), map});
    auto file_type = std::make_shared<DataTypeFile>();
    auto file = Field::create_field<TYPE_FILE>(File(6));
    auto file_array_type = std::make_shared<DataTypeArray>(file_type);
    auto file_array = Field::create_field<TYPE_ARRAY>(Array {file});

    for (const auto& [type, value] :
         std::vector<std::pair<DataTypePtr, Field>> {{array_type, array},
                                                     {nested_array_type, nested_array},
                                                     {map_type, map},
                                                     {struct_type, structure},
                                                     {make_nullable(array_type), Field()},
                                                     {file_type, file},
                                                     {make_nullable(file_type), Field()},
                                                     {file_array_type, file_array}}) {
        SCOPED_TRACE(type->get_name());
        auto literal = VLiteral::create_shared(type, value);
        EXPECT_EQ(literal->get_digest(42), 0);
    }
}

TEST(VLiteralDigestTest, AggStateDigestUsesSerializedColumn) {
    const auto version = BeExecVersionManager::get_newest_version();
    auto sum_type =
            std::make_shared<DataTypeAggState>(DataTypes {std::make_shared<DataTypeInt32>()}, false,
                                               "sum", version, std::make_shared<DataTypeInt64>());
    auto sum_null = VLiteral::create_shared(make_nullable(sum_type), Field());
    EXPECT_EQ(sum_null->get_digest(42), 0);

    // HLL aggregate states serialize as ColumnString, unlike direct HLL literals.
    auto hll_type = DataTypeFactory::instance().create_data_type(TYPE_HLL, false);
    auto hll_state_type = std::make_shared<DataTypeAggState>(DataTypes {hll_type}, false,
                                                             "hll_union", version, hll_type);
    auto hll_state_null = VLiteral::create_shared(make_nullable(hll_state_type), Field());
    EXPECT_NE(hll_state_null->get_digest(42), 0);
    EXPECT_EQ(hll_state_null->get_digest(42), hll_state_null->get_digest(42));
}

TEST(VLiteralDigestTest, SupportedContainersKeepDistinctDigests) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto array_type = std::make_shared<DataTypeArray>(int_type);
    auto one = Field::create_field<TYPE_INT>(1);
    auto two = Field::create_field<TYPE_INT>(2);
    auto first = VLiteral::create_shared(array_type, Field::create_field<TYPE_ARRAY>(Array {one}));
    auto second = VLiteral::create_shared(array_type, Field::create_field<TYPE_ARRAY>(Array {two}));
    EXPECT_NE(first->get_digest(42), 0);
    EXPECT_NE(first->get_digest(42), second->get_digest(42));
    EXPECT_EQ(first->get_digest(42), first->get_digest(42));

    auto map_type = std::make_shared<DataTypeMap>(int_type, int_type);
    auto map = Field::create_field<TYPE_MAP>(Map {Field::create_field<TYPE_ARRAY>(Array {one}),
                                                  Field::create_field<TYPE_ARRAY>(Array {two})});
    auto map_literal = VLiteral::create_shared(map_type, map);
    EXPECT_NE(map_literal->get_digest(42), 0);
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, map_type});
    auto struct_literal = VLiteral::create_shared(
            struct_type, Field::create_field<TYPE_STRUCT>(Struct {one, map}));
    EXPECT_NE(struct_literal->get_digest(42), 0);
}

TEST(VLiteralDigestTest, ArrayNullPositionsAndZeroHaveDistinctDigests) {
    auto array_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>()));
    auto seven = Field::create_field<TYPE_INT>(7);
    auto zero = Field::create_field<TYPE_INT>(0);
    auto digest = [&](Array values) {
        return VLiteral::create_shared(array_type,
                                       Field::create_field<TYPE_ARRAY>(std::move(values)))
                ->get_digest(42);
    };

    const auto null_last = digest(Array {seven, Field()});
    const auto null_first = digest(Array {Field(), seven});
    const auto zero_first = digest(Array {zero, seven});
    EXPECT_NE(null_last, null_first);
    EXPECT_NE(null_last, zero_first);
    EXPECT_NE(null_first, zero_first);
}

TEST(VLiteralDigestTest, NestedArrayBoundariesHaveDistinctDigests) {
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    auto nested_type = std::make_shared<DataTypeArray>(array_type);
    auto one = Field::create_field<TYPE_INT>(1);
    auto two = Field::create_field<TYPE_INT>(2);
    auto digest = [&](Array values) {
        return VLiteral::create_shared(nested_type,
                                       Field::create_field<TYPE_ARRAY>(std::move(values)))
                ->get_digest(42);
    };

    EXPECT_NE(digest(Array {Field::create_field<TYPE_ARRAY>(Array {one}),
                            Field::create_field<TYPE_ARRAY>(Array {two})}),
              digest(Array {Field::create_field<TYPE_ARRAY>(Array {one, two})}));
}

TEST(VLiteralDigestTest, MapBoundariesInArraysHaveDistinctDigests) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto array_type =
            std::make_shared<DataTypeArray>(std::make_shared<DataTypeMap>(int_type, int_type));
    auto make_map = [](Array keys, Array values) {
        return Field::create_field<TYPE_MAP>(
                Map {Field::create_field<TYPE_ARRAY>(std::move(keys)),
                     Field::create_field<TYPE_ARRAY>(std::move(values))});
    };
    auto digest = [&](Array values) {
        return VLiteral::create_shared(array_type,
                                       Field::create_field<TYPE_ARRAY>(std::move(values)))
                ->get_digest(42);
    };

    auto one = Field::create_field<TYPE_INT>(1);
    auto two = Field::create_field<TYPE_INT>(2);
    auto three = Field::create_field<TYPE_INT>(3);
    auto four = Field::create_field<TYPE_INT>(4);
    auto five = Field::create_field<TYPE_INT>(5);
    auto six = Field::create_field<TYPE_INT>(6);
    EXPECT_NE(digest(Array {make_map(Array {one}, Array {two}),
                            make_map(Array {three, five}, Array {four, six})}),
              digest(Array {make_map(Array {one, two}, Array {three, five}),
                            make_map(Array {four}, Array {six})}));
}

TEST(VLiteralDigestTest, ScalarValuesKeepDistinctStableDigests) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto one = VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(1));
    auto two = VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(2));
    EXPECT_NE(one->get_digest(42), 0);
    EXPECT_EQ(one->get_digest(42), one->get_digest(42));
    EXPECT_NE(one->get_digest(42), two->get_digest(42));
    EXPECT_NE(one->get_digest(42), one->get_digest(43));

    auto string_type = std::make_shared<DataTypeString>();
    auto a = VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(String("a")));
    auto b = VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(String("b")));
    EXPECT_NE(a->get_digest(42), 0);
    EXPECT_NE(a->get_digest(42), b->get_digest(42));

    auto scalar_null = VLiteral::create_shared(
            DataTypeFactory::instance().create_data_type(TYPE_INT, true), Field());
    EXPECT_NE(scalar_null->get_digest(42), 0);
}

} // namespace doris
