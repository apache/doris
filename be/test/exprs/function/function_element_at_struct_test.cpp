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

#include <iostream>
#include <memory>

#include "common/exception.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/primitive_type.h"
#include "exprs/function/function.h"
#include "exprs/function/simple_function_factory.h"
#include "testutil/column_helper.h"

namespace doris {

namespace function_element_at_struct_test_detail {

class DummyVariadicVariantFn : public IFunction {
public:
    static constexpr auto name = "dummy_mixed_overload_fn";
    static FunctionPtr create() { return std::make_shared<DummyVariadicVariantFn>(); }
    String get_name() const override { return name; }
    size_t get_number_of_arguments() const override { return 1; }
    DataTypes get_variadic_argument_types_impl() const override {
        return {std::make_shared<DataTypeVariant>()};
    }
    DataTypePtr get_return_type_impl(const DataTypes& /*arguments*/) const override {
        return std::make_shared<DataTypeInt32>();
    }
    Status execute_impl(FunctionContext* /*context*/, Block& block,
                        const ColumnNumbers& /*arguments*/, uint32_t result,
                        size_t input_rows_count) const override {
        block.replace_by_position(result, ColumnInt32::create(input_rows_count, 10));
        return Status::OK();
    }
};

class DummyArrayAggFallbackFn : public IFunction {
public:
    static constexpr auto name = "dummy_mixed_overload_fn";
    static FunctionPtr create() { return std::make_shared<DummyArrayAggFallbackFn>(); }
    String get_name() const override { return name; }
    size_t get_number_of_arguments() const override { return 1; }
    DataTypePtr get_return_type_impl(const DataTypes& /*arguments*/) const override {
        return std::make_shared<DataTypeInt32>();
    }
    Status execute_impl(FunctionContext* /*context*/, Block& block,
                        const ColumnNumbers& /*arguments*/, uint32_t result,
                        size_t input_rows_count) const override {
        block.replace_by_position(result, ColumnInt32::create(input_rows_count, 20));
        return Status::OK();
    }
};

ColumnPtr make_nullable_struct_column() {
    auto key1_col = ColumnHelper::create_column<DataTypeString>({"a", "b", "c"});
    auto key2_col = ColumnHelper::create_nullable_column<DataTypeInt32>({42, 0, 99}, {0, 1, 0});
    auto struct_col = ColumnStruct::create(Columns {key1_col, key2_col});
    auto outer_nulls = ColumnUInt8::create();
    outer_nulls->get_data().push_back(0);
    outer_nulls->get_data().push_back(0);
    outer_nulls->get_data().push_back(1);
    return ColumnNullable::create(std::move(struct_col), std::move(outer_nulls));
}

} // namespace function_element_at_struct_test_detail

TEST(FunctionElementAtStructTest, test_return_type) {
    auto index_type = std::make_shared<DataTypeString>();

    auto index_column = ColumnHelper::create_column<DataTypeString>({"key2"});

    DataTypes struct_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                              std::make_shared<DataTypeFloat64>()};

    Strings names = {"key1", "key2", "key3"};

    auto type_struct = std::make_shared<DataTypeStruct>(struct_types, names);

    auto argument_template = ColumnsWithTypeAndName {{nullptr, type_struct, "struct"},
                                                     {index_column, index_type, "index"}};

    auto function = SimpleFunctionFactory::instance().get_function(
            "element_at", argument_template,
            std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>()), {true},
            BeExecVersionManager::get_newest_version());

    EXPECT_TRUE(function != nullptr);

    auto return_type = function->get_return_type();

    EXPECT_EQ("Nullable(INT)", return_type->get_name());
    std::cout << "Return type: " << return_type->get_name() << std::endl;
}

TEST(FunctionElementAtStructTest, test_return_column) {
    auto index_type = std::make_shared<DataTypeString>();

    ColumnPtr index_column =
            ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"key2"}), 1);

    DataTypes struct_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                              std::make_shared<DataTypeFloat64>()};

    Strings names = {"key1", "key2", "key3"};

    auto type_struct = std::make_shared<DataTypeStruct>(struct_types, names);

    auto argument_template = ColumnsWithTypeAndName {{nullptr, type_struct, "struct"},
                                                     {index_column, index_type, "index"}};

    auto function = SimpleFunctionFactory::instance().get_function(
            "element_at", argument_template,
            std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>()), {true},
            BeExecVersionManager::get_newest_version());

    EXPECT_TRUE(function != nullptr);

    MutableColumns mutable_columns;
    {
        auto col = ColumnString::create();
        col->insert_default();
        mutable_columns.push_back(std::move(col));
    }

    {
        auto col = ColumnInt32::create();
        col->insert_default();
        mutable_columns.push_back(std::move(col));
    }
    {
        auto col = ColumnFloat64::create();
        col->insert_default();
        mutable_columns.push_back(std::move(col));
    }

    Block block;
    auto struct_column = ColumnStruct::create(std::move(mutable_columns));
    block.insert({std::move(struct_column), type_struct, "struct"});
    block.insert({index_column, index_type, "index"});
    block.insert({ColumnInt32::create(0), std::make_shared<DataTypeInt32>(), "result"});

    EXPECT_TRUE(function->execute(nullptr, block, ColumnNumbers {0, 1}, 2, 1));

    EXPECT_TRUE(block.get_by_position(2).column->is_nullable());
}

TEST(FunctionElementAtStructTest, test_field_name_case_insensitive) {
    auto index_type = std::make_shared<DataTypeString>();
    // query uses "KEY2" but the struct field is stored as "key2"
    auto index_column = ColumnHelper::create_column<DataTypeString>({"KEY2"});

    DataTypes struct_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                              std::make_shared<DataTypeFloat64>()};
    Strings names = {"key1", "key2", "key3"};
    auto type_struct = std::make_shared<DataTypeStruct>(struct_types, names);

    auto argument_template = ColumnsWithTypeAndName {{nullptr, type_struct, "struct"},
                                                     {index_column, index_type, "index"}};

    auto function = SimpleFunctionFactory::instance().get_function(
            "element_at", argument_template,
            std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>()), {true},
            BeExecVersionManager::get_newest_version());

    EXPECT_TRUE(function != nullptr);
    EXPECT_EQ("Nullable(INT)", function->get_return_type()->get_name());
}

TEST(FunctionElementAtStructTest, test_field_not_found) {
    auto index_type = std::make_shared<DataTypeString>();
    auto index_column = ColumnHelper::create_column<DataTypeString>({"not_exist_field"});

    DataTypes struct_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                              std::make_shared<DataTypeFloat64>()};
    Strings names = {"key1", "key2", "key3"};
    auto type_struct = std::make_shared<DataTypeStruct>(struct_types, names);

    auto argument_template = ColumnsWithTypeAndName {{nullptr, type_struct, "struct"},
                                                     {index_column, index_type, "index"}};

    std::string err;
    try {
        auto function = SimpleFunctionFactory::instance().get_function(
                "element_at", argument_template,
                std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>()), {true},
                BeExecVersionManager::get_newest_version());
        if (function != nullptr) {
            static_cast<void>(function->get_return_type());
        }
    } catch (const doris::Exception& e) {
        err = e.what();
    }

    std::cout << "field-not-found error: " << err << std::endl;
    EXPECT_TRUE(err.find("not found") != std::string::npos);
}

TEST(FunctionElementAtStructTest, large_integer_ordinal_keeps_high_bits) {
    // One row and one field suffice. Both invalid ordinals become 1 through get_int().
    auto type = std::make_shared<DataTypeStruct>(DataTypes {std::make_shared<DataTypeInt32>()},
                                                 Strings {"a"});
    auto index_type = std::make_shared<DataTypeInt128>();
    const Int128 high = Int128 {1} << 64;
    for (Int128 index : {high + 1, -high + 1}) {
        ColumnPtr index_column =
                ColumnConst::create(ColumnHelper::create_column<DataTypeInt128>({index}), 1);
        ColumnsWithTypeAndName args {{nullptr, type, "s"}, {index_column, index_type, "i"}};
        EXPECT_THROW(SimpleFunctionFactory::instance().get_function(
                             "element_at", args, make_nullable(std::make_shared<DataTypeInt32>())),
                     Exception);
    }
    ColumnPtr index_column =
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt128>({1}), 1);
    ColumnsWithTypeAndName args {{nullptr, type, "s"}, {index_column, index_type, "i"}};
    auto function = SimpleFunctionFactory::instance().get_function(
            "element_at", args, make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_NE(function, nullptr);
    EXPECT_EQ(function->get_return_type()->get_name(), "Nullable(INT)");
}

TEST(FunctionElementAtStructTest, struct_element_alias_by_name_lookup_and_execute) {
    // Rolling-upgrade scenario: an older FE sends function_name = "struct_element" to a BE where
    // "element_at" is also in function_variadic_set via FunctionVariantElement.
    auto decimal_field_type = make_nullable(std::make_shared<DataTypeDecimal256>(37, 12));
    auto pruned_struct_type = std::make_shared<DataTypeStruct>(DataTypes {decimal_field_type},
                                                               Strings {"c_decimal_37_12"});
    auto string_type = std::make_shared<DataTypeString>();
    ColumnPtr decimal_field_name = ColumnConst::create(
            ColumnHelper::create_column<DataTypeString>({"c_decimal_37_12"}), 1);
    auto decimal_fn = SimpleFunctionFactory::instance().get_function(
            "struct_element",
            {{nullptr, pruned_struct_type, "col_struct4"},
             {decimal_field_name, string_type, "field"}},
            decimal_field_type);
    ASSERT_NE(decimal_fn, nullptr);
    EXPECT_TRUE(decimal_fn->get_return_type()->equals(*decimal_field_type));

    auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto nullable_struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {string_type, nullable_int_type}, Strings {"key1", "key2"}));
    ColumnPtr by_name_selector =
            ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"key2"}), 3);
    auto fn_by_name = SimpleFunctionFactory::instance().get_function(
            "struct_element",
            {{nullptr, nullable_struct_type, "s"}, {by_name_selector, string_type, "idx"}},
            nullable_int_type);
    ASSERT_NE(fn_by_name, nullptr);
    Block name_block {{function_element_at_struct_test_detail::make_nullable_struct_column(),
                       nullable_struct_type, "s"},
                      {by_name_selector, string_type, "idx"},
                      {nullptr, nullable_int_type, "res"}};
    EXPECT_TRUE(fn_by_name->execute(nullptr, name_block, ColumnNumbers {0, 1}, 2, 3).ok());
    const auto& name_res =
            assert_cast<const ColumnNullable&>(*name_block.get_by_position(2).column);
    EXPECT_FALSE(name_res.is_null_at(0));
    EXPECT_EQ(assert_cast<const ColumnInt32&>(name_res.get_nested_column()).get_element(0), 42);
    EXPECT_TRUE(name_res.is_null_at(1));
    EXPECT_TRUE(name_res.is_null_at(2));
}

TEST(FunctionElementAtStructTest, struct_element_alias_by_ordinal_lookup_and_execute) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto nullable_int_type = make_nullable(int_type);
    auto nullable_struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {std::make_shared<DataTypeString>(), nullable_int_type},
            Strings {"key1", "key2"}));
    ColumnPtr by_index_selector =
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({2}), 3);
    auto fn_by_index = SimpleFunctionFactory::instance().get_function(
            "struct_element",
            {{nullptr, nullable_struct_type, "s"}, {by_index_selector, int_type, "idx"}},
            nullable_int_type);
    ASSERT_NE(fn_by_index, nullptr);
    Block idx_block {{function_element_at_struct_test_detail::make_nullable_struct_column(),
                      nullable_struct_type, "s"},
                     {by_index_selector, int_type, "idx"},
                     {nullptr, nullable_int_type, "res"}};
    EXPECT_TRUE(fn_by_index->execute(nullptr, idx_block, ColumnNumbers {0, 1}, 2, 3).ok());
    const auto& idx_res = assert_cast<const ColumnNullable&>(*idx_block.get_by_position(2).column);
    EXPECT_FALSE(idx_res.is_null_at(0));
    EXPECT_EQ(assert_cast<const ColumnInt32&>(idx_res.get_nested_column()).get_element(0), 42);
    EXPECT_TRUE(idx_res.is_null_at(1));
    EXPECT_TRUE(idx_res.is_null_at(2));
}

TEST(FunctionElementAtStructTest, element_extract_alias_lookup_and_execute) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto nullable_int_type = make_nullable(int_type);
    auto array_type = std::make_shared<DataTypeArray>(nullable_int_type);
    auto nested_vals = ColumnHelper::create_nullable_column<DataTypeInt32>({10, 20}, {0, 0});
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().push_back(2);
    auto array_col = ColumnArray::create(nested_vals, std::move(offsets));
    ColumnPtr arr_selector =
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({2}), 1);
    auto arr_fn = SimpleFunctionFactory::instance().get_function(
            "%element_extract%", {{nullptr, array_type, "arr"}, {arr_selector, int_type, "idx"}},
            nullable_int_type);
    ASSERT_NE(arr_fn, nullptr);
    Block arr_block {{std::move(array_col), array_type, "arr"},
                     {arr_selector, int_type, "idx"},
                     {nullptr, nullable_int_type, "res"}};
    EXPECT_TRUE(arr_fn->execute(nullptr, arr_block, ColumnNumbers {0, 1}, 2, 1).ok());
    const auto& arr_res = assert_cast<const ColumnNullable&>(*arr_block.get_by_position(2).column);
    EXPECT_FALSE(arr_res.is_null_at(0));
    EXPECT_EQ(assert_cast<const ColumnInt32&>(arr_res.get_nested_column()).get_element(0), 20);
}

TEST(FunctionElementAtStructTest, array_agg_alias_falls_back_when_variadic_overload_exists) {
    // Isolated factory instance: do not mutate SimpleFunctionFactory::instance().
    SimpleFunctionFactory local_factory;
    local_factory
            .register_function<function_element_at_struct_test_detail::DummyVariadicVariantFn>();
    local_factory.register_array_agg_function(
            function_element_at_struct_test_detail::DummyArrayAggFallbackFn::name,
            [](const DataTypePtr&) -> FunctionBuilderPtr {
                return std::make_shared<DefaultFunctionBuilder>(
                        function_element_at_struct_test_detail::DummyArrayAggFallbackFn::create());
            });
    local_factory.register_alias(
            function_element_at_struct_test_detail::DummyArrayAggFallbackFn::name,
            "dummy_mixed_overload_alias");

    auto int_type = std::make_shared<DataTypeInt32>();
    auto fn = local_factory.get_function("dummy_mixed_overload_alias", {{nullptr, int_type, "x"}},
                                         int_type);
    ASSERT_NE(fn, nullptr);
    Block block {{ColumnHelper::create_column<DataTypeInt32>({1}), int_type, "x"},
                 {nullptr, int_type, "res"}};
    EXPECT_TRUE(fn->execute(nullptr, block, ColumnNumbers {0}, 1, 1).ok());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*block.get_by_position(1).column).get_element(0), 20);
}

} // namespace doris
