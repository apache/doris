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

#include "exec/scan/access_path_parser.h"

#include <gen_cpp/Descriptors_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/consts.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/field.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"

namespace doris {
namespace {

TColumnAccessPath data_access_path(std::vector<std::string> path) {
    TColumnAccessPath access_path;
    access_path.__set_type(TAccessPathType::DATA);
    TDataAccessPath data_path;
    data_path.__set_path(std::move(path));
    access_path.__set_data_access_path(std::move(data_path));
    return access_path;
}

TColumnAccessPath data_access_path_without_payload() {
    TColumnAccessPath access_path;
    access_path.__set_type(TAccessPathType::DATA);
    return access_path;
}

TColumnAccessPath meta_access_path() {
    TColumnAccessPath access_path;
    access_path.__set_type(TAccessPathType::META);
    return access_path;
}

format::ColumnDefinition field(int32_t id, std::string name, DataTypePtr type,
                               std::vector<format::ColumnDefinition> children = {},
                               std::vector<std::string> aliases = {},
                               bool has_name_mapping = false) {
    return {
            .identifier = Field::create_field<TYPE_INT>(id),
            .name = std::move(name),
            .name_mapping = std::move(aliases),
            .has_name_mapping = has_name_mapping,
            .type = std::move(type),
            .children = std::move(children),
    };
}

format::ColumnDefinition root_column(int32_t id, std::string name, DataTypePtr type) {
    return {
            .identifier = Field::create_field<TYPE_INT>(id),
            .name = std::move(name),
            .type = std::move(type),
    };
}

void expect_child(const format::ColumnDefinition& child, int32_t id, const std::string& name) {
    ASSERT_TRUE(child.has_identifier_field_id());
    EXPECT_EQ(child.get_identifier_field_id(), id);
    EXPECT_EQ(child.name, name);
}

const format::ColumnDefinition* find_child_by_name(const format::ColumnDefinition& parent,
                                                   const std::string& name) {
    for (const auto& child : parent.children) {
        if (child.name == name) {
            return &child;
        }
    }
    return nullptr;
}

} // namespace

// Scenario: primitive columns and scanner-materialized virtual columns should not build nested
// children, even when their descriptor carries access paths that are not meaningful to the parser.
TEST(AccessPathParserTest, IgnoresPrimitiveColumnsAndScannerVirtualColumns) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto string_type = std::make_shared<DataTypeString>();

    // Primitive columns have no nested children, so parser should not inspect even invalid paths.
    auto primitive = root_column(1, "id", int_type);
    auto status = AccessPathParser::build_nested_children(
            &primitive, std::vector<TColumnAccessPath> {meta_access_path()}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(primitive.children.empty());

    // Iceberg rowid is materialized by scanner/table-reader logic and may carry a negative access
    // path. Parser must leave it untouched.
    auto rowid_type = std::make_shared<DataTypeStruct>(
            DataTypes {string_type, std::make_shared<DataTypeInt64>(),
                       std::make_shared<DataTypeInt32>(), string_type},
            Strings {"file_path", "row_pos", "partition_spec_id", "partition_data_json"});
    format::ColumnDefinition rowid {
            .identifier = Field::create_field<TYPE_STRING>(BeConsts::ICEBERG_ROWID_COL),
            .name = BeConsts::ICEBERG_ROWID_COL,
            .type = rowid_type,
    };
    status = AccessPathParser::build_nested_children(
            &rowid, std::vector<TColumnAccessPath> {data_access_path({"-1"})}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(rowid.children.empty());
}

TEST(AccessPathParserTest, PreservesVariantPathsForPhysicalShreddingProjection) {
    auto variant = root_column(100, "v", std::make_shared<DataTypeVariantV2>());
    auto status = AccessPathParser::build_nested_children(
            &variant,
            std::vector<TColumnAccessPath> {data_access_path({"100", "typed_col"}),
                                            data_access_path({"100", "nested", "leaf"})},
            nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(variant.variant_access_paths,
              (std::vector<std::vector<std::string>> {{"nested", "leaf"}, {"typed_col"}}));

    status = AccessPathParser::build_nested_children(
            &variant, std::vector<TColumnAccessPath> {data_access_path({"100"})}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(variant.variant_access_paths.empty());

    status = AccessPathParser::build_nested_children(
            &variant,
            std::vector<TColumnAccessPath> {data_access_path({"100", "typed_col"}),
                                            data_access_path({})},
            nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(variant.variant_access_paths.empty());
}

TEST(AccessPathParserTest, MergesMultipleVariantAccessPaths) {
    auto variant = root_column(100, "v", std::make_shared<DataTypeVariantV2>());
    auto status = AccessPathParser::build_nested_children(
            &variant,
            std::vector<TColumnAccessPath> {data_access_path({"100", "profile", "city"}),
                                            data_access_path({"100", "profile", "age"}),
                                            data_access_path({"100", "profile", "city"})},
            nullptr);
    ASSERT_TRUE(status.ok()) << status;
    const std::vector<std::vector<std::string>> expected = {{"profile", "age"},
                                                            {"profile", "city"}};
    EXPECT_EQ(variant.variant_access_paths, expected);

    status = AccessPathParser::build_nested_children(
            &variant,
            std::vector<TColumnAccessPath> {data_access_path({"100", "profile"}),
                                            data_access_path({"100", "profile", "city"})},
            nullptr);
    ASSERT_TRUE(status.ok()) << status;
    const std::vector<std::vector<std::string>> prefix_expected = {{"profile"}};
    EXPECT_EQ(variant.variant_access_paths, prefix_expected);
}

TEST(AccessPathParserTest, SeparatesFinalAndPredicateComplexAccessPaths) {
    auto variant = root_column(100, "v", std::make_shared<DataTypeVariantV2>());
    auto status = AccessPathParser::build_nested_children(
            &variant, std::vector<TColumnAccessPath> {data_access_path({"v"})},
            std::vector<TColumnAccessPath> {data_access_path({"v", "profile", "age"})}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(variant.variant_access_paths.empty());
    ASSERT_TRUE(variant.has_predicate_access_paths);
    EXPECT_EQ(variant.predicate_variant_access_paths,
              (std::vector<std::vector<std::string>> {{"profile", "age"}}));

    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type}, Strings {"a", "b"});
    auto structure = root_column(101, "s", struct_type);
    status = AccessPathParser::build_nested_children(
            &structure, std::vector<TColumnAccessPath> {data_access_path({"s"})},
            std::vector<TColumnAccessPath> {data_access_path({"s", "b"})}, nullptr);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(structure.children.size(), 2);
    ASSERT_TRUE(structure.has_predicate_access_paths);
    ASSERT_EQ(structure.predicate_children.size(), 1);
    EXPECT_EQ(structure.predicate_children[0].name, "b");
}

TEST(AccessPathParserTest, PreservesVariantPathsNestedInComplexColumns) {
    auto variant_type = std::make_shared<DataTypeVariantV2>();

    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {variant_type}, Strings {"payload"});
    auto structure = root_column(100, "s", struct_type);
    auto status = AccessPathParser::build_nested_children(
            &structure,
            std::vector<TColumnAccessPath> {data_access_path({"s", "payload", "profile", "city"})},
            nullptr);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(structure.children.size(), 1);
    EXPECT_EQ(structure.children[0].variant_access_paths,
              (std::vector<std::vector<std::string>> {{"profile", "city"}}));

    auto array = root_column(101, "items", std::make_shared<DataTypeArray>(variant_type));
    status = AccessPathParser::build_nested_children(
            &array,
            std::vector<TColumnAccessPath> {data_access_path({"items", "*", "details", "kind"})},
            nullptr);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(array.children.size(), 1);
    EXPECT_EQ(array.children[0].variant_access_paths,
              (std::vector<std::vector<std::string>> {{"details", "kind"}}));

    auto map = root_column(
            102, "attrs",
            std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(), variant_type));
    status = AccessPathParser::build_nested_children(
            &map,
            std::vector<TColumnAccessPath> {data_access_path({"attrs", "*", "flags", "enabled"})},
            nullptr);
    ASSERT_TRUE(status.ok()) << status;
    const auto* value = find_child_by_name(map, "value");
    ASSERT_NE(value, nullptr);
    EXPECT_EQ(value->variant_access_paths,
              (std::vector<std::vector<std::string>> {{"flags", "enabled"}}));
}

// Scenario: reject unsupported top-level inputs before recursive type parsing, including META
// paths, missing DATA payloads, and access paths whose root does not match the projected slot.
TEST(AccessPathParserTest, RejectsUnsupportedTopLevelAccessPathInputs) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"a"});

    struct Case {
        std::string name;
        format::ColumnDefinition column;
        std::vector<TColumnAccessPath> paths;
    };
    std::vector<Case> cases;
    cases.push_back({"meta path", root_column(100, "s", struct_type), {meta_access_path()}});
    cases.push_back({"missing DATA payload",
                     root_column(100, "s", struct_type),
                     {data_access_path_without_payload()}});
    cases.push_back({"wrong root name",
                     root_column(100, "s", struct_type),
                     {data_access_path({"other", "a"})}});
    cases.push_back({"wrong root field id",
                     root_column(100, "s", struct_type),
                     {data_access_path({"101", "a"})}});

    for (auto& test_case : cases) {
        auto status = AccessPathParser::build_nested_children(&test_case.column, test_case.paths,
                                                              nullptr);
        EXPECT_FALSE(status.ok()) << test_case.name;
    }
}

// Scenario: struct access paths support field-id lookup, alias lookup, case-insensitive name
// fallback, and whole-struct expansion; reserved array/map path tokens remain invalid.
TEST(AccessPathParserTest, StructAccessPathMatrix) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type}, Strings {"a", "b"});
    format::ColumnDefinition schema {
            .identifier = Field::create_field<TYPE_INT>(100),
            .name = "s",
            .type = struct_type,
            .children =
                    {
                            field(101, "a", int_type, {}, {}, true),
                            field(205, "b", int_type, {}, {"old_b"}),
                    },
    };

    {
        auto column = root_column(100, "s", struct_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"s", "A"})}, nullptr);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 1);
        expect_child(column.children[0], 0, "a");
    }
    {
        auto column = root_column(100, "s", struct_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"100", "205"})},
                &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 1);
        expect_child(column.children[0], 205, "b");
    }
    {
        auto column = root_column(100, "s", struct_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"s", "old_b"})},
                &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 1);
        expect_child(column.children[0], 205, "b");
        EXPECT_EQ(column.children[0].name_mapping, std::vector<std::string>({"old_b"}));
    }
    {
        auto column = root_column(100, "s", struct_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"s", "a"})}, &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 1);
        expect_child(column.children[0], 101, "a");
        EXPECT_TRUE(column.children[0].has_name_mapping);
    }
    {
        auto column = root_column(100, "s", struct_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"s"})}, &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 2);
        expect_child(column.children[0], 101, "a");
        EXPECT_TRUE(column.children[0].has_name_mapping);
        expect_child(column.children[1], 205, "b");
    }

    for (const auto& invalid_child : {"OFFSET", "*", "KEYS", "VALUES", "missing"}) {
        auto column = root_column(100, "s", struct_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"s", invalid_child})},
                &schema);
        EXPECT_FALSE(status.ok()) << invalid_child;
    }
}

TEST(AccessPathParserTest, NumericStructNamesKeepTheirDeclaredIds) {
    auto number = std::make_shared<DataTypeInt32>();
    auto type = std::make_shared<DataTypeStruct>(DataTypes {number, number, number},
                                                 Strings {"123", "17", "007"});
    auto schema = field(100, "s", type,
                        {field(17, "123", number, {}, {"old"}, true), field(18, "17", number),
                         field(19, "007", number)});
    for (const auto& path : {data_access_path({"s"}), data_access_path({"s", "123"})}) {
        auto column = root_column(100, "s", type);
        ASSERT_TRUE(AccessPathParser::build_nested_children(
                            &column, std::vector<TColumnAccessPath> {path}, &schema)
                            .ok());
        ASSERT_FALSE(column.children.empty());
        expect_child(column.children.front(), 17, "123");
        EXPECT_TRUE(column.children.front().has_name_mapping);
        if (path.data_access_path.path.size() == 1) {
            ASSERT_EQ(column.children.size(), 3);
            expect_child(column.children[1], 18, "17");
            expect_child(column.children[2], 19, "007");
        }
    }
    auto by_name = root_column(100, "s", type);
    ASSERT_TRUE(AccessPathParser::build_nested_children(
                        &by_name, std::vector<TColumnAccessPath> {data_access_path({"s", "17"})},
                        &schema)
                        .ok());
    ASSERT_EQ(by_name.children.size(), 1);
    expect_child(by_name.children[0], 18, "17");
    auto by_id = root_column(100, "s", type);
    ASSERT_TRUE(AccessPathParser::build_nested_children(
                        &by_id, std::vector<TColumnAccessPath> {data_access_path({"100", "17"})},
                        &schema)
                        .ok());
    ASSERT_EQ(by_id.children.size(), 1);
    expect_child(by_id.children[0], 17, "123");
}

TEST(AccessPathParserTest, NumericRootPreservesExplicitIdsInsideContainers) {
    auto number = std::make_shared<DataTypeInt32>();
    auto item =
            std::make_shared<DataTypeStruct>(DataTypes {number, number}, Strings {"value", "17"});
    auto value = field(17, "value", number);
    value.initial_default_value = "56";
    auto nested = field(10, "element", item, {value, field(18, "17", number)});
    auto array = std::make_shared<DataTypeArray>(item);
    auto map = std::make_shared<DataTypeMap>(number, item);
    for (bool is_map : {false, true}) {
        DataTypePtr type = is_map ? DataTypePtr(map) : DataTypePtr(array);
        auto schema = field(1, "1", type, {nested});
        if (is_map) {
            schema.children[0].name = "value";
            schema.children.insert(schema.children.begin(), field(9, "key", number));
        }
        for (bool whole : {false, true}) {
            auto column = root_column(1, "1", type);
            auto path = whole ? data_access_path({"1"})
                              : data_access_path({"1", is_map ? "VALUES" : "*", "17"});
            ASSERT_TRUE(AccessPathParser::build_nested_children(
                                &column, std::vector<TColumnAccessPath> {path}, &schema)
                                .ok());
            ASSERT_FALSE(column.children.empty());
            const auto& children = column.children.back().children;
            ASSERT_EQ(children.size(), whole ? 2 : 1);
            expect_child(children[0], 17, "value");
            EXPECT_EQ(children[0].initial_default_value, "56");
            if (whole) {
                expect_child(children[1], 18, "17");
            }
        }
    }
}

TEST(AccessPathParserTest, CurrentStructNameTakesPriorityOverHistoricalAlias) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type},
                                                        Strings {"renamed_b", "b"});
    format::ColumnDefinition schema {
            .identifier = Field::create_field<TYPE_INT>(100),
            .name = "s",
            .type = struct_type,
            .children =
                    {
                            field(1, "renamed_b", int_type, {}, {"b"}, true),
                            field(2, "b", int_type, {}, {}, true),
                    },
    };

    auto column = root_column(100, "s", struct_type);
    auto status = AccessPathParser::build_nested_children(
            &column, std::vector<TColumnAccessPath> {data_access_path({"s", "b"})}, &schema);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(column.children.size(), 1);
    expect_child(column.children[0], 2, "b");
}

TEST(AccessPathParserTest, LegacyPlanRetainsOrderedStructNameAndAliasLookup) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type},
                                                        Strings {"renamed_b", "b"});
    format::ColumnDefinition schema {
            .identifier = Field::create_field<TYPE_INT>(100),
            .name = "s",
            .type = struct_type,
            .children =
                    {
                            field(1, "renamed_b", int_type, {}, {"b"}, true),
                            field(2, "b", int_type, {}, {}, true),
                    },
    };

    auto column = root_column(100, "s", struct_type);
    auto status = AccessPathParser::build_nested_children(
            &column, std::vector<TColumnAccessPath> {data_access_path({"s", "b"})}, &schema, false);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(column.children.size(), 1);
    expect_child(column.children[0], 1, "renamed_b");
}

// Scenario: array access paths must pass through the "*" element token, then reuse struct child
// parsing under the element wrapper; invalid array tokens are rejected.
TEST(AccessPathParserTest, ArrayAccessPathMatrix) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto string_type = std::make_shared<DataTypeString>();
    auto element_type = std::make_shared<DataTypeStruct>(DataTypes {string_type, int_type},
                                                         Strings {"item", "quantity"});
    auto array_type = std::make_shared<DataTypeArray>(element_type);
    format::ColumnDefinition schema {
            .identifier = Field::create_field<TYPE_INT>(200),
            .name = "items",
            .type = array_type,
            .children =
                    {
                            field(201, "element", element_type,
                                  {
                                          field(202, "item", string_type, {}, {"old_item"}),
                                          field(203, "quantity", int_type, {}, {}, true),
                                  }),
                    },
    };

    {
        auto column = root_column(200, "items", array_type);
        auto status = AccessPathParser::build_nested_children(
                &column,
                std::vector<TColumnAccessPath> {data_access_path({"items", "*", "old_item"})},
                &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 1);
        expect_child(column.children[0], 201, "element");
        ASSERT_EQ(column.children[0].children.size(), 1);
        expect_child(column.children[0].children[0], 202, "item");
        EXPECT_EQ(column.children[0].children[0].name_mapping,
                  std::vector<std::string>({"old_item"}));
    }
    {
        auto column = root_column(200, "items", array_type);
        auto status = AccessPathParser::build_nested_children(
                &column,
                std::vector<TColumnAccessPath> {data_access_path({"items", "*", "quantity"})},
                &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 1);
        ASSERT_EQ(column.children[0].children.size(), 1);
        expect_child(column.children[0].children[0], 203, "quantity");
        EXPECT_TRUE(column.children[0].children[0].has_name_mapping);
    }
    {
        auto column = root_column(200, "items", array_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"items"})}, &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 1);
        expect_child(column.children[0], 201, "element");
        ASSERT_EQ(column.children[0].children.size(), 2);
        expect_child(column.children[0].children[0], 202, "item");
        expect_child(column.children[0].children[1], 203, "quantity");
        EXPECT_TRUE(column.children[0].children[1].has_name_mapping);
    }

    for (const auto& invalid_path : std::vector<std::vector<std::string>> {
                 {"items", "OFFSET"}, {"items", "item"}, {"items", "*", "missing"}}) {
        auto column = root_column(200, "items", array_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path(invalid_path)}, &schema);
        EXPECT_FALSE(status.ok()) << invalid_path.back();
    }
}

// Scenario: map access paths split KEYS/VALUES, force the missing side needed for materialization,
// merge repeated value-child requests, and reject unsupported map child tokens.
TEST(AccessPathParserTest, MapAccessPathMatrix) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto string_type = std::make_shared<DataTypeString>();
    auto value_type = std::make_shared<DataTypeStruct>(
            DataTypes {string_type, int_type, string_type}, Strings {"full_name", "age", "gender"});
    auto map_type = std::make_shared<DataTypeMap>(string_type, value_type);
    format::ColumnDefinition schema {
            .identifier = Field::create_field<TYPE_INT>(300),
            .name = "m",
            .type = map_type,
            .children =
                    {
                            field(301, "key", string_type),
                            field(302, "value", value_type,
                                  {
                                          field(303, "full_name", string_type, {}, {"name"}),
                                          field(304, "age", int_type, {}, {}, true),
                                          field(305, "gender", string_type),
                                  }),
                    },
    };

    {
        auto column = root_column(300, "m", map_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"m", "KEYS"})}, &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 2);
        expect_child(column.children[0], 301, "key");
        expect_child(column.children[1], 302, "value");
        ASSERT_EQ(column.children[1].children.size(), 3);
        const auto* full_name = find_child_by_name(column.children[1], "full_name");
        ASSERT_NE(full_name, nullptr);
        expect_child(*full_name, 303, "full_name");
        const auto* age = find_child_by_name(column.children[1], "age");
        ASSERT_NE(age, nullptr);
        expect_child(*age, 304, "age");
        const auto* gender = find_child_by_name(column.children[1], "gender");
        ASSERT_NE(gender, nullptr);
        expect_child(*gender, 305, "gender");
    }
    {
        auto column = root_column(300, "m", map_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"m", "VALUES", "age"})},
                &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 2);
        expect_child(column.children[0], 301, "key");
        expect_child(column.children[1], 302, "value");
        ASSERT_EQ(column.children[1].children.size(), 1);
        expect_child(column.children[1].children[0], 304, "age");
        EXPECT_TRUE(column.children[1].children[0].has_name_mapping);
    }
    {
        auto column = root_column(300, "m", map_type);
        auto status = AccessPathParser::build_nested_children(
                &column,
                std::vector<TColumnAccessPath> {
                        data_access_path({"m", "VALUES", "name"}),
                        data_access_path({"m", "*", "gender"}),
                },
                &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 2);
        ASSERT_EQ(column.children[1].children.size(), 2);
        const auto* full_name = find_child_by_name(column.children[1], "full_name");
        ASSERT_NE(full_name, nullptr);
        expect_child(*full_name, 303, "full_name");
        EXPECT_EQ(full_name->name_mapping, std::vector<std::string>({"name"}));
        const auto* gender = find_child_by_name(column.children[1], "gender");
        ASSERT_NE(gender, nullptr);
        expect_child(*gender, 305, "gender");
    }
    {
        auto column = root_column(300, "m", map_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path({"m"})}, &schema);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(column.children.size(), 2);
        ASSERT_EQ(column.children[1].children.size(), 3);
        const auto* age = find_child_by_name(column.children[1], "age");
        ASSERT_NE(age, nullptr);
        EXPECT_TRUE(age->has_name_mapping);
    }

    for (const auto& invalid_path : std::vector<std::vector<std::string>> {
                 {"m", "OFFSET"}, {"m", "ENTRY"}, {"m", "VALUES", "missing"}}) {
        auto column = root_column(300, "m", map_type);
        auto status = AccessPathParser::build_nested_children(
                &column, std::vector<TColumnAccessPath> {data_access_path(invalid_path)}, &schema);
        EXPECT_FALSE(status.ok()) << invalid_path.back();
    }
}

TEST(AccessPathParserTest, PreservesSchemaEvolutionMetadataAcrossComplexProjection) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    const auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {string_type}, Strings {"added"});
    const auto array_type = std::make_shared<DataTypeArray>(struct_type);
    const auto map_type = std::make_shared<DataTypeMap>(int_type, array_type);

    const auto default_expr = VExprContext::create_shared(VLiteral::create_shared(
            string_type, Field::create_field<TYPE_STRING>("nested-default")));
    auto added = field(404, "added", string_type, {}, {"legacy_added"}, true);
    added.initial_default_value = "nested-default";
    added.initial_default_value_is_base64 = true;
    added.is_optional = false;
    added.default_expr = default_expr;
    auto element = field(403, "element", struct_type, {std::move(added)});
    element.is_optional = true;
    auto value = field(402, "value", array_type, {std::move(element)});
    value.is_optional = true;
    auto key = field(401, "key", int_type);
    key.is_optional = false;
    format::ColumnDefinition schema {
            .identifier = Field::create_field<TYPE_INT>(400),
            .name = "m",
            .type = map_type,
            .children = {std::move(key), std::move(value)},
    };

    auto column = root_column(400, "m", map_type);
    const auto status = AccessPathParser::build_nested_children(
            &column, std::vector<TColumnAccessPath> {data_access_path({"m"})}, &schema);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(column.children.size(), 2);
    ASSERT_TRUE(column.children[0].is_optional.has_value());
    EXPECT_FALSE(*column.children[0].is_optional);

    const auto& projected_value = column.children[1];
    ASSERT_TRUE(projected_value.is_optional.has_value());
    EXPECT_TRUE(*projected_value.is_optional);
    ASSERT_EQ(projected_value.children.size(), 1);
    const auto& projected_element = projected_value.children[0];
    ASSERT_TRUE(projected_element.is_optional.has_value());
    EXPECT_TRUE(*projected_element.is_optional);
    ASSERT_EQ(projected_element.children.size(), 1);
    const auto& projected_added = projected_element.children[0];
    EXPECT_EQ(projected_added.name_mapping, std::vector<std::string>({"legacy_added"}));
    EXPECT_TRUE(projected_added.has_name_mapping);
    EXPECT_EQ(projected_added.initial_default_value, std::optional<std::string>("nested-default"));
    EXPECT_TRUE(projected_added.initial_default_value_is_base64);
    ASSERT_TRUE(projected_added.is_optional.has_value());
    EXPECT_FALSE(*projected_added.is_optional);
    EXPECT_EQ(projected_added.default_expr, default_expr);
}

} // namespace doris
