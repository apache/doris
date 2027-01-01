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

#include <gmock/gmock-more-matchers.h>
#include <gtest/gtest.h>

#include <initializer_list>
#include <string>
#include <string_view>

#include "core/column/column_decimal.h"
#include "core/column/column_nothing.h"
#include "core/column/column_nullable.h"
#include "core/column/column_variant.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_ipv4.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_time.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/data_type_serde/data_type_jsonb_serde.h"
#include "core/data_type_serde/data_type_variant_v2_serde.h"
#include "core/string_buffer.hpp"
#include "exec/common/variant_util.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_fwd.h"
#include "storage/segment/variant/variant_column_writer_impl.h"
#include "testutil/variant_util.h"

using namespace doris;

using namespace doris::segment_v2;

using namespace doris;

class SchemaUtilTest : public testing::Test {
public:
    SchemaUtilTest() = default;
    ~SchemaUtilTest() override = default;
};

ColumnString::MutablePtr make_jsonb_column(std::initializer_list<std::string_view> jsons) {
    auto jsonb_column = ColumnString::create();
    DataTypeJsonbSerDe jsonb_serde;
    DataTypeSerDe::FormatOptions options;
    options.converted_from_string = true;
    options.escape_char = '\\';

    for (auto json : jsons) {
        std::string json_text(json);
        Slice slice(json_text.data(), json_text.size());
        auto status = jsonb_serde.deserialize_one_cell_from_json(*jsonb_column, slice, options);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }
    return jsonb_column;
}

void expect_variant_string_subcolumn(const ColumnVariant& variant, std::string_view path,
                                     std::string_view expected) {
    const auto* subcolumn = variant.get_subcolumn(PathInData(std::string(path)));
    ASSERT_NE(subcolumn, nullptr);

    FieldWithDataType field;
    subcolumn->get(0, field);
    ASSERT_EQ(field.field.get_type(), PrimitiveType::TYPE_STRING);
    EXPECT_EQ(field.field.get<PrimitiveType::TYPE_STRING>(), expected);
}

void expect_variant_int_field(const Field& field, int64_t expected) {
    switch (field.get_type()) {
    case PrimitiveType::TYPE_TINYINT:
        EXPECT_EQ(field.get<PrimitiveType::TYPE_TINYINT>(), expected);
        break;
    case PrimitiveType::TYPE_SMALLINT:
        EXPECT_EQ(field.get<PrimitiveType::TYPE_SMALLINT>(), expected);
        break;
    case PrimitiveType::TYPE_INT:
        EXPECT_EQ(field.get<PrimitiveType::TYPE_INT>(), expected);
        break;
    case PrimitiveType::TYPE_BIGINT:
        EXPECT_EQ(field.get<PrimitiveType::TYPE_BIGINT>(), expected);
        break;
    default:
        FAIL() << "unexpected field type: " << field.get_type_name();
    }
}

void construct_column(ColumnPB* column_pb, TabletIndexPB* tablet_index, int64_t index_id,
                      const std::string& index_name, int32_t col_unique_id,
                      const std::string& column_type, const std::string& column_name,
                      const IndexType& index_type) {
    column_pb->set_unique_id(col_unique_id);
    column_pb->set_name(column_name);
    column_pb->set_type(column_type);
    column_pb->set_is_nullable(true);
    column_pb->set_is_bf_column(true);
    tablet_index->set_index_id(index_id);
    tablet_index->set_index_name(index_name);
    tablet_index->set_index_type(index_type);
    tablet_index->add_col_unique_id(col_unique_id);
}

void append_inverted_index_for_path(TabletSchemaSPtr schema, int64_t index_id,
                                    const std::string& index_name, int32_t col_unique_id,
                                    const std::string& suffix_path) {
    TabletIndexPB index_pb;
    index_pb.set_index_id(index_id);
    index_pb.set_index_name(index_name);
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.add_col_unique_id(col_unique_id);

    TabletIndex index;
    index.init_from_pb(index_pb);
    index.set_escaped_escaped_index_suffix_path(suffix_path);
    schema->append_index(std::move(index));
}

void construct_subcolumn(TabletSchemaSPtr schema, const FieldType& type, int32_t col_unique_id,
                         std::string_view path, std::vector<TabletColumn>* subcolumns) {
    TabletColumn subcol;
    subcol.set_type(type);
    subcol.set_is_nullable(true);
    subcol.set_unique_id(-1);
    subcol.set_parent_unique_id(col_unique_id);
    PathInData col_path(path);
    subcol.set_path_info(col_path);
    subcol.set_name(col_path.get_path());

    if (type == FieldType::OLAP_FIELD_TYPE_ARRAY) {
        TabletColumn array_item_col;
        // double not support inverted index
        array_item_col.set_type(FieldType::OLAP_FIELD_TYPE_DOUBLE);
        array_item_col.set_is_nullable(true);
        array_item_col.set_unique_id(-1);
        array_item_col.set_parent_unique_id(col_unique_id);

        subcol.add_sub_column(array_item_col);
    }

    schema->append_column(subcol);
    subcolumns->emplace_back(std::move(subcol));
}

// void construct_subcolumn(TabletSchemaSPtr schema, const FieldType& type,
//                                 int32_t col_unique_id, std::string_view path,
//                                 std::vector<TabletColumn>* subcolumns) {
//     TabletColumn subcol;
//     subcol.set_type(type);
//     subcol.set_is_nullable(true);
//     subcol.set_unique_id(-1);
//     subcol.set_parent_unique_id(col_unique_id);
//     PathInData col_path(path);
//     subcol.set_path_info(col_path);
//     subcol.set_name(col_path.get_path());
//     schema->append_column(subcol);
//     subcolumns->emplace_back(std::move(subcol));
// }

TEST_F(SchemaUtilTest, TestInheritIndex) {
    // 1. Test basic index inheritance for non-extracted column
    std::vector<const TabletIndex*> parent_indexes;
    TabletIndexes subcolumns_indexes;

    // Create parent index
    TabletIndexPB pb1;
    pb1.set_index_id(1);
    pb1.set_index_name("test_index");
    pb1.set_index_type(IndexType::INVERTED);

    TabletIndex parent_index;
    parent_index.init_from_pb(pb1);
    parent_indexes.push_back(&parent_index);

    // Test index inheritance for normal column (non-extracted)
    TabletColumn normal_column;
    normal_column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    normal_column.set_name("test_col");
    normal_column.set_unique_id(1);

    bool result =
            variant_util::inherit_index(parent_indexes, subcolumns_indexes, normal_column, false);
    EXPECT_FALSE(result);

    // 2. Test index inheritance for extracted column
    TabletColumn extracted_column;
    extracted_column.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    extracted_column.set_name("extracted_col");
    extracted_column.set_unique_id(2);
    extracted_column.set_parent_unique_id(1); // Set parent column id
    PathInData path("parent.path");
    extracted_column.set_path_info(path);

    result = variant_util::inherit_index(parent_indexes, subcolumns_indexes, extracted_column,
                                         false);
    EXPECT_TRUE(result);
    EXPECT_EQ(subcolumns_indexes.size(), 1);
    EXPECT_EQ(subcolumns_indexes[0]->index_id(), 1);
    EXPECT_EQ(subcolumns_indexes[0]->index_name(), "test_index");
    EXPECT_EQ(subcolumns_indexes[0]->index_type(), IndexType::INVERTED);

    // 3. Test index inheritance for array type with empty subcolumns
    TabletColumn empty_array_column;
    empty_array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    empty_array_column.set_name("empty_array");
    PathInData pat("parent.a");
    empty_array_column.set_path_info(pat);
    empty_array_column.set_unique_id(3);
    // No subcolumns added, so get_sub_columns() will be empty

    result = variant_util::inherit_index(parent_indexes, subcolumns_indexes, empty_array_column,
                                         false);
    EXPECT_FALSE(result);

    // 4. Test index inheritance for array type with non-empty subcolumns
    TabletColumn array_column;
    array_column.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    array_column.set_name("array_with_subcolumns");
    array_column.set_unique_id(4);
    array_column.set_parent_unique_id(1); // Set parent column id
    PathInData path1("parent.a");
    array_column.set_path_info(path1);

    // Add subcolumn to array
    TabletColumn sub_column;
    sub_column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    sub_column.set_name("sub_col");
    sub_column.set_unique_id(5);
    array_column.add_sub_column(sub_column);

    result = variant_util::inherit_index(parent_indexes, subcolumns_indexes, array_column, false);
    EXPECT_TRUE(result);
    EXPECT_EQ(subcolumns_indexes.size(), 1);
    EXPECT_EQ(subcolumns_indexes[0]->index_id(), 1);
    EXPECT_EQ(subcolumns_indexes[0]->index_name(), "test_index");
    EXPECT_EQ(subcolumns_indexes[0]->index_type(), IndexType::INVERTED);

    // 4.1 Add String subcolumn to array
    TabletColumn array_column1;
    array_column1.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    array_column1.set_name("array_with_subcolumns");
    array_column1.set_unique_id(4);
    array_column1.set_parent_unique_id(1); // Set parent column id
    array_column1.set_path_info(path1);
    TabletColumn sub_column1;
    sub_column1.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sub_column1.set_name("sub_col1");
    sub_column1.set_unique_id(6);
    array_column1.add_sub_column(sub_column1);
    result = variant_util::inherit_index(parent_indexes, subcolumns_indexes, array_column1, false);
    EXPECT_TRUE(result);
    EXPECT_EQ(subcolumns_indexes.size(), 1);
    EXPECT_EQ(subcolumns_indexes[0]->index_id(), 1);
    EXPECT_EQ(subcolumns_indexes[0]->index_name(), "test_index");
    EXPECT_EQ(subcolumns_indexes[0]->index_type(), IndexType::INVERTED);

    // 5. Test empty parent index list
    std::vector<const TabletIndex*> empty_indexes;
    TabletIndexes empty_subcolumns_indexes;

    result = variant_util::inherit_index(empty_indexes, empty_subcolumns_indexes, normal_column,
                                         false);
    EXPECT_FALSE(result);
    EXPECT_EQ(empty_subcolumns_indexes.size(), 0);

    // 6. Test binary Type
    TabletColumn hll_column;
    hll_column.set_type(FieldType::OLAP_FIELD_TYPE_HLL);
    hll_column.set_name("hll_col");
    hll_column.set_unique_id(7);
    hll_column.set_parent_unique_id(1); // Set parent column id
    PathInData decimal_path("parent.hll");
    hll_column.set_path_info(decimal_path);
    result = variant_util::inherit_index(parent_indexes, subcolumns_indexes, hll_column, false);
    EXPECT_FALSE(result);
}

TEST_F(SchemaUtilTest, EscapedVariantIndexInheritanceUsesStoragePathOnce) {
    TabletIndexPB pb;
    pb.set_index_id(1);
    pb.set_index_name("v_idx");
    pb.set_index_type(IndexType::INVERTED);
    TabletIndex parent_index;
    parent_index.init_from_pb(pb);
    std::vector<const TabletIndex*> parent_indexes {&parent_index};
    TabletColumn child;
    child.set_unique_id(-1);
    child.set_parent_unique_id(1);
    child.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    child.set_path_info(PathInData("v.a%2Eb"));

    // The schema-level flag also escapes '%', so stored "a%2Eb" and nested "a.b" differ.
    TabletIndexes escaped;
    ASSERT_TRUE(variant_util::inherit_index(parent_indexes, escaped, child, true));
    ASSERT_EQ(escaped.size(), 1);
    EXPECT_EQ(escaped[0]->get_index_suffix(), "v%2Ea%252Eb");

    TabletIndexes legacy;
    ASSERT_TRUE(variant_util::inherit_index(parent_indexes, legacy, child, false));
    ASSERT_EQ(legacy.size(), 1);
    EXPECT_EQ(legacy[0]->get_index_suffix(), "v%2Ea%2Eb");
}

TEST_F(SchemaUtilTest, inherit_column_attributes) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);

    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0, "INT",
                     "key", IndexType::INVERTED);
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1, "VARIANT",
                     "v1", IndexType::INVERTED);
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10003, "v3_index", 3, "VARIANT",
                     "v3", IndexType::INVERTED);

    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    std::vector<TabletColumn> subcolumns;

    construct_subcolumn(tablet_schema, FieldType::OLAP_FIELD_TYPE_STRING, 1, "v1.b", &subcolumns);
    construct_subcolumn(tablet_schema, FieldType::OLAP_FIELD_TYPE_INT, 1, "v1.c", &subcolumns);

    construct_subcolumn(tablet_schema, FieldType::OLAP_FIELD_TYPE_DOUBLE, 3, "v3.d", &subcolumns);
    construct_subcolumn(tablet_schema, FieldType::OLAP_FIELD_TYPE_FLOAT, 3, "v3.a", &subcolumns);

    variant_util::inherit_column_attributes(tablet_schema);
    for (const auto& col : subcolumns) {
        switch (col._parent_col_unique_id) {
        case 1:
            EXPECT_EQ(tablet_schema->inverted_indexs(col).size(), 1);
            break;
        case 3:
            EXPECT_EQ(tablet_schema->inverted_indexs(col).size(), 1);
            break;
        default:
            EXPECT_TRUE(false);
        }
    }
    EXPECT_EQ(tablet_schema->inverted_indexes().size(), 7);

    for (const auto& col : tablet_schema->_cols) {
        if (!col->is_extracted_column()) {
            continue;
        }
        switch (col->_parent_col_unique_id) {
        case 1:
            EXPECT_TRUE(col->is_bf_column());
            break;
        case 3:
            EXPECT_TRUE(!col->is_bf_column());
            break;
        default:
            EXPECT_TRUE(false);
        }
    }
}

TEST_F(SchemaUtilTest, test_multiple_index_inheritance) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);

    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "v1_index_alpha", 1,
                     "VARIANT", "v1", IndexType::INVERTED);
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index_beta", 1,
                     "VARIANT", "v1", IndexType::INVERTED);

    TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    std::vector<TabletColumn> subcolumns;

    construct_subcolumn(tablet_schema, FieldType::OLAP_FIELD_TYPE_STRING, 1, "v1.name",
                        &subcolumns);

    variant_util::inherit_column_attributes(tablet_schema);

    const auto& subcol = subcolumns[0];
    auto inherited_indexes = tablet_schema->inverted_indexs(subcol);

    EXPECT_EQ(inherited_indexes.size(), 2);
    EXPECT_EQ(inherited_indexes[0]->index_name(), "v1_index_alpha");
    EXPECT_EQ(inherited_indexes[1]->index_name(), "v1_index_beta");

    for (const auto& index : inherited_indexes) {
        EXPECT_EQ(index->get_index_suffix(), "v1%2Ename");
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions keep the index-order and leaf-type matrix together.
TEST_F(SchemaUtilTest, ValuesIndexPositionDoesNotChangePathInheritance) {
    auto make_index = [](int64_t id, bool values, const std::string& parser,
                         const std::string& selector = "parser") {
        TabletIndexPB pb;
        pb.set_index_id(id);
        pb.set_index_name("idx_" + std::to_string(id));
        pb.set_index_type(IndexType::INVERTED);
        pb.add_col_unique_id(1);
        (*pb.mutable_properties())[selector] = parser;
        if (values) {
            (*pb.mutable_properties())["variant_index_scope"] = "values";
        }
        TabletIndex index;
        index.init_from_pb(pb);
        return index;
    };
    for (bool analyzer : {false, true}) {
        const std::string selector = analyzer ? "analyzer" : "parser";
        auto english = make_index(101, false, "english", selector);
        auto unicode = make_index(102, false, "unicode");
        auto values = make_index(103, true, "english");
        for (size_t position = 0; position < 3; ++position) {
            SCOPED_TRACE(position);
            std::vector<const TabletIndex*> parents {&english, &unicode};
            parents.insert(parents.begin() + position, &values);
            TabletIndexes inherited;
            ASSERT_TRUE(variant_util::inherit_index(
                    parents, inherited, FieldType::OLAP_FIELD_TYPE_STRING, "v.s", false, false));
            ASSERT_EQ(inherited.size(), 2);
            EXPECT_EQ(inherited[0]->index_id(), 101);
            EXPECT_EQ(inherited[1]->index_id(), 102);
            EXPECT_EQ(inherited[0]->properties().at(selector), "english");
            EXPECT_EQ(inherited[1]->properties().at("parser"), "unicode");
            for (const auto& index : inherited) {
                EXPECT_FALSE(index->is_variant_values_index());
                EXPECT_EQ(index->get_index_suffix(), "v%2Es");
            }
            for (bool array : {false, true}) {
                for (auto type : {FieldType::OLAP_FIELD_TYPE_INT, FieldType::OLAP_FIELD_TYPE_DOUBLE,
                                  FieldType::OLAP_FIELD_TYPE_STRING}) {
                    if (!array && type == FieldType::OLAP_FIELD_TYPE_STRING) {
                        continue; // Scalar strings were checked above; arrays inherit only the first index.
                    }
                    ASSERT_TRUE(variant_util::inherit_index(parents, inherited, type, "v.n", array,
                                                            false));
                    ASSERT_EQ(inherited.size(), 1);
                    EXPECT_EQ(inherited.front()->index_id(), 101);
                    EXPECT_FALSE(inherited.front()->properties().contains("parser"));
                    EXPECT_FALSE(inherited.front()->properties().contains("analyzer"));
                    EXPECT_EQ(inherited.front()->get_index_suffix(), "v%2En");
                }
            }
            ASSERT_FALSE(variant_util::inherit_index(
                    {&values}, inherited, FieldType::OLAP_FIELD_TYPE_STRING, "v.s", false, false));
            EXPECT_TRUE(inherited.empty());
            ASSERT_FALSE(variant_util::inherit_index(
                    {&values}, inherited, FieldType::OLAP_FIELD_TYPE_INT, "v.n", false, false));
            EXPECT_TRUE(inherited.empty());
            for (const auto& [path, suffix] : std::vector<std::pair<std::string, std::string>> {
                         {"v.a%2Eb", "v%2Ea%252Eb"},
                         {"v.a.b", "v%2Ea%2Eb"},
                         {"v.a%252Eb", "v%2Ea%25252Eb"}}) {
                for (auto type :
                     {FieldType::OLAP_FIELD_TYPE_INT, FieldType::OLAP_FIELD_TYPE_STRING}) {
                    ASSERT_TRUE(variant_util::inherit_index(parents, inherited, type, path, false,
                                                            true));
                    ASSERT_EQ(inherited.size(), type == FieldType::OLAP_FIELD_TYPE_INT ? 1 : 2);
                    for (const auto& index : inherited) {
                        EXPECT_FALSE(index->is_variant_values_index());
                        EXPECT_EQ(index->get_index_suffix(), suffix);
                    }
                }
            }
        }
    }
}

// static std::unordered_map<std::string, int> construct_column_map_with_random_values(
//         auto& column_map, int key_size, int value_size, const std::string& prefix) {
//     std::unordered_map<std::string, int> key_value_counts;
//     auto& key = assert_cast<ColumnString&>(column_map->get_keys());
//     auto& value = assert_cast<ColumnString&>(column_map->get_values());
//     auto& offsets = column_map->get_offsets();
//
//     std::srand(42);
//
//     for (int i = 0; i < key_size; ++i) {
//         std::string current_key = prefix + std::to_string(i);
//
//         int value_count = std::rand() % value_size + 1;
//         key_value_counts[current_key] = value_count;
//
//         for (int j = 0; j < value_count; ++j) {
//             key.insert_data(current_key.data(), current_key.size());
//             auto value_str = prefix + std::to_string(j);
//             value.insert_data(value_str.data(), value_str.size());
//         }
//         offsets.push_back(key.size());
//     }
//
//     return key_value_counts;
// }

TEST_F(SchemaUtilTest, get_subpaths) {
    TabletSchema schema;
    TabletColumn variant;
    variant.set_unique_id(1);
    variant.set_variant_max_subcolumns_count(3);
    schema.append_column(variant);
    std::unordered_map<int32_t, variant_util::PathToNoneNullValues> path_stats;
    path_stats[1] = {
            {"path1", 1000}, {"path2", 800}, {"path3", 500}, {"path4", 300}, {"path5", 200}};

    // get subpaths
    std::unordered_map<int32_t, TabletSchema::PathsSetInfo> uid_to_paths_set_info;
    variant_util::VariantCompactionUtil::get_subpaths(3,
                                                      VariantSerializeTypePB::VARIANT_SERIALIZE_V1,
                                                      path_stats[1], uid_to_paths_set_info[1]);

    EXPECT_EQ(uid_to_paths_set_info[1].sub_path_set.size(), 3);
    EXPECT_EQ(uid_to_paths_set_info[1].sparse_path_set.size(), 2);

    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path1") !=
                uid_to_paths_set_info[1].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path2") !=
                uid_to_paths_set_info[1].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path3") !=
                uid_to_paths_set_info[1].sub_path_set.end());

    EXPECT_TRUE(uid_to_paths_set_info[1].sparse_path_set.find("path4") !=
                uid_to_paths_set_info[1].sparse_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sparse_path_set.find("path5") !=
                uid_to_paths_set_info[1].sparse_path_set.end());
}

TEST_F(SchemaUtilTest, get_subpaths_equal_to_max) {
    TabletSchema schema;
    TabletColumn variant;
    variant.set_unique_id(1);
    variant.set_variant_max_subcolumns_count(3);
    schema.append_column(variant);

    std::unordered_map<int32_t, variant_util::PathToNoneNullValues> path_stats;
    path_stats[1] = {{"path1", 1000}, {"path2", 800}, {"path3", 500}};

    std::unordered_map<int32_t, TabletSchema::PathsSetInfo> uid_to_paths_set_info;
    variant_util::VariantCompactionUtil::get_subpaths(3,
                                                      VariantSerializeTypePB::VARIANT_SERIALIZE_V1,
                                                      path_stats[1], uid_to_paths_set_info[1]);

    EXPECT_EQ(uid_to_paths_set_info[1].sub_path_set.size(), 3);
    EXPECT_EQ(uid_to_paths_set_info[1].sparse_path_set.size(), 0);

    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path1") !=
                uid_to_paths_set_info[1].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path2") !=
                uid_to_paths_set_info[1].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path3") !=
                uid_to_paths_set_info[1].sub_path_set.end());
}

TEST_F(SchemaUtilTest, get_subpaths_selects_empty_key_as_subpath) {
    variant_util::PathToNoneNullValues path_stats = {
            {"", 1000}, {"path1", 900}, {"path2", 800}, {"path3", 700}};

    TabletSchema::PathsSetInfo limited_paths;
    variant_util::VariantCompactionUtil::get_subpaths(
            2, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, path_stats, limited_paths);
    EXPECT_TRUE(limited_paths.sub_path_set.contains(""));
    EXPECT_FALSE(limited_paths.sparse_path_set.contains(""));
    EXPECT_TRUE(limited_paths.sub_path_set.contains("path1"));
    EXPECT_TRUE(limited_paths.sparse_path_set.contains("path2"));
    EXPECT_TRUE(limited_paths.sparse_path_set.contains("path3"));

    TabletSchema::PathsSetInfo exact_limit_paths;
    variant_util::VariantCompactionUtil::get_subpaths(
            4, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, path_stats, exact_limit_paths);
    EXPECT_TRUE(exact_limit_paths.sub_path_set.contains(""));
    EXPECT_FALSE(exact_limit_paths.sparse_path_set.contains(""));
    EXPECT_TRUE(exact_limit_paths.sub_path_set.contains("path1"));
    EXPECT_TRUE(exact_limit_paths.sub_path_set.contains("path2"));
    EXPECT_TRUE(exact_limit_paths.sub_path_set.contains("path3"));

    TabletSchema::PathsSetInfo unlimited_paths;
    variant_util::VariantCompactionUtil::get_subpaths(
            0, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, path_stats, unlimited_paths);
    EXPECT_TRUE(unlimited_paths.sub_path_set.contains(""));
    EXPECT_TRUE(unlimited_paths.sparse_path_set.empty());
    EXPECT_FALSE(unlimited_paths.sparse_path_set.contains(""));
    EXPECT_TRUE(unlimited_paths.sub_path_set.contains("path1"));
    EXPECT_TRUE(unlimited_paths.sub_path_set.contains("path2"));
    EXPECT_TRUE(unlimited_paths.sub_path_set.contains("path3"));

    variant_util::PathToNoneNullValues low_rank_empty_key_stats = {
            {"path1", 1000}, {"path2", 900}, {"", 100}};
    TabletSchema::PathsSetInfo low_rank_empty_key_paths;
    variant_util::VariantCompactionUtil::get_subpaths(
            2, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, low_rank_empty_key_stats,
            low_rank_empty_key_paths);
    EXPECT_FALSE(low_rank_empty_key_paths.sub_path_set.contains(""));
    EXPECT_TRUE(low_rank_empty_key_paths.sparse_path_set.contains(""));
    EXPECT_TRUE(low_rank_empty_key_paths.sub_path_set.contains("path1"));
    EXPECT_TRUE(low_rank_empty_key_paths.sub_path_set.contains("path2"));
}

TEST_F(SchemaUtilTest, get_subpaths_multiple_variants) {
    TabletSchema schema;
    TabletColumn variant1;

    variant1.set_unique_id(1);
    variant1.set_variant_max_subcolumns_count(3);
    schema.append_column(variant1);

    TabletColumn variant2;
    variant2.set_unique_id(2);
    variant2.set_variant_max_subcolumns_count(2);
    schema.append_column(variant2);

    TabletColumn variant3;
    variant3.set_unique_id(3);
    variant3.set_variant_max_subcolumns_count(4);
    schema.append_column(variant3);

    std::unordered_map<int32_t, variant_util::PathToNoneNullValues> path_stats;
    path_stats[1] = {
            {"path1", 1000}, {"path2", 800}, {"path3", 500}, {"path4", 300}, {"path5", 200}};
    path_stats[2] = {{"path1", 1000}, {"path2", 800}};
    path_stats[3] = {{"path1", 1000}, {"path2", 800}, {"path3", 500}, {"path4", 300}};
    path_stats[4] = {
            {"path1", 1000}, {"path2", 800}, {"path3", 500}, {"path4", 300}, {"path5", 200}};

    std::unordered_map<int32_t, TabletSchema::PathsSetInfo> uid_to_paths_set_info;
    variant_util::VariantCompactionUtil::get_subpaths(3,
                                                      VariantSerializeTypePB::VARIANT_SERIALIZE_V1,
                                                      path_stats[1], uid_to_paths_set_info[1]);
    variant_util::VariantCompactionUtil::get_subpaths(2,
                                                      VariantSerializeTypePB::VARIANT_SERIALIZE_V1,
                                                      path_stats[2], uid_to_paths_set_info[2]);
    variant_util::VariantCompactionUtil::get_subpaths(4,
                                                      VariantSerializeTypePB::VARIANT_SERIALIZE_V1,
                                                      path_stats[3], uid_to_paths_set_info[3]);

    EXPECT_EQ(uid_to_paths_set_info[1].sub_path_set.size(), 3);
    EXPECT_EQ(uid_to_paths_set_info[1].sparse_path_set.size(), 2);

    EXPECT_EQ(uid_to_paths_set_info[2].sub_path_set.size(), 2);
    EXPECT_EQ(uid_to_paths_set_info[2].sparse_path_set.size(), 0);

    EXPECT_EQ(uid_to_paths_set_info[3].sub_path_set.size(), 4);
    EXPECT_EQ(uid_to_paths_set_info[3].sparse_path_set.size(), 0);

    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path1") !=
                uid_to_paths_set_info[1].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path2") !=
                uid_to_paths_set_info[1].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sub_path_set.find("path3") !=
                uid_to_paths_set_info[1].sub_path_set.end());

    EXPECT_TRUE(uid_to_paths_set_info[1].sparse_path_set.find("path4") !=
                uid_to_paths_set_info[1].sparse_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[1].sparse_path_set.find("path5") !=
                uid_to_paths_set_info[1].sparse_path_set.end());

    EXPECT_TRUE(uid_to_paths_set_info[2].sub_path_set.find("path1") !=
                uid_to_paths_set_info[2].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[2].sub_path_set.find("path2") !=
                uid_to_paths_set_info[2].sub_path_set.end());

    EXPECT_TRUE(uid_to_paths_set_info[3].sub_path_set.find("path1") !=
                uid_to_paths_set_info[3].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[3].sub_path_set.find("path2") !=
                uid_to_paths_set_info[3].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[3].sub_path_set.find("path3") !=
                uid_to_paths_set_info[3].sub_path_set.end());
    EXPECT_TRUE(uid_to_paths_set_info[3].sub_path_set.find("path4") !=
                uid_to_paths_set_info[3].sub_path_set.end());
}

TEST_F(SchemaUtilTest, get_subpaths_no_path_stats) {
    TabletSchema schema;
    TabletColumn variant;
    variant.set_unique_id(1);
    variant.set_variant_max_subcolumns_count(3);
    schema.append_column(variant);

    std::unordered_map<int32_t, variant_util::PathToNoneNullValues> path_stats;
    path_stats[2] = {{"path1", 1000}, {"path2", 800}};

    std::unordered_map<int32_t, TabletSchema::PathsSetInfo> uid_to_paths_set_info;
    variant_util::VariantCompactionUtil::get_subpaths(3,
                                                      VariantSerializeTypePB::VARIANT_SERIALIZE_V1,
                                                      path_stats[2], uid_to_paths_set_info[2]);

    EXPECT_EQ(uid_to_paths_set_info[1].sub_path_set.size(), 0);
    EXPECT_EQ(uid_to_paths_set_info[1].sparse_path_set.size(), 0);
}

TEST_F(SchemaUtilTest, generate_sub_column_info_based) {
    TabletColumn variant;
    variant.set_unique_id(10);
    variant.set_variant_max_subcolumns_count(3);

    TabletColumn subcolumn;
    subcolumn.set_name("profile.id.*");
    subcolumn.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    variant.add_sub_column(subcolumn);

    TabletColumn subcolumn2;
    subcolumn2.set_name("profile.name.?");
    subcolumn2.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    variant.add_sub_column(subcolumn2);

    TabletColumn subcolumn3;
    subcolumn3.set_name("id[0-9]");
    subcolumn3.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    variant.add_sub_column(subcolumn3);

    TabletColumn subcolumn4;
    subcolumn4.set_name("id[0-9].*");
    subcolumn4.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    variant.add_sub_column(subcolumn4);

    TabletSchema schema;
    schema.append_column(variant);

    TabletSchema::SubColumnInfo sub_column_info;
    bool match =
            variant_util::generate_sub_column_info(schema, 10, "profile.id.name", &sub_column_info);
    EXPECT_TRUE(match);
    EXPECT_EQ(sub_column_info.column.parent_unique_id(), 10);

    match = variant_util::generate_sub_column_info(schema, 10, "profile.name.x", &sub_column_info);
    EXPECT_TRUE(match);
    EXPECT_EQ(sub_column_info.column.parent_unique_id(), 10);

    match = variant_util::generate_sub_column_info(schema, 10, "profile.name.xx", &sub_column_info);
    EXPECT_FALSE(match);

    match = variant_util::generate_sub_column_info(schema, 10, "id5", &sub_column_info);
    EXPECT_TRUE(match);

    match = variant_util::generate_sub_column_info(schema, 10, "id5.profile.name",
                                                   &sub_column_info);
    EXPECT_TRUE(match);
}

TEST_F(SchemaUtilTest, generate_sub_column_info_advanced) {
    TabletColumn variant;
    variant.set_unique_id(10);
    variant.set_variant_max_subcolumns_count(3);

    TabletColumn subcolumn;
    subcolumn.set_name("profile?id");
    subcolumn.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn subcolumn_item;
    subcolumn_item.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    subcolumn.add_sub_column(subcolumn_item);
    variant.add_sub_column(subcolumn);

    TabletColumn subcolumn2;
    subcolumn2.set_name("profile?id.*");
    subcolumn2.set_type(FieldType::OLAP_FIELD_TYPE_ARRAY);
    TabletColumn subcolumn2_item;
    subcolumn2_item.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    subcolumn2.add_sub_column(subcolumn2_item);
    variant.add_sub_column(subcolumn2);

    TabletColumn subcolumn3;
    subcolumn3.set_name("profile.id[0-9]");
    subcolumn3.set_type(FieldType::OLAP_FIELD_TYPE_DECIMAL64);
    variant.add_sub_column(subcolumn3);

    TabletSchema schema;
    schema.append_column(variant);

    TabletIndex index;
    index._properties["field_pattern"] = "profile?id.*";
    index._col_unique_ids = {10};
    schema.append_index(std::move(index));

    TabletIndex index2;
    index2._properties["field_pattern"] = "profile.id[0-9]";
    index2._col_unique_ids = {10};
    schema.append_index(std::move(index2));

    TabletSchema::SubColumnInfo sub_column_info;
    bool match =
            variant_util::generate_sub_column_info(schema, 10, "profile.id.name", &sub_column_info);
    EXPECT_TRUE(match);
    EXPECT_EQ(sub_column_info.column.parent_unique_id(), 10);
    EXPECT_FALSE(sub_column_info.indexes.empty());

    match = variant_util::generate_sub_column_info(schema, 10, "profile.id2", &sub_column_info);
    EXPECT_TRUE(match);
    EXPECT_EQ(sub_column_info.column.parent_unique_id(), 10);
    EXPECT_FALSE(sub_column_info.indexes.empty());

    match = variant_util::generate_sub_column_info(schema, 10, "profilexid", &sub_column_info);
    EXPECT_TRUE(match);
    EXPECT_EQ(sub_column_info.column.parent_unique_id(), 10);
    EXPECT_TRUE(sub_column_info.indexes.empty());
}

TEST_F(SchemaUtilTest, TestArrayDimensions) {
    // Test get_number_of_dimensions for DataType
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    auto nested_array_type = std::make_shared<DataTypeArray>(array_type);

    EXPECT_EQ(variant_util::get_number_of_dimensions(*array_type), 1);
    EXPECT_EQ(variant_util::get_number_of_dimensions(*nested_array_type), 2);
    EXPECT_EQ(variant_util::get_number_of_dimensions(*std::make_shared<DataTypeInt32>()), 0);

    // Test get_number_of_dimensions for Column
    auto array_column =
            ColumnArray::create(ColumnInt32::create(), ColumnArray::ColumnOffsets::create());
    auto nested_array_column =
            ColumnArray::create(array_column->get_ptr(), ColumnArray::ColumnOffsets::create());

    EXPECT_EQ(variant_util::get_number_of_dimensions(*array_column), 1);
    EXPECT_EQ(variant_util::get_number_of_dimensions(*nested_array_column), 2);
    EXPECT_EQ(variant_util::get_number_of_dimensions(*ColumnInt32::create()), 0);

    // Test get_base_type_of_array
    auto base_type = variant_util::get_base_type_of_array(array_type);
    EXPECT_EQ(base_type->get_primitive_type(), PrimitiveType::TYPE_INT);

    base_type = variant_util::get_base_type_of_array(nested_array_type);
    EXPECT_EQ(base_type->get_primitive_type(), PrimitiveType::TYPE_INT);
}

TEST_F(SchemaUtilTest, TestColumnCasting) {
    // Test cast_column
    auto src_type = std::make_shared<DataTypeInt32>();
    auto dst_type = std::make_shared<DataTypeInt64>();

    auto column = ColumnInt32::create();
    column->insert(Field::create_field<PrimitiveType::TYPE_INT>(42));

    ColumnWithTypeAndName src_col;
    src_col.type = src_type;
    src_col.column = column->get_ptr();
    src_col.name = "test_col";

    ColumnPtr result;
    auto status = variant_util::cast_column(src_col, dst_type, &result);

    EXPECT_TRUE(status.ok());
    EXPECT_EQ(result->get_int(0), 42);
    EXPECT_EQ(result->get_name(), "BIGINT");
}

TEST_F(SchemaUtilTest, TestGetColumnByType) {
    // Test get_column_by_type
    auto int_type = std::make_shared<DataTypeInt32>();
    auto string_type = std::make_shared<DataTypeString>();
    auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    auto nullable_type = make_nullable(int_type);

    variant_util::ExtraInfo ext_info;
    ext_info.unique_id = 1;
    ext_info.parent_unique_id = 2;
    ext_info.path_info = PathInData("test.path");

    // Test integer type
    auto int_column = variant_util::get_column_by_type(int_type, "int_col", ext_info);
    EXPECT_EQ(int_column.name(), "int_col");
    EXPECT_EQ(int_column.type(), FieldType::OLAP_FIELD_TYPE_INT);
    EXPECT_EQ(int_column.unique_id(), 1);
    EXPECT_EQ(int_column.parent_unique_id(), 2);
    EXPECT_EQ(int_column.path_info_ptr()->get_path(), "test.path");

    // Test string type
    auto string_column = variant_util::get_column_by_type(string_type, "string_col", ext_info);
    EXPECT_EQ(string_column.type(), FieldType::OLAP_FIELD_TYPE_STRING);
    EXPECT_EQ(string_column.length(), INT_MAX);

    // Test array type
    auto array_column = variant_util::get_column_by_type(array_type, "array_col", ext_info);
    EXPECT_EQ(array_column.type(), FieldType::OLAP_FIELD_TYPE_ARRAY);
    EXPECT_EQ(array_column.get_sub_column(0).type(), FieldType::OLAP_FIELD_TYPE_INT);

    // Test nullable type
    auto nullable_column =
            variant_util::get_column_by_type(nullable_type, "nullable_col", ext_info);
    EXPECT_TRUE(nullable_column.is_nullable());
    EXPECT_EQ(nullable_column.type(), FieldType::OLAP_FIELD_TYPE_INT);

    // V1 and V2 share the storage attributes; only the transient compute destination differs.
    auto variant_v1_column = variant_util::get_column_by_type(
            make_nullable(std::make_shared<DataTypeVariant>(10, true)), "variant_v1", ext_info);
    auto variant_v2_column = variant_util::get_column_by_type(
            make_nullable(std::make_shared<DataTypeVariantV2>(10, true)), "variant_v2", ext_info);
    for (const auto* variant_column : {&variant_v1_column, &variant_v2_column}) {
        EXPECT_TRUE(variant_column->is_nullable());
        EXPECT_EQ(variant_column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
        EXPECT_EQ(variant_column->variant_max_subcolumns_count(), 10);
        EXPECT_TRUE(variant_column->variant_enable_doc_mode());
        EXPECT_EQ(variant_column->parent_unique_id(), 2);
        EXPECT_EQ(variant_column->path_info_ptr()->get_path(), "test.path");
    }
    EXPECT_FALSE(variant_v1_column.variant_is_v2());
    EXPECT_TRUE(variant_v2_column.variant_is_v2());
}

TEST_F(SchemaUtilTest, VariantV2MarkerIsTransientAcrossSchemaCopy) {
    TabletColumn variant_column;
    variant_column.set_name("v");
    variant_column.set_unique_id(1);
    variant_column.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    variant_column.set_is_nullable(true);
    variant_column.set_variant_is_v2(true);

    TabletSchema source;
    source.append_column(std::move(variant_column));
    ASSERT_EQ(source.num_columns(), 1);
    EXPECT_TRUE(source.column(0).variant_is_v2());

    TabletSchema copied;
    copied.copy_from(source);
    ASSERT_EQ(copied.num_columns(), 1);
    EXPECT_FALSE(copied.column(0).variant_is_v2());
}

//TEST_F(SchemaUtilTest, TestGetSortedSubcolumns) {
//    // Create test subcolumns
//    ColumnVariant::Subcolumns subcolumns;
//
//    auto create_subcolumn = [](const std::string& path) {
//        auto subcol = std::make_shared<ColumnVariant::Subcolumn>();
//        subcol->path = path;
//        return subcol;
//    };
//
//    subcolumns.push_back(create_subcolumn("c"));
//    subcolumns.push_back(create_subcolumn("a"));
//    subcolumns.push_back(create_subcolumn("b"));
//
//    auto sorted = variant_util::get_sorted_subcolumns(subcolumns);
//
//    EXPECT_EQ(sorted.size(), 3);
//    EXPECT_EQ(sorted[0]->path, "a");
//    EXPECT_EQ(sorted[1]->path, "b");
//    EXPECT_EQ(sorted[2]->path, "c");
//}

TEST_F(SchemaUtilTest, TestGetUuidColumnByType) {
    const auto type = std::make_shared<DataTypeUUID>();
    const variant_util::ExtraInfo ext_info {
            .unique_id = 3, .parent_unique_id = 2, .path_info = PathInData("v.u")};
    for (const auto& data_type : DataTypes {type, make_nullable(type)}) {
        const auto column = variant_util::get_column_by_type(data_type, "v.u", ext_info);
        EXPECT_EQ(column.type(), FieldType::OLAP_FIELD_TYPE_UUID);
        EXPECT_EQ(column.length(), 16);
        EXPECT_EQ(column.is_nullable(), data_type->is_nullable());
        EXPECT_EQ(column.unique_id(), 3);
        EXPECT_EQ(column.parent_unique_id(), 2);
        EXPECT_EQ(column.path_info_ptr()->get_path(), "v.u");
    }
    const auto array = variant_util::get_column_by_type(
            std::make_shared<DataTypeArray>(make_nullable(type)), "uuids", {});
    EXPECT_EQ(array.get_sub_column(0).type(), FieldType::OLAP_FIELD_TYPE_UUID);
    EXPECT_EQ(array.get_sub_column(0).length(), 16);
    EXPECT_TRUE(array.get_sub_column(0).is_nullable());
}

TEST_F(SchemaUtilTest, TestHasSchemaIndexDiff) {
    TabletSchemaPB schema1_pb;
    TabletSchemaPB schema2_pb;

    // Setup first schema
    construct_column(schema1_pb.add_column(), schema1_pb.add_index(), 10000, "test_index", 1, "INT",
                     "test_col", IndexType::INVERTED);
    auto* col1 = schema1_pb.mutable_column(0);
    col1->set_is_bf_column(false);

    // Setup second schema with different index
    construct_column(schema2_pb.add_column(), schema2_pb.add_index(), 10000, "test_index", 1, "INT",
                     "test_col", IndexType::BLOOMFILTER);
    auto* col2 = schema2_pb.mutable_column(0);
    col2->set_is_bf_column(true);

    TabletSchemaSPtr schema1 = std::make_shared<TabletSchema>();
    TabletSchemaSPtr schema2 = std::make_shared<TabletSchema>();
    schema1->init_from_pb(schema1_pb);
    schema2->init_from_pb(schema2_pb);

    EXPECT_TRUE(variant_util::has_schema_index_diff(schema1.get(), schema2.get(), 0, 0));
}

TEST_F(SchemaUtilTest, TestParseVariantColumns) {
    // Create a block with variant column
    Block block;

    // Create a variant column with JSON string data
    auto variant_type = std::make_shared<DataTypeVariant>(10, false);
    auto variant_column = ColumnVariant::create(10, false);
    auto root_column = ColumnString::create();
    root_column->insert(Field::create_field<PrimitiveType::TYPE_STRING>("{'a': 1, 'b': 'test'}"));
    variant_column->create_root(std::make_shared<DataTypeString>(), root_column->get_ptr());

    block.insert({variant_column->get_ptr(), variant_type, "variant_col"});

    std::vector<uint32_t> variant_pos {0};
    ParseConfig config;

    std::vector<ParseConfig> configs {config};
    auto status = variant_util::parse_and_materialize_variant_columns(block, variant_pos, configs);
    EXPECT_TRUE(status.ok());

    // Check the parsed variant column
    const auto& result_column = block.get_by_position(0).column;
    std::cout << "Result column name: " << result_column->get_name() << std::endl;
    EXPECT_TRUE(result_column->get_name().find("variant") == std::string::npos);

    const auto& obj_column = assert_cast<const ColumnVariant&>(*result_column);
    EXPECT_TRUE(obj_column.is_scalar_variant());
}

TEST_F(SchemaUtilTest, TestGetLeastCommonSchema) {
    // Create test schemas
    TabletSchemaPB schema1_pb;
    schema1_pb.set_keys_type(KeysType::DUP_KEYS);
    construct_column(schema1_pb.add_column(), schema1_pb.add_index(), 10000, "v1_index", 1,
                     "VARIANT", "v1", IndexType::INVERTED);

    TabletSchemaPB schema2_pb;
    schema2_pb.set_keys_type(KeysType::DUP_KEYS);
    construct_column(schema2_pb.add_column(), schema2_pb.add_index(), 10000, "v1_index", 1,
                     "VARIANT", "v1", IndexType::INVERTED);

    TabletSchemaSPtr schema1 = std::make_shared<TabletSchema>();
    TabletSchemaSPtr schema2 = std::make_shared<TabletSchema>();
    schema1->init_from_pb(schema1_pb);
    schema2->init_from_pb(schema2_pb);

    std::vector<TabletSchemaSPtr> schemas {schema1, schema2};
    TabletSchemaSPtr result_schema;

    auto status = variant_util::get_least_common_schema(schemas, nullptr, result_schema);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(result_schema->num_columns(), 1);
}

TEST_F(SchemaUtilTest, TestCastColumnEdgeCases) {
    // Test casting from Nothing type
    auto nothing_type = std::make_shared<DataTypeNothing>();
    auto dst_type = std::make_shared<DataTypeInt32>();

    auto nothing_column = ColumnNothing::create(1);
    ColumnWithTypeAndName src_col;
    src_col.type = nothing_type;
    src_col.column = nothing_column->get_ptr();
    src_col.name = "nothing_col";

    ColumnPtr result;
    auto status = variant_util::cast_column(src_col, dst_type, &result);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(result->size(), 1);

    // Test casting to variant type
    auto variant_type = std::make_shared<DataTypeVariant>(10, false);
    auto nullable_array_type =
            make_nullable(std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>()));
    ColumnPtr nullable_array_column = nullable_array_type->create_column()->get_ptr();

    ColumnWithTypeAndName array_col;
    array_col.type = nullable_array_type;
    array_col.column = nullable_array_column;
    array_col.name = "array_col";

    // test Array Type cast Int will throw Exception
    auto int_type = std::make_shared<DataTypeInt32>();
    Status st = variant_util::cast_column(array_col, int_type, &result);
    EXPECT_TRUE(st.ok());

    ColumnPtr result1;
    status = variant_util::cast_column(array_col, variant_type, &result1);
    EXPECT_TRUE(status.ok());
    EXPECT_FALSE(result1->is_nullable());

    auto variant_type_nullable = make_nullable(variant_type);
    status = variant_util::cast_column(array_col, variant_type_nullable, &result1);
    EXPECT_TRUE(status.ok());
    EXPECT_TRUE(result1->is_nullable());

    // Test casting from variant to variant
    auto variant_column = ColumnVariant::create(10, false);
    // nullable_array_column is also stored in array_col.column (use_count=2), so mutate() clones it.
    variant_column->create_root(nullable_array_type, IColumn::mutate(nullable_array_column));

    ColumnWithTypeAndName variant_col;
    variant_col.type = variant_type;
    variant_col.column = variant_column->get_ptr();
    variant_col.name = "variant_col";

    ColumnPtr result2;
    status = variant_util::cast_column(variant_col, variant_type, &result2);
    EXPECT_TRUE(status.ok());
    EXPECT_FALSE(result2->is_nullable());
}

TEST_F(SchemaUtilTest, TestCastColumnWithExecuteFailure) {
    // Create a complex type to simple type conversion scenario, this conversion usually fails
    auto complex_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeIPv4>());
    auto simple_type = std::make_shared<DataTypeJsonb>();

    // Insert some test dataset
    auto nested_array = ColumnArray::create(make_nullable(ColumnIPv4::create()),
                                            ColumnArray::ColumnOffsets::create());
    nested_array->insert(Field::create_field<PrimitiveType::TYPE_ARRAY>(Array(IPv4(1))));
    nested_array->insert(Field::create_field<PrimitiveType::TYPE_ARRAY>(Array(IPv4(2))));

    ColumnWithTypeAndName src_col;
    src_col.type = complex_type;
    src_col.column = nested_array->get_ptr();
    src_col.name = "array_col";

    // Try converting to a simple type, which should fail and return the default value
    ColumnPtr result;
    auto status = variant_util::cast_column(src_col, simple_type, &result);

    // Check result
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(result->size(), 2);
    // TODO(lihangyu): ARRAY<IPv4> -> JSONB, the result will throw exception
    // EXPECT_EQ(result->get_data_at(0).size, 26);
}

TEST_F(SchemaUtilTest, CastNullFreeLeafKeepsIndependentMaps) {
    auto leaf = ColumnNullable::create(ColumnInt32::create(2, 42), ColumnUInt8::create(2, 0));
    ColumnPtr result;
    ASSERT_TRUE(variant_util::cast_column(
                        {leaf->get_ptr(), make_nullable(std::make_shared<DataTypeInt32>()), ""},
                        make_nullable(std::make_shared<DataTypeVariantV2>()), &result)
                        .ok());
    const auto& output = assert_cast<const ColumnNullable&>(*result);
    const auto& variant = assert_cast<const ColumnVariantV2&>(output.get_nested_column());
    const auto& inner = assert_cast<const ColumnNullable&>(variant.typed_column());
    EXPECT_NE(&inner.get_null_map_column(), &output.get_null_map_column());

    auto detached = IColumn::mutate(std::move(result));
    auto& nullable = assert_cast<ColumnNullable&>(*detached);
    nullable.get_null_map_data()[0] = 1;
    const auto& typed = assert_cast<const ColumnVariantV2&>(nullable.get_nested_column());
    EXPECT_FALSE(typed.typed_column().has_null());
}

static void check_filtered_materialized_string(const ColumnPtr& filtered, size_t discarded_size) {
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto variant_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    ColumnPtr result;
    ASSERT_TRUE(variant_util::cast_column({filtered, variant_type, ""}, string_type, &result).ok());
    const auto& output = assert_cast<const ColumnNullable&>(*result);
    ASSERT_EQ(output.get_null_map_data(), (NullMap {0, 1}));
    const auto& values = assert_cast<const ColumnString&>(output.get_nested_column());
    EXPECT_EQ(values.get_data_at(0).to_string(), "ok");
    EXPECT_EQ(values.get_data_at(1).size, 0);
    EXPECT_LT(values.get_chars().capacity(), discarded_size);
}

TEST_F(SchemaUtilTest, FilteredMaterializedStringReleasesDiscardedBytes) {
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto variant_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    const std::string large(256 * 1024, 'x');
    auto strings = ColumnString::create();
    strings->insert_data(large.data(), large.size());
    strings->insert_data("ok", 2);
    auto leaf = ColumnNullable::create(std::move(strings), ColumnUInt8::create(2, 0));
    leaf->insert_default();

    ColumnPtr variant;
    ASSERT_TRUE(
            variant_util::cast_column({leaf->get_ptr(), string_type, ""}, variant_type, &variant)
                    .ok());
    const IColumn::Filter keep {0, 1, 1};
    ASSERT_NO_FATAL_FAILURE(
            check_filtered_materialized_string(variant->filter(keep, 2), large.size()));
    auto detached = IColumn::mutate(std::move(variant));
    ASSERT_EQ(detached->filter(keep), 2);
    ASSERT_NO_FATAL_FAILURE(check_filtered_materialized_string(detached->get_ptr(), large.size()));
    const ColumnNullable& input = *leaf;
    ASSERT_EQ(input.get_null_map_data(), (NullMap {0, 0, 1}));
    EXPECT_EQ(input.get_nested_column().get_data_at(0).size, large.size());
}

TEST_F(SchemaUtilTest, MaterializedStringDefersUtf8Validation) {
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto variant_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    for (bool missing : {false, true}) {
        auto data = ColumnString::create();
        // Together these bytes form valid UTF-8, but neither row is valid by itself.
        data->insert_data("\xc2", 1);
        data->insert_data("\xa2", 1);
        auto leaf = ColumnNullable::create(std::move(data), ColumnUInt8::create(2, 0));
        if (missing) {
            leaf->insert_default();
        }
        const ColumnNullable& input = *leaf;
        ColumnPtr variant;
        ASSERT_TRUE(variant_util::cast_column({leaf->get_ptr(), string_type, ""}, variant_type,
                                              &variant)
                            .ok());
        const auto& wrapped = assert_cast<const ColumnNullable&>(*variant);
        const auto& typed = assert_cast<const ColumnVariantV2&>(wrapped.get_nested_column());
        const auto& inner = assert_cast<const ColumnNullable&>(typed.typed_column());
        EXPECT_NE(&inner.get_null_map_column(), &wrapped.get_null_map_column());
        EXPECT_EQ(inner.get_null_map_data(), input.get_null_map_data());

        ColumnPtr result;
        ASSERT_TRUE(
                variant_util::cast_column({variant, variant_type, ""}, string_type, &result).ok());
        const auto& output = assert_cast<const ColumnNullable&>(*result);
        EXPECT_EQ(&output.get_nested_column(), &input.get_nested_column());
        EXPECT_EQ(output.get_null_map_data(), input.get_null_map_data());
        EXPECT_EQ(output.get_nested_column().get_data_at(0), StringRef("\xc2", 1));
        EXPECT_EQ(output.get_nested_column().get_data_at(1), StringRef("\xa2", 1));

        uint64_t hashes[3] {};
        EXPECT_THROW(typed.update_hashes_with_value(hashes, wrapped.get_null_map_data().data()),
                     Exception);
        EXPECT_THROW(typed.serialize_size_at(0), Exception);
        auto json = ColumnString::create();
        BufferWritable writer(*json);
        DataTypeSerDe::FormatOptions options;
        EXPECT_FALSE(DataTypeVariantV2SerDe()
                             .serialize_one_cell_to_json(typed, 0, writer, options)
                             .ok());
        auto copy = typed.clone_resized(typed.size());
        EXPECT_THROW(assert_cast<ColumnVariantV2&>(*copy).ensure_encoded(), Exception);
    }
}

TEST_F(SchemaUtilTest, MaterializedStringDropsHiddenBytes) {
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto variant_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    auto strings = ColumnString::create();
    strings->insert_data("ok", 2);
    strings->insert_data("\xff", 1);
    strings->insert_data("wide", 4);
    auto flags = ColumnUInt8::create(3, 0);
    flags->get_data()[1] = 2;
    auto leaf = ColumnNullable::create(std::move(strings), std::move(flags));
    ColumnPtr variant;
    ASSERT_TRUE(
            variant_util::cast_column({leaf->get_ptr(), string_type, ""}, variant_type, &variant)
                    .ok());
    for (bool hide : {false, true}) {
        if (hide) {
            // IF(cond, NULL, leaf) adds an outer NULL without clearing the bytes.
            auto changed = IColumn::mutate(std::move(variant));
            assert_cast<ColumnNullable&>(*changed).get_null_map_data()[2] = 1;
            variant = std::move(changed);
        }
        ColumnPtr result;
        ASSERT_TRUE(
                variant_util::cast_column({variant, variant_type, ""}, string_type, &result).ok());
        const auto& output = assert_cast<const ColumnNullable&>(*result);
        const auto& values = assert_cast<const ColumnString&>(output.get_nested_column());
        EXPECT_TRUE(output.is_null_at(1));
        EXPECT_EQ(output.is_null_at(2), hide);
        EXPECT_EQ(values.get_chars().size(), hide ? 2 : 6);
        EXPECT_EQ(values.get_data_at(0), StringRef("ok"));
    }
}

TEST_F(SchemaUtilTest, MaterializedStringRespectsNewOuterNulls) {
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto variant_type = make_nullable(std::make_shared<DataTypeVariantV2>());
    auto strings = ColumnString::create();
    strings->insert_data("ok", 2);
    strings->insert_data("wide", 4);
    auto leaf = ColumnNullable::create(std::move(strings), ColumnUInt8::create(2, 0));
    leaf->insert_default();
    ColumnPtr variant;
    ASSERT_TRUE(
            variant_util::cast_column({leaf->get_ptr(), string_type, ""}, variant_type, &variant)
                    .ok());
    auto changed = IColumn::mutate(std::move(variant));
    assert_cast<ColumnNullable&>(*changed).get_null_map_data()[1] = 1;
    ColumnPtr result;
    ASSERT_TRUE(
            variant_util::cast_column({changed->get_ptr(), variant_type, ""}, string_type, &result)
                    .ok());
    const auto& output = assert_cast<const ColumnNullable&>(*result);
    EXPECT_EQ(output.get_null_map_data(), (NullMap {0, 1, 1}));
    EXPECT_EQ(assert_cast<const ColumnString&>(output.get_nested_column()).get_chars().size(), 2);
}

TEST_F(SchemaUtilTest, SparseMaterializedStringCapacity) {
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto target = make_nullable(std::make_shared<DataTypeVariantV2>());
    auto data = ColumnString::create();
    data->reserve(4096);
    data->insert_data("ok", 2);
    auto leaf = ColumnNullable::create(std::move(data), ColumnUInt8::create(1, 0));
    leaf->insert_default();
    ColumnPtr variant;
    ASSERT_TRUE(
            variant_util::cast_column({leaf->get_ptr(), string_type, ""}, target, &variant).ok());
    ColumnPtr result;
    ASSERT_TRUE(variant_util::cast_column({variant, target, ""}, string_type, &result).ok());
    const auto& output = assert_cast<const ColumnNullable&>(*result);
    ASSERT_EQ(output.get_null_map_data(), (NullMap {0, 1}));
    const auto& values = assert_cast<const ColumnString&>(output.get_nested_column());
    EXPECT_EQ(values.get_data_at(0).to_string(), "ok");
    EXPECT_LE(values.get_offsets().allocated_bytes(), 4096);
    EXPECT_LE(values.get_chars().allocated_bytes(), 4096);
}

TEST_F(SchemaUtilTest, CastMaterializedScalarLeavesToVariant) {
    const auto target = make_nullable(std::make_shared<DataTypeVariantV2>());
    auto check_leaf = [&](const DataTypePtr& type, StringRef value) {
        auto nested = type->create_column();
        ASSERT_TRUE(type->from_string(value, nested.get()).ok()) << type->get_name();
        auto leaf = ColumnNullable::create(std::move(nested), ColumnUInt8::create(1, 0));
        leaf->insert_default();
        ColumnPtr result;
        ASSERT_TRUE(variant_util::cast_column({leaf->get_ptr(), make_nullable(type), ""}, target,
                                              &result)
                            .ok());
        const auto& output = assert_cast<const ColumnNullable&>(*result);
        const auto& variant = assert_cast<const ColumnVariantV2&>(output.get_nested_column());
        const auto& inner = assert_cast<const ColumnNullable&>(variant.typed_column());
        EXPECT_EQ(&inner, leaf.get());
        EXPECT_NE(&inner.get_null_map_column(), &output.get_null_map_column());
        EXPECT_EQ(inner.get_null_map_data()[0], 0);
        EXPECT_EQ(inner.get_null_map_data()[1], 1);
        EXPECT_EQ(output.get_null_map_data(), (NullMap {0, 1}));
        // Hashing and encoding can visit the default payload even under an outer SQL NULL.
        variant.validate_typed_rows();
        uint64_t hashes[2] {};
        variant.update_hashes_with_value(hashes, output.get_null_map_data().data());
        std::vector<char> encoded(variant.serialize_size_at(1));
        EXPECT_EQ(variant.serialize_impl(encoded.data(), 1), encoded.size());
    };
    check_leaf(std::make_shared<DataTypeInt64>(), StringRef("42"));
    check_leaf(std::make_shared<DataTypeFloat64>(), StringRef("3.25"));
    check_leaf(std::make_shared<DataTypeString>(), StringRef("中文abc"));
    check_leaf(std::make_shared<DataTypeDateV2>(), StringRef("2024-02-29"));
    check_leaf(std::make_shared<DataTypeDateTimeV2>(6), StringRef("9999-12-31 23:59:59.999999"));
    check_leaf(std::make_shared<DataTypeDecimal32>(9, 2), StringRef("-9999999.99"));
    check_leaf(std::make_shared<DataTypeDecimal64>(18, 3), StringRef("999999999999999.999"));
    check_leaf(std::make_shared<DataTypeDecimal128>(38, 6),
               StringRef("99999999999999999999999999999999.999999"));
}

TEST_F(SchemaUtilTest, MaterializedScalarValidatesVisibleValues) {
    const auto target = make_nullable(std::make_shared<DataTypeVariantV2>());
    auto check = [&](MutableColumnPtr values, const DataTypePtr& type) {
        auto leaf = ColumnNullable::create(std::move(values), ColumnUInt8::create(1, 0));
        ColumnPtr result;
        auto wrap = [&] {
            return variant_util::cast_column({leaf->get_ptr(), make_nullable(type), ""}, target,
                                             &result);
        };
        EXPECT_TRUE(wrap().is<ErrorCode::INVALID_ARGUMENT>());
        leaf->get_null_map_data()[0] = 1;
        ASSERT_TRUE(wrap().ok());
        EXPECT_TRUE(result->is_null_at(0));
    };
    check(ColumnDateV2::create(1, DateV2Value<DateV2ValueType> {}),
          std::make_shared<DataTypeDateV2>());
    auto decimal = ColumnDecimal32::create(0, 2);
    decimal->insert_value(Decimal32 {1000000000});
    check(std::move(decimal), std::make_shared<DataTypeDecimal32>(9, 2));
}

TEST_F(SchemaUtilTest, TestCastColumnPropagatesVariantV2Failure) {
    auto decimal_type = std::make_shared<DataTypeDecimal256>(76, 2);
    auto decimal_column = ColumnDecimal256::create(0, 2);
    decimal_column->insert_value(Decimal256 {wide::Int256(12345)});
    ColumnWithTypeAndName source {decimal_column->get_ptr(), decimal_type, "decimal256"};

    ColumnPtr result;
    const Status status =
            variant_util::cast_column(source, std::make_shared<DataTypeVariantV2>(), &result);

    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    EXPECT_NE(status.to_string().find("to Variant V2 is not supported"), std::string::npos);
}

TEST_F(SchemaUtilTest, TestGetColumnByTypeEdgeCases) {
    // Test decimal type
    auto decimal_type = std::make_shared<DataTypeDecimal<PrimitiveType::TYPE_DECIMAL128I>>(18, 2);
    variant_util::ExtraInfo ext_info;
    auto decimal_column = variant_util::get_column_by_type(decimal_type, "decimal_col", ext_info);
    EXPECT_EQ(decimal_column.type(), FieldType::OLAP_FIELD_TYPE_DECIMAL128I);
    EXPECT_EQ(decimal_column.precision(), 18);
    EXPECT_EQ(decimal_column.frac(), 2);

    // Test datetime type
    DataTypePtr datetime_type = std::make_shared<DataTypeDateTime>();
    auto datetime_column =
            variant_util::get_column_by_type(datetime_type, "datetime_col", ext_info);
    EXPECT_EQ(datetime_column.type(), FieldType::OLAP_FIELD_TYPE_DATETIME);

    // Test datetime v2 type
    auto datetime_v2_type = std::make_shared<DataTypeDateTimeV2>(6);
    auto datetime_v2_column =
            variant_util::get_column_by_type(datetime_v2_type, "datetime_v2_col", ext_info);
    EXPECT_EQ(datetime_v2_column.type(), FieldType::OLAP_FIELD_TYPE_DATETIMEV2);
    EXPECT_EQ(datetime_v2_column.precision(), -1);
    EXPECT_EQ(datetime_v2_column.frac(), 6);

    auto timestamp_ns_type = std::make_shared<DataTypeTimeStampNs>();
    auto timestamp_ns_column =
            variant_util::get_column_by_type(timestamp_ns_type, "timestamp_ns_col", ext_info);
    EXPECT_EQ(timestamp_ns_column.type(), FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS);
    EXPECT_EQ(timestamp_ns_column.length(), sizeof(TimeStampNsValue));
    EXPECT_TRUE(variant_util::is_bf_supported_by_fe_for_variant_subcolumn(
            FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS));

    // Test invalid type
    auto invalid_type = std::make_shared<DataTypeNothing>();
    EXPECT_THROW(variant_util::get_column_by_type(invalid_type, "invalid_col", ext_info),
                 Exception);
}

TEST_F(SchemaUtilTest, TestUpdateLeastSchemaInternal) {
    // Create test schemas and types
    std::map<PathInData, DataTypes> subcolumns_types;
    auto schema = std::make_shared<TabletSchema>();

    // Add some test columns
    TabletColumn base_col;
    base_col.set_unique_id(1);
    base_col.set_name("test_variant");
    base_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    schema->append_column(base_col);

    // Add different types for same path
    PathInData test_path("test_variant.a");
    subcolumns_types[test_path] = {std::make_shared<DataTypeInt32>(),
                                   std::make_shared<DataTypeInt64>()};

    // Add array types with different dimensions
    PathInData array_path("test_variant.b");
    subcolumns_types[array_path] = {
            std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>()),
            std::make_shared<DataTypeArray>(
                    std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>()))};

    // Add path with single type
    PathInData single_path("test_variant.c");
    subcolumns_types[single_path] = {std::make_shared<DataTypeString>()};

    std::map<std::string, TabletColumnPtr> typed_columns;
    Status st =
            variant_util::update_least_schema_internal(subcolumns_types, schema, 1, typed_columns);
    EXPECT_TRUE(st.ok());

    // Check results
    EXPECT_EQ(schema->num_columns(), 4); // base + 3 subcolumns

    // Check that array path was converted to JSONB due to dimension mismatch
    int array_col_idx = schema->field_index("test_variant.b");
    EXPECT_GE(array_col_idx, 0);
    EXPECT_EQ(schema->column(array_col_idx).type(), FieldType::OLAP_FIELD_TYPE_JSONB);

    // Check that mixed integer types were promoted
    int int_col_idx = schema->field_index("test_variant.a");
    EXPECT_GE(int_col_idx, 0);
    EXPECT_EQ(schema->column(int_col_idx).type(), FieldType::OLAP_FIELD_TYPE_BIGINT);
}

TEST_F(SchemaUtilTest, TestUpdateLeastCommonSchema) {
    // Create test schemas
    std::vector<TabletSchemaSPtr> schemas;
    auto schema1 = std::make_shared<TabletSchema>();
    auto schema2 = std::make_shared<TabletSchema>();

    // Add variant column to both schemas
    TabletColumn variant_col;
    variant_col.set_unique_id(1);
    variant_col.set_name("test_variant");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    schema1->append_column(variant_col);
    schema2->append_column(variant_col);

    // Add different subcolumns to schemas
    TabletColumn subcol1;
    subcol1.set_name("test_variant.a");
    subcol1.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    subcol1.set_parent_unique_id(1);
    subcol1.set_path_info(PathInData("test_variant.a"));
    schema1->append_column(subcol1);

    TabletColumn subcol2;
    subcol2.set_name("test_variant.a");
    subcol2.set_type(FieldType::OLAP_FIELD_TYPE_BIGINT);
    subcol2.set_parent_unique_id(1);
    subcol2.set_path_info(PathInData("test_variant.a"));
    schema2->append_column(subcol2);

    schemas.push_back(schema1);
    schemas.push_back(schema2);

    auto result_schema = std::make_shared<TabletSchema>();
    result_schema->append_column(variant_col);

    std::set<PathInData> path_set;
    Status st = variant_util::update_least_common_schema(schemas, result_schema, 1, &path_set);
    EXPECT_TRUE(st.ok());

    // Check results
    EXPECT_EQ(result_schema->num_columns(), 2); // variant + subcolumn
    EXPECT_EQ(path_set.size(), 1);
    EXPECT_TRUE(path_set.find(PathInData("test_variant.a")) != path_set.end());

    // Check that subcolumn type was promoted to BIGINT
    int subcol_idx = result_schema->field_index("test_variant.a");
    EXPECT_GE(subcol_idx, 0);
    EXPECT_EQ(result_schema->column(subcol_idx).type(), FieldType::OLAP_FIELD_TYPE_BIGINT);
}

TEST_F(SchemaUtilTest, TestUpdateLeastCommonSchema2) {
    // Create common schema with a variant column
    TabletSchemaSPtr common_schema = std::make_shared<TabletSchema>();
    TabletColumn variant_col;
    variant_col.set_unique_id(1);
    variant_col.set_name("test_variant");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);

    // Create subcolumns for variant column in common_schema
    TabletColumn sub_col1;
    sub_col1.set_name("test_variant.field1");
    sub_col1.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    sub_col1.set_parent_unique_id(1);
    PathInData path1("test_variant.field1");
    sub_col1.set_path_info(path1);
    variant_col.add_sub_column(sub_col1);

    TabletColumn sub_col2;
    sub_col2.set_name("test_variant.field2");
    sub_col2.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sub_col2.set_parent_unique_id(1);
    PathInData path2("test_variant.field2");
    sub_col2.set_path_info(path2);
    variant_col.add_sub_column(sub_col2);

    common_schema->append_column(variant_col);

    // Create schemas vector with two schemas
    std::vector<TabletSchemaSPtr> schemas;
    // Schema1: doesn't have the variant column
    auto schema1 = std::make_shared<TabletSchema>();
    schemas.push_back(schema1);

    // Schema2: has variant column with different subcolumns
    auto schema2 = std::make_shared<TabletSchema>();
    TabletColumn variant_col2;
    variant_col2.set_unique_id(1);
    variant_col2.set_name("test_variant");
    variant_col2.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);

    // Add subcolumns to schema2's variant column
    TabletColumn sub_col3;
    sub_col3.set_name("test_variant.field3");
    sub_col3.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    sub_col3.set_parent_unique_id(1);
    PathInData path3("test_variant.field3");
    sub_col3.set_path_info(path3);
    variant_col2.add_sub_column(sub_col3);

    // Add a subcolumn with same path but different type
    TabletColumn sub_col1_different_type;
    sub_col1_different_type.set_name("test_variant.field1");
    sub_col1_different_type.set_type(FieldType::OLAP_FIELD_TYPE_BIGINT);
    sub_col1_different_type.set_parent_unique_id(1);
    sub_col1_different_type.set_path_info(path1);
    variant_col2.add_sub_column(sub_col1_different_type);

    schema2->append_column(variant_col2);
    schemas.push_back(schema2);

    // Create path_set that contains some paths
    std::set<PathInData> path_set;
    path_set.insert(path1);
    path_set.insert(path2);
    path_set.insert(path3);

    // Test update_least_common_schema
    // This should cover:
    // 1. schema->field_index(variant_col_unique_id) == -1 branch (via schema1)
    // 3. subcolumns_types.find(*col->path_info_ptr()) != subcolumns_types.end() branch
    Status st = variant_util::update_least_common_schema(schemas, common_schema, 1, &path_set);
    EXPECT_TRUE(st.ok());

    // Verify results
    const auto& result_variant = common_schema->column_by_uid(1);

    // Check that all subcolumns are present
    EXPECT_EQ(result_variant.get_sub_columns().size(), 2);

    // Check that field1 has the most compatible type (should be BIGINT due to type promotion)
    bool found_field1 = false;
    bool found_field2 = false;
    bool found_field3 = false;

    for (const auto& col : result_variant.get_sub_columns()) {
        if (col->name() == "test_variant.field1") {
            found_field1 = true;
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_INT);
        } else if (col->name() == "test_variant.field2") {
            found_field2 = true;
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_STRING);
        } else if (col->name() == "test_variant.field3") {
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_INT);
        }
    }

    EXPECT_TRUE(found_field1);
    EXPECT_TRUE(found_field2);
    EXPECT_FALSE(found_field3);
}

TEST_F(SchemaUtilTest, TestUpdateLeastCommonSchema3) {
    // Create common schema with a variant column
    TabletSchemaSPtr common_schema = std::make_shared<TabletSchema>();
    TabletColumn variant_col;
    variant_col.set_unique_id(1);
    variant_col.set_name("test_variant");
    variant_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);

    // Create sparse columns for variant column in common_schema
    TabletColumn sparse_col1;
    sparse_col1.set_name("test_variant.sparse1");
    sparse_col1.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    sparse_col1.set_parent_unique_id(1);
    PathInData path1("test_variant.sparse1");
    sparse_col1.set_path_info(path1);

    TabletColumn sparse_col2;
    sparse_col2.set_name("test_variant.sparse2");
    sparse_col2.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    sparse_col2.set_parent_unique_id(1);
    PathInData path2("test_variant.sparse2");
    sparse_col2.set_path_info(path2);

    common_schema->append_column(variant_col);

    // Create schemas vector with two schemas
    std::vector<TabletSchemaSPtr> schemas;

    // Schema1: doesn't have the variant column
    auto schema1 = std::make_shared<TabletSchema>();
    schemas.push_back(schema1);

    // Schema2: has variant column with different sparse columns
    auto schema2 = std::make_shared<TabletSchema>();
    TabletColumn variant_col2;
    variant_col2.set_unique_id(1);
    variant_col2.set_name("test_variant");
    variant_col2.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);

    // Add sparse columns to schema2's variant column
    TabletColumn sparse_col3;
    sparse_col3.set_name("test_variant.sparse3");
    sparse_col3.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    sparse_col3.set_parent_unique_id(1);
    PathInData path3("test_variant.sparse3");
    sparse_col3.set_path_info(path3);

    TabletColumn sparse_col4;
    sparse_col4.set_name("test_variant.sparse4");
    sparse_col4.set_type(FieldType::OLAP_FIELD_TYPE_DOUBLE);
    sparse_col4.set_parent_unique_id(1);
    PathInData path4("test_variant.sparse4");
    sparse_col4.set_path_info(path4);

    schema2->append_column(variant_col2);
    schemas.push_back(schema2);

    // Create path_set that contains some but not all sparse column paths
    std::set<PathInData> path_set;
    path_set.insert(path1); // from common_schema
    path_set.insert(path3); // from schema2

    // Test update_least_sparse_column
    // This should cover:
    // 1. schema->field_index(variant_col_unique_id) == -1 branch (via schema1)
    // 3. path_set.find(*col->path_info_ptr()) == path_set.end() branch (via sparse_col4)
    Status st = variant_util::update_least_common_schema(schemas, common_schema, 1, &path_set);
    EXPECT_TRUE(st.ok());
}

TEST_F(SchemaUtilTest, TestGetCompactionSchema) {
    // Create test rowsets
    std::vector<RowsetSharedPtr> rowsets;
    RowsetMetaSharedPtr rowset_meta = std::make_shared<RowsetMeta>();

    // Create schema for rowsets
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "v1_index", 1, "VARIANT",
                     "v1", IndexType::INVERTED);

    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);

    // Add path statistics
    std::unordered_map<int32_t, variant_util::PathToNoneNullValues> path_stats;
    path_stats[1] = {{"v1.a", 1000}, {"v1.b", 800}, {"v1.c", 500}, {"v1.d", 300}, {"v1.e", 200}};

    // Mock rowset behavior
    //    BetaRowset rowset1(schema, rowset_meta, "");
    //    BetaRowset rowset2(schema, rowset_meta, "");
    auto rowset1 = std::make_shared<BetaRowset>(schema, rowset_meta, "");
    auto rowset2 = std::make_shared<BetaRowset>(schema, rowset_meta, "");
    rowsets.push_back(rowset1);
    rowsets.push_back(rowset2);

    auto target_schema = std::make_shared<TabletSchema>();
    target_schema->init_from_pb(schema_pb);

    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            rowsets, target_schema);
    EXPECT_TRUE(status.ok());

    // Check that paths were properly distributed between subcolumns and sparse columns
    const auto& variant_col = target_schema->column_by_uid(1);
    // this is not work!!!
    EXPECT_EQ(variant_col.get_sub_columns().size(), 0);
}

TEST_F(SchemaUtilTest, get_extended_compaction_schema_all_sparse_column) {
    // A V2 column with count 0 gets its root and its sparse column(s) in the compaction schema.
    struct Case {
        int32_t sparse_hash_shard_count;
        std::vector<std::string> expected_names;
    };
    const std::vector<Case> cases {
            {.sparse_hash_shard_count = 0, .expected_names = {"v1", "v1." + SPARSE_COLUMN_PATH}},
            {.sparse_hash_shard_count = 2,
             .expected_names = {"v1", "v1." + SPARSE_COLUMN_PATH + ".b0",
                                "v1." + SPARSE_COLUMN_PATH + ".b1"}},
    };
    for (const auto& test_case : cases) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "v1_index", 1,
                         "VARIANT", "v1", IndexType::INVERTED);
        schema_pb.mutable_column(0)->set_variant_max_subcolumns_count(0);
        schema_pb.mutable_column(0)->set_variant_serialize_type(
                VariantSerializeTypePB::VARIANT_SERIALIZE_V2);
        schema_pb.mutable_column(0)->set_variant_sparse_hash_shard_count(
                test_case.sparse_hash_shard_count);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(schema_pb);
        RowsetMetaSharedPtr rowset_meta = std::make_shared<RowsetMeta>();
        std::vector<RowsetSharedPtr> rowsets {
                std::make_shared<BetaRowset>(schema, rowset_meta, "")};

        auto target_schema = std::make_shared<TabletSchema>();
        target_schema->init_from_pb(schema_pb);
        auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
                rowsets, target_schema);
        ASSERT_TRUE(status.ok()) << status.to_string();

        std::vector<std::string> names;
        for (const auto& column : target_schema->columns()) {
            names.push_back(column->name());
        }
        EXPECT_EQ(names, test_case.expected_names);
    }
}

TEST_F(SchemaUtilTest,
       get_extended_compaction_schema_nested_group_ignores_existing_extracted_subcolumns) {
    TabletColumn variant;
    variant.set_unique_id(1);
    variant.set_name("v1");
    variant.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
    variant.set_is_nullable(true);
    variant.set_variant_enable_nested_group(true);
    variant.set_variant_max_subcolumns_count(0);

    TabletColumn typed_subcolumn;
    typed_subcolumn.set_unique_id(-1);
    typed_subcolumn.set_name("v1.owner");
    typed_subcolumn.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    typed_subcolumn.set_is_nullable(true);
    typed_subcolumn.set_parent_unique_id(1);
    typed_subcolumn.set_path_info(PathInData("v1.owner", true));

    TabletSchemaSPtr target_schema = std::make_shared<TabletSchema>();
    target_schema->append_column(variant);
    target_schema->append_column(typed_subcolumn);
    append_inverted_index_for_path(target_schema, 30000, "v1_owner_idx", 1, "v1.owner");

    auto source_indexes = target_schema->inverted_indexs(typed_subcolumn);
    ASSERT_EQ(source_indexes.size(), 1);
    EXPECT_EQ(source_indexes[0]->index_name(), "v1_owner_idx");

    std::vector<RowsetSharedPtr> rowsets;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            rowsets, target_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    // get_extended_compaction_schema rebuilds from the base columns. Real compaction targets do
    // not carry pre-existing extracted columns, so NG compaction must rely on rowset metadata for
    // regular paths and on get_compaction_typed_columns() for typed paths.
    EXPECT_EQ(target_schema->num_columns(), 1);
    const PathInData typed_path("v1.owner", true);
    EXPECT_EQ(target_schema->field_index(typed_path), -1);

    const auto* path_set_info = target_schema->try_path_set_info(1);
    ASSERT_NE(path_set_info, nullptr);
    EXPECT_FALSE(path_set_info->typed_path_set.contains("owner"));
}

TEST_F(SchemaUtilTest, TestGetSortedSubcolumns) {
    // Create test subcolumns
    ColumnVariant::Subcolumns subcolumns;
    auto obj = VariantUtil::construct_dst_varint_column();

    auto sorted = variant_util::get_sorted_subcolumns(obj->get_subcolumns());
    std::vector<std::string> expected_paths = {"", "v.b", "v.b.d", "v.c.d", "v.e", "v.f"};
    EXPECT_EQ(sorted.size(), 6);
    int i = 0;
    for (auto iter = sorted.begin(); iter != sorted.end(); ++iter) {
        EXPECT_EQ(iter.operator*()->path.get_path(), expected_paths[i++]);
    }
}

TEST_F(SchemaUtilTest, TestCreateSparseColumn) {
    TabletColumn variant;
    variant.set_name("test_variant");
    variant.set_unique_id(42);
    variant.set_aggregation_method(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_GENERIC);

    auto sparse_column = variant_util::create_sparse_column(variant);

    EXPECT_EQ(sparse_column.name(), "test_variant." + SPARSE_COLUMN_PATH);
    EXPECT_EQ(sparse_column.type(), FieldType::OLAP_FIELD_TYPE_MAP);
    EXPECT_EQ(sparse_column.aggregation(), FieldAggregationMethod::OLAP_FIELD_AGGREGATION_GENERIC);
    EXPECT_EQ(sparse_column.parent_unique_id(), 42);
    EXPECT_EQ(sparse_column.path_info_ptr()->get_path(), "test_variant." + SPARSE_COLUMN_PATH);

    // Check map value columns
    EXPECT_EQ(sparse_column.get_sub_column(0).type(), FieldType::OLAP_FIELD_TYPE_STRING);
    EXPECT_EQ(sparse_column.get_sub_column(1).type(), FieldType::OLAP_FIELD_TYPE_STRING);
}

TEST_F(SchemaUtilTest, TestParseVariantColumnsEdgeCases) {
    Block block;

    // Test parsing from string to variant
    auto variant_type = std::make_shared<DataTypeVariant>(10, false);
    auto variant_column = ColumnVariant::create(10, false);
    auto root_column = ColumnString::create();

    // Add some test JSON data
    root_column->insert(Field::create_field<PrimitiveType::TYPE_STRING>("{'a': 1, 'b': 'test'}"));
    root_column->insert(Field::create_field<PrimitiveType::TYPE_STRING>("{'a': 2, 'c': [1,2,3]}"));
    root_column->insert(Field::create_field<PrimitiveType::TYPE_STRING>("{'a': 3, 'd': {'x': 1}}"));

    variant_column->create_root(std::make_shared<DataTypeString>(), root_column->get_ptr());
    block.insert({variant_column->get_ptr(), variant_type, "variant_col"});

    std::vector<uint32_t> variant_pos {0};
    ParseConfig config;

    std::vector<ParseConfig> configs {config};
    auto status = variant_util::parse_and_materialize_variant_columns(block, variant_pos, configs);
    EXPECT_TRUE(status.ok());

    // Test parsing from JSONB to variant
    auto jsonb_type = std::make_shared<DataTypeJsonb>();
    auto jsonb_column = make_jsonb_column({R"({"x":1})"});

    auto variant_column2 = ColumnVariant::create(10, false);
    variant_column2->create_root(jsonb_type, jsonb_column->get_ptr());

    Block block2;
    block2.insert({variant_column2->get_ptr(), variant_type, "variant_col2"});

    status = variant_util::parse_and_materialize_variant_columns(block2, {0}, configs);
    EXPECT_TRUE(status.ok());

    // Test parsing already parsed variant
    auto variant_column3 = ColumnVariant::create(10, false);
    variant_column3->finalize();

    Block block3;
    block3.insert({variant_column3->get_ptr(), variant_type, "variant_col3"});

    status = variant_util::parse_and_materialize_variant_columns(block3, {0}, configs);
    EXPECT_TRUE(status.ok());
}

TEST_F(SchemaUtilTest, TestParseJsonbRootVariantMaterializesDocument) {
    auto variant_type = std::make_shared<DataTypeVariant>(10, false);
    auto jsonb_type = std::make_shared<DataTypeJsonb>();
    auto jsonb_column = make_jsonb_column(
            {R"({"ok":"abc","msg":"he said \"hi\"","path":"C:\\tmp","nested":{"x":1},"arr":[1,2]})"});

    auto variant_column = ColumnVariant::create(10, false);
    variant_column->create_root(jsonb_type, jsonb_column->get_ptr());

    Block block;
    block.insert({variant_column->get_ptr(), variant_type, "variant_col"});

    ParseConfig config;
    auto status = variant_util::parse_and_materialize_variant_columns(block, {0}, {config});
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto& result = assert_cast<const ColumnVariant&>(*block.get_by_position(0).column);
    EXPECT_FALSE(result.is_scalar_variant());
    expect_variant_string_subcolumn(result, "ok", "abc");
    expect_variant_string_subcolumn(result, "msg", R"(he said "hi")");
    expect_variant_string_subcolumn(result, "path", R"(C:\tmp)");

    FieldWithDataType nested_x;
    const auto* nested_x_subcolumn = result.get_subcolumn(PathInData("nested.x"));
    ASSERT_NE(nested_x_subcolumn, nullptr);
    nested_x_subcolumn->get(0, nested_x);
    expect_variant_int_field(nested_x.field, 1);

    FieldWithDataType arr;
    const auto* arr_subcolumn = result.get_subcolumn(PathInData("arr"));
    ASSERT_NE(arr_subcolumn, nullptr);
    arr_subcolumn->get(0, arr);
    ASSERT_EQ(arr.field.get_type(), PrimitiveType::TYPE_ARRAY);
    const auto& arr_value = arr.field.get<PrimitiveType::TYPE_ARRAY>();
    ASSERT_EQ(arr_value.size(), 2);
    expect_variant_int_field(arr_value[0], 1);
    expect_variant_int_field(arr_value[1], 2);
}

TEST_F(SchemaUtilTest, TestParseVariantColumnsWithNulls) {
    Block block;

    // Create a nullable variant column
    auto variant_type = make_nullable(std::make_shared<DataTypeVariant>(10, false));
    auto string_type = make_nullable(std::make_shared<DataTypeString>());

    auto string_column = ColumnString::create();
    string_column->insert(Field::create_field<PrimitiveType::TYPE_STRING>("{'a': 1}"));
    auto nullable_string = make_nullable(string_column->get_ptr());

    auto variant_column = ColumnVariant::create(10, false);
    variant_column->create_root(string_type, nullable_string->assert_mutable());
    auto nullable_variant = make_nullable(variant_column->get_ptr());

    block.insert({nullable_variant, variant_type, "nullable_variant"});

    std::vector<uint32_t> variant_pos {0};
    ParseConfig config;

    std::vector<ParseConfig> configs {config};
    auto status = variant_util::parse_and_materialize_variant_columns(block, variant_pos, configs);
    EXPECT_TRUE(status.ok());

    const auto& result_column = block.get_by_position(0).column;
    EXPECT_TRUE(result_column->is_nullable());
}

TEST_F(SchemaUtilTest, get_compaction_typed_columns) {
    TabletColumn variant;
    variant.set_unique_id(10);
    variant.set_variant_max_subcolumns_count(3);

    TabletColumn subcolumn;
    subcolumn.set_name("profile.id.*");
    subcolumn.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    variant.add_sub_column(subcolumn);

    TabletColumn subcolumn2;
    subcolumn2.set_name("profile.name.?");
    subcolumn2.set_type(FieldType::OLAP_FIELD_TYPE_STRING);
    variant.add_sub_column(subcolumn2);

    TabletSchemaSPtr schema = std::make_shared<TabletSchema>();
    schema->append_column(variant);

    std::unordered_set<std::string> typed_paths;
    typed_paths.insert("profile.id.name");
    TabletSchemaSPtr output_schema = std::make_shared<TabletSchema>();
    TabletColumnPtr parent_column = std::make_shared<TabletColumn>(variant);
    TabletSchema::PathsSetInfo paths_set_info;
    EXPECT_TRUE(variant_util::VariantCompactionUtil::get_compaction_typed_columns(
                        schema, typed_paths, parent_column, output_schema, paths_set_info)
                        .ok());
    EXPECT_EQ(output_schema->num_columns(), 1);
    EXPECT_EQ(output_schema->column(0).type(), FieldType::OLAP_FIELD_TYPE_INT);
    EXPECT_EQ(paths_set_info.typed_path_set.size(), 1);

    typed_paths.insert("abc");
    EXPECT_FALSE(variant_util::VariantCompactionUtil::get_compaction_typed_columns(
                         schema, typed_paths, parent_column, output_schema, paths_set_info)
                         .ok());
}

TEST_F(SchemaUtilTest, get_compaction_nested_columns) {
    TabletColumn variant;
    variant.set_unique_id(20);
    variant.set_variant_max_subcolumns_count(3);

    TabletSchemaSPtr schema = std::make_shared<TabletSchema>();
    schema->append_column(variant);

    std::unordered_set<PathInData, PathInData::Hash> nested_paths;
    PathInData path1("profile.address");
    PathInData path2("profile.phone");
    nested_paths.insert(path1);
    nested_paths.insert(path2);

    TabletSchemaSPtr output_schema = std::make_shared<TabletSchema>();
    TabletSchema::PathsSetInfo paths_set_info;

    doris::variant_util::PathToDataTypes path_to_data_types;
    path_to_data_types[path1] = {std::make_shared<DataTypeInt32>(),
                                 std::make_shared<DataTypeString>()};
    path_to_data_types[path2] = {std::make_shared<DataTypeString>(),
                                 std::make_shared<DataTypeString>()};
    TabletColumnPtr parent_column = std::make_shared<TabletColumn>(variant);

    Status st = variant_util::VariantCompactionUtil::get_compaction_nested_columns(
            nested_paths, path_to_data_types, parent_column, output_schema, paths_set_info);

    EXPECT_TRUE(st.ok());
    EXPECT_EQ(output_schema->num_columns(), 2);
    for (const auto& column : output_schema->columns()) {
        // std::cout << "column name: " << column->name() << " type: " << (int)column->type() << std::endl;
        if (column->name().ends_with("address")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_JSONB);
        } else if (column->name().ends_with("phone")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_STRING);
        }
    }

    std::unordered_set<PathInData, PathInData::Hash> bad_nested_paths;
    bad_nested_paths.insert(PathInData("not_exist"));
    TabletSchemaSPtr bad_output_schema = std::make_shared<TabletSchema>();
    TabletSchema::PathsSetInfo bad_paths_set_info;
    Status st2 = variant_util::VariantCompactionUtil::get_compaction_nested_columns(
            bad_nested_paths, path_to_data_types, parent_column, bad_output_schema,
            bad_paths_set_info);
    EXPECT_FALSE(st2.ok());
}

TEST_F(SchemaUtilTest, get_compaction_subcolumns_from_subpaths) {
    TabletColumn variant;
    variant.set_name("v1");
    variant.set_unique_id(30);
    variant.set_variant_max_subcolumns_count(3);
    variant.set_aggregation_method(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE);
    variant.set_variant_max_sparse_column_statistics_size(10000);
    TabletSchemaSPtr schema = std::make_shared<TabletSchema>();
    schema->append_column(variant);

    TabletColumnPtr parent_column = std::make_shared<TabletColumn>(variant);

    TabletSchema::PathsSetInfo paths_set_info;
    paths_set_info.sub_path_set.insert("");
    paths_set_info.sub_path_set.insert("a");
    paths_set_info.sub_path_set.insert("b");
    doris::variant_util::PathToDataTypes path_to_data_types;
    std::unordered_set<std::string> sparse_paths;
    TabletSchemaSPtr output_schema = std::make_shared<TabletSchema>();

    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 3);
    bool found_empty_key = false;
    for (const auto& column : output_schema->columns()) {
        if (column->name() == "v1.") {
            found_empty_key = true;
            const auto relative_path = column->path_info_ptr()->copy_pop_front();
            EXPECT_FALSE(relative_path.empty());
            EXPECT_TRUE(relative_path.get_path().empty());
            ASSERT_EQ(relative_path.get_parts().size(), 1);
            EXPECT_TRUE(relative_path.get_parts()[0].key.empty());
        }
        EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
    }
    EXPECT_TRUE(found_empty_key);

    output_schema = std::make_shared<TabletSchema>();
    path_to_data_types.clear();
    path_to_data_types[PathInData("a")] = {std::make_shared<DataTypeInt32>()};
    path_to_data_types[PathInData("b")] = {std::make_shared<DataTypeString>()};
    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 3);
    bool found_int = false, found_str = false;
    found_empty_key = false;
    for (const auto& column : output_schema->columns()) {
        if (column->name() == "v1.") {
            found_empty_key = true;
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
        } else if (column->name().ends_with("a")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_INT);
            found_int = true;
        } else if (column->name().ends_with("b")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_STRING);
            found_str = true;
        }
    }
    EXPECT_TRUE(found_empty_key && found_int && found_str);

    output_schema = std::make_shared<TabletSchema>();
    sparse_paths.insert("a");
    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 3);
    for (const auto& column : output_schema->columns()) {
        if (column->name() == "v1." || column->name().ends_with("a")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
        } else if (column->name().ends_with("b")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_STRING);
        }
    }

    output_schema = std::make_shared<TabletSchema>();
    sparse_paths.clear();

    for (int i = 0; i < variant.variant_max_sparse_column_statistics_size() + 1; ++i) {
        sparse_paths.insert("dummy" + std::to_string(i));
    }
    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 3);
    for (const auto& column : output_schema->columns()) {
        EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
    }
}

TEST_F(SchemaUtilTest, get_compaction_subcolumns_advanced) {
    TabletColumn variant;
    variant.set_unique_id(30);
    variant.set_variant_max_subcolumns_count(3);
    variant.set_aggregation_method(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE);
    variant.set_variant_enable_typed_paths_to_sparse(true);
    variant.set_variant_max_sparse_column_statistics_size(10000);
    TabletColumn subcolumn;
    subcolumn.set_name("c");
    subcolumn.set_type(FieldType::OLAP_FIELD_TYPE_DATEV2);
    variant.add_sub_column(subcolumn);
    TabletColumn subcolumn2;
    subcolumn2.set_name("d");
    subcolumn2.set_type(FieldType::OLAP_FIELD_TYPE_DATEV2);
    variant.add_sub_column(subcolumn2);

    TabletSchemaSPtr schema = std::make_shared<TabletSchema>();
    schema->append_column(variant);

    TabletColumnPtr parent_column = std::make_shared<TabletColumn>(variant);

    TabletSchema::PathsSetInfo paths_set_info;
    paths_set_info.sub_path_set.insert("a");
    paths_set_info.sub_path_set.insert("b");
    paths_set_info.sub_path_set.insert("c");
    paths_set_info.sub_path_set.insert("d");
    doris::variant_util::PathToDataTypes path_to_data_types;
    std::unordered_set<std::string> sparse_paths;
    TabletSchemaSPtr output_schema = std::make_shared<TabletSchema>();

    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 4);
    for (const auto& column : output_schema->columns()) {
        if (column->name().ends_with("a") || column->name().ends_with("b")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
        } else if (column->name().ends_with("c") || column->name().ends_with("d")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_DATEV2);
        }
    }

    output_schema = std::make_shared<TabletSchema>();
    path_to_data_types.clear();
    path_to_data_types[PathInData("a")] = {std::make_shared<DataTypeInt32>()};
    path_to_data_types[PathInData("b")] = {std::make_shared<DataTypeString>()};
    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 4);
    bool found_int = false, found_str = false;
    for (const auto& column : output_schema->columns()) {
        if (column->name().ends_with("a")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_INT);
            found_int = true;
        } else if (column->name().ends_with("b")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_STRING);
            found_str = true;
        } else if (column->name().ends_with("c") || column->name().ends_with("d")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_DATEV2);
        }
    }
    EXPECT_TRUE(found_int && found_str);

    output_schema = std::make_shared<TabletSchema>();
    sparse_paths.insert("a");
    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 4);
    for (const auto& column : output_schema->columns()) {
        if (column->name().ends_with("a")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
        } else if (column->name().ends_with("b")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_STRING);
        } else if (column->name().ends_with("c") || column->name().ends_with("d")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_DATEV2);
        }
    }

    output_schema = std::make_shared<TabletSchema>();
    sparse_paths.clear();

    for (int i = 0; i < variant.variant_max_sparse_column_statistics_size() + 1; ++i) {
        sparse_paths.insert("dummy" + std::to_string(i));
    }
    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_subpaths(
            paths_set_info, parent_column, schema, path_to_data_types, sparse_paths, output_schema);
    EXPECT_EQ(output_schema->num_columns(), 4);
    for (const auto& column : output_schema->columns()) {
        if (column->name().ends_with("a") || column->name().ends_with("b")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
        } else if (column->name().ends_with("c") || column->name().ends_with("d")) {
            EXPECT_EQ(column->type(), FieldType::OLAP_FIELD_TYPE_DATEV2);
        }
    }
}

TEST_F(SchemaUtilTest, get_compaction_subcolumns_from_data_types) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);

    construct_column(schema_pb.add_column(), schema_pb.add_index(), 20000, "v_index_alpha", 1,
                     "VARIANT", "v1", IndexType::INVERTED);

    TabletSchemaSPtr target = std::make_shared<TabletSchema>();
    target->init_from_pb(schema_pb);

    TabletColumnPtr parent_column = target->columns().front();
    // Build path -> data types
    doris::variant_util::PathToDataTypes path_to_data_types;
    path_to_data_types[PathInData("a")] = {std::make_shared<DataTypeInt32>(),
                                           std::make_shared<DataTypeInt64>()};  // -> BIGINT
    path_to_data_types[PathInData("b")] = {std::make_shared<DataTypeString>()}; // -> STRING
    path_to_data_types[PathInData("typed", true)] = {std::make_shared<DataTypeString>()};
    path_to_data_types[PathInData("shared")] = {std::make_shared<DataTypeInt32>()};
    path_to_data_types[PathInData("")] = {std::make_shared<DataTypeString>()};
    path_to_data_types[PathInData()] = {std::make_shared<DataTypeString>()};

    TabletSchemaSPtr output_schema = std::make_shared<TabletSchema>();
    TabletSchema::PathsSetInfo paths_set_info;

    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_data_types(
            paths_set_info, parent_column, target, path_to_data_types, output_schema);

    EXPECT_EQ(output_schema->num_columns(), 4);
    bool found_a = false, found_b = false, found_typed = false, found_shared = false;
    int empty_key_column_count = 0;
    for (const auto& col : output_schema->columns()) {
        if (col->name() == "v1.a") {
            found_a = true;
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_BIGINT);
            EXPECT_EQ(col->parent_unique_id(), 1);
            EXPECT_EQ(col->path_info_ptr()->get_path(), "v1.a");
            EXPECT_FALSE(col->path_info_ptr()->get_is_typed());
        } else if (col->name() == "v1.b") {
            found_b = true;
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_STRING);
            EXPECT_EQ(col->parent_unique_id(), 1);
            EXPECT_EQ(col->path_info_ptr()->get_path(), "v1.b");
            EXPECT_FALSE(col->path_info_ptr()->get_is_typed());
        } else if (col->name() == "v1.typed") {
            found_typed = true;
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_STRING);
            EXPECT_EQ(col->parent_unique_id(), 1);
            EXPECT_EQ(col->path_info_ptr()->get_path(), "v1.typed");
            EXPECT_TRUE(col->path_info_ptr()->get_is_typed());
        } else if (col->name() == "v1.shared" && !col->path_info_ptr()->get_is_typed()) {
            found_shared = true;
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_INT);
            EXPECT_EQ(col->parent_unique_id(), 1);
            EXPECT_EQ(col->path_info_ptr()->get_path(), "v1.shared");
        } else if (col->name() == "v1.") {
            ++empty_key_column_count;
            EXPECT_EQ(col->type(), FieldType::OLAP_FIELD_TYPE_STRING);
            EXPECT_EQ(col->parent_unique_id(), 1);
            const auto relative_path = col->path_info_ptr()->copy_pop_front();
            EXPECT_FALSE(relative_path.empty());
            EXPECT_TRUE(relative_path.get_path().empty());
            ASSERT_EQ(relative_path.get_parts().size(), 1);
            EXPECT_TRUE(relative_path.get_parts()[0].key.empty());
        }
    }
    EXPECT_TRUE(found_a && found_b && found_shared);
    EXPECT_EQ(empty_key_column_count, 1);
    EXPECT_FALSE(found_typed);

    ASSERT_TRUE(paths_set_info.subcolumn_indexes.find("a") !=
                paths_set_info.subcolumn_indexes.end());
    ASSERT_TRUE(paths_set_info.subcolumn_indexes.find("b") !=
                paths_set_info.subcolumn_indexes.end());
    EXPECT_EQ(paths_set_info.subcolumn_indexes["a"].size(), 1);
    EXPECT_EQ(paths_set_info.subcolumn_indexes["b"].size(), 1);
    EXPECT_FALSE(paths_set_info.subcolumn_indexes.contains("typed"));
    ASSERT_TRUE(paths_set_info.subcolumn_indexes.contains("shared"));
    EXPECT_EQ(paths_set_info.subcolumn_indexes.at("shared").size(), 1);
    ASSERT_TRUE(paths_set_info.subcolumn_indexes.contains(""));
    EXPECT_EQ(paths_set_info.subcolumn_indexes.at("").size(), 1);
    EXPECT_FALSE(paths_set_info.typed_path_set.contains("typed"));
    EXPECT_TRUE(paths_set_info.sub_path_set.contains("a"));
    EXPECT_TRUE(paths_set_info.sub_path_set.contains("b"));
    EXPECT_TRUE(paths_set_info.sub_path_set.contains("shared"));
    EXPECT_FALSE(paths_set_info.sub_path_set.contains("typed"));
    EXPECT_TRUE(paths_set_info.sub_path_set.contains(""));
    EXPECT_FALSE(paths_set_info.sparse_path_set.contains(""));

    doris::variant_util::PathToDataTypes root_path_to_data_types;
    root_path_to_data_types[PathInData()] = {std::make_shared<DataTypeString>()};
    TabletSchemaSPtr root_output_schema = std::make_shared<TabletSchema>();
    TabletSchema::PathsSetInfo root_paths_set_info;

    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_data_types(
            root_paths_set_info, parent_column, target, root_path_to_data_types,
            root_output_schema);

    EXPECT_EQ(root_output_schema->num_columns(), 0);
    EXPECT_FALSE(root_paths_set_info.sparse_path_set.contains(""));
    EXPECT_FALSE(root_paths_set_info.sub_path_set.contains(""));

    TabletSchemaSPtr empty_key_output_schema = std::make_shared<TabletSchema>();
    TabletSchema::PathsSetInfo empty_key_paths_set_info;
    empty_key_paths_set_info.sub_path_set.insert("");

    variant_util::VariantCompactionUtil::get_compaction_subcolumns_from_data_types(
            empty_key_paths_set_info, parent_column, target, root_path_to_data_types,
            empty_key_output_schema);

    ASSERT_EQ(empty_key_output_schema->num_columns(), 1);
    const auto& empty_key_column = empty_key_output_schema->column(0);
    EXPECT_EQ(empty_key_column.name(), "v1.");
    EXPECT_EQ(empty_key_column.type(), FieldType::OLAP_FIELD_TYPE_VARIANT);
    EXPECT_EQ(empty_key_column.parent_unique_id(), 1);
    const auto relative_path = empty_key_column.path_info_ptr()->copy_pop_front();
    EXPECT_FALSE(relative_path.empty());
    EXPECT_TRUE(relative_path.get_path().empty());
    ASSERT_EQ(relative_path.get_parts().size(), 1);
    EXPECT_TRUE(relative_path.get_parts()[0].key.empty());
}

TEST_F(SchemaUtilTest, has_different_structure_in_same_path_indirect) {
    // Test case 1: Same structure and same length - should not detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", false).append("b", false).append("c", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a", false).append("b", false).append("c", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 2: Different keys at same position - should not detect ambiguity (different keys)
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", false).append("b", false).append("c", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a", false).append("d", false).append("c", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 3: Same keys but different nested structure - should detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", false).append("b", true);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a", false).append("b", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_FALSE(status.ok());
        EXPECT_TRUE(status.to_string().find("Ambiguous paths") != std::string::npos);
    }

    // Test case 4: Same keys but different anonymous array levels - should detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", true).append("b", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a", false).append("b", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_FALSE(status.ok());
        EXPECT_TRUE(status.to_string().find("Ambiguous paths") != std::string::npos);
    }

    // Test case 5: Same keys but different nested and anonymous levels - should detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", true).append("b", true);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a", false).append("b", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_FALSE(status.ok());
        EXPECT_TRUE(status.to_string().find("Ambiguous paths") != std::string::npos);
    }

    // Test case 6: Different lengths - should not detect ambiguity (new behavior: only check same length paths)
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", false).append("b", false).append("c", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a", false).append("b", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 7: Different lengths with structure difference - should not detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", false).append("b", true).append("c", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a", false).append("b", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 8: Complex nested structure difference with same length - should detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("user", false).append("address", true).append("street", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("user", false).append("address", false).append("street", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_FALSE(status.ok());
        EXPECT_TRUE(status.to_string().find("Ambiguous paths") != std::string::npos);
    }

    // Test case 9: Multiple paths with different lengths - should not detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("config", false).append("database", false).append("host", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("config", false).append("database", false);
        paths.emplace_back(builder2.build());

        PathInDataBuilder builder3;
        builder3.append("config", false);
        paths.emplace_back(builder3.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 10: Empty paths - should not detect ambiguity
    {
        PathsInData paths;
        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 11: Single path - should not detect ambiguity
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("single", false).append("path", false);
        paths.emplace_back(builder1.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 12: we have path like '{"a.b": "UPPER CASE", "a.c": "lower case", "a" : {"b" : 123}, "a" : {"c" : 456}}'
    {
        PathsInData paths;
        PathInDataBuilder builder1;
        builder1.append("a", false).append("b", false);
        paths.emplace_back(builder1.build());

        PathInDataBuilder builder2;
        builder2.append("a.b", false);
        paths.emplace_back(builder2.build());

        auto status = variant_util::check_variant_has_no_ambiguous_paths(paths);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }
}

TEST_F(SchemaUtilTest, RejectsAmbiguousPathAfterRepeatedDottedAndNestedKeys) {
    PathsInData paths(1024, PathInDataBuilder().append("a.b", false).build());
    paths.emplace_back(PathInDataBuilder().append("a", false).append("b", false).build());
    ASSERT_TRUE(variant_util::check_variant_has_no_ambiguous_paths(paths).ok());

    paths.emplace_back(PathInDataBuilder().append("a", true).append("b", false).build());
    EXPECT_TRUE(variant_util::check_variant_has_no_ambiguous_paths(paths)
                        .is<ErrorCode::DATA_QUALITY_ERROR>());
}

// Test check_path_conflicts_with_existing function indirectly through update_least_common_schema
TEST_F(SchemaUtilTest, check_path_conflicts_with_existing) {
    // Test case 1: No conflicts - should succeed
    {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);

        // Create a variant column
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1,
                         "VARIANT", "v1", IndexType::INVERTED);

        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);
        std::vector<TabletColumn> subcolumns;

        // Add subcolumns with different paths
        construct_subcolumn(tablet_schema, FieldType::OLAP_FIELD_TYPE_STRING, 1, "v1.name",
                            &subcolumns);
        construct_subcolumn(tablet_schema, FieldType::OLAP_FIELD_TYPE_INT, 1, "v1.age",
                            &subcolumns);

        std::vector<TabletSchemaSPtr> schemas = {tablet_schema};
        TabletSchemaSPtr output_schema;

        auto status = variant_util::get_least_common_schema(schemas, nullptr, output_schema, false);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 2: Conflicts with same path but different structure - should fail
    {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);

        // Create a variant column
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1,
                         "VARIANT", "v1", IndexType::INVERTED);

        TabletSchemaSPtr tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        // Add subcolumns with same path but different structure
        // This would require creating paths with different nested structure
        // For now, we'll test the basic functionality

        std::vector<TabletSchemaSPtr> schemas = {tablet_schema};
        TabletSchemaSPtr output_schema;

        auto status = variant_util::get_least_common_schema(schemas, nullptr, output_schema, false);
        // This should succeed since we don't have conflicting paths in this simple case
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    // Test case 3: Multiple schemas with conflicting paths - should fail
    {
        // Create first schema
        TabletSchemaPB schema_pb1;
        schema_pb1.set_keys_type(KeysType::DUP_KEYS);
        construct_column(schema_pb1.add_column(), schema_pb1.add_index(), 10001, "v1_index", 1,
                         "VARIANT", "v1", IndexType::INVERTED);

        TabletSchemaSPtr tablet_schema1 = std::make_shared<TabletSchema>();
        tablet_schema1->init_from_pb(schema_pb1);
        std::vector<TabletColumn> subcolumns;
        construct_subcolumn(tablet_schema1, FieldType::OLAP_FIELD_TYPE_STRING, 1, "v1.address",
                            &subcolumns);

        // Create second schema with same path but different structure
        TabletSchemaPB schema_pb2;
        schema_pb2.set_keys_type(KeysType::DUP_KEYS);
        construct_column(schema_pb2.add_column(), schema_pb2.add_index(), 10001, "v1_index", 1,
                         "VARIANT", "v1", IndexType::INVERTED);

        TabletSchemaSPtr tablet_schema2 = std::make_shared<TabletSchema>();
        tablet_schema2->init_from_pb(schema_pb2);
        std::vector<TabletColumn> subcolumns2;
        construct_subcolumn(tablet_schema2, FieldType::OLAP_FIELD_TYPE_INT, 1, "v1.address",
                            &subcolumns2);

        std::vector<TabletSchemaSPtr> schemas = {tablet_schema1, tablet_schema2};
        TabletSchemaSPtr output_schema;

        auto status = variant_util::get_least_common_schema(schemas, nullptr, output_schema, false);
        // This should succeed since the paths are the same and we're just checking for structure conflicts
        EXPECT_TRUE(status.ok()) << status.to_string();
    }
}

TEST_F(SchemaUtilTest, parse_and_materialize_variant_columns_ambiguous_paths) {
    using namespace doris;
    // Prepare the string column with two rows
    auto string_col = ColumnString::create();
    string_col->insert(doris::Field::create_field<TYPE_STRING>(
            String("{\"nested\": [{\"a\": 2.5, \"b\": \"123.1\"}]}")));
    string_col->insert(doris::Field::create_field<TYPE_STRING>(
            String("{\"nested\": {\"a\": 2.5, \"b\": \"123.1\"}}")));
    auto string_type = std::make_shared<DataTypeString>();

    // Prepare the variant column with the string column as root
    ColumnVariant::Subcolumns dynamic_subcolumns;
    dynamic_subcolumns.create_root(
            ColumnVariant::Subcolumn(std::move(string_col), string_type, true, true /*root*/));

    auto variant_col = ColumnVariant::create(0, false, std::move(dynamic_subcolumns));
    auto variant_type = std::make_shared<DataTypeVariant>();

    // Construct the block
    Block block;
    block.insert(ColumnWithTypeAndName(std::move(variant_col), variant_type, "v"));

    // The variant column is at index 0
    std::vector<uint32_t> variant_pos = {0};
    ParseConfig config;
    config.deprecated_enable_flatten_nested = true;

    // Should throw due to ambiguous paths
    Status st = variant_util::parse_and_materialize_variant_columns(block, variant_pos, {config});
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.to_string().find("Ambiguous paths") != std::string::npos);
}
