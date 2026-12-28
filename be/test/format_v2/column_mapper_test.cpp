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

#include "format_v2/column_mapper.h"

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "common/consts.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vin_predicate.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format_v2/column_mapper_nested.h"
#include "format_v2/expr/cast.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/parquet/native_schema_desc.h"
#include "format_v2/parquet/parquet_column_schema.h"
#include "format_v2/parquet/parquet_reader.h"
#include "format_v2/schema_projection.h"
#include "gen_cpp/Exprs_types.h"
#include "runtime/descriptors.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris::format {
namespace {

DataTypePtr i32() {
    return std::make_shared<DataTypeInt32>();
}

DataTypePtr i64() {
    return std::make_shared<DataTypeInt64>();
}

DataTypePtr f64() {
    return std::make_shared<DataTypeFloat64>();
}

DataTypePtr str() {
    return std::make_shared<DataTypeString>();
}

DataTypePtr varbinary() {
    return std::make_shared<DataTypeVarbinary>();
}

DataTypePtr timestamptz(uint32_t scale) {
    return std::make_shared<DataTypeTimeStampTz>(scale);
}

DataTypePtr u8() {
    return std::make_shared<DataTypeUInt8>();
}

DataTypePtr variant_v2() {
    return std::make_shared<DataTypeVariantV2>();
}

ColumnDefinition field_id_col(const std::string& name, int32_t field_id, DataTypePtr type,
                              int32_t local_id = -1) {
    ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_INT>(field_id);
    column.local_id = local_id;
    column.name = name;
    column.type = std::move(type);
    return column;
}

ColumnDefinition name_col(const std::string& name, DataTypePtr type, int32_t local_id = -1) {
    ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_STRING>(name);
    column.local_id = local_id;
    column.name = name;
    column.type = std::move(type);
    return column;
}

ColumnDefinition name_id_col(const std::string& name, const std::string& identifier,
                             DataTypePtr type, int32_t local_id = -1) {
    ColumnDefinition column = name_col(name, std::move(type), local_id);
    column.identifier = Field::create_field<TYPE_STRING>(identifier);
    return column;
}

ColumnDefinition position_col(const std::string& name, int32_t file_position, DataTypePtr type) {
    return field_id_col(name, file_position, std::move(type));
}

ColumnDefinition struct_col(const std::string& name, int32_t field_id,
                            std::vector<ColumnDefinition> children, int32_t local_id = -1) {
    DataTypes child_types;
    Strings child_names;
    child_types.reserve(children.size());
    child_names.reserve(children.size());
    for (const auto& child : children) {
        child_types.push_back(child.type);
        child_names.push_back(child.name);
    }
    auto column = field_id_col(
            name, field_id, std::make_shared<DataTypeStruct>(child_types, child_names), local_id);
    column.children = std::move(children);
    return column;
}

ColumnDefinition struct_name_col(const std::string& name, std::vector<ColumnDefinition> children,
                                 int32_t local_id = -1) {
    auto column = struct_col(name, -1, std::move(children), local_id);
    column.identifier = Field::create_field<TYPE_STRING>(name);
    return column;
}

ColumnDefinition array_col(const std::string& name, int32_t field_id, ColumnDefinition element,
                           int32_t local_id = -1) {
    auto column =
            field_id_col(name, field_id, std::make_shared<DataTypeArray>(element.type), local_id);
    column.children = {std::move(element)};
    return column;
}

ColumnDefinition map_col(const std::string& name, int32_t field_id,
                         std::vector<ColumnDefinition> children, const DataTypePtr& key_type,
                         const DataTypePtr& value_type, int32_t local_id = -1) {
    auto column = field_id_col(name, field_id, std::make_shared<DataTypeMap>(key_type, value_type),
                               local_id);
    column.children = std::move(children);
    return column;
}

void set_name_identifiers(ColumnDefinition* column, int32_t local_id) {
    DORIS_CHECK(column != nullptr);
    column->identifier = Field::create_field<TYPE_STRING>(column->name);
    column->local_id = local_id;
    for (size_t idx = 0; idx < column->children.size(); ++idx) {
        set_name_identifiers(&column->children[idx], static_cast<int32_t>(idx));
    }
}

std::vector<int32_t> projection_ids(const std::vector<LocalColumnIndex>& projections) {
    std::vector<int32_t> ids;
    ids.reserve(projections.size());
    for (const auto& projection : projections) {
        ids.push_back(projection.local_id());
    }
    return ids;
}

TEST(ColumnMapperDebugTest, CoversDebugStringEnumAndNestedBranches) {
    ColumnDefinition child = field_id_col("child", 2, str(), 3);
    child.name_mapping = {"legacy_child"};

    ColumnDefinition column = field_id_col(
            "root", 1,
            std::make_shared<DataTypeStruct>(DataTypes {child.type}, Strings {child.name}));
    column.name_mapping = {"legacy_root"};
    column.children = {child};
    column.default_expr = VExprContext::create_shared(VLiteral::create_shared(
            std::make_shared<DataTypeString>(), Field::create_field<TYPE_STRING>("fallback")));
    column.is_partition_key = true;

    const auto column_debug = column.debug_string();
    EXPECT_NE(column_debug.find("ColumnDefinition{name=root"), std::string::npos);
    EXPECT_NE(column_debug.find("name_mapping=[legacy_root]"), std::string::npos);
    EXPECT_NE(column_debug.find("children=[ColumnDefinition{name=child"), std::string::npos);
    EXPECT_NE(column_debug.find("has_default_expr=1"), std::string::npos);
    EXPECT_NE(column_debug.find("is_partition_key=1"), std::string::npos);

    LocalColumnIndex projection = LocalColumnIndex::partial_local(4);
    projection.children.push_back(LocalColumnIndex::local(7));
    EXPECT_NE(projection.debug_string().find("children=[LocalColumnIndex{index=7"),
              std::string::npos);

    const std::vector<TableColumnMappingMode> modes {TableColumnMappingMode::BY_FIELD_ID,
                                                     TableColumnMappingMode::BY_NAME,
                                                     TableColumnMappingMode::BY_INDEX};
    const std::vector<std::string> mode_names {"BY_FIELD_ID", "BY_NAME", "BY_INDEX"};
    for (size_t idx = 0; idx < modes.size(); ++idx) {
        TableColumnMapperOptions options {.mode = modes[idx]};
        EXPECT_NE(options.debug_string().find(mode_names[idx]), std::string::npos);
    }

    const std::vector<FilterConversionType> conversions {
            FilterConversionType::COPY_DIRECTLY, FilterConversionType::CAST_FILTER,
            FilterConversionType::READER_EXPRESSION, FilterConversionType::FINALIZE_ONLY,
            FilterConversionType::CONSTANT};
    const std::vector<std::string> conversion_names {
            "COPY_DIRECTLY", "CAST_FILTER", "READER_EXPRESSION", "FINALIZE_ONLY", "CONSTANT"};
    for (size_t idx = 0; idx < conversions.size(); ++idx) {
        ColumnMapping mapping;
        mapping.global_index = GlobalIndex(idx);
        mapping.table_column_name = "table_col";
        mapping.file_local_id = 8;
        mapping.constant_index = ConstantIndex(9);
        mapping.file_column_name = "file_col";
        mapping.original_file_type = str();
        mapping.original_file_children = {child};
        mapping.file_type = str();
        mapping.table_type = str();
        mapping.is_trivial = idx % 2 == 0;
        mapping.filter_conversion = conversions[idx];
        mapping.virtual_column_type = static_cast<TableVirtualColumnType>(
                idx % (TableVirtualColumnType::ICEBERG_ROW_POSITION + 1));
        mapping.default_expr = column.default_expr;

        ColumnMapping child_mapping;
        child_mapping.global_index = GlobalIndex(10 + idx);
        child_mapping.table_column_name = "child_col";
        child_mapping.file_column_name = "child_file";
        child_mapping.file_type = i32();
        child_mapping.table_type = i32();
        mapping.child_mappings.push_back(std::move(child_mapping));

        const auto debug = mapping.debug_string();
        EXPECT_NE(debug.find("file_local_id=8"), std::string::npos);
        EXPECT_NE(debug.find("constant_index=9"), std::string::npos);
        EXPECT_NE(debug.find(conversion_names[idx]), std::string::npos);
        EXPECT_NE(debug.find("child_mappings=[ColumnMapping{global_index="), std::string::npos);
        EXPECT_NE(debug.find("has_default_expr=1"), std::string::npos);
    }
}

TEST(ColumnMapperConstantTest, NullTypeIgnoresPresentPhysicalFieldsAndPartitionValues) {
    auto nested = std::make_shared<DataTypeUInt8>();
    nested->set_null_literal(true);
    const auto null_type = make_nullable(nested);
    auto column = field_id_col("u", 1, null_type);
    column.is_partition_key = true;
    for (const auto mode : {TableColumnMappingMode::BY_FIELD_ID, TableColumnMappingMode::BY_NAME,
                            TableColumnMappingMode::BY_INDEX}) {
        TableColumnMapper mapper({.mode = mode});
        const std::map<std::string, Field> partitions = {
                {"u", Field::create_field<TYPE_STRING>("must be ignored")}};
        ASSERT_TRUE(
                mapper.create_mapping({column}, partitions, {field_id_col("u", 1, str(), 0)}).ok());
        const auto& mapping = mapper.mappings().front();
        EXPECT_FALSE(mapping.file_local_id.has_value());
        EXPECT_TRUE(mapping.constant_index.has_value());
        EXPECT_EQ(mapping.filter_conversion, FilterConversionType::CONSTANT);
        const auto& literal = assert_cast<const VLiteral&>(*mapping.default_expr->root());
        EXPECT_TRUE((*literal.get_column_ptr())[0].is_null());
        FileScanRequest request;
        ASSERT_TRUE(mapper.create_scan_request({}, {column}, &request).ok());
        EXPECT_TRUE(request.predicate_columns.empty());
        EXPECT_TRUE(request.non_predicate_columns.empty());
    }
}

TEST(ColumnMapperCreateMappingTest, NullChildrenIgnorePhysicalValuesUnderStructArrayAndMap) {
    auto nested = std::make_shared<DataTypeUInt8>();
    nested->set_null_literal(true);
    const auto null_type = make_nullable(nested);
    const auto table_struct = struct_col("s", 1, {field_id_col("u", 2, null_type)});
    const auto file_struct = struct_col("s", 1, {field_id_col("u", 2, str(), 0)}, 0);
    const auto table_array = array_col("a", 3, field_id_col("element", 4, null_type));
    const auto file_array = array_col("a", 3, field_id_col("element", 4, str(), 0), 1);
    const auto table_map =
            map_col("m", 5, {field_id_col("key", 6, str()), field_id_col("value", 7, null_type)},
                    str(), null_type);
    const auto file_map =
            map_col("m", 5, {field_id_col("key", 6, str(), 0), field_id_col("value", 7, str(), 1)},
                    str(), str(), 2);
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct, table_array, table_map}, {},
                                      {file_struct, file_array, file_map})
                        .ok());
    for (size_t index = 0; index < 3; ++index) {
        const auto& mapping = mapper.mappings()[index];
        EXPECT_TRUE(mapping.file_local_id.has_value());
        EXPECT_FALSE(mapping.is_trivial);
        const auto& child = mapping.child_mappings[index == 2 ? 1 : 0];
        EXPECT_FALSE(child.file_local_id.has_value());
        EXPECT_EQ(child.filter_conversion, FilterConversionType::FINALIZE_ONLY);
        EXPECT_TRUE(child.table_type->is_null_literal());
    }
    FileScanRequest request;
    ASSERT_TRUE(
            mapper.create_scan_request({}, {table_struct, table_array, table_map}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 3);
    EXPECT_TRUE(request.non_predicate_columns[2].is_full());
}

TEST(ColumnMapperTest, ParquetRetainsIdlessComplexWrapperWithNestedFieldId) {
    auto table_child = field_id_col("a", 1, i32());
    auto table_struct = struct_col("s", 10, {table_child});
    auto file_child = field_id_col("legacy_a", 1, i32(), 0);
    auto file_struct = struct_name_col("s", {file_child}, 0);

    TableColumnMapper parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID,
                                      .allow_idless_complex_wrapper_projection = true});
    ASSERT_TRUE(parquet_mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    ASSERT_EQ(parquet_mapper.mappings().size(), 1);
    ASSERT_TRUE(parquet_mapper.mappings()[0].file_local_id.has_value());
    EXPECT_EQ(*parquet_mapper.mappings()[0].file_local_id, 0);
    ASSERT_EQ(parquet_mapper.mappings()[0].child_mappings.size(), 1);
    ASSERT_TRUE(parquet_mapper.mappings()[0].child_mappings[0].file_local_id.has_value());
    EXPECT_EQ(*parquet_mapper.mappings()[0].child_mappings[0].file_local_id, 0);

    TableColumnMapper orc_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(orc_mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    EXPECT_FALSE(orc_mapper.mappings()[0].file_local_id.has_value());
}

TEST(ColumnMapperTest, ParquetDescendantIdRetainsWrapperWithAuthoritativeEmptyMapping) {
    auto table_struct = struct_col("s", 10, {field_id_col("a", 2, i32())});
    table_struct.has_name_mapping = true;
    auto file_struct = struct_name_col("s", {field_id_col("a", 2, i32(), 0)}, 0);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID,
                              .allow_idless_complex_wrapper_projection = true});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    ASSERT_TRUE(mapper.mappings()[0].file_local_id.has_value());
    EXPECT_EQ(*mapper.mappings()[0].file_local_id, 0);
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].child_mappings[0].file_local_id.has_value());
}

TEST(ColumnMapperTest, ParquetRetainsRecursiveIdlessWrapperWithNestedFieldId) {
    auto table_inner = struct_col("inner", 20, {field_id_col("leaf", 30, i32())});
    auto table_outer = struct_col("outer", 10, {table_inner});
    auto file_inner = struct_name_col("inner", {field_id_col("leaf", 30, i32(), 0)}, 0);
    auto file_outer = struct_col("outer", 10, {file_inner}, 0);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID,
                              .allow_idless_complex_wrapper_projection = true});
    ASSERT_TRUE(mapper.create_mapping({table_outer}, {}, {file_outer}).ok());

    const auto& outer_mapping = mapper.mappings()[0];
    ASSERT_TRUE(outer_mapping.file_local_id.has_value());
    ASSERT_EQ(outer_mapping.child_mappings.size(), 1);
    const auto& inner_mapping = outer_mapping.child_mappings[0];
    ASSERT_TRUE(inner_mapping.file_local_id.has_value());
    ASSERT_EQ(inner_mapping.child_mappings.size(), 1);
    EXPECT_TRUE(inner_mapping.child_mappings[0].file_local_id.has_value());
}

TEST(ColumnMapperTest, MissingNestedChildRetainsTypedBinaryInitialDefault) {
    auto defaulted_child = field_id_col("data", 2, varbinary());
    defaulted_child.initial_default_value = "Ej5FZ+ibEtOkVkJmFBdAAA==";
    defaulted_child.initial_default_value_is_base64 = true;
    const std::string binary_value(
            "\x12\x3e\x45\x67\xe8\x9b\x12\xd3\xa4\x56\x42\x66\x14\x17\x40\x00", 16);
    const auto default_expr = VExprContext::create_shared(VLiteral::create_shared(
            defaulted_child.type, Field::create_field<TYPE_VARBINARY>(StringView(binary_value))));
    defaulted_child.default_expr = default_expr;
    auto table_struct = struct_col("s", 10, {field_id_col("a", 1, i32()), defaulted_child});
    auto file_struct = struct_col("s", 10, {field_id_col("a", 1, i32(), 0)}, 0);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 2);
    const auto& missing = mapper.mappings()[0].child_mappings[1];
    EXPECT_EQ(missing.default_expr, default_expr);
}

void expect_mapping(const ColumnMapping& mapping, size_t global_index,
                    const std::string& table_name, int32_t file_local_id,
                    const std::string& file_name, const DataTypePtr& file_type,
                    const DataTypePtr& table_type) {
    EXPECT_EQ(mapping.global_index, GlobalIndex(global_index));
    EXPECT_EQ(mapping.table_column_name, table_name);
    ASSERT_TRUE(mapping.file_local_id.has_value());
    EXPECT_EQ(*mapping.file_local_id, file_local_id);
    EXPECT_EQ(mapping.file_column_name, file_name);
    ASSERT_NE(mapping.file_type, nullptr);
    ASSERT_NE(mapping.table_type, nullptr);
    EXPECT_TRUE(mapping.file_type->equals(*file_type));
    EXPECT_TRUE(mapping.table_type->equals(*table_type));
}

void expect_constant(const TableColumnMapper& mapper, const ColumnMapping& mapping,
                     size_t global_index, const DataTypePtr& table_type) {
    EXPECT_FALSE(mapping.file_local_id.has_value());
    ASSERT_TRUE(mapping.constant_index.has_value());
    ASSERT_LT(mapping.constant_index->value(), mapper.constant_map().size());
    const auto& entry = mapper.constant_map().get(*mapping.constant_index);
    EXPECT_EQ(entry.global_index, GlobalIndex(global_index));
    EXPECT_TRUE(entry.type->equals(*table_type));
    EXPECT_EQ(entry.expr, mapping.default_expr);
}

void expect_missing(const ColumnMapping& mapping) {
    EXPECT_FALSE(mapping.file_local_id.has_value());
    EXPECT_FALSE(mapping.constant_index.has_value());
    EXPECT_EQ(mapping.virtual_column_type, TableVirtualColumnType::INVALID);
}

class TestFunctionExpr final : public VExpr {
public:
    TestFunctionExpr(std::string function_name, DataTypePtr data_type,
                     TExprNodeType::type node_type = TExprNodeType::FUNCTION_CALL,
                     TExprOpcode::type opcode = TExprOpcode::INVALID_OPCODE)
            : VExpr(std::move(data_type), node_type), _expr_name(std::move(function_name)) {
        _opcode = opcode;
        TFunctionName fn_name;
        fn_name.__set_function_name(_expr_name);
        _fn.__set_name(fn_name);
    }

    const std::string& expr_name() const override { return _expr_name; }

    Status clone_node(VExprSPtr* cloned_expr) const override {
        DORIS_CHECK(cloned_expr != nullptr);
        *cloned_expr =
                std::make_shared<TestFunctionExpr>(_expr_name, data_type(), node_type(), _opcode);
        return Status::OK();
    }

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t,
                               ColumnPtr&) const override {
        return Status::NotSupported("TestFunctionExpr is only used for ColumnMapper analysis");
    }

private:
    std::string _expr_name;
};

class ExecutableStructElementExpr final : public VExpr {
public:
    explicit ExecutableStructElementExpr(DataTypePtr child_type)
            : VExpr(std::move(child_type), TExprNodeType::FUNCTION_CALL) {
        TFunctionName fn_name;
        fn_name.__set_function_name(_expr_name);
        _fn.__set_name(fn_name);
    }

    const std::string& expr_name() const override { return _expr_name; }

    Status clone_node(VExprSPtr* cloned_expr) const override {
        DORIS_CHECK(cloned_expr != nullptr);
        *cloned_expr = std::make_shared<ExecutableStructElementExpr>(data_type());
        return Status::OK();
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        ColumnPtr struct_column;
        RETURN_IF_ERROR(
                get_child(0)->execute_column(context, block, selector, count, struct_column));
        const auto& input = assert_cast<const ColumnStruct&>(*struct_column);
        result_column = input.get_column_ptr(0);
        return Status::OK();
    }

private:
    const std::string _expr_name = "element_at";
};

VExprSPtr table_slot(int slot_id, int column_id, DataTypePtr type, const std::string& name) {
    return VSlotRef::create_shared(slot_id, column_id, -1, std::move(type), name);
}

VExprSPtr literal(DataTypePtr type, Field value) {
    return VLiteral::create_shared(std::move(type), std::move(value));
}

VExprSPtr struct_element(const VExprSPtr& parent, DataTypePtr child_type,
                         const std::string& child_name) {
    auto expr = std::make_shared<TestFunctionExpr>("struct_element", child_type);
    expr->add_child(parent);
    expr->add_child(literal(str(), Field::create_field<TYPE_STRING>(child_name)));
    return expr;
}

VExprSPtr element_at(const VExprSPtr& parent, DataTypePtr child_type,
                     const std::string& child_name) {
    auto expr = std::make_shared<TestFunctionExpr>("element_at", std::move(child_type));
    expr->add_child(parent);
    expr->add_child(literal(str(), Field::create_field<TYPE_STRING>(child_name)));
    return expr;
}

VExprSPtr executable_struct_element(const VExprSPtr& parent, DataTypePtr child_type,
                                    const std::string& child_name) {
    auto expr = std::make_shared<ExecutableStructElementExpr>(std::move(child_type));
    expr->add_child(parent);
    expr->add_child(literal(str(), Field::create_field<TYPE_STRING>(child_name)));
    return expr;
}

VExprSPtr executable_binary_predicate(TExprOpcode::type opcode, const VExprSPtr& left,
                                      const VExprSPtr& right) {
    const auto result_type = u8();
    TFunctionName fn_name;
    fn_name.__set_function_name(opcode == TExprOpcode::GT ? "gt" : "eq");
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({left->data_type()->to_thrift(), right->data_type()->to_thrift()});
    fn.__set_ret_type(result_type->to_thrift());
    fn.__set_has_var_args(false);

    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(result_type->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(false);

    auto expr = VectorizedFnCall::create_shared(node);
    expr->add_child(left);
    expr->add_child(right);
    return expr;
}

VExprSPtr array_element_at(const VExprSPtr& parent, DataTypePtr child_type, int64_t ordinal) {
    auto expr = std::make_shared<TestFunctionExpr>("element_at", std::move(child_type));
    expr->add_child(parent);
    expr->add_child(literal(i64(), Field::create_field<TYPE_BIGINT>(ordinal)));
    return expr;
}

VExprSPtr map_values(const VExprSPtr& parent, DataTypePtr value_type) {
    auto expr = std::make_shared<TestFunctionExpr>(
            "map_values", std::make_shared<DataTypeArray>(std::move(value_type)));
    expr->add_child(parent);
    return expr;
}

VExprSPtr map_keys(const VExprSPtr& parent, DataTypePtr key_type) {
    auto expr = std::make_shared<TestFunctionExpr>(
            "map_keys", std::make_shared<DataTypeArray>(std::move(key_type)));
    expr->add_child(parent);
    return expr;
}

VExprSPtr array_contains(const VExprSPtr& array, const VExprSPtr& value) {
    auto expr = std::make_shared<TestFunctionExpr>("array_contains", u8());
    expr->add_child(array);
    expr->add_child(value);
    return expr;
}

VExprSPtr like_expr(const VExprSPtr& left, const std::string& pattern) {
    auto expr = std::make_shared<TestFunctionExpr>("like", u8());
    expr->add_child(left);
    expr->add_child(literal(str(), Field::create_field<TYPE_STRING>(pattern)));
    return expr;
}

VExprSPtr int_gt(const VExprSPtr& left, int32_t value) {
    auto expr = std::make_shared<TestFunctionExpr>("gt", u8(), TExprNodeType::BINARY_PRED,
                                                   TExprOpcode::GT);
    expr->add_child(left);
    expr->add_child(literal(i32(), Field::create_field<TYPE_INT>(value)));
    return expr;
}

VExprSPtr binary_predicate(TExprOpcode::type opcode, const VExprSPtr& left,
                           const VExprSPtr& right) {
    auto expr = std::make_shared<TestFunctionExpr>("binary_predicate", u8(),
                                                   TExprNodeType::BINARY_PRED, opcode);
    expr->add_child(left);
    expr->add_child(right);
    return expr;
}

VExprSPtr null_predicate(const VExprSPtr& child, bool is_null) {
    // Preserve the nested child expression so filter-only access paths remain discoverable.
    auto expr =
            std::make_shared<TestFunctionExpr>(is_null ? "is_null_pred" : "is_not_null_pred", u8());
    expr->add_child(child);
    return expr;
}

VExprSPtr cast_expr(const VExprSPtr& child, DataTypePtr target_type) {
    auto expr = Cast::create_shared(std::move(target_type));
    expr->add_child(child);
    return expr;
}

class ColumnMapperCastTest : public testing::Test {
protected:
    void SetUp() override { state.set_enable_strict_cast(true); }

    Status prepare_open_execute(VExprContext* context, Block* block, int* result_column_id) {
        RETURN_IF_ERROR(context->prepare(&state, RowDescriptor()));
        RETURN_IF_ERROR(context->open(&state));
        return context->execute(block, result_column_id);
    }

    MockRuntimeState state;
};

class Int64ChildGreaterThanExpr final : public VExpr {
public:
    explicit Int64ChildGreaterThanExpr(int64_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL),
              _value(value) {}

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        ColumnPtr child_column;
        RETURN_IF_ERROR(
                get_child(0)->execute_column(context, block, selector, count, child_column));
        const auto& input = assert_cast<const ColumnInt64&>(*child_column);
        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            result_data[row] = input.get_element(row) > _value;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

    Status clone_node(VExprSPtr* cloned_expr) const override {
        DORIS_CHECK(cloned_expr != nullptr);
        *cloned_expr = std::make_shared<Int64ChildGreaterThanExpr>(_value);
        return Status::OK();
    }

private:
    const int64_t _value;
    const std::string _expr_name = "Int64ChildGreaterThanExpr";
};

class Int64BinaryPredicateExpr final : public VExpr {
public:
    explicit Int64BinaryPredicateExpr(TExprOpcode::type opcode)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED) {
        _opcode = opcode;
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        ColumnPtr left_column;
        RETURN_IF_ERROR(get_child(0)->execute_column(context, block, selector, count, left_column));
        ColumnPtr right_column;
        RETURN_IF_ERROR(
                get_child(1)->execute_column(context, block, selector, count, right_column));

        auto result = ColumnUInt8::create();
        auto& result_data = result->get_data();
        result_data.resize(count);
        for (size_t row = 0; row < count; ++row) {
            const auto left = left_column->get_int(row);
            const auto right = right_column->get_int(row);
            switch (_opcode) {
            case TExprOpcode::GT:
                result_data[row] = left > right;
                break;
            case TExprOpcode::LT:
                result_data[row] = left < right;
                break;
            default:
                return Status::InternalError("Unsupported test opcode {}", _opcode);
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }

    Status clone_node(VExprSPtr* cloned_expr) const override {
        DORIS_CHECK(cloned_expr != nullptr);
        *cloned_expr = std::make_shared<Int64BinaryPredicateExpr>(_opcode);
        return Status::OK();
    }

private:
    const std::string _expr_name = "Int64BinaryPredicateExpr";
};

VExprSPtr create_in_predicate(bool is_not_in = false) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_is_nullable(false);
    node.__set_num_children(0);
    TInPredicate in_predicate;
    in_predicate.__set_is_not_in(is_not_in);
    node.__set_in_predicate(in_predicate);
    return VInPredicate::create_shared(node);
}

// ----------------------------------------------------------------------
// L0 schema projection helper tests.
// These tests isolate LocalColumnIndex projection semantics before
// TableColumnMapper starts mutating ColumnMapping state.
// ----------------------------------------------------------------------

TEST(ColumnMapperSchemaProjectionTest, ProjectsStructByLocalIdAndKeepsFileOrder) {
    auto a = field_id_col("a", 101, i32(), 0);
    auto b = field_id_col("b", 102, str(), 1);
    auto root = struct_col("s", 100, {a, b}, 7);

    LocalColumnIndex projection = LocalColumnIndex::partial_local(7);
    projection.children.push_back(LocalColumnIndex::local(1));
    projection.children.push_back(LocalColumnIndex::local(0));

    ColumnDefinition projected;
    ASSERT_TRUE(project_column_definition(root, projection, &projected).ok());
    ASSERT_EQ(projected.children.size(), 2);
    EXPECT_EQ(projected.children[0].name, "a");
    EXPECT_EQ(projected.children[1].name, "b");

    const auto* projected_type =
            assert_cast<const DataTypeStruct*>(remove_nullable(projected.type).get());
    ASSERT_EQ(projected_type->get_elements().size(), 2);
    EXPECT_EQ(projected_type->get_element_name(0), "a");
    EXPECT_EQ(projected_type->get_element_name(1), "b");
}

TEST(ColumnMapperSchemaProjectionTest, ProjectsArrayElementStructLeaf) {
    auto a = field_id_col("a", 1, i32(), 0);
    auto b = field_id_col("b", 2, str(), 1);
    auto element = struct_col("element", 10, {a, b}, 0);
    auto array = array_col("items", 100, element, 5);

    LocalColumnIndex projection = LocalColumnIndex::partial_local(5);
    auto element_projection = LocalColumnIndex::partial_local(0);
    element_projection.children.push_back(LocalColumnIndex::local(1));
    projection.children.push_back(std::move(element_projection));

    ColumnDefinition projected;
    ASSERT_TRUE(project_column_definition(array, projection, &projected).ok());
    ASSERT_EQ(projected.children.size(), 1);
    ASSERT_EQ(projected.children[0].children.size(), 1);
    EXPECT_EQ(projected.children[0].children[0].name, "b");

    const auto* array_type =
            assert_cast<const DataTypeArray*>(remove_nullable(projected.type).get());
    const auto* element_type = assert_cast<const DataTypeStruct*>(
            remove_nullable(array_type->get_nested_type()).get());
    ASSERT_EQ(element_type->get_elements().size(), 1);
    EXPECT_EQ(element_type->get_element_name(0), "b");
}

TEST(ColumnMapperSchemaProjectionTest, ProjectsMapValueStructLeaf) {
    auto key = field_id_col("key", 1, str(), 0);
    auto value_a = field_id_col("a", 2, i32(), 0);
    auto value_b = field_id_col("b", 3, str(), 1);
    auto value_type =
            std::make_shared<DataTypeStruct>(DataTypes {i32(), str()}, Strings {"a", "b"});
    ColumnDefinition value = field_id_col("value", 4, value_type, 1);
    value.children = {value_a, value_b};
    auto map = map_col("m", 100, {key, value}, str(), value_type, 9);

    LocalColumnIndex projection = LocalColumnIndex::partial_local(9);
    projection.children.push_back(LocalColumnIndex::local(0));
    auto value_projection = LocalColumnIndex::partial_local(1);
    value_projection.children.push_back(LocalColumnIndex::local(1));
    projection.children.push_back(std::move(value_projection));

    ColumnDefinition projected;
    ASSERT_TRUE(project_column_definition(map, projection, &projected).ok());
    ASSERT_EQ(projected.children.size(), 2);
    EXPECT_EQ(projected.children[0].name, "key");
    EXPECT_TRUE(projected.children[0].children.empty());
    EXPECT_EQ(projected.children[1].name, "value");
    ASSERT_EQ(projected.children[1].children.size(), 1);
    EXPECT_EQ(projected.children[1].children[0].name, "b");

    const auto* map_type = assert_cast<const DataTypeMap*>(remove_nullable(projected.type).get());
    const auto* projected_value =
            assert_cast<const DataTypeStruct*>(remove_nullable(map_type->get_value_type()).get());
    ASSERT_EQ(projected_value->get_elements().size(), 1);
    EXPECT_EQ(projected_value->get_element_name(0), "b");
}

TEST(ColumnMapperSchemaProjectionTest, RejectsMapKeyOnlyProjection) {
    auto key = field_id_col("key", 1, str(), 0);
    auto value = field_id_col("value", 2, i32(), 1);
    auto map = map_col("m", 100, {key, value}, str(), i32(), 9);

    LocalColumnIndex projection = LocalColumnIndex::partial_local(9);
    projection.children.push_back(LocalColumnIndex::local(0));

    ColumnDefinition projected;
    const auto status = project_column_definition(map, projection, &projected);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("contains no value child"), std::string::npos);
}

TEST(ColumnMapperSchemaProjectionTest, RejectsInvalidProjectionChildIdWithFieldName) {
    auto root = struct_col("s", 100, {field_id_col("a", 101, i32(), 0)}, 7);

    LocalColumnIndex projection = LocalColumnIndex::partial_local(7);
    projection.children.push_back(LocalColumnIndex::local(99));

    ColumnDefinition projected;
    const auto status = project_column_definition(root, projection, &projected);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Invalid projection child id 99 for field s"),
              std::string::npos);
}

TEST(ColumnMapperSchemaProjectionTest, RejectsEmptyProjectionPathWithFieldName) {
    auto root = struct_col("s", 100, {field_id_col("a", 101, i32(), 0)}, 7);

    LocalColumnIndex projection = LocalColumnIndex::partial_local(7);
    projection.children.push_back(LocalColumnIndex::local(-1));

    ColumnDefinition projected;
    const auto status = project_column_definition(root, projection, &projected);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Empty projection path for field s"), std::string::npos);
}

TEST(ColumnMapperSchemaProjectionTest, RejectsInvalidChildProjectionForPrimitiveField) {
    auto root = field_id_col("i", 1, i32(), 7);
    LocalColumnIndex projection = LocalColumnIndex::partial_local(7);
    projection.children.push_back(LocalColumnIndex::local(0));

    ColumnDefinition projected;
    const auto status = project_column_definition(root, projection, &projected);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Invalid projection child id 0 for field i"),
              std::string::npos);
}

// ----------------------------------------------------------------------
// L0 nested helper tests.
// These tests cover child ordering, direct schema path resolution, and
// predicate-filter merging without going through create_scan_request().
// ----------------------------------------------------------------------

TEST(ColumnMapperNestedHelperTest, PresentChildMappingsAreSortedByFileLocalId) {
    ColumnMapping b;
    b.table_column_name = "b";
    b.file_local_id = 2;
    ColumnMapping missing;
    missing.table_column_name = "missing";
    ColumnMapping a;
    a.table_column_name = "a";
    a.file_local_id = 1;

    const std::vector<ColumnMapping> child_mappings = {b, missing, a};
    const auto present = present_child_mappings_in_file_order(child_mappings);
    ASSERT_EQ(present.size(), 2);
    EXPECT_EQ(present[0]->table_column_name, "a");
    EXPECT_EQ(present[1]->table_column_name, "b");
}

TEST(ColumnMapperNestedHelperTest, BuildsProjectionByNameAndOrdinalSelectors) {
    auto leaf = field_id_col("leaf", 3, i32(), 0);
    auto nested = struct_col("nested", 2, {leaf}, 1);
    auto first = field_id_col("first", 1, str(), 0);
    const std::vector<ColumnDefinition> children = {first, nested};

    const std::vector<StructChildSelector> by_name = {
            {.by_name = true, .name = "nested", .ordinal = 0},
            {.by_name = true, .name = "leaf", .ordinal = 0},
    };
    LocalColumnIndex named_projection;
    ASSERT_TRUE(build_file_child_projection_from_schema(children, by_name, &named_projection).ok());
    EXPECT_EQ(named_projection.local_id(), 1);
    ASSERT_EQ(named_projection.children.size(), 1);
    EXPECT_EQ(named_projection.children[0].local_id(), 0);

    const std::vector<StructChildSelector> by_ordinal = {
            {.by_name = false, .name = "", .ordinal = 2},
            {.by_name = false, .name = "", .ordinal = 1},
    };
    LocalColumnIndex ordinal_projection;
    ASSERT_TRUE(build_file_child_projection_from_schema(children, by_ordinal, &ordinal_projection)
                        .ok());
    EXPECT_EQ(ordinal_projection.local_id(), 1);
    ASSERT_EQ(ordinal_projection.children.size(), 1);
    EXPECT_EQ(ordinal_projection.children[0].local_id(), 0);
}

// Scenario: row-oriented readers such as CSV/Text cannot lazy-read predicate columns separately.
// For a complex root that is both projected and referenced by a filter, the materialized mapper
// keeps one non-predicate entry for the selected children.
TEST(ColumnMapperScanRequestTest, MaterializedMapperUsesSingleScanColumnList) {
    const auto int_type = i32();
    const auto string_type = str();
    auto table_a = name_col("a", int_type, 0);
    auto table_b = name_col("b", int_type, 1);
    auto full_table_struct = struct_name_col("s", {table_a, table_b});
    auto table_output = struct_name_col("s", {table_a});

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", int_type, 1);
    auto file_struct = struct_name_col("s", {file_a, file_b, name_col("c", string_type, 2)}, 5);

    MaterializedColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_output}, {}, {file_struct}).ok());

    const auto path_b =
            struct_element(table_slot(0, 0, full_table_struct.type, "s"), int_type, "b");
    auto filter_expr = binary_predicate(TExprOpcode::GT, path_b,
                                        literal(int_type, Field::create_field<TYPE_INT>(1)));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_output}, &request).ok());

    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(5));
    const auto& root = request.non_predicate_columns[0];
    ASSERT_EQ(root.mode, ProjectionMode::PARTIAL);
    ASSERT_EQ(root.children.size(), 1) << request.debug_string();
    EXPECT_EQ(root.children[0].local_id(), 0);
    EXPECT_TRUE(root.children[0].children.empty());
}

// Scenario: a FileReader must expose semantic children for complex file columns. If it returns a
// complex DataType but leaves ColumnDefinition::children empty, mapper should return a diagnostic
// error instead of aborting inside ARRAY/MAP/STRUCT child lookup.
TEST(ColumnMapperScanRequestTest, MalformedComplexFileSchemaReturnsError) {
    const auto int_type = i32();
    const auto string_type = str();
    auto table_a = name_col("a", int_type, 0);
    auto table_b = name_col("b", string_type, 1);
    auto table_struct = struct_name_col("s", {table_a, table_b});
    auto file_struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type}, Strings {"a", "b"});
    auto malformed_file_struct = name_col("s", file_struct_type, 5);

    MaterializedColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    const auto status = mapper.create_mapping({table_struct}, {}, {malformed_file_struct});

    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Malformed complex file schema"), std::string::npos)
            << status;
}

// Scenario: when the projected table schema contains the child referenced by the filter, the
// materialized mapper can still rewrite the table-level struct child predicate into a file-local
// conjunct. The third file field is unused by both the expression and the output.
TEST(ColumnMapperScanRequestTest, MaterializedMapperLocalizesMappedStructChildConjunct) {
    const auto int_type = i32();
    const auto string_type = str();
    auto table_a = name_col("a", int_type, 0);
    auto table_b = name_col("b", int_type, 1);
    auto table_struct = struct_name_col("s", {table_a, table_b});

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", int_type, 1);
    auto file_struct = struct_name_col("s", {file_a, file_b, name_col("c", string_type, 2)}, 5);

    MaterializedColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    const auto path_b = struct_element(table_slot(0, 0, table_struct.type, "s"), int_type, "b");
    auto filter_expr = binary_predicate(TExprOpcode::GT, path_b,
                                        literal(int_type, Field::create_field<TYPE_INT>(1)));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request).ok());

    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(5));
    const auto& root = request.non_predicate_columns[0];
    ASSERT_EQ(root.mode, ProjectionMode::PARTIAL);
    ASSERT_EQ(root.children.size(), 2) << request.debug_string();
    EXPECT_EQ(root.children[0].local_id(), 0);
    EXPECT_EQ(root.children[1].local_id(), 1);
    EXPECT_TRUE(root.children[0].children.empty());
    ASSERT_EQ(request.conjuncts.size(), 1);
}

TEST(ColumnMapperScanRequestTest, MaterializedMapperProjectsOnlyOutputChildren) {
    const auto int_type = i32();
    const auto string_type = str();
    auto table_a = name_col("a", int_type, 0);
    auto table_output = struct_name_col("s", {table_a});

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", int_type, 1);
    auto file_struct = struct_name_col("s", {file_a, file_b, name_col("c", string_type, 2)}, 5);

    MaterializedColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_output}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_output}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(5));
    const auto& root = request.non_predicate_columns[0];
    ASSERT_EQ(root.mode, ProjectionMode::PARTIAL);
    ASSERT_EQ(root.children.size(), 1) << request.debug_string();
    EXPECT_EQ(root.children[0].local_id(), 0);
    EXPECT_TRUE(root.children[0].children.empty());
    EXPECT_TRUE(request.predicate_columns.empty());
}

TEST(ColumnMapperScanRequestTest, FullProjectionRetainsOnlyTimestampSemanticPaths) {
    auto table_timestamp = field_id_col("ts", 2, timestamptz(6));
    auto table_payload = field_id_col("payload", 3, i32());
    auto table_event = struct_col("event", 1, {table_timestamp, table_payload});
    auto table_other = field_id_col("other", 4, i32());
    auto table_root = struct_col("root", 0, {table_event, table_other});

    auto file_timestamp = field_id_col("ts", 2, timestamptz(6), 0);
    file_timestamp.timestamp_is_adjusted_to_utc = true;
    auto file_payload = field_id_col("payload", 3, i32(), 1);
    auto file_event = struct_col("event", 1, {file_timestamp, file_payload}, 0);
    auto file_other = field_id_col("other", 4, i32(), 1);
    auto file_root = struct_col("root", 0, {file_event, file_other}, 10);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_root}, {}, {file_root}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_root}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& root_projection = request.non_predicate_columns[0];
    EXPECT_TRUE(root_projection.is_full());
    ASSERT_EQ(root_projection.children.size(), 1);
    EXPECT_EQ(root_projection.children[0].local_id(), 0);
    ASSERT_EQ(root_projection.children[0].children.size(), 1);
    const auto& timestamp_projection = root_projection.children[0].children[0];
    EXPECT_EQ(timestamp_projection.local_id(), 0);
    ASSERT_TRUE(timestamp_projection.timestamp_is_adjusted_to_utc.has_value());
    EXPECT_TRUE(*timestamp_projection.timestamp_is_adjusted_to_utc);
}

TEST(ColumnMapperScanRequestTest, MaterializedMapperProjectsArrayElementsAndMapValues) {
    const auto key_type = str();
    const auto int_type = i32();
    const auto string_type = str();

    auto table_array_child = name_col("b", string_type);
    auto table_array_element = struct_name_col("element", {table_array_child});
    auto table_array = array_col("items", -1, table_array_element);
    table_array.identifier = Field::create_field<TYPE_STRING>("items");
    set_name_identifiers(&table_array, -1);

    auto file_array_a = name_col("a", int_type, 0);
    auto file_array_b = name_col("b", string_type, 1);
    auto file_array_element = struct_name_col("element", {file_array_a, file_array_b}, 0);
    auto file_array = array_col("items", -1, file_array_element, 4);
    file_array.identifier = Field::create_field<TYPE_STRING>("items");
    set_name_identifiers(&file_array, 4);

    auto table_value_b = name_col("b", string_type);
    auto table_value = struct_name_col("value", {table_value_b});
    auto table_map = map_col("m", -1, {table_value}, key_type, table_value.type);
    table_map.identifier = Field::create_field<TYPE_STRING>("m");
    set_name_identifiers(&table_map, -1);

    auto file_key = name_col("key", key_type, 0);
    auto file_value_a = name_col("a", int_type, 0);
    auto file_value_b = name_col("b", string_type, 1);
    auto file_value = struct_name_col("value", {file_value_a, file_value_b}, 1);
    auto file_map = map_col("m", -1, {file_key, file_value}, key_type, file_value.type, 6);
    file_map.identifier = Field::create_field<TYPE_STRING>("m");
    set_name_identifiers(&file_map, 6);

    MaterializedColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_array, table_map}, {}, {file_array, file_map}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_array, table_map}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 2);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(4));
    const auto& array_root = request.non_predicate_columns[0];
    ASSERT_EQ(array_root.children.size(), 1);
    EXPECT_EQ(array_root.children[0].local_id(), 0);
    ASSERT_EQ(array_root.children[0].children.size(), 1);
    EXPECT_EQ(array_root.children[0].children[0].local_id(), 1);
    EXPECT_TRUE(array_root.children[0].children[0].children.empty());
    EXPECT_EQ(request.non_predicate_columns[1].column_id(), LocalColumnId(6));
    const auto& map_root = request.non_predicate_columns[1];
    ASSERT_EQ(map_root.children.size(), 1);
    EXPECT_EQ(map_root.children[0].local_id(), 1);
    ASSERT_EQ(map_root.children[0].children.size(), 1);
    EXPECT_EQ(map_root.children[0].children[0].local_id(), 1);
    EXPECT_TRUE(map_root.children[0].children[0].children.empty());
    EXPECT_TRUE(request.predicate_columns.empty());
}

// ----------------------------------------------------------------------
// L1 create_mapping root matching tests.
// These cases cover the three supported root matching modes and the
// missing/default behavior that each mode feeds into later scan requests.
// ----------------------------------------------------------------------

TEST(ColumnMapperCreateMappingTest, ByNameMatchesCaseIdentifierAndAliases) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            name_col("ID", int_type),
            name_id_col("renamed", "legacy_name", int_type),
            [] {
                auto column = name_col("current_alias", i32());
                column.name_mapping = {"old_alias"};
                return column;
            }(),
            name_col("file_alias", int_type),
    };
    std::vector<ColumnDefinition> file_schema = {
            name_col("id", int_type, 0),
            name_col("legacy_name", int_type, 1),
            name_col("old_alias", int_type, 2),
            [] {
                auto column = name_col("physical_name", i32(), 3);
                column.name_mapping = {"file_alias"};
                return column;
            }(),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 4);
    expect_mapping(mapper.mappings()[0], 0, "ID", 0, "id", int_type, int_type);
    expect_mapping(mapper.mappings()[1], 1, "renamed", 1, "legacy_name", int_type, int_type);
    expect_mapping(mapper.mappings()[2], 2, "current_alias", 2, "old_alias", int_type, int_type);
    expect_mapping(mapper.mappings()[3], 3, "file_alias", 3, "physical_name", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest, ByNameUsesFirstMatchingFileFieldWhenAmbiguous) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            name_col("id", int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            name_col("ID", int_type, 0),
            name_col("id", int_type, 1),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "id", 0, "ID", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest, TimestampTzScaleMismatchKeepsFilterAboveReader) {
    // Scenario: HDFS TVF may expose a table slot as TIMESTAMPTZ(0), while a Parquet logical UTC
    // timestamp file schema is materialized as TIMESTAMPTZ(6). Finalization must not add a SQL
    // cast from scale 6 to scale 0, because that cast rounds fractional seconds:
    //   2025-06-01 12:34:56.789+08:00 -> 2025-06-01 12:34:57+08:00
    // Reader finalization should pass the column through; the output slot type controls display
    // scale and hides the fractional part without changing the stored instant.
    const auto table_type = timestamptz(0);
    const auto file_type = timestamptz(6);
    const std::vector<ColumnDefinition> table_schema = {name_col("ts_tz", table_type)};
    const std::vector<ColumnDefinition> file_schema = {name_col("ts_tz", file_type, 0)};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "ts_tz", 0, "ts_tz", file_type, table_type);
    EXPECT_TRUE(mapper.mappings()[0].is_trivial);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::FINALIZE_ONLY);

    TableFilter filter {
            .conjunct = VExprContext::create_shared(table_slot(0, 0, table_type, "ts_tz")),
            .global_indices = {GlobalIndex(0)}};
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, table_schema, &request).ok());
    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(0));
    EXPECT_TRUE(request.conjuncts.empty());
}

TEST(ColumnMapperCreateMappingTest, ByNameUsesNameMappingForRenamedColumn) {
    const auto int_type = i32();
    auto table_column = name_col("current_id", int_type);
    table_column.name_mapping = {"legacy_id"};
    const std::vector<ColumnDefinition> file_schema = {
            name_col("legacy_id", int_type, 0),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_column}, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "current_id", 0, "legacy_id", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest, ByNameUsesNameMappingForNestedSchemaEvolution) {
    const auto int_type = i32();
    const auto string_type = str();

    auto table_country = name_col("country", string_type);
    table_country.name_mapping = {"old_country"};
    auto table_city = name_col("city", string_type);
    auto table_struct = struct_name_col("struct_column", {table_country, table_city});
    set_name_identifiers(&table_struct, -1);

    auto table_item = name_col("item", string_type);
    table_item.name_mapping = {"product"};
    auto table_quantity = name_col("quantity", int_type);
    auto table_element = struct_name_col("element", {table_item, table_quantity});
    auto table_array = array_col("array_column", -1, table_element);
    set_name_identifiers(&table_array, -1);

    auto table_key = name_col("key", string_type);
    auto table_full_name = name_col("full_name", string_type);
    table_full_name.name_mapping = {"name"};
    auto table_age = name_col("age", int_type);
    auto table_value = struct_name_col("value", {table_full_name, table_age});
    auto table_map =
            map_col("new_map_column", -1, {table_key, table_value}, string_type, table_value.type);
    table_map.name_mapping = {"map_column"};
    set_name_identifiers(&table_map, -1);

    auto file_old_country = name_col("old_country", string_type, 0);
    auto file_city = name_col("city", string_type, 1);
    auto file_struct = struct_name_col("struct_column", {file_old_country, file_city}, 3);
    set_name_identifiers(&file_struct, 3);

    auto file_product = name_col("product", string_type, 0);
    auto file_element = struct_name_col("list", {file_product}, 0);
    auto file_array = array_col("array_column", -1, file_element, 4);
    set_name_identifiers(&file_array, 4);

    auto file_key = name_col("key", string_type, 0);
    auto file_name = name_col("name", string_type, 0);
    auto file_age = name_col("age", int_type, 1);
    auto file_value = struct_name_col("value", {file_name, file_age}, 1);
    auto file_map =
            map_col("map_column", -1, {file_key, file_value}, string_type, file_value.type, 5);
    set_name_identifiers(&file_map, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_struct, table_array, table_map}, {},
                                      {file_struct, file_array, file_map})
                        .ok());

    ASSERT_EQ(mapper.mappings().size(), 3);
    const auto& struct_mapping = mapper.mappings()[0];
    expect_mapping(struct_mapping, 0, "struct_column", 3, "struct_column", file_struct.type,
                   table_struct.type);
    ASSERT_EQ(struct_mapping.child_mappings.size(), 2);
    EXPECT_EQ(struct_mapping.child_mappings[0].file_column_name, "old_country");
    EXPECT_EQ(*struct_mapping.child_mappings[0].file_local_id, 0);
    EXPECT_EQ(struct_mapping.child_mappings[1].file_column_name, "city");
    EXPECT_EQ(*struct_mapping.child_mappings[1].file_local_id, 1);

    const auto& array_mapping = mapper.mappings()[1];
    expect_mapping(array_mapping, 1, "array_column", 4, "array_column", file_array.type,
                   table_array.type);
    ASSERT_EQ(array_mapping.child_mappings.size(), 1);
    const auto& element_mapping = array_mapping.child_mappings[0];
    EXPECT_EQ(element_mapping.file_column_name, "list");
    EXPECT_EQ(*element_mapping.file_local_id, 0);
    ASSERT_EQ(element_mapping.child_mappings.size(), 2);
    EXPECT_EQ(element_mapping.child_mappings[0].file_column_name, "product");
    EXPECT_EQ(*element_mapping.child_mappings[0].file_local_id, 0);
    expect_missing(element_mapping.child_mappings[1]);

    const auto& map_mapping = mapper.mappings()[2];
    expect_mapping(map_mapping, 2, "new_map_column", 5, "map_column", file_map.type,
                   table_map.type);
    ASSERT_EQ(map_mapping.child_mappings.size(), 2);
    EXPECT_EQ(map_mapping.child_mappings[0].file_column_name, "key");
    EXPECT_EQ(*map_mapping.child_mappings[0].file_local_id, 0);
    const auto& value_mapping = map_mapping.child_mappings[1];
    EXPECT_EQ(value_mapping.file_column_name, "value");
    EXPECT_EQ(*value_mapping.file_local_id, 1);
    ASSERT_EQ(value_mapping.child_mappings.size(), 2);
    EXPECT_EQ(value_mapping.child_mappings[0].file_column_name, "name");
    EXPECT_EQ(*value_mapping.child_mappings[0].file_local_id, 0);
    EXPECT_EQ(value_mapping.child_mappings[1].file_column_name, "age");
    EXPECT_EQ(*value_mapping.child_mappings[1].file_local_id, 1);
}

// Scenario: SELECT * can carry only the full complex DataType without expanded nested
// ColumnDefinitions. When an old file has map value STRUCT<age, name> and the table type is
// STRUCT<age, full_name, gender>, the mapper must still build child mappings instead of letting
// NativeTableReader cast between incompatible struct shapes.
TEST(ColumnMapperCreateMappingTest, SynthesizesMissingMapValueStructChildrenFromType) {
    const auto int_type = i32();
    const auto string_type = str();
    const auto table_value_type = std::make_shared<DataTypeStruct>(
            DataTypes {int_type, string_type, string_type}, Strings {"age", "full_name", "gender"});
    const auto file_value_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type},
                                                                  Strings {"age", "name"});

    auto table_map = name_col("new_map_column",
                              std::make_shared<DataTypeMap>(string_type, table_value_type));
    table_map.name_mapping = {"map_column"};
    set_name_identifiers(&table_map, -1);

    auto file_age = name_col("age", int_type, 0);
    auto file_name = name_col("name", string_type, 1);
    auto file_value = struct_name_col("value", {file_age, file_name}, 1);
    auto file_key = name_col("key", string_type, 0);
    auto file_map =
            map_col("map_column", -1, {file_key, file_value}, string_type, file_value_type, 5);
    set_name_identifiers(&file_map, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    const auto& map_mapping = mapper.mappings()[0];
    ASSERT_EQ(map_mapping.child_mappings.size(), 2);
    EXPECT_EQ(map_mapping.child_mappings[0].table_column_name, "key");
    EXPECT_EQ(map_mapping.child_mappings[0].file_column_name, "key");
    EXPECT_EQ(*map_mapping.child_mappings[0].file_local_id, 0);

    const auto& value_mapping = map_mapping.child_mappings[1];
    EXPECT_EQ(value_mapping.table_column_name, "value");
    EXPECT_EQ(value_mapping.file_column_name, "value");
    EXPECT_EQ(*value_mapping.file_local_id, 1);
    ASSERT_EQ(value_mapping.child_mappings.size(), 3);
    EXPECT_EQ(value_mapping.child_mappings[0].table_column_name, "age");
    EXPECT_EQ(value_mapping.child_mappings[0].file_column_name, "age");
    EXPECT_EQ(*value_mapping.child_mappings[0].file_local_id, 0);
    EXPECT_EQ(value_mapping.child_mappings[1].table_column_name, "full_name");
    EXPECT_EQ(value_mapping.child_mappings[1].file_column_name, "name");
    EXPECT_EQ(*value_mapping.child_mappings[1].file_local_id, 1);
    EXPECT_EQ(value_mapping.child_mappings[2].table_column_name, "gender");
    expect_missing(value_mapping.child_mappings[2]);
    EXPECT_FALSE(value_mapping.is_trivial);
}

// Scenario: MAP_KEYS(new_map_column) may build a key-only nested projection, while SELECT * still
// needs the whole map root. The mapper must add a synthetic value child and recursively map the old
// value struct instead of treating Struct(name, age) as a leaf to CAST into the table value struct.
TEST(ColumnMapperCreateMappingTest, KeyOnlyMapProjectionStillMapsEvolvedValueStruct) {
    const auto int_type = i32();
    const auto string_type = str();
    const auto table_value_type = std::make_shared<DataTypeStruct>(
            DataTypes {int_type, string_type, string_type}, Strings {"age", "full_name", "gender"});
    const auto file_value_type = std::make_shared<DataTypeStruct>(DataTypes {string_type, int_type},
                                                                  Strings {"name", "age"});

    auto table_key = name_col("key", string_type);
    auto table_map = map_col("new_map_column", -1, {table_key}, string_type, table_value_type);
    table_map.name_mapping = {"map_column"};
    set_name_identifiers(&table_map, -1);

    auto file_key = name_col("key", string_type, 0);
    auto file_name = name_col("name", string_type, 0);
    auto file_age = name_col("age", int_type, 1);
    auto file_value = struct_name_col("value", {file_name, file_age}, 1);
    auto file_map =
            map_col("map_column", -1, {file_key, file_value}, string_type, file_value_type, 5);
    set_name_identifiers(&file_map, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    const auto& map_mapping = mapper.mappings()[0];
    ASSERT_EQ(map_mapping.child_mappings.size(), 2);
    EXPECT_EQ(map_mapping.child_mappings[0].table_column_name, "key");
    EXPECT_EQ(map_mapping.child_mappings[0].file_column_name, "key");
    EXPECT_EQ(*map_mapping.child_mappings[0].file_local_id, 0);

    const auto& value_mapping = map_mapping.child_mappings[1];
    EXPECT_EQ(value_mapping.table_column_name, "value");
    EXPECT_EQ(value_mapping.file_column_name, "value");
    EXPECT_EQ(*value_mapping.file_local_id, 1);
    ASSERT_EQ(value_mapping.child_mappings.size(), 3);
    EXPECT_EQ(value_mapping.child_mappings[0].table_column_name, "age");
    EXPECT_EQ(value_mapping.child_mappings[0].file_column_name, "age");
    EXPECT_EQ(*value_mapping.child_mappings[0].file_local_id, 1);
    EXPECT_EQ(value_mapping.child_mappings[1].table_column_name, "full_name");
    EXPECT_EQ(value_mapping.child_mappings[1].file_column_name, "name");
    EXPECT_EQ(*value_mapping.child_mappings[1].file_local_id, 0);
    EXPECT_EQ(value_mapping.child_mappings[2].table_column_name, "gender");
    expect_missing(value_mapping.child_mappings[2]);
    EXPECT_FALSE(value_mapping.is_trivial);
}

// Scenario: Iceberg uses field-id mapping, but a key-only map projection may force the mapper to
// synthesize the missing value struct from DataType names, which do not carry field ids. The mapper
// must name-match synthesized children before ordinal fallback, otherwise `age` would read old
// file child `name` and the later materialization would build the value struct incorrectly.
TEST(ColumnMapperCreateMappingTest,
     KeyOnlyMapProjectionSynthesizedValueStructNameMatchesBeforeOrdinalFallback) {
    const auto int_type = i32();
    const auto string_type = str();
    const auto table_value_type = std::make_shared<DataTypeStruct>(
            DataTypes {int_type, string_type, string_type}, Strings {"age", "full_name", "gender"});
    const auto file_value_type = std::make_shared<DataTypeStruct>(DataTypes {string_type, int_type},
                                                                  Strings {"name", "age"});

    auto table_key = field_id_col("key", 10, string_type, 0);
    auto table_map = map_col("new_map_column", 2, {table_key}, string_type, table_value_type);

    auto file_key = field_id_col("key", 10, string_type, 0);
    auto file_name = field_id_col("name", 7, string_type, 0);
    auto file_age = field_id_col("age", 8, int_type, 1);
    auto file_value = struct_col("value", 11, {file_name, file_age}, 1);
    auto file_map =
            map_col("new_map_column", 2, {file_key, file_value}, string_type, file_value_type, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    const auto& map_mapping = mapper.mappings()[0];
    ASSERT_EQ(map_mapping.child_mappings.size(), 2);
    EXPECT_EQ(map_mapping.child_mappings[0].table_column_name, "key");
    EXPECT_EQ(map_mapping.child_mappings[0].file_column_name, "key");
    EXPECT_EQ(*map_mapping.child_mappings[0].file_local_id, 0);

    const auto& value_mapping = map_mapping.child_mappings[1];
    EXPECT_EQ(value_mapping.table_column_name, "value");
    EXPECT_EQ(value_mapping.file_column_name, "value");
    EXPECT_EQ(*value_mapping.file_local_id, 1);
    ASSERT_EQ(value_mapping.child_mappings.size(), 3);
    EXPECT_EQ(value_mapping.child_mappings[0].table_column_name, "age");
    EXPECT_EQ(value_mapping.child_mappings[0].file_column_name, "age");
    EXPECT_EQ(*value_mapping.child_mappings[0].file_local_id, 1);
    EXPECT_EQ(value_mapping.child_mappings[1].table_column_name, "full_name");
    EXPECT_EQ(value_mapping.child_mappings[1].file_column_name, "name");
    EXPECT_EQ(*value_mapping.child_mappings[1].file_local_id, 0);
    EXPECT_EQ(value_mapping.child_mappings[2].table_column_name, "gender");
    expect_missing(value_mapping.child_mappings[2]);
    EXPECT_FALSE(value_mapping.is_trivial);
}

TEST(ColumnMapperCreateMappingTest, ByFieldIdDoesNotFallbackToNameAndUsesFirstDuplicate) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            field_id_col("renamed", 10, int_type),
            name_col("same_name", int_type),
            field_id_col("negative", -7, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("first", 10, int_type, 0),
            field_id_col("second", 10, int_type, 1),
            field_id_col("same_name", 99, int_type, 2),
            field_id_col("negative_file", -7, int_type, 3),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 3);
    expect_mapping(mapper.mappings()[0], 0, "renamed", 0, "first", int_type, int_type);
    expect_missing(mapper.mappings()[1]);
    expect_mapping(mapper.mappings()[2], 2, "negative", 3, "negative_file", int_type, int_type);
}

// Scenario: Iceberg TopN lazy materialization uses BY_FIELD_ID for schema evolution and also asks
// the file reader to synthesize GLOBAL_ROWID. GLOBAL_ROWID is matched by ColumnType before the
// field-id matcher, so keeping BY_FIELD_ID does not make the mapper look for a numeric field id for
// that virtual column.
TEST(ColumnMapperCreateMappingTest, ByFieldIdMapsGlobalRowIdByVirtualColumnType) {
    const auto int_type = i32();
    auto table_rowid = global_rowid_column_definition();
    table_rowid.name = BeConsts::GLOBAL_ROWID_COL + "equality_delete_par_1";
    table_rowid.identifier = Field::create_field<TYPE_STRING>(table_rowid.name);

    const std::vector<ColumnDefinition> table_schema = {
            field_id_col("new_new_id", 1, int_type),
            table_rowid,
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("id", 1, int_type, 0),
            global_rowid_column_definition(),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 2);
    expect_mapping(mapper.mappings()[0], 0, "new_new_id", 0, "id", int_type, int_type);
    expect_mapping(mapper.mappings()[1], 1, table_rowid.name, GLOBAL_ROWID_COLUMN_ID,
                   BeConsts::GLOBAL_ROWID_COL, str(), str());
}

TEST(ColumnMapperCreateMappingTest, ByFieldIdTreatsSameNameDifferentFieldIdAsMissing) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            field_id_col("same_name", 10, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("same_name", 20, int_type, 0),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    const auto status = mapper.create_mapping(table_schema, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_missing(mapper.mappings()[0]);
}

TEST(ColumnMapperCreateMappingTest, NestedFieldIdTreatsSameNameDifferentFieldIdAsMissing) {
    const auto int_type = i32();
    auto table_child = field_id_col("child", 10, int_type);
    auto table_root = struct_col("root", 1, {table_child});

    auto file_child = field_id_col("child", 20, int_type, 0);
    auto file_root = struct_col("root", 1, {file_child}, 0);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    const auto status = mapper.create_mapping({table_root}, {}, {file_root});
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].reads_nullability_only());
    EXPECT_TRUE(mapper.mappings()[0].original_file_type->equals(*file_root.type));
    EXPECT_TRUE(mapper.mappings()[0].table_type->equals(*table_root.type));
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 1);
    expect_missing(mapper.mappings()[0].child_mappings[0]);
}

TEST(ColumnMapperCreateMappingTest, ByIndexMapsTopLevelColumnsByPositionIgnoringFileNames) {
    const auto int_type = i32();
    const auto string_type = str();
    const std::vector<ColumnDefinition> table_schema = {
            position_col("user_id", 0, int_type),
            position_col("user_name", 1, string_type),
            position_col("age", 2, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 100, int_type, 0),
            field_id_col("_col1", 101, string_type, 1),
            field_id_col("_col2", 102, int_type, 2),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 3);
    expect_mapping(mapper.mappings()[0], 0, "user_id", 0, "_col0", int_type, int_type);
    expect_mapping(mapper.mappings()[1], 1, "user_name", 1, "_col1", string_type, string_type);
    expect_mapping(mapper.mappings()[2], 2, "age", 2, "_col2", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest, ByIndexSupportsSparseProjection) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            position_col("age", 2, int_type),
            position_col("score", 4, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 100, int_type, 0), field_id_col("_col1", 101, int_type, 1),
            field_id_col("_col2", 102, int_type, 2), field_id_col("_col3", 103, int_type, 3),
            field_id_col("_col4", 104, int_type, 4),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 2);
    expect_mapping(mapper.mappings()[0], 0, "age", 2, "_col2", int_type, int_type);
    expect_mapping(mapper.mappings()[1], 1, "score", 4, "_col4", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest,
     ByIndexMatchesNestedStructChildrenByNameEvenWhenChildrenHaveFieldIds) {
    const auto int_type = i32();
    const auto string_type = str();
    // Hive positional mapping only applies to top-level columns. FE/history schema metadata can
    // still put field-id style integer identifiers on nested struct children. Those nested
    // identifiers must not be interpreted as file positions.
    auto table_root = struct_col("profile", 1,
                                 {
                                         field_id_col("id", 100, int_type),
                                         field_id_col("name", 101, string_type),
                                 });
    // Reverse the file child order so a wrong positional match either misses the child or reads
    // the wrong physical child. The expected mapping below proves the children are matched by name.
    auto file_root = struct_name_col("_col1",
                                     {
                                             name_col("name", string_type, 0),
                                             name_col("id", int_type, 1),
                                     },
                                     1);
    const std::vector<ColumnDefinition> table_schema = {table_root};
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 1000, string_type, 0),
            file_root,
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    const auto status = mapper.create_mapping(table_schema, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "profile", 1, "_col1", file_root.type, table_root.type);
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 2);
    expect_mapping(mapper.mappings()[0].child_mappings[0], 0, "id", 1, "id", int_type, int_type);
    expect_mapping(mapper.mappings()[0].child_mappings[1], 0, "name", 0, "name", string_type,
                   string_type);
}

TEST(ColumnMapperCreateMappingTest, ByIndexNestedStructDoesNotUseChildOrdinalIdentifier) {
    const auto int_type = i32();
    const auto string_type = str();
    // This is the dangerous variant of the previous case: the nested integer identifiers happen
    // to be valid child ordinals. BY_INDEX must still ignore them below the top-level root.
    auto table_root = struct_col("profile", 1,
                                 {
                                         field_id_col("id", 0, int_type),
                                         field_id_col("name", 1, string_type),
                                 });
    // If the implementation uses child ordinal matching, id/name will be swapped here.
    auto file_root = struct_name_col("_col1",
                                     {
                                             name_col("name", string_type, 0),
                                             name_col("id", int_type, 1),
                                     },
                                     1);
    const std::vector<ColumnDefinition> table_schema = {table_root};
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 1000, string_type, 0),
            file_root,
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    const auto status = mapper.create_mapping(table_schema, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "profile", 1, "_col1", file_root.type, table_root.type);
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 2);
    expect_mapping(mapper.mappings()[0].child_mappings[0], 0, "id", 1, "id", int_type, int_type);
    expect_mapping(mapper.mappings()[0].child_mappings[1], 0, "name", 0, "name", string_type,
                   string_type);
}

TEST(ColumnMapperCreateMappingTest, ByIndexArrayElementStructChildrenMatchByName) {
    const auto int_type = i32();
    const auto string_type = str();
    // The top-level ARRAY column is selected by file position. After that, ARRAY has a single
    // structural child, and the element STRUCT should use Hive's nested-by-name behavior.
    auto table_element = struct_col("element", 10,
                                    {
                                            field_id_col("id", 100, int_type),
                                            field_id_col("name", 101, string_type),
                                    });
    auto table_root = array_col("profiles", 1, table_element);
    // Reverse the element struct children to distinguish name matching from position matching.
    auto file_element = struct_name_col("element",
                                        {
                                                name_col("name", string_type, 0),
                                                name_col("id", int_type, 1),
                                        },
                                        0);
    auto file_root = array_col("_col1", 1001, file_element, 1);
    const std::vector<ColumnDefinition> table_schema = {table_root};
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 1000, string_type, 0),
            file_root,
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    const auto status = mapper.create_mapping(table_schema, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "profiles", 1, "_col1", file_root.type,
                   table_root.type);
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 1);
    const auto& element_mapping = mapper.mappings()[0].child_mappings[0];
    expect_mapping(element_mapping, 0, "element", 0, "element", file_element.type,
                   table_element.type);
    ASSERT_EQ(element_mapping.child_mappings.size(), 2);
    expect_mapping(element_mapping.child_mappings[0], 0, "id", 1, "id", int_type, int_type);
    expect_mapping(element_mapping.child_mappings[1], 0, "name", 0, "name", string_type,
                   string_type);
}

TEST(ColumnMapperCreateMappingTest, ByIndexMapValueStructChildrenMatchByName) {
    const auto int_type = i32();
    const auto string_type = str();
    const auto key_type = str();
    // MAP key/value are structural children, so BY_INDEX should not reinterpret their nested
    // integer identifiers as arbitrary positions. The value STRUCT then follows name matching.
    auto table_key = field_id_col("key", 10, key_type);
    auto table_value = struct_col("value", 11,
                                  {
                                          field_id_col("id", 100, int_type),
                                          field_id_col("name", 101, string_type),
                                  });
    auto table_root = map_col("profiles", 1, {table_key, table_value}, key_type, table_value.type);
    auto file_key = name_col("key", key_type, 0);
    // Reverse value struct children. A positional nested match would produce name/id swapped.
    auto file_value = struct_name_col("value",
                                      {
                                              name_col("name", string_type, 0),
                                              name_col("id", int_type, 1),
                                      },
                                      1);
    auto file_root = map_col("_col1", 1001, {file_key, file_value}, key_type, file_value.type, 1);
    const std::vector<ColumnDefinition> table_schema = {table_root};
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 1000, string_type, 0),
            file_root,
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    const auto status = mapper.create_mapping(table_schema, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "profiles", 1, "_col1", file_root.type,
                   table_root.type);
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 2);
    expect_mapping(mapper.mappings()[0].child_mappings[0], 0, "key", 0, "key", key_type, key_type);
    const auto& value_mapping = mapper.mappings()[0].child_mappings[1];
    expect_mapping(value_mapping, 0, "value", 1, "value", file_value.type, table_value.type);
    ASSERT_EQ(value_mapping.child_mappings.size(), 2);
    expect_mapping(value_mapping.child_mappings[0], 0, "id", 1, "id", int_type, int_type);
    expect_mapping(value_mapping.child_mappings[1], 0, "name", 0, "name", string_type, string_type);
}

TEST(ColumnMapperCreateMappingTest,
     ByIndexPartitionColumnsTakeConstantAndDoNotConsumeFilePosition) {
    const auto int_type = i32();
    const auto string_type = str();
    auto partition = name_col("dt", string_type);
    partition.is_partition_key = true;
    const std::vector<ColumnDefinition> table_schema = {
            partition,
            position_col("user_id", 0, int_type),
            position_col("score", 1, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 100, int_type, 0),
            field_id_col("_col1", 101, int_type, 1),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    ASSERT_TRUE(mapper.create_mapping(table_schema,
                                      {{"dt", Field::create_field<TYPE_STRING>("2026-06-11")}},
                                      file_schema)
                        .ok());

    ASSERT_EQ(mapper.mappings().size(), 3);
    expect_constant(mapper, mapper.mappings()[0], 0, string_type);
    expect_mapping(mapper.mappings()[1], 1, "user_id", 0, "_col0", int_type, int_type);
    expect_mapping(mapper.mappings()[2], 2, "score", 1, "_col1", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest, ByIndexOutOfRangeFallsBackToDefaultOrMissing) {
    const auto int_type = i32();
    auto with_default = position_col("extra_default", 5, int_type);
    const auto literal_expr =
            VExprContext::create_shared(literal(int_type, Field::create_field<TYPE_INT>(42)));
    with_default.default_expr = literal_expr;
    const std::vector<ColumnDefinition> table_schema = {
            position_col("a", 0, int_type),
            with_default,
            position_col("extra_missing", 99, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 100, int_type, 0),
            field_id_col("_col1", 101, int_type, 1),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 3);
    expect_mapping(mapper.mappings()[0], 0, "a", 0, "_col0", int_type, int_type);
    expect_constant(mapper, mapper.mappings()[1], 1, int_type);
    EXPECT_EQ(mapper.mappings()[1].default_expr, literal_expr);
    expect_missing(mapper.mappings()[2]);
}

TEST(ColumnMapperCreateMappingTest, ByIndexMissingIdentifierFallsBackToDefaultOrMissing) {
    const auto int_type = i32();
    auto with_default = name_col("extra_default", int_type);
    const auto literal_expr =
            VExprContext::create_shared(literal(int_type, Field::create_field<TYPE_INT>(42)));
    with_default.default_expr = literal_expr;
    const std::vector<ColumnDefinition> table_schema = {
            position_col("a", 0, int_type),
            with_default,
            name_col("extra_missing", int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 100, int_type, 0),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 3);
    expect_mapping(mapper.mappings()[0], 0, "a", 0, "_col0", int_type, int_type);
    expect_constant(mapper, mapper.mappings()[1], 1, int_type);
    EXPECT_EQ(mapper.mappings()[1].default_expr, literal_expr);
    expect_missing(mapper.mappings()[2]);
}

TEST(ColumnMapperCreateMappingTest, ByIndexOutOfRangeFallsBackToMissing) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            position_col("a", 0, int_type),
            position_col("b", 5, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 100, int_type, 0),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    const auto status = mapper.create_mapping(table_schema, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 2);
    expect_mapping(mapper.mappings()[0], 0, "a", 0, "_col0", int_type, int_type);
    expect_missing(mapper.mappings()[1]);
}

TEST(ColumnMapperCreateMappingTest, ByIndexIgnoresExtraFileColumns) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            position_col("a", 0, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_col0", 100, int_type, 0),
            field_id_col("_col1", 101, int_type, 1),
            field_id_col("_col2", 102, int_type, 2),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "a", 0, "_col0", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest, ByIndexIgnoresFileColumnNames) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            position_col("a", 1, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("a", 100, int_type, 10),
            field_id_col("b", 101, int_type, 20),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_INDEX});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_mapping(mapper.mappings()[0], 0, "a", 20, "b", int_type, int_type);
}

TEST(ColumnMapperCreateMappingTest, MissingColumnFallsBackToMissingMapping) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    const auto status = mapper.create_mapping({name_col("missing", i32())}, {},
                                              {name_col("present", i32(), 0)});
    ASSERT_TRUE(status.ok()) << status.to_string();

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_missing(mapper.mappings()[0]);
}

// ----------------------------------------------------------------------
// L1 constants and virtual columns.
// These tests verify non-file-backed mappings before NativeTableReader materializes
// their final values.
// ----------------------------------------------------------------------

TEST(ColumnMapperConstantTest, PartitionDefaultAndVirtualColumnsUseDedicatedBranches) {
    auto partition_column = name_col("dt", str());
    partition_column.is_partition_key = true;

    auto default_column = name_col("new_value", i32());
    default_column.default_expr =
            VExprContext::create_shared(literal(i32(), Field::create_field<TYPE_INT>(42)));

    auto row_id_column = name_col("_row_id", make_nullable(i64()));
    auto sequence_column = name_col("_last_updated_sequence_number", make_nullable(i64()));
    auto iceberg_rowid_column = name_col(BeConsts::ICEBERG_ROWID_COL, str());

    const std::vector<ColumnDefinition> table_schema = {
            partition_column, default_column, row_id_column, sequence_column, iceberg_rowid_column};
    const std::map<std::string, Field> partition_values = {
            {"dt", Field::create_field<TYPE_STRING>("2026-06-11")},
    };

    TableColumnMapper mapper(
            {.mode = TableColumnMappingMode::BY_NAME, .enable_row_lineage_virtual_columns = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, partition_values, {}).ok());

    ASSERT_EQ(mapper.mappings().size(), 5);
    expect_constant(mapper, mapper.mappings()[0], 0, str());
    expect_constant(mapper, mapper.mappings()[1], 1, i32());
    EXPECT_EQ(mapper.mappings()[2].virtual_column_type, TableVirtualColumnType::ROW_ID);
    EXPECT_EQ(mapper.mappings()[3].virtual_column_type,
              TableVirtualColumnType::LAST_UPDATED_SEQUENCE_NUMBER);
    EXPECT_EQ(mapper.mappings()[4].virtual_column_type, TableVirtualColumnType::ICEBERG_ROWID);
}

TEST(ColumnMapperConstantTest, IcebergFileMetadataColumnsAreNeverMappedToPhysicalFields) {
    auto file_path = name_col("_file", str());
    file_path.is_synthesized = true;
    auto row_position = name_col("_pos", i64());
    row_position.is_synthesized = true;
    const std::vector<ColumnDefinition> table_schema = {file_path, row_position};
    const std::vector<ColumnDefinition> file_schema = {name_col("_file", str(), 0),
                                                       name_col("_pos", i64(), 1)};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME,
                              .enable_iceberg_metadata_virtual_columns = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 2);
    EXPECT_EQ(mapper.mappings()[0].virtual_column_type, TableVirtualColumnType::ICEBERG_FILE_PATH);
    EXPECT_EQ(mapper.mappings()[1].virtual_column_type,
              TableVirtualColumnType::ICEBERG_ROW_POSITION);
    EXPECT_FALSE(mapper.mappings()[0].file_local_id.has_value());
    EXPECT_FALSE(mapper.mappings()[1].file_local_id.has_value());
}

TEST(ColumnMapperConstantTest, PaimonFileMetadataColumnsAreNeverMappedToPhysicalFields) {
    auto file_path = name_col("__paimon_file_path", str());
    file_path.is_synthesized = true;
    auto row_position = name_col("__paimon_row_index", i64());
    row_position.is_synthesized = true;
    const std::vector<ColumnDefinition> table_schema = {file_path, row_position};
    const std::vector<ColumnDefinition> file_schema = {name_col("__paimon_file_path", str(), 0),
                                                       name_col("__paimon_row_index", i64(), 1)};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME,
                              .enable_paimon_metadata_virtual_columns = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 2);
    EXPECT_EQ(mapper.mappings()[0].virtual_column_type, TableVirtualColumnType::PAIMON_FILE_PATH);
    EXPECT_EQ(mapper.mappings()[1].virtual_column_type,
              TableVirtualColumnType::PAIMON_ROW_POSITION);
    EXPECT_FALSE(mapper.mappings()[0].file_local_id.has_value());
    EXPECT_FALSE(mapper.mappings()[1].file_local_id.has_value());
}

TEST(ColumnMapperConstantTest, PhysicalMetadataSpellingsRemainFileColumns) {
    const std::vector<ColumnDefinition> iceberg_table_schema = {name_col("_file", str()),
                                                                name_col("_pos", i64())};
    const std::vector<ColumnDefinition> iceberg_file_schema = {name_col("_file", str(), 0),
                                                               name_col("_pos", i64(), 1)};
    TableColumnMapper iceberg_mapper({.mode = TableColumnMappingMode::BY_NAME,
                                      .enable_iceberg_metadata_virtual_columns = true});
    ASSERT_TRUE(iceberg_mapper.create_mapping(iceberg_table_schema, {}, iceberg_file_schema).ok());
    ASSERT_EQ(iceberg_mapper.mappings().size(), 2);
    expect_mapping(iceberg_mapper.mappings()[0], 0, "_file", 0, "_file", str(), str());
    expect_mapping(iceberg_mapper.mappings()[1], 1, "_pos", 1, "_pos", i64(), i64());

    const std::vector<ColumnDefinition> paimon_table_schema = {
            name_col("__paimon_file_path", str()), name_col("__paimon_row_index", i64())};
    const std::vector<ColumnDefinition> paimon_file_schema = {
            name_col("__paimon_file_path", str(), 0), name_col("__paimon_row_index", i64(), 1)};
    TableColumnMapper paimon_mapper({.mode = TableColumnMappingMode::BY_NAME,
                                     .enable_paimon_metadata_virtual_columns = true});
    ASSERT_TRUE(paimon_mapper.create_mapping(paimon_table_schema, {}, paimon_file_schema).ok());
    ASSERT_EQ(paimon_mapper.mappings().size(), 2);
    expect_mapping(paimon_mapper.mappings()[0], 0, "__paimon_file_path", 0, "__paimon_file_path",
                   str(), str());
    expect_mapping(paimon_mapper.mappings()[1], 1, "__paimon_row_index", 1, "__paimon_row_index",
                   i64(), i64());
}

TEST(ColumnMapperConstantTest, PhysicalRowLineageFiltersStayFinalizeOnly) {
    auto row_id_column = name_col("_row_id", make_nullable(i64()));
    auto sequence_column = name_col("_last_updated_sequence_number", make_nullable(i64()));
    const std::vector<ColumnDefinition> table_schema = {row_id_column, sequence_column};
    const std::vector<ColumnDefinition> file_schema = {
            name_col("_row_id", make_nullable(i64()), 2147483540),
            name_col("_last_updated_sequence_number", make_nullable(i64()), 2147483539),
    };

    TableColumnMapper mapper(
            {.mode = TableColumnMappingMode::BY_NAME, .enable_row_lineage_virtual_columns = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 2);
    EXPECT_EQ(mapper.mappings()[0].virtual_column_type, TableVirtualColumnType::ROW_ID);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::FINALIZE_ONLY);
    EXPECT_EQ(mapper.mappings()[1].virtual_column_type,
              TableVirtualColumnType::LAST_UPDATED_SEQUENCE_NUMBER);
    EXPECT_EQ(mapper.mappings()[1].filter_conversion, FilterConversionType::FINALIZE_ONLY);

    auto row_id_filter =
            binary_predicate(TExprOpcode::EQ, table_slot(0, 0, make_nullable(i64()), "_row_id"),
                             literal(i64(), Field::create_field<TYPE_BIGINT>(1001)));
    auto sequence_filter = binary_predicate(
            TExprOpcode::EQ,
            table_slot(1, 1, make_nullable(i64()), "_last_updated_sequence_number"),
            literal(i64(), Field::create_field<TYPE_BIGINT>(77)));
    TableFilter row_id_table_filter {.conjunct = VExprContext::create_shared(row_id_filter),
                                     .global_indices = {GlobalIndex(0)}};
    TableFilter sequence_table_filter {.conjunct = VExprContext::create_shared(sequence_filter),
                                       .global_indices = {GlobalIndex(1)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({row_id_table_filter, sequence_table_filter},
                                           table_schema, &request)
                        .ok());

    EXPECT_TRUE(request.conjuncts.empty());
    EXPECT_TRUE(request.predicate_columns.empty());
    EXPECT_EQ(projection_ids(request.non_predicate_columns),
              std::vector<int32_t>({2147483540, 2147483539}));
}

TEST(ColumnMapperConstantTest, GenericByNameKeepsRowLineageNamesPhysical) {
    const std::vector<ColumnDefinition> table_schema = {
            name_col("_row_id", make_nullable(i64())),
            name_col("_last_updated_sequence_number", make_nullable(i64())),
    };
    const std::vector<ColumnDefinition> file_schema = {
            name_col("_row_id", make_nullable(i64()), 0),
            name_col("_last_updated_sequence_number", make_nullable(i64()), 1),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());
    ASSERT_EQ(mapper.mappings().size(), 2);
    EXPECT_EQ(mapper.mappings()[0].virtual_column_type, TableVirtualColumnType::INVALID);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::COPY_DIRECTLY);
    EXPECT_EQ(mapper.mappings()[1].virtual_column_type, TableVirtualColumnType::INVALID);
    EXPECT_EQ(mapper.mappings()[1].filter_conversion, FilterConversionType::COPY_DIRECTLY);
}

TEST(ColumnMapperConstantTest, MissingRowLineageDefaultExprStillUsesVirtualMapping) {
    auto id_column = field_id_col("id", 1, make_nullable(i32()));
    auto row_id_column = field_id_col("renamed_row_id", 2147483540, make_nullable(i64()));
    row_id_column.default_expr = VExprContext::create_shared(
            literal(make_nullable(i64()), Field::create_field<TYPE_BIGINT>(0)));
    auto sequence_column =
            field_id_col("renamed_last_updated_sequence_number", 2147483539, make_nullable(i64()));
    sequence_column.default_expr = VExprContext::create_shared(
            literal(make_nullable(i64()), Field::create_field<TYPE_BIGINT>(0)));

    const std::vector<ColumnDefinition> table_schema = {id_column, row_id_column, sequence_column};
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("id", 1, make_nullable(i32()), 0),
            field_id_col("name", 2, make_nullable(str()), 1),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID,
                              .enable_row_lineage_virtual_columns = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 3);
    expect_mapping(mapper.mappings()[0], 0, "id", 0, "id", make_nullable(i32()),
                   make_nullable(i32()));
    EXPECT_EQ(mapper.mappings()[1].virtual_column_type, TableVirtualColumnType::ROW_ID);
    EXPECT_FALSE(mapper.mappings()[1].constant_index.has_value());
    EXPECT_EQ(mapper.mappings()[2].virtual_column_type,
              TableVirtualColumnType::LAST_UPDATED_SEQUENCE_NUMBER);
    EXPECT_FALSE(mapper.mappings()[2].constant_index.has_value());
    EXPECT_TRUE(mapper.constant_map().empty());
}

TEST(ColumnMapperConstantTest, ByFieldIdDoesNotTreatSameNameDifferentIdAsRowLineage) {
    const std::vector<ColumnDefinition> table_schema = {
            field_id_col("_row_id", 100, make_nullable(i64())),
            field_id_col("_last_updated_sequence_number", 101, make_nullable(i64())),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("_row_id", 100, make_nullable(i64()), 0),
            field_id_col("_last_updated_sequence_number", 101, make_nullable(i64()), 1),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    ASSERT_EQ(mapper.mappings().size(), 2);
    expect_mapping(mapper.mappings()[0], 0, "_row_id", 0, "_row_id", make_nullable(i64()),
                   make_nullable(i64()));
    EXPECT_EQ(mapper.mappings()[0].virtual_column_type, TableVirtualColumnType::INVALID);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::COPY_DIRECTLY);
    expect_mapping(mapper.mappings()[1], 1, "_last_updated_sequence_number", 1,
                   "_last_updated_sequence_number", make_nullable(i64()), make_nullable(i64()));
    EXPECT_EQ(mapper.mappings()[1].virtual_column_type, TableVirtualColumnType::INVALID);
    EXPECT_EQ(mapper.mappings()[1].filter_conversion, FilterConversionType::COPY_DIRECTLY);
}

TEST(ColumnMapperConstantTest, FileAliasesCannotProvideSplitConstants) {
    auto target = field_id_col("target", 9, i32());
    target.is_partition_key = true;
    target.has_name_mapping = true;
    target.name_mapping = {"other"};
    const std::map<std::string, Field> values {{"other", Field::create_field<TYPE_INT>(43)}};
    EXPECT_EQ(find_partition_value(target, values), nullptr);
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({target}, values, {field_id_col("old", 9, i32(), 0)}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_EQ(mapper.mappings()[0].file_local_id, 0);
    EXPECT_FALSE(mapper.mappings()[0].constant_index.has_value());
    target.is_partition_key = false;
    EXPECT_EQ(find_partition_value(target, values), nullptr);
}

TEST(ColumnMapperCreateMappingTest, ExplicitAliasesUseExactPhysicalSpelling) {
    auto target = field_id_col("target", 9, i32());
    target.has_name_mapping = true;
    target.name_mapping = {"Code"};
    const std::vector<ColumnDefinition> file {name_col("code", i32(), 0),
                                              name_id_col("code", "Code", i32(), 1)};
    EXPECT_EQ(find_column_by_name(target, file), &file[1]);
    target.name_mapping.clear();
    EXPECT_EQ(find_column_by_name(target, file), nullptr);
}

TEST(ColumnMapperConstantTest, PartitionAliasResolvesRenamedValue) {
    auto partition_column = name_col("current_dt", str());
    partition_column.name_mapping = {"legacy_dt"};
    partition_column.is_partition_key = true;

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(
                              {partition_column},
                              {{"legacy_dt", Field::create_field<TYPE_STRING>("2026-06-11")}}, {})
                        .ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    expect_constant(mapper, mapper.mappings()[0], 0, str());
}

TEST(ColumnMapperConstantTest, PartitionConstantFilterEntryDoesNotReadFileColumns) {
    auto partition_column = name_col("part", i32());
    partition_column.is_partition_key = true;

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({partition_column},
                                      {{"part", Field::create_field<TYPE_INT>(7)}}, {})
                        .ok());

    TableFilter filter {
            .conjunct = VExprContext::create_shared(int_gt(table_slot(0, 0, i32(), "part"), 1)),
            .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {partition_column}, &request).ok());

    ASSERT_EQ(mapper.filter_entries().size(), 1);
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(0)).is_constant());
    EXPECT_EQ(mapper.filter_entries().at(GlobalIndex(0)).constant_index(),
              *mapper.mappings()[0].constant_index);
    EXPECT_TRUE(request.local_positions.empty());
    EXPECT_TRUE(request.predicate_columns.empty());
    EXPECT_TRUE(request.non_predicate_columns.empty());
    EXPECT_TRUE(request.conjuncts.empty());
}

TEST(ColumnMapperConstantTest, DefaultConstantFilterEntryUsesDefaultExpression) {
    auto default_column = name_col("new_value", i32());
    default_column.default_expr =
            VExprContext::create_shared(literal(i32(), Field::create_field<TYPE_INT>(42)));

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({default_column}, {}, {}).ok());

    TableFilter filter {.conjunct = VExprContext::create_shared(
                                int_gt(table_slot(0, 0, i32(), "new_value"), 1)),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {default_column}, &request).ok());

    ASSERT_EQ(mapper.filter_entries().size(), 1);
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(0)).is_constant());
    const auto constant_index = mapper.filter_entries().at(GlobalIndex(0)).constant_index();
    EXPECT_EQ(constant_index, *mapper.mappings()[0].constant_index);
    EXPECT_EQ(mapper.constant_map().get(constant_index).expr, default_column.default_expr);
    EXPECT_TRUE(request.local_positions.empty());
    EXPECT_TRUE(request.predicate_columns.empty());
    EXPECT_TRUE(request.non_predicate_columns.empty());
    EXPECT_TRUE(request.conjuncts.empty());
}

TEST(ColumnMapperConstantTest, MixedConstantAndFileFilterKeepsOnlyFileScanColumn) {
    auto partition_column = name_col("part", i32());
    partition_column.is_partition_key = true;
    const auto file_column = name_col("score", i32(), 3);
    const std::vector<ColumnDefinition> table_schema = {partition_column, file_column};
    const std::vector<ColumnDefinition> file_schema = {file_column};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {{"part", Field::create_field<TYPE_INT>(7)}},
                                      file_schema)
                        .ok());

    TableFilter constant_filter {
            .conjunct = VExprContext::create_shared(int_gt(table_slot(0, 0, i32(), "part"), 1)),
            .global_indices = {GlobalIndex(0)}};
    TableFilter file_filter {
            .conjunct = VExprContext::create_shared(int_gt(table_slot(1, 1, i32(), "score"), 10)),
            .global_indices = {GlobalIndex(1)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({constant_filter, file_filter}, table_schema, &request)
                        .ok());

    ASSERT_EQ(mapper.filter_entries().size(), 2);
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(0)).is_constant());
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(1)).is_local());
    EXPECT_EQ(mapper.filter_entries().at(GlobalIndex(1)).local_index(), LocalIndex(0));
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(3));
    EXPECT_TRUE(request.non_predicate_columns.empty());
}

// ----------------------------------------------------------------------
// L1 direct filter localization tests.
// These tests call localize_filters() directly to pin the core interface
// contract apart from create_scan_request() initialization.
// ----------------------------------------------------------------------

TEST(ColumnMapperLocalizeFiltersTest, VisibleLocalFilterAddsPredicateColumnAndConjunct) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {name_col("id", int_type)};
    const std::vector<ColumnDefinition> file_schema = {name_col("id", int_type, 7)};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    TableFilter filter {.conjunct = VExprContext::create_shared(table_slot(11, 0, int_type, "id")),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.localize_filters({filter}, &request).ok());

    EXPECT_TRUE(request.non_predicate_columns.empty());
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(7));
    ASSERT_EQ(request.local_positions.size(), 1);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(7)), LocalIndex(0));
    ASSERT_EQ(mapper.filter_entries().size(), 1);
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(0)).is_local());
    EXPECT_EQ(mapper.filter_entries().at(GlobalIndex(0)).local_index(), LocalIndex(0));

    ASSERT_EQ(request.conjuncts.size(), 1);
    const auto* localized_slot = assert_cast<const VSlotRef*>(request.conjuncts[0]->root().get());
    EXPECT_EQ(localized_slot->slot_id(), 11);
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_EQ(localized_slot->column_name(), "id");
    EXPECT_TRUE(localized_slot->data_type()->equals(*int_type));
}

// DORIS-29685: an ID-less Parquet file is matched by positional ids, so a struct root can be
// mapped while its children stay unmatched. Final materialization then substitutes NULL for those
// children, which means the physical slot no longer carries the table value: a whole-root predicate
// such as LIKE(CAST(s AS STRING), '%null%') must stay above NativeTableReader instead of being evaluated
// on the raw file slot (which would still see the child's physical value and drop the row).
TEST(ColumnMapperLocalizeFiltersTest, PartiallyMappedStructRootPredicateStaysAboveFileReader) {
    auto table_struct = struct_col("s", 1, {field_id_col("inner", 2, i32())});
    // Positional fallback stamped the root only; the child keeps its physical name identifier.
    auto file_struct = struct_col("s", 1, {name_col("inner", i32(), 0)}, 0);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    ASSERT_TRUE(mapper.mappings()[0].file_local_id.has_value());
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 1);
    EXPECT_FALSE(mapper.mappings()[0].child_mappings[0].file_local_id.has_value());
    EXPECT_FALSE(mapper.mappings()[0].is_trivial);

    auto cast_to_string = cast_expr(table_slot(11, 0, table_struct.type, "s"), str());
    TableFilter filter {
            .conjunct = VExprContext::create_shared(like_expr(cast_to_string, "%null%")),
            .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.localize_filters({filter}, &request).ok());

    // No file-local copy of the predicate: the row must be filtered on the materialized
    // {"inner": null} value, not on the physical {"inner": <file value>}.
    EXPECT_TRUE(request.conjuncts.empty());
}

TEST(ColumnMapperLocalizeFiltersTest, ArrayMapRequiresTableStructNamesAndOrder) {
    auto items = [](const std::string& second, bool reordered) {
        auto a = field_id_col("a", 12, make_nullable(i32()), reordered ? 1 : 0);
        auto b = field_id_col(second, 13, make_nullable(i32()), reordered ? 0 : 1);
        if (reordered) {
            std::swap(a, b);
        }
        auto element = struct_col("element", 11, {a, b}, 0);
        element.type = make_nullable(element.type);
        auto array = array_col("items", 10, element, 0);
        array.type = make_nullable(array.type);
        return array;
    };
    enum class Layout { MATCHING, REORDERED, RENAMED, RENAMED_FULL_TYPE_ONLY };
    auto check_layout = [&](TableColumnMappingMode mode, Layout layout) {
        const bool reordered = layout == Layout::REORDERED;
        const bool renamed = layout == Layout::RENAMED || layout == Layout::RENAMED_FULL_TYPE_ONLY;
        auto table = items("renamed_b", false);
        auto file = items(renamed ? "b" : "renamed_b", reordered);
        auto expected = field_id_col("expected", 14, make_nullable(str()), 1);
        if (mode == TableColumnMappingMode::BY_NAME) {
            set_name_identifiers(&table, 0);
            set_name_identifiers(&file, 0);
            set_name_identifiers(&expected, 1);
        }
        if (layout == Layout::RENAMED_FULL_TYPE_ONLY) {
            table.children.clear();
        }
        ASSERT_TRUE(table.type->equals(*file.type));
        TableColumnMapper mapper({.mode = mode}, {.independent_predicate_projection = true});
        ASSERT_TRUE(mapper.create_mapping({table, expected}, {}, {file, expected}).ok());

        // element_at(array_map(e -> try_cast(e AS STRING), items), 1) = expected
        auto call = std::make_shared<TestFunctionExpr>(
                "array_map", make_nullable(std::make_shared<DataTypeArray>(expected.type)),
                TExprNodeType::LAMBDA_FUNCTION_CALL_EXPR);
        call->add_child(std::make_shared<TestFunctionExpr>(
                "e -> try_cast(e AS STRING)", expected.type, TExprNodeType::LAMBDA_FUNCTION_EXPR));
        call->add_child(table_slot(11, 0, table.type, "items"));
        auto predicate = binary_predicate(TExprOpcode::EQ, array_element_at(call, expected.type, 1),
                                          table_slot(12, 1, expected.type, "expected"));
        TableFilter filter {.conjunct = VExprContext::create_shared(predicate),
                            .global_indices = {GlobalIndex(0), GlobalIndex(1)}};
        FileScanRequest request;
        ASSERT_TRUE(mapper.create_scan_request({filter}, {table, expected}, &request).ok());
        EXPECT_EQ(mapper.mappings()[0].is_trivial, !reordered);
        EXPECT_EQ(request.conjuncts.empty(), layout != Layout::MATCHING);
    };
    check_layout(TableColumnMappingMode::BY_NAME, Layout::MATCHING);
    check_layout(TableColumnMappingMode::BY_NAME, Layout::REORDERED);
    check_layout(TableColumnMappingMode::BY_FIELD_ID, Layout::MATCHING);
    check_layout(TableColumnMappingMode::BY_FIELD_ID, Layout::RENAMED);
    check_layout(TableColumnMappingMode::BY_FIELD_ID, Layout::RENAMED_FULL_TYPE_ONLY);
}

TEST_F(ColumnMapperCastTest, ArrayMapWaitsForCapturedStringTruncation) {
    const auto city =
            name_col("city", make_nullable(std::make_shared<DataTypeString>(3, TYPE_VARCHAR)), 0);
    auto lengths = array_col("lengths", -1, name_col("element", make_nullable(i32())));
    lengths.type = make_nullable(lengths.type);
    set_name_identifiers(&lengths, 1);

    auto length = std::make_shared<TestFunctionExpr>("length", make_nullable(i32()));
    length->add_child(table_slot(20, 0, city.type, "city"));
    auto three = literal(i32(), Field::create_field<TYPE_INT>(3));
    auto make_filter = [&](const VExprSPtr& rhs, const VExprSPtr& needle,
                           std::vector<GlobalIndex> indices) {
        auto x = std::make_shared<TestFunctionExpr>("x", make_nullable(i32()),
                                                    TExprNodeType::COLUMN_REF);
        auto lambda = std::make_shared<TestFunctionExpr>("lambda", make_nullable(u8()),
                                                         TExprNodeType::LAMBDA_FUNCTION_EXPR);
        lambda->add_child(binary_predicate(TExprOpcode::EQ, x, rhs));
        auto call = std::make_shared<TestFunctionExpr>(
                "array_map", make_nullable(std::make_shared<DataTypeArray>(make_nullable(u8()))),
                TExprNodeType::LAMBDA_FUNCTION_CALL_EXPR);
        call->add_child(lambda);
        call->add_child(table_slot(21, 1, lengths.type, "lengths"));
        auto contains = std::make_shared<TestFunctionExpr>("array_contains", make_nullable(u8()));
        contains->add_child(call);
        contains->add_child(needle);
        return TableFilter {.conjunct = VExprContext::create_shared(contains),
                            .global_indices = std::move(indices)};
    };

    // For city='hangzhou' and lengths=[3], truncating to 'han' changes both predicates.
    // array_contains(array_map(x -> x = length(city), lengths), TRUE)
    // array_contains(array_map(x -> x = 3, lengths), length(city) = 3)
    const auto yes = literal(u8(), Field::create_field<TYPE_BOOLEAN>(true));
    const auto captured = make_filter(length, yes, {GlobalIndex(0), GlobalIndex(1)});
    const auto sibling = make_filter(three, binary_predicate(TExprOpcode::EQ, length, three),
                                     {GlobalIndex(0), GlobalIndex(1)});
    const auto independent = make_filter(three, yes, {GlobalIndex(1)});
    auto check_filters = [&](bool truncate, DataTypePtr file_type, bool localized) {
        auto options = state.query_options();
        options.__set_truncate_char_or_varchar_columns(truncate);
        state.set_query_options(options);
        auto file_city = name_col("city", make_nullable(file_type), 0);
        TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME},
                                 {.independent_predicate_projection = true});
        ASSERT_TRUE(mapper.create_mapping({city, lengths}, {}, {file_city, lengths}).ok());
        FileScanRequest request;
        ASSERT_TRUE(mapper.create_scan_request({captured, sibling, independent}, {city, lengths},
                                               &request, &state)
                            .ok());
        ASSERT_EQ(request.conjuncts.size(), localized ? 3 : 1);
        // The independent predicate still runs in the reader and references only lengths.
        std::set<int> slots;
        request.conjuncts.back()->root()->collect_slot_column_ids(slots);
        EXPECT_EQ(slots.size(), 1);
    };
    check_filters(false, str(), true);
    check_filters(true, str(), false);
    check_filters(true, std::make_shared<DataTypeString>(3, TYPE_VARCHAR), true);
    check_filters(true, std::make_shared<DataTypeString>(8, TYPE_VARCHAR), false);
}

TEST_F(ColumnMapperCastTest, NullableFileRootsKeepRequiredPredicatesAboveReader) {
    const auto uuid = make_nullable(std::make_shared<DataTypeUUID>());
    for (auto type : {TYPE_ARRAY, TYPE_MAP, TYPE_UUID}) {
        for (bool table_nullable : {false, true}) {
            auto table_column =
                    type == TYPE_ARRAY ? array_col("value", -1, name_col("element", uuid))
                    : type == TYPE_MAP ? map_col("value", -1,
                                                 {name_col("key", str()), name_col("value", uuid)},
                                                 str(), uuid)
                                       : name_col("value", remove_nullable(uuid));
            if (table_nullable) {
                table_column.type = make_nullable(table_column.type);
            }
            set_name_identifiers(&table_column, -1);
            auto file_column = table_column;
            file_column.type = make_nullable(file_column.type);
            set_name_identifiers(&file_column, 5);
            auto slot = table_slot(0, 0, table_column.type, "value");
            auto item = type == TYPE_ARRAY ? array_element_at(slot, uuid, 2)
                        : type == TYPE_MAP ? element_at(slot, uuid, "absent")
                                           : slot;
            TableFilter filter {
                    .conjunct = VExprContext::create_shared(null_predicate(item, false)),
                    .global_indices = {GlobalIndex(0)}};
            TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
            ASSERT_TRUE(mapper.create_mapping({table_column}, {}, {file_column}).ok());
            FileScanRequest request;
            auto status = mapper.create_scan_request({filter}, {table_column}, &request, &state);
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(request.conjuncts.empty(), !table_nullable);
            EXPECT_EQ(request.predicate_columns.size() + request.non_predicate_columns.size(), 1);
        }
    }
}

TEST_F(ColumnMapperCastTest, StrictProjectedStringToUuidPrecedesFileFiltering) {
    const auto id = name_col("id", i32());
    const auto uuid = make_nullable(std::make_shared<DataTypeUUID>());
    const auto table_value = name_col("u", uuid);
    const auto file_id = name_col("id", i32(), 0);
    TableFilter filter {.conjunct = VExprContext::create_shared(binary_predicate(
                                TExprOpcode::EQ, table_slot(0, 0, id.type, "id"),
                                literal(id.type, Field::create_field<TYPE_INT>(1)))),
                        .global_indices = {GlobalIndex(0)}};
    auto missing = name_col("missing", i32());
    missing.default_expr =
            VExprContext::create_shared(literal(i32(), Field::create_field<TYPE_INT>(0)));
    TableFilter constant_filter {
            .conjunct = VExprContext::create_shared(int_gt(table_slot(2, 2, i32(), "missing"), 1)),
            .global_indices = {GlobalIndex(2)}};
    const std::vector<ColumnDefinition> projected = {id, table_value, missing};
    for (bool strict : {false, true}) {
        state.set_enable_strict_cast(strict);
        for (const auto& carrier : {make_nullable(str()), uuid}) {
            const auto file_value = name_col("u", carrier, 1);
            TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
            ASSERT_TRUE(mapper.create_mapping(projected, {}, {file_id, file_value}).ok());
            FileScanRequest request;
            ASSERT_TRUE(mapper.create_scan_request({constant_filter, filter}, projected, &request,
                                                   &state)
                                .ok());
            const bool must_validate = strict && !carrier->equals(*uuid);
            EXPECT_EQ(must_validate, request.conjuncts.empty());
            EXPECT_EQ(must_validate ? 0 : 2, request.constant_pruning_safe_table_filter_count);
        }
    }
}

TEST_F(ColumnMapperCastTest, ProjectedRequiredRootBlocksFilteringOnAnotherColumn) {
    const auto id = name_col("id", i32());
    for (const auto& value_type : {DataTypePtr(std::make_shared<DataTypeUUID>()), varbinary()}) {
        const auto value = name_col("value", value_type);
        auto file_id = name_col("id", make_nullable(i32()), 0);
        file_id.decoded_nullable = false;
        for (bool project_value : {false, true}) {
            for (bool physical_optional : {false, true}) {
                auto file_value = name_col("value", make_nullable(value.type), 1);
                file_value.decoded_nullable = physical_optional;
                const auto slot = table_slot(0, 0, id.type, "id");
                TableFilter filter {.conjunct = VExprContext::create_shared(binary_predicate(
                                            TExprOpcode::EQ, slot,
                                            literal(id.type, Field::create_field<TYPE_INT>(2)))),
                                    .global_indices = {GlobalIndex(0)}};
                const std::vector<ColumnDefinition> projected =
                        project_value ? std::vector {id, value} : std::vector {id};
                TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
                ASSERT_TRUE(mapper.create_mapping(projected, {}, {file_id, file_value}).ok());
                FileScanRequest request;
                ASSERT_TRUE(mapper.create_scan_request({filter}, projected, &request, &state).ok());
                // id=2 cannot hide a NULL in another projected required root. Unused roots and
                // physically REQUIRED UUIDs do not need this validation barrier.
                EXPECT_EQ(project_value && physical_optional, request.conjuncts.empty());
            }
        }
    }
}

TEST_F(ColumnMapperCastTest, ProjectedRequiredChildBlocksFilteringOnAnotherColumn) {
    const auto id = name_col("id", i32());
    auto value = struct_name_col("value", {name_col("child", i32())});
    value.type = make_nullable(value.type);
    auto file_id = name_col("id", make_nullable(i32()), 0);
    file_id.decoded_nullable = false;
    for (bool project_value : {false, true}) {
        for (bool physical_optional : {false, true}) {
            auto file_value =
                    struct_name_col("value", {name_col("child", make_nullable(i32()), 0)}, 1);
            file_value.type = make_nullable(file_value.type);
            file_value.decoded_nullable = true;
            file_value.children[0].decoded_nullable = physical_optional;
            const auto slot = table_slot(0, 0, id.type, "id");
            TableFilter filter {.conjunct = VExprContext::create_shared(binary_predicate(
                                        TExprOpcode::EQ, slot,
                                        literal(id.type, Field::create_field<TYPE_INT>(2)))),
                                .global_indices = {GlobalIndex(0)}};
            const std::vector<ColumnDefinition> projected =
                    project_value ? std::vector {id, value} : std::vector {id};
            TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
            ASSERT_TRUE(mapper.create_mapping(projected, {}, {file_id, file_value}).ok());
            FileScanRequest request;
            ASSERT_TRUE(mapper.create_scan_request({filter}, projected, &request, &state).ok());
            // A nullable struct parent does not permit NULL in a required child of a present parent.
            EXPECT_EQ(project_value && physical_optional, request.conjuncts.empty());
        }
    }
}

TEST_F(ColumnMapperCastTest, StructPresenceKeepsIndependentPredicateUnlessValidationIsRequired) {
    const auto id = name_col("id", i32());
    const auto file_id = name_col("id", i32(), 0);
    auto file_payload = struct_name_col("payload", {name_col("old", i32(), 0)}, 1);
    file_payload.type = make_nullable(file_payload.type);
    auto check = [&](const ColumnDefinition& added, bool nullable_parent, size_t expected_filters) {
        auto payload = struct_name_col("payload", {added});
        if (nullable_parent) {
            payload.type = make_nullable(payload.type);
        }
        TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
        ASSERT_TRUE(mapper.create_mapping({id, payload}, {}, {file_id, file_payload}).ok());
        TableFilter filter {.conjunct = VExprContext::create_shared(binary_predicate(
                                    TExprOpcode::EQ, table_slot(0, 0, id.type, "id"),
                                    literal(id.type, Field::create_field<TYPE_INT>(42)))),
                            .global_indices = {GlobalIndex(0)}};
        FileScanRequest request;
        ASSERT_TRUE(mapper.create_scan_request({filter}, {id, payload}, &request, &state).ok());
        const auto projection =
                std::ranges::find(request.non_predicate_columns, 1, &LocalColumnIndex::local_id);
        ASSERT_NE(projection, request.non_predicate_columns.end());
        EXPECT_TRUE(projection->is_null_only());
        EXPECT_EQ(request.conjuncts.size(), expected_filters);
    };
    auto added = name_col("added", make_nullable(i32()));
    check(added, true, 1);
    check(added, false, 0);
    added.default_expr =
            VExprContext::create_shared(literal(added.type, Field::create_field<TYPE_INT>(7)));
    check(added, true, 1);
    // An invalid default must still reach table nullability validation.
    added.default_expr = VExprContext::create_shared(literal(added.type, Field {}));
    added.type = i32();
    check(added, true, 0);
}

TEST_F(ColumnMapperCastTest, ProjectedNullableCastRetainsIndependentFiltering) {
    const auto id = name_col("id", i32());
    const auto value = name_col("value", make_nullable(i32()));
    auto file_id = name_col("id", make_nullable(i32()), 0);
    file_id.decoded_nullable = false;
    const auto file_value = name_col("value", make_nullable(i64()), 1);
    const auto slot = table_slot(0, 0, id.type, "id");
    TableFilter filter {
            .conjunct = VExprContext::create_shared(binary_predicate(
                    TExprOpcode::EQ, slot, literal(id.type, Field::create_field<TYPE_INT>(2)))),
            .global_indices = {GlobalIndex(0)}};
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({id, value}, {}, {file_id, file_value}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {id, value}, &request, &state).ok());
    // A narrowing conversion may yield NULL here because the table value is nullable.
    ASSERT_EQ(1, request.conjuncts.size());
}

std::unique_ptr<TableColumnMapper> make_parquet_mapper(TableColumnMapperOptions options) {
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    parquet::ParquetReader reader(properties, description, nullptr, nullptr);
    return reader.create_column_mapper(options);
}

void make_parquet_int_column(bool physical_optional, ColumnDefinition* file) {
    tparquet::SchemaElement root;
    root.__set_name("schema");
    root.__set_num_children(1);
    tparquet::SchemaElement leaf;
    leaf.__set_name("value");
    leaf.__set_type(tparquet::Type::INT32);
    leaf.__set_repetition_type(physical_optional ? tparquet::FieldRepetitionType::OPTIONAL
                                                 : tparquet::FieldRepetitionType::REQUIRED);
    parquet::NativeFieldDescriptor native;
    ASSERT_TRUE(native.parse_from_thrift({root, leaf}).ok());
    std::vector<std::unique_ptr<parquet::ParquetColumnSchema>> schema;
    ASSERT_TRUE(parquet::build_parquet_column_schema(native, &schema).ok());
    ASSERT_EQ(1, schema.size());
    EXPECT_EQ(physical_optional, schema[0]->type->is_nullable());
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    parquet::ParquetReader reader(properties, description, nullptr, nullptr);
    reader._fill_column_definition(*schema[0], file);
    ASSERT_TRUE(file->type->is_nullable());
}

void check_localized_equality(const VExprContextSPtr& context, const DataTypePtr& file_type,
                              RuntimeState* state) {
    auto column = file_type->create_column();
    column->insert(Field::create_field<TYPE_INT>(20));
    Block block {{std::move(column), file_type, "value"}};
    ASSERT_TRUE(context->prepare(state, RowDescriptor()).ok());
    ASSERT_TRUE(context->open(state).ok());
    ColumnPtr result;
    const auto status = context->root()->execute_column(context.get(), &block, nullptr, 1, result);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(result->get_bool(0));
    context->close();
}

void check_required_root_localization(bool physical_optional, RuntimeState* state) {
    SCOPED_TRACE(physical_optional);
    ColumnDefinition file;
    ASSERT_NO_FATAL_FAILURE(make_parquet_int_column(physical_optional, &file));
    const auto table = name_col("value", i32());
    const auto slot = table_slot(0, 0, table.type, "value");
    const auto boundary = literal(table.type, Field::create_field<TYPE_INT>(20));
    const auto equality = executable_binary_predicate(TExprOpcode::EQ, slot, boundary);
    auto in = create_in_predicate();
    in->add_child(slot);
    in->add_child(boundary);
    auto abs = std::make_shared<TestFunctionExpr>("abs", i64());
    abs->add_child(slot);
    const auto abs_equality = binary_predicate(TExprOpcode::EQ, abs,
                                               literal(i64(), Field::create_field<TYPE_BIGINT>(2)));
    for (const auto& predicate : {equality, in, null_predicate(slot, false), abs_equality}) {
        SCOPED_TRACE(predicate->expr_name());
        TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
        ASSERT_TRUE(mapper.create_mapping({table}, {}, {file}).ok());
        TableFilter filter {.conjunct = VExprContext::create_shared(predicate),
                            .global_indices = {GlobalIndex(0)}};
        FileScanRequest request;
        ASSERT_TRUE(mapper.create_scan_request({filter}, {table}, &request, state).ok());
        ASSERT_EQ(physical_optional || predicate == abs_equality, request.conjuncts.empty());
        if (!physical_optional && predicate == equality) {
            check_localized_equality(request.conjuncts.front(), file.type, state);
        }
    }
}

TEST_F(ColumnMapperCastTest, ParquetPhysicalNullabilityControlsRequiredRootLocalization) {
    check_required_root_localization(false, &state);
    check_required_root_localization(true, &state);
}

TEST_F(ColumnMapperCastTest, PhysicalRequiredCarriersRetainRuntimeNullabilityInLocalizedCasts) {
    const auto uuid = make_nullable(std::make_shared<DataTypeUUID>());
    for (auto kind : {TYPE_ARRAY, TYPE_MAP, TYPE_BIGINT}) {
        SCOPED_TRACE(kind);
        auto table = kind == TYPE_ARRAY ? array_col("value", -1, name_col("element", uuid))
                     : kind == TYPE_MAP ? map_col("value", -1,
                                                  {name_col("key", str()), name_col("value", uuid)},
                                                  str(), uuid)
                                        : name_col("value", i64());
        set_name_identifiers(&table, -1);
        auto file = table;
        file.type = make_nullable(kind == TYPE_BIGINT ? i32() : table.type);
        file.decoded_nullable = false;
        set_name_identifiers(&file, 0);
        TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
        ASSERT_TRUE(mapper.create_mapping({table}, {}, {file}).ok());
        TableFilter filter {.conjunct = VExprContext::create_shared(
                                    null_predicate(table_slot(0, 0, table.type, "value"), false)),
                            .global_indices = {GlobalIndex(0)}};
        FileScanRequest request;
        ASSERT_TRUE(mapper.create_scan_request({filter}, {table}, &request, &state).ok());
        ASSERT_EQ(1, request.conjuncts.size());
        auto column = file.type->create_column();
        auto& nullable = assert_cast<ColumnNullable&>(*column);
        nullable.get_nested_column().insert_default();
        nullable.get_null_map_data().push_back(0);
        Block block {{std::move(column), file.type, "value"}};
        VExprSPtr value;
        ASSERT_TRUE(request.conjuncts[0]->root()->children()[0]->deep_clone(&value).ok());
        auto context = VExprContext::create_shared(std::move(value));
        int result = -1;
        const auto status = prepare_open_execute(context.get(), &block, &result);
        EXPECT_TRUE(status.ok()) << status;
        if (status.ok()) {
            EXPECT_EQ(1, block.get_by_position(result).column->size());
            EXPECT_FALSE(block.get_by_position(result).column->is_null_at(0));
            EXPECT_TRUE(remove_nullable(block.get_by_position(result).type)->equals(*table.type));
        }
        context->close();

        // A rewritten filter may be supplied again for another split; keep its cast depth stable.
        TableFilter previous {.conjunct = request.conjuncts[0], .global_indices = {GlobalIndex(0)}};
        FileScanRequest repeated;
        ASSERT_TRUE(mapper.create_scan_request({previous}, {table}, &repeated, &state).ok());
        ASSERT_EQ(1, repeated.conjuncts.size());
        const auto& repeated_value = repeated.conjuncts[0]->root()->children()[0];
        if (kind == TYPE_BIGINT) {
            ASSERT_TRUE(is_cast_expr(repeated_value));
            EXPECT_TRUE(repeated_value->children()[0]->is_slot_ref());
        } else {
            EXPECT_TRUE(repeated_value->is_slot_ref());
        }
    }
}

TEST_F(ColumnMapperCastTest, RequiredNullableCarriersKeepLossyConversionsAboveReader) {
    for (bool floating : {false, true}) {
        const auto table = name_col("value", floating ? i64() : i32());
        auto file = name_col("value", make_nullable(floating ? f64() : i64()), 0);
        file.decoded_nullable = false;
        TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
        ASSERT_TRUE(mapper.create_mapping({table}, {}, {file}).ok());
        TableFilter filter {.conjunct = VExprContext::create_shared(
                                    null_predicate(table_slot(0, 0, table.type, "value"), false)),
                            .global_indices = {GlobalIndex(0)}};
        FileScanRequest request;
        ASSERT_TRUE(mapper.create_scan_request({filter}, {table}, &request, &state).ok());
        // A physically present value can overflow to NULL during conversion to the required type.
        EXPECT_TRUE(request.conjuncts.empty());
    }
}

TEST_F(ColumnMapperCastTest, NullableFileRootsKeepComparisonAndInAboveReader) {
    for (bool table_nullable : {false, true}) {
        for (bool with_global_indices : {false, true}) {
            for (int predicate_kind = 0; predicate_kind < 4; ++predicate_kind) {
                const auto table_type = table_nullable ? make_nullable(i64()) : i64();
                const auto table_column = name_col("value", table_type);
                const auto file_column = name_col("value", make_nullable(i32()), 5);
                const auto slot = table_slot(0, 0, table_type, "value");
                const auto boundary = literal(table_type, Field::create_field<TYPE_BIGINT>(20));
                VExprSPtr predicate;
                if (predicate_kind < 2) {
                    predicate =
                            binary_predicate(TExprOpcode::EQ, predicate_kind == 0 ? slot : boundary,
                                             predicate_kind == 0 ? boundary : slot);
                } else {
                    predicate = create_in_predicate(predicate_kind == 3);
                    predicate->add_child(slot);
                    predicate->add_child(boundary);
                }
                TableFilter filter {.conjunct = VExprContext::create_shared(predicate),
                                    .global_indices = {GlobalIndex(0)}};
                if (!with_global_indices) {
                    filter.global_indices.clear();
                }
                TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
                ASSERT_TRUE(mapper.create_mapping({table_column}, {}, {file_column}).ok());
                FileScanRequest request;
                auto status =
                        mapper.create_scan_request({filter}, {table_column}, &request, &state);
                ASSERT_TRUE(status.ok()) << status;
                // Filtering [NULL, 20] first would hide a violation of a required table root.
                EXPECT_EQ(request.conjuncts.empty(), !table_nullable)
                        << "predicate_kind=" << predicate_kind
                        << ", with_global_indices=" << with_global_indices;
            }
        }
    }
}

TEST(ColumnMapperLocalizeFiltersTest, VarbinaryFilterStaysAboveFileReader) {
    const auto binary_type = varbinary();
    const auto table_column = name_col("partition_key", binary_type);
    const auto file_column = name_col("partition_key", binary_type, 7);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_column}, {}, {file_column}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].is_trivial);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::FINALIZE_ONLY);

    const auto value = Field::create_field<TYPE_VARBINARY>(StringView("binary-value"));
    TableFilter filter {.conjunct = VExprContext::create_shared(binary_predicate(
                                TExprOpcode::EQ, table_slot(0, 0, binary_type, "partition_key"),
                                literal(binary_type, value))),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_column}, &request).ok());
    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(7));
    EXPECT_TRUE(request.conjuncts.empty());
}

TEST(ColumnMapperLocalizeFiltersTest, NestedVarbinaryFilterStaysAboveFileReader) {
    const auto table_column = struct_name_col(
            "payload", {name_col("id", i32()), name_col("binary_value", varbinary())});
    const auto file_column = struct_name_col(
            "payload", {name_col("id", i32(), 0), name_col("binary_value", varbinary(), 1)}, 7);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_column}, {}, {file_column}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::FINALIZE_ONLY);

    TableFilter filter {
            .conjunct = VExprContext::create_shared(table_slot(0, 0, table_column.type, "payload")),
            .global_indices = {GlobalIndex(0)}};
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_column}, &request).ok());
    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(7));
    EXPECT_TRUE(request.conjuncts.empty());
}

TEST(ColumnMapperLocalizeFiltersTest, ConstantFilterBuildsEntryWithoutFileScanColumn) {
    auto partition_column = name_col("part", i32());
    partition_column.is_partition_key = true;

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({partition_column},
                                      {{"part", Field::create_field<TYPE_INT>(7)}}, {})
                        .ok());

    TableFilter filter {.conjunct = VExprContext::create_shared(table_slot(3, 0, i32(), "part")),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.localize_filters({filter}, &request).ok());

    EXPECT_TRUE(request.predicate_columns.empty());
    EXPECT_TRUE(request.non_predicate_columns.empty());
    EXPECT_TRUE(request.local_positions.empty());
    EXPECT_TRUE(request.conjuncts.empty());
    ASSERT_EQ(mapper.filter_entries().size(), 1);
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(0)).is_constant());
    EXPECT_EQ(mapper.filter_entries().at(GlobalIndex(0)).constant_index(),
              mapper.mappings()[0].constant_index);
}

TEST(ColumnMapperLocalizeFiltersTest, PreservesExistingScanStateWhenAddingPredicateColumn) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            name_col("id", int_type),
            name_col("score", int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            name_col("id", int_type, 3),
            name_col("score", int_type, 4),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    TableFilter filter {.conjunct = VExprContext::create_shared(table_slot(2, 0, int_type, "id")),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    request.non_predicate_columns.push_back(LocalColumnIndex::top_level(LocalColumnId(4)));
    request.local_positions.emplace(LocalColumnId(4), LocalIndex(0));
    ASSERT_TRUE(mapper.localize_filters({filter}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(4));
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(3));
    ASSERT_EQ(request.local_positions.size(), 2);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(4)), LocalIndex(0));
    EXPECT_EQ(request.local_positions.at(LocalColumnId(3)), LocalIndex(1));
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(0)).is_local());
    EXPECT_EQ(mapper.filter_entries().at(GlobalIndex(0)).local_index(), LocalIndex(1));
}

// ----------------------------------------------------------------------
// L1 scan request and filter localization tests.
// These tests assert predicate/non-predicate split, local positions, hidden
// filter mappings, and nested predicate targets.
// ----------------------------------------------------------------------

TEST(ColumnMapperScanRequestTest, HiddenTopLevelFilterMappingUsesNameFallback) {
    const auto int_type = i32();
    const std::vector<ColumnDefinition> table_schema = {
            field_id_col("id", 1, int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            field_id_col("id", 1, int_type, 0),
            field_id_col("score", 2, int_type, 1),
    };

    auto filter_expr = int_gt(table_slot(7, 1, int_type, "score"), 10);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(1)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, table_schema, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(0));
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(1));
    EXPECT_EQ(request.predicate_only_columns, std::vector<LocalColumnId>({LocalColumnId(1)}));
    ASSERT_TRUE(mapper.filter_entries().at(GlobalIndex(1)).is_local());
    EXPECT_EQ(mapper.filter_entries().at(GlobalIndex(1)).local_index(), LocalIndex(1));
}

TEST(ColumnMapperScanRequestTest, OrdinaryPredicateSlotRetainsPayloadForScannerBoundary) {
    const auto int_type = i32();
    auto quantity = name_col("ss_quantity", int_type);
    auto tax = name_col("ss_ext_tax", int_type);
    const std::vector<ColumnDefinition> table_schema = {quantity, tax};
    const std::vector<ColumnDefinition> file_schema = {
            name_col("ss_quantity", int_type, 0),
            name_col("ss_ext_tax", int_type, 1),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());
    ASSERT_EQ(mapper.mappings().size(), 2);

    auto filter_expr = int_gt(table_slot(7, 0, int_type, "ss_quantity"), 20);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, table_schema, &request).ok());

    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(0));
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(1));
    // The scanner evaluates its table-level conjuncts after NativeTableReader returns, so a visible
    // predicate slot cannot be replaced with a default-valued placeholder at the file boundary.
    EXPECT_TRUE(request.predicate_only_columns.empty());
}

TEST(ColumnMapperScanRequestTest, StructAllAccessPathsAreEagerWithoutPredicateMapping) {
    const auto int_type = i32();
    const auto string_type = str();

    auto table_a = name_col("a", int_type);
    auto table_b = name_col("b", string_type);
    auto table_struct = struct_name_col("s", {table_a, table_b});

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", string_type, 1);
    auto file_c = name_col("c", int_type, 2);
    auto file_struct = struct_name_col("s", {file_a, file_b, file_c}, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    auto filter_expr =
            int_gt(struct_element(table_slot(0, 0, table_struct.type, "s"), int_type, "a"), 10);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request).ok());

    EXPECT_TRUE(request.non_predicate_columns.empty());
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(5));
    ASSERT_FALSE(request.predicate_columns[0].is_full());
    EXPECT_EQ(projection_ids(request.predicate_columns[0].children), std::vector<int32_t>({0, 1}));
}

TEST(ColumnMapperScanRequestTest, ArrayStructProjectionPrunesElementChildren) {
    const auto int_type = i32();
    const auto string_type = str();
    auto table_b = name_col("b", string_type);
    auto table_element = struct_name_col("element", {table_b});
    auto table_array = array_col("items", -1, table_element);
    table_array.identifier = Field::create_field<TYPE_STRING>("items");
    set_name_identifiers(&table_array, -1);

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", string_type, 1);
    auto file_element = struct_name_col("element", {file_a, file_b}, 0);
    auto file_array = array_col("items", -1, file_element, 4);
    file_array.identifier = Field::create_field<TYPE_STRING>("items");
    set_name_identifiers(&file_array, 4);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_array}, {}, {file_array}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_array}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(4));
    ASSERT_FALSE(projection.is_full());
    ASSERT_EQ(projection.children.size(), 1);
    EXPECT_EQ(projection.children[0].local_id(), 0);
    ASSERT_EQ(projection.children[0].children.size(), 1);
    EXPECT_EQ(projection.children[0].children[0].local_id(), 1);

    const auto* mapped_array = assert_cast<const DataTypeArray*>(
            remove_nullable(mapper.mappings()[0].file_type).get());
    const auto* mapped_element = assert_cast<const DataTypeStruct*>(
            remove_nullable(mapped_array->get_nested_type()).get());
    ASSERT_EQ(mapped_element->get_elements().size(), 1);
    EXPECT_EQ(mapped_element->get_element_name(0), "b");
}

TEST(ColumnMapperScanRequestTest, MapValueStructProjectionPrunesValueChildren) {
    const auto key_type = str();
    const auto int_type = i32();
    const auto string_type = str();

    auto table_value_b = name_col("b", string_type);
    auto table_value = struct_name_col("value", {table_value_b});
    auto table_map = map_col("m", -1, {table_value}, key_type, table_value.type);
    table_map.identifier = Field::create_field<TYPE_STRING>("m");
    set_name_identifiers(&table_map, -1);

    auto file_key = name_col("key", key_type, 0);
    auto file_value_a = name_col("a", int_type, 0);
    auto file_value_b = name_col("b", string_type, 1);
    auto file_value = struct_name_col("value", {file_value_a, file_value_b}, 1);
    auto file_map = map_col("m", -1, {file_key, file_value}, key_type, file_value.type, 6);
    file_map.identifier = Field::create_field<TYPE_STRING>("m");
    set_name_identifiers(&file_map, 6);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_map}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(6));
    ASSERT_FALSE(projection.is_full());
    ASSERT_EQ(projection.children.size(), 1);
    EXPECT_EQ(projection.children[0].local_id(), 1);
    ASSERT_EQ(projection.children[0].children.size(), 1);
    EXPECT_EQ(projection.children[0].children[0].local_id(), 1);

    const auto* mapped_map =
            assert_cast<const DataTypeMap*>(remove_nullable(mapper.mappings()[0].file_type).get());
    const auto* mapped_value =
            assert_cast<const DataTypeStruct*>(remove_nullable(mapped_map->get_value_type()).get());
    ASSERT_EQ(mapped_value->get_elements().size(), 1);
    EXPECT_EQ(mapped_value->get_element_name(0), "b");
}

// Scenario: a table struct projects only child `b`, while the file struct stores `a,b`.
// BY_NAME mapping should read only the physical child `b` and rebuild the mapped file type to the
// projected struct shape.
TEST(ColumnMapperScanRequestTest, StructProjectionPrunesChildrenByName) {
    const auto int_type = i32();
    const auto string_type = str();

    auto table_b = name_col("b", string_type);
    auto table_struct = struct_name_col("s", {table_b});
    set_name_identifiers(&table_struct, 0);

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", string_type, 1);
    auto file_struct = struct_name_col("s", {file_a, file_b}, 0);
    set_name_identifiers(&file_struct, 0);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_struct}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(0));
    ASSERT_FALSE(projection.is_full());
    ASSERT_EQ(projection.children.size(), 1);
    EXPECT_EQ(projection.children[0].local_id(), 1);

    ASSERT_EQ(mapper.mappings().size(), 1);
    const auto* projected_type = assert_cast<const DataTypeStruct*>(
            remove_nullable(mapper.mappings()[0].file_type).get());
    ASSERT_EQ(projected_type->get_elements().size(), 1);
    EXPECT_EQ(projected_type->get_element_name(0), "b");
}

// Scenario: a row filter reaches a struct child through an array element
// (`items[1].a > 5`). Identical table/file schemas can safely localize the complete accessor path.
TEST(ColumnMapperScanRequestTest, ArrayStructPathBuildsNestedPredicateFilter) {
    const auto int_type = i32();
    const auto string_type = str();

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", string_type, 1);
    auto file_element = struct_name_col("item", {file_a, file_b}, 0);
    auto file_array = array_col("items", -1, file_element, 0);
    set_name_identifiers(&file_array, 0);

    auto table_array = file_array;

    const auto item_type = file_element.type;
    auto item_expr = array_element_at(table_slot(0, 0, table_array.type, "items"), item_type, 1);
    auto filter_expr = int_gt(struct_element(item_expr, int_type, "a"), 5);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_array}, {}, {file_array}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {}, &request).ok());

    ASSERT_EQ(request.conjuncts.size(), 1);
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_TRUE(request.non_predicate_columns.empty());
    const auto& projection = request.predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(0));
    // Array indexing still needs the complete repeated sequence, while the localized accessor lets
    // Parquet metadata pruning resolve the selected struct leaf.
    EXPECT_TRUE(projection.is_full());
    EXPECT_TRUE(projection.children.empty());
}

// Production ARRAY and STRUCT accessors make their result nullable for missing indices and NULL
// parents. That execution nullability must not hide a required table child when deciding whether
// the file predicate may run before NativeTableReader's schema validation.
TEST(ColumnMapperScanRequestTest, ArrayStructPathKeepsNullableFileLeafAboveRequiredTableLeaf) {
    const auto required_int_type = i32();
    const auto nullable_int_type = make_nullable(required_int_type);

    auto table_a = name_col("a", required_int_type);
    auto table_element = struct_name_col("element", {table_a}, 0);
    auto table_array = array_col("items", -1, table_element, 0);
    set_name_identifiers(&table_array, 0);

    auto file_a = name_col("a", nullable_int_type, 0);
    auto file_element = struct_name_col("element", {file_a}, 0);
    auto file_array = array_col("items", -1, file_element, 0);
    set_name_identifiers(&file_array, 0);

    auto item_expr = array_element_at(table_slot(0, 0, table_array.type, "items"),
                                      make_nullable(table_element.type), 1);
    auto leaf_expr = struct_element(item_expr, nullable_int_type, "a");
    auto filter_expr = int_gt(leaf_expr, 10);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_array}, {}, {file_array}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_array}, &request).ok());
    EXPECT_TRUE(request.conjuncts.empty());
}

// ARRAY access projects every element child, so an unrelated narrowing sibling conversion must
// remain visible to NativeTableReader before any file-local predicate can discard its source row.
TEST(ColumnMapperScanRequestTest, ArrayStructPathKeepsLossyProjectedSiblingAtTableLevel) {
    const auto int_type = i32();
    const auto bigint_type = i64();

    auto table_a = name_col("a", int_type, 0);
    auto table_b = name_col("b", int_type, 1);
    auto table_element = struct_name_col("element", {table_a, table_b}, 0);
    auto table_array = array_col("items", -1, table_element, 0);
    set_name_identifiers(&table_array, 0);

    auto file_a = name_col("a", int_type, 0);
    auto file_b = name_col("b", bigint_type, 1);
    auto file_element = struct_name_col("element", {file_a, file_b}, 0);
    auto file_array = array_col("items", -1, file_element, 0);
    set_name_identifiers(&file_array, 0);

    auto item_expr = array_element_at(table_slot(0, 0, table_array.type, "items"),
                                      make_nullable(table_element.type), 1);
    auto leaf_expr = struct_element(item_expr, make_nullable(int_type), "a");
    auto filter_expr = int_gt(leaf_expr, 5);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_array}, {}, {file_array}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_array}, &request).ok());
    EXPECT_TRUE(request.conjuncts.empty());
}

// Scenario: a map value struct projects child `b`, while a row filter reads value child `a`.
// The filter is too complex to become a file-local nested predicate. Lazy demotion must move the
// merged projection to the non-predicate set without dropping either physical value child.
TEST(ColumnMapperScanRequestTest, MapFilterOnlyValueChildMergesWithOutputProjection) {
    const auto key_type = i32();
    const auto int_type = i32();
    const auto string_type = str();

    auto table_value_b = name_col("b", string_type);
    auto table_value = struct_name_col("value", {table_value_b});
    auto table_map = map_col("m", -1, {table_value}, key_type, table_value.type);
    auto predicate_value_a = name_col("a", int_type);
    auto predicate_value = struct_name_col("value", {predicate_value_a});
    table_map.has_predicate_access_paths = true;
    table_map.predicate_children = {std::move(predicate_value)};
    set_name_identifiers(&table_map, 0);

    auto file_key = name_col("key", key_type, 0);
    auto file_value_a = name_col("a", int_type, 0);
    auto file_value_b = name_col("b", string_type, 1);
    auto file_value = struct_name_col("value", {file_value_a, file_value_b}, 1);
    auto file_map = map_col("m", -1, {file_key, file_value}, key_type, file_value.type, 0);
    set_name_identifiers(&file_map, 0);

    auto full_value_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type}, Strings {"a", "b"});
    auto full_map_type = std::make_shared<DataTypeMap>(key_type, full_value_type);
    auto value_expr =
            struct_element(table_slot(0, 0, full_map_type, "m"), full_value_type, "value");
    auto filter_expr = int_gt(struct_element(value_expr, int_type, "a"), 5);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper->create_mapping({table_map}, {}, {file_map}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({filter}, {table_map}, &request).ok());

    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(0));
    ASSERT_FALSE(projection.is_full());
    ASSERT_EQ(projection.children.size(), 1);
    EXPECT_EQ(projection.children[0].local_id(), 1);
    EXPECT_EQ(projection_ids(projection.children[0].children), std::vector<int32_t>({0, 1}));
}

TEST(ColumnMapperScanRequestTest, DemotedRootKeepsRetainedRootFileBlockLayoutDense) {
    const auto int_type = i32();
    const auto string_type = str();

    auto table_value_b = name_col("b", string_type);
    auto table_value = struct_name_col("value", {table_value_b});
    auto table_map = map_col("m", -1, {table_value}, int_type, table_value.type);
    auto predicate_value_a = name_col("a", int_type);
    table_map.has_predicate_access_paths = true;
    table_map.predicate_children = {struct_name_col("value", {predicate_value_a})};
    set_name_identifiers(&table_map, 0);
    auto table_key = name_col("k", int_type);

    auto file_key = name_col("key", int_type, 0);
    auto file_value_a = name_col("a", int_type, 0);
    auto file_value_b = name_col("b", string_type, 1);
    auto file_value = struct_name_col("value", {file_value_a, file_value_b}, 1);
    auto file_map = map_col("m", -1, {file_key, file_value}, int_type, file_value.type, 0);
    set_name_identifiers(&file_map, 0);
    auto file_scalar = name_col("k", int_type, 1);

    auto full_value_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type}, Strings {"a", "b"});
    auto full_map_type = std::make_shared<DataTypeMap>(int_type, full_value_type);
    auto value_expr =
            struct_element(table_slot(0, 0, full_map_type, "m"), full_value_type, "value");
    TableFilter rejected_filter {.conjunct = VExprContext::create_shared(
                                         int_gt(struct_element(value_expr, int_type, "a"), 5)),
                                 .global_indices = {GlobalIndex(0)}};
    TableFilter retained_filter {
            .conjunct = VExprContext::create_shared(int_gt(table_slot(1, 1, int_type, "k"), 5)),
            .global_indices = {GlobalIndex(1)}};

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper->create_mapping({table_map, table_key}, {}, {file_map, file_scalar}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({rejected_filter, retained_filter},
                                            {table_map, table_key}, &request)
                        .ok());

    ASSERT_EQ(request.conjuncts.size(), 1);
    EXPECT_EQ(request.block_column_count(), 2);
    EXPECT_EQ(request.local_positions.at(LocalColumnId(0)), LocalIndex(0));
    EXPECT_EQ(request.local_positions.at(LocalColumnId(1)), LocalIndex(1));
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(request.conjuncts[0]->root()->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 1);
}

// Scenario: when projected struct children are an in-order prefix of the file struct, the mapper can
// read those physical children directly without rebuilding the file-side complex type.
TEST(ColumnMapperScanRequestTest, MatchingProjectedStructDoesNotNeedComplexRematerialize) {
    const auto int_type = i32();
    const auto string_type = str();

    auto table_a = field_id_col("a", 1, int_type);
    auto table_b = field_id_col("b", 2, string_type);
    auto table_struct = struct_col("s", 10, {table_a, table_b});

    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, string_type, 1);
    auto file_c = field_id_col("c", 3, int_type, 2);
    auto file_struct = struct_col("s", 10, {file_a, file_b, file_c}, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].is_trivial);

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_struct}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_FALSE(projection.is_full());
    EXPECT_EQ(projection_ids(projection.children), std::vector<int32_t>({0, 1}));
    EXPECT_TRUE(mapper.mappings()[0].is_trivial);
}

// Scenario: Iceberg field-id mapping sees a renamed struct child, but the physical child order and
// types still match, so projection remains a full physical read instead of rebuilding a new type.
TEST(ColumnMapperScanRequestTest, RenameOnlyProjectedStructDoesNotRebuildFileProjection) {
    const auto int_type = i32();

    auto table_a = field_id_col("a", 1, int_type);
    auto table_renamed_b = field_id_col("renamed_b", 2, int_type);
    auto table_struct = struct_col("s", 10, {table_a, table_renamed_b});

    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, int_type, 1);
    auto file_struct = struct_col("s", 10, {file_a, file_b}, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].is_trivial);
    EXPECT_EQ(mapper.mappings()[0].projected_file_children.size(),
              mapper.mappings()[0].original_file_children.size());
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 2);
    EXPECT_EQ(mapper.mappings()[0].child_mappings[1].table_column_name, "renamed_b");
    EXPECT_EQ(mapper.mappings()[0].child_mappings[1].file_column_name, "b");

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_struct}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_TRUE(request.non_predicate_columns[0].is_full());
    EXPECT_TRUE(request.non_predicate_columns[0].children.empty());
    EXPECT_TRUE(mapper.mappings()[0].is_trivial);
}

// Scenario: FE access paths are the sole contract for nested predicate projection. If a filter
// references a Struct child absent from all_access_paths and no predicate_access_paths were sent,
// File Scanner V2 must not infer and append that child from the expression.
TEST(ColumnMapperScanRequestTest, MissingPredicateAccessPathsDoNotInferStructProjection) {
    const auto int_type = i32();
    const auto string_type = str();

    auto table_a = field_id_col("a", 1, int_type);
    auto table_b = field_id_col("b", 2, string_type);
    auto table_struct = struct_col("s", 10, {table_a, table_b});
    auto full_table_c = field_id_col("c", 3, int_type);
    auto full_table_struct = struct_col("s", 10, {table_a, table_b, full_table_c});

    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, string_type, 1);
    auto file_c = field_id_col("c", 3, int_type, 2);
    auto file_struct = struct_col("s", 10, {file_a, file_b, file_c}, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    auto filter_expr =
            int_gt(struct_element(table_slot(0, 0, full_table_struct.type, "s"), int_type, "c"), 0);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request).ok());

    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_FALSE(projection.is_full());
    EXPECT_EQ(projection_ids(projection.children), std::vector<int32_t>({0, 1}));

    const auto* mapped_type = assert_cast<const DataTypeStruct*>(
            remove_nullable(mapper.mappings()[0].file_type).get());
    ASSERT_EQ(mapped_type->get_elements().size(), 2);
    EXPECT_EQ(mapped_type->get_element_name(0), "a");
    EXPECT_EQ(mapped_type->get_element_name(1), "b");
    EXPECT_TRUE(request.conjuncts.empty());
}

// Scenario: Paimon projects one struct child but filters on an unprojected TIMESTAMP_LTZ(9)
// child. When the filter cannot be localized, its projection is merged into the deferred output;
// that merged projection must retain the history-schema timestamp semantic so an unannotated
// INT96 leaf is materialized as TIMESTAMPTZ instead of DATETIMEV2.
TEST(ColumnMapperScanRequestTest, FilterOnlyNestedTimestampRetainsTableFormatSemantic) {
    const auto int_type = i32();
    const auto ltz_type = timestamptz(9);

    auto table_payload = field_id_col("payload", 1, int_type);
    auto projected_table_struct = struct_col("s", 10, {table_payload});
    auto table_ltz = field_id_col("ltz", 2, ltz_type);
    auto full_table_struct = struct_col("s", 10, {table_payload, table_ltz});
    // Parquet keeps the FE-provided predicate subtree independent from deferred output projection.
    projected_table_struct.type = full_table_struct.type;
    projected_table_struct.has_predicate_access_paths = true;
    projected_table_struct.predicate_children = {table_ltz};

    auto file_payload = field_id_col("payload", 1, int_type, 0);
    auto file_ltz = field_id_col("ltz", 2, ltz_type, 1);
    file_ltz.timestamp_is_adjusted_to_utc = true;
    auto file_struct = struct_col("s", 10, {file_payload, file_ltz}, 5);

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({projected_table_struct}, {}, {file_struct}).ok());

    auto filter_expr = null_predicate(
            struct_element(table_slot(0, 0, full_table_struct.type, "s"), ltz_type, "ltz"), false);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({filter}, {projected_table_struct}, &request).ok());

    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& root_projection = request.non_predicate_columns[0];
    ASSERT_EQ(projection_ids(root_projection.children), std::vector<int32_t>({0, 1}));
    const auto* ltz_projection = find_child_projection(&root_projection, 1);
    ASSERT_NE(ltz_projection, nullptr);
    ASSERT_TRUE(ltz_projection->timestamp_is_adjusted_to_utc.has_value());
    EXPECT_TRUE(*ltz_projection->timestamp_is_adjusted_to_utc);
}

// A hidden slot can use a full struct type without explicit child mappings. Its physical
// timestamp overrides must survive even though the parent has no timestamp annotation.
TEST(ColumnMapperScanRequestTest, HiddenFullStructRetainsNestedTimestampSemantics) {
    const auto instant_type = timestamptz(6);
    auto table_id = field_id_col("id", 1, i32());
    auto file_id = field_id_col("id", 1, i32(), 0);
    auto file_instant = field_id_col("instant", 3, instant_type, 0);
    file_instant.timestamp_is_adjusted_to_utc = true;
    auto file_struct = struct_col("s", 2, {file_instant}, 1);
    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_id}, {}, {file_id, file_struct}).ok());
    auto expr = null_predicate(
            struct_element(table_slot(1, 1, file_struct.type, "s"), instant_type, "instant"),
            false);
    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({{.conjunct = VExprContext::create_shared(expr),
                                              .global_indices = {GlobalIndex(1)}}},
                                            {table_id}, &request)
                        .ok());
    ASSERT_EQ(request.predicate_columns.size(), 1);
    const auto& root = request.predicate_columns[0];
    ASSERT_TRUE(root.is_full());
    // These children carry metadata; the normal partial-projection accessor intentionally
    // ignores them for a full projection.
    ASSERT_EQ(root.children.size(), 1);
    const auto& child = root.children.front();
    EXPECT_EQ(child.local_id(), 0);
    ASSERT_TRUE(child.timestamp_is_adjusted_to_utc.has_value());
    EXPECT_TRUE(*child.timestamp_is_adjusted_to_utc);
}

// Scenario: a filter references a top-level column that is not projected by the query; the mapper
// creates a hidden filter mapping without adding that hidden column to visible table mappings.
TEST(ColumnMapperScanRequestTest, PredicateOnlyTopLevelColumnUsesHiddenMapping) {
    const auto int_type = i32();

    auto table_id = field_id_col("id", 0, int_type);
    auto table_c = field_id_col("c", 11, int_type);
    auto table_struct = struct_col("s", 10, {table_c});

    auto file_id = field_id_col("id", 0, int_type, 0);
    auto file_c = field_id_col("c", 11, int_type, 0);
    auto file_struct = struct_col("s", 10, {file_c}, 10);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_id}, {}, {file_id, file_struct}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_EQ(mapper.mappings()[0].table_column_name, "id");

    auto filter_expr =
            int_gt(struct_element(table_slot(7, 1, table_struct.type, "s"), int_type, "c"), 0);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(1)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_id}, &request).ok());

    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_EQ(mapper.mappings()[0].table_column_name, "id");

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(0));
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].column_id(), LocalColumnId(10));
    EXPECT_EQ(request.predicate_only_columns, std::vector<LocalColumnId>({LocalColumnId(10)}));
    EXPECT_TRUE(request.predicate_columns[0].is_full());
    EXPECT_TRUE(request.predicate_columns[0].children.empty());

    ASSERT_EQ(request.conjuncts.size(), 1);
}

// Scenario: a nested predicate targets a table-side renamed struct field; scan projection must
// resolve that field to the old physical file child.
TEST(ColumnMapperScanRequestTest, NestedPredicateProjectionUsesMappedRenamedChild) {
    const auto int_type = i32();

    auto table_a = field_id_col("a", 1, int_type);
    auto table_renamed_b = field_id_col("renamed_b", 2, int_type);
    auto table_struct = struct_col("s", 10, {table_a, table_renamed_b});

    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, int_type, 1);
    auto file_struct = struct_col("s", 10, {file_a, file_b}, 10);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    auto filter_expr = int_gt(
            struct_element(table_slot(0, 0, table_struct.type, "s"), int_type, "renamed_b"), 0);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request).ok());
    ASSERT_EQ(request.predicate_columns.size(), 1);
    EXPECT_TRUE(request.predicate_columns[0].is_full());
    EXPECT_TRUE(request.predicate_columns[0].children.empty());
}

// Scenario: element_at(struct, 'table_name') in a row filter is localized to the physical file
// child name, matching the struct_element rewrite path.
TEST(ColumnMapperScanRequestTest,
     FileLocalElementAtConjunctUsesFileChildNameForRenamedStructField) {
    const auto int_type = i32();

    auto table_a = field_id_col("a", 1, int_type);
    auto table_renamed_b = field_id_col("renamed_b", 2, int_type);
    auto table_struct = struct_col("s", 10, {table_a, table_renamed_b});

    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, int_type, 1);
    auto file_struct = struct_col("s", 10, {file_a, file_b}, 10);

    auto child_expr = element_at(table_slot(0, 0, table_struct.type, table_struct.name), int_type,
                                 "renamed_b");
    auto filter_expr = int_gt(child_expr, 0);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request).ok());

    ASSERT_EQ(request.conjuncts.size(), 1);
    const auto& localized_child = request.conjuncts[0]->root()->children()[0];
    EXPECT_EQ(localized_child->expr_name(), "element_at");
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_child->children()[0].get());
    EXPECT_EQ(localized_slot->column_name(), "s");
    EXPECT_EQ(localized_slot->column_id(), 0);

    const auto* localized_literal =
            assert_cast<const VLiteral*>(localized_child->children()[1].get());
    Field localized_field;
    localized_literal->get_column_ptr()->get(0, localized_field);
    ASSERT_EQ(localized_field.get_type(), TYPE_STRING);
    EXPECT_EQ(std::string(localized_field.as_string_view()), "b");
}

// Scenario: nested element_at(struct, name) localization rewrites both selector names and
// intermediate return types. The outer selector must be prepared against the projected file child
// struct, not the table child struct or the full historical file child struct.
TEST(ColumnMapperScanRequestTest, NestedElementAtConjunctUsesFileChildTypeForRenamedLeaf) {
    const auto int_type = i32();
    const auto string_type = str();

    auto table_new_aa = field_id_col("new_aa", 23, int_type);
    auto table_bb = field_id_col("bb", 24, string_type);
    auto table_new_a = struct_col("new_a", 20, {table_new_aa, table_bb});
    auto table_struct = struct_col("struct_column2", 19, {table_new_a});

    auto file_aa = field_id_col("aa", 23, int_type, 0);
    auto file_bb = field_id_col("bb", 24, string_type, 1);
    auto file_new_a = struct_col("new_a", 20, {file_aa, file_bb}, 0);
    auto file_struct = struct_col("struct_column2", 19, {file_new_a}, 10);

    const auto table_slot_expr = table_slot(0, 0, table_struct.type, "struct_column2");
    const auto table_parent_expr = element_at(table_slot_expr, table_new_a.type, "new_a");
    const auto table_leaf_expr = element_at(table_parent_expr, int_type, "new_aa");
    auto filter_expr = binary_predicate(TExprOpcode::EQ, table_leaf_expr,
                                        literal(int_type, Field::create_field<TYPE_INT>(50)));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request).ok());
    ASSERT_EQ(request.conjuncts.size(), 1);

    const auto& localized_leaf = request.conjuncts[0]->root()->children()[0];
    ASSERT_EQ(localized_leaf->expr_name(), "element_at");
    const auto& localized_parent = localized_leaf->children()[0];
    ASSERT_EQ(localized_parent->expr_name(), "element_at");

    const auto* localized_leaf_selector =
            assert_cast<const VLiteral*>(localized_leaf->children()[1].get());
    Field localized_leaf_field;
    localized_leaf_selector->get_column_ptr()->get(0, localized_leaf_field);
    ASSERT_EQ(localized_leaf_field.get_type(), TYPE_STRING);
    EXPECT_EQ(std::string(localized_leaf_field.as_string_view()), "aa");

    const auto* localized_parent_type = assert_cast<const DataTypeStruct*>(
            remove_nullable(localized_parent->data_type()).get());
    ASSERT_EQ(localized_parent_type->get_elements().size(), 2);
    EXPECT_EQ(localized_parent_type->get_element_name(0), "aa");
    EXPECT_EQ(localized_parent_type->get_element_name(1), "bb");
}

// Scenario: Iceberg promotes a nested struct leaf from INT to BIGINT while an old file still
// stores INT. Because 15 is exactly representable as INT and every INT survives promotion to
// BIGINT, localize `s.b::BIGINT > 15::BIGINT` as `file_s.b::INT > 15::INT`. Rewriting one literal
// avoids casting every file value while preserving the table predicate exactly.
TEST_F(ColumnMapperCastTest, NestedElementAtConjunctRewritesExactLiteralToFileType) {
    const auto file_int_type = i32();
    const auto table_bigint_type = i64();

    auto table_b = field_id_col("b", 11, table_bigint_type);
    auto table_struct = struct_col("s", 10, {table_b});
    auto file_b = field_id_col("b", 11, file_int_type, 0);
    auto file_struct = struct_col("s", 10, {file_b}, 5);

    auto table_leaf = executable_struct_element(
            table_slot(0, 0, table_struct.type, table_struct.name), table_bigint_type, "b");
    auto filter_expr = executable_binary_predicate(
            TExprOpcode::GT, table_leaf,
            literal(table_bigint_type, Field::create_field<TYPE_BIGINT>(15)));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request, &state).ok());
    ASSERT_EQ(request.conjuncts.size(), 1);
    const auto& localized_root = request.conjuncts[0]->root();
    ASSERT_EQ(localized_root->get_num_children(), 2);
    const auto& localized_leaf = localized_root->children()[0];
    EXPECT_EQ(localized_leaf->expr_name(), "element_at");
    EXPECT_TRUE(localized_leaf->data_type()->equals(*file_int_type));
    const auto& localized_literal = localized_root->children()[1];
    EXPECT_TRUE(localized_literal->is_literal());
    EXPECT_TRUE(localized_literal->data_type()->equals(*file_int_type));

    auto values = ColumnInt32::create();
    values->insert_value(10);
    values->insert_value(20);
    MutableColumns children;
    children.push_back(std::move(values));
    Block block;
    block.insert({ColumnStruct::create(std::move(children)), mapper.mappings()[0].file_type, "s"});

    auto* conjunct = request.conjuncts[0].get();
    auto status = conjunct->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = conjunct->open(&state);
    ASSERT_TRUE(status.ok()) << status;
    IColumn::Filter result(block.rows(), 1);
    bool can_filter_all = false;
    status = conjunct->execute_filter(&block, result.data(), block.rows(), false, &can_filter_all);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_FALSE(can_filter_all);
    EXPECT_EQ(result, IColumn::Filter({0, 1}));
    conjunct->close();
}

// Scenario: an old file allows NULL for a nested leaf that the current table declares required.
// Although every non-NULL INT value and the literal 15 can be promoted to BIGINT exactly, the
// predicate must stay above NativeTableReader. If `file_s.b > 15` ran first for rows [NULL, 20], it would
// discard NULL and prevent table-schema materialization from reporting the nullable-to-required
// contract violation.
TEST_F(ColumnMapperCastTest,
       NestedElementAtConjunctStaysTableLevelForNullableFileLeafMappedToRequiredTableLeaf) {
    const auto file_nullable_int_type = make_nullable(i32());
    const auto table_bigint_type = i64();

    auto table_b = field_id_col("b", 11, table_bigint_type);
    auto table_struct = struct_col("s", 10, {table_b});
    auto file_b = field_id_col("b", 11, file_nullable_int_type, 0);
    auto file_struct = struct_col("s", 10, {file_b}, 5);

    auto table_leaf = executable_struct_element(
            table_slot(0, 0, table_struct.type, table_struct.name), table_bigint_type, "b");
    auto filter_expr = executable_binary_predicate(
            TExprOpcode::GT, table_leaf,
            literal(table_bigint_type, Field::create_field<TYPE_BIGINT>(15)));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request, &state).ok());
    ASSERT_EQ(request.predicate_columns.size() + request.non_predicate_columns.size(), 1);
    const auto& scan_column = request.predicate_columns.empty() ? request.non_predicate_columns[0]
                                                                : request.predicate_columns[0];
    EXPECT_EQ(scan_column.column_id(), LocalColumnId(5));
    EXPECT_TRUE(request.conjuncts.empty());
}

// Scenario: a narrowing file-to-table cast can produce NULL or an error for values that do not fit
// the table leaf. Evaluating that cast below NativeTableReader can filter those rows before
// _align_column_nullability() validates the required table child. Keep the predicate at table level
// so schema materialization observes every source row first.
TEST_F(ColumnMapperCastTest, NestedElementAtConjunctStaysTableLevelForNonLosslessFileToTableCast) {
    const auto file_bigint_type = i64();
    const auto table_int_type = i32();

    auto table_a = field_id_col("a", 11, table_int_type);
    auto table_struct = struct_col("s", 10, {table_a});
    auto file_a = field_id_col("a", 11, file_bigint_type, 0);
    auto file_struct = struct_col("s", 10, {file_a}, 5);

    auto table_leaf = executable_struct_element(
            table_slot(0, 0, table_struct.type, table_struct.name), table_int_type, "a");
    auto filter_expr = executable_binary_predicate(
            TExprOpcode::EQ, table_leaf, literal(table_int_type, Field::create_field<TYPE_INT>(1)));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request, &state).ok());
    ASSERT_EQ(request.predicate_columns.size() + request.non_predicate_columns.size(), 1);
    const auto& scan_column = request.predicate_columns.empty() ? request.non_predicate_columns[0]
                                                                : request.predicate_columns[0];
    EXPECT_EQ(scan_column.column_id(), LocalColumnId(5));
    EXPECT_TRUE(request.conjuncts.empty());
}

// Scenario: the table literal is outside the old file leaf's INT range. Rewriting
// BIGINT 2147483648 to INT would change the predicate, so keep the literal as BIGINT and cast the
// file leaf instead: `CAST(file_s.b::INT AS BIGINT) = 2147483648::BIGINT`.
TEST_F(ColumnMapperCastTest, NestedElementAtConjunctFallsBackForOutOfRangeLiteral) {
    const auto file_int_type = i32();
    const auto table_bigint_type = i64();

    auto table_b = field_id_col("b", 11, table_bigint_type);
    auto table_struct = struct_col("s", 10, {table_b});
    auto file_b = field_id_col("b", 11, file_int_type, 0);
    auto file_struct = struct_col("s", 10, {file_b}, 5);
    auto table_leaf = executable_struct_element(
            table_slot(0, 0, table_struct.type, table_struct.name), table_bigint_type, "b");
    auto filter_expr = executable_binary_predicate(
            TExprOpcode::EQ, table_leaf,
            literal(table_bigint_type, Field::create_field<TYPE_BIGINT>(2147483648LL)));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request, &state).ok());

    ASSERT_EQ(request.conjuncts.size(), 1);
    const auto& localized_root = request.conjuncts[0]->root();
    ASSERT_EQ(localized_root->get_num_children(), 2);
    const auto& localized_cast = localized_root->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_cast.get()), nullptr);
    EXPECT_TRUE(localized_cast->data_type()->equals(*table_bigint_type));
    ASSERT_EQ(localized_cast->get_num_children(), 1);
    EXPECT_EQ(localized_cast->children()[0]->expr_name(), "element_at");
    EXPECT_TRUE(localized_cast->children()[0]->data_type()->equals(*file_int_type));
    EXPECT_TRUE(localized_root->children()[1]->data_type()->equals(*table_bigint_type));
}

// Scenario: the struct leaf is on the right side of the comparison. Literal localization must not
// depend on operand order: `15::BIGINT > s.b::BIGINT` becomes `15::INT > file_s.b::INT`.
TEST_F(ColumnMapperCastTest, NestedElementAtConjunctRewritesReverseComparisonLiteral) {
    const auto file_int_type = i32();
    const auto table_bigint_type = i64();

    auto table_b = field_id_col("b", 11, table_bigint_type);
    auto table_struct = struct_col("s", 10, {table_b});
    auto file_b = field_id_col("b", 11, file_int_type, 0);
    auto file_struct = struct_col("s", 10, {file_b}, 5);
    auto table_leaf = executable_struct_element(
            table_slot(0, 0, table_struct.type, table_struct.name), table_bigint_type, "b");
    auto filter_expr = executable_binary_predicate(
            TExprOpcode::GT, literal(table_bigint_type, Field::create_field<TYPE_BIGINT>(15)),
            table_leaf);
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_struct}, &request, &state).ok());

    ASSERT_EQ(request.conjuncts.size(), 1);
    const auto& localized_root = request.conjuncts[0]->root();
    EXPECT_TRUE(localized_root->children()[0]->data_type()->equals(*file_int_type));
    EXPECT_TRUE(localized_root->children()[0]->is_literal());
    EXPECT_EQ(localized_root->children()[1]->expr_name(), "element_at");
    EXPECT_TRUE(localized_root->children()[1]->data_type()->equals(*file_int_type));
}

// Scenario: IN uses one probe type for every candidate. All exact literals may move to the INT
// file domain, but one out-of-range literal makes the complete IN predicate fall back to BIGINT.
TEST_F(ColumnMapperCastTest, NestedElementAtInPredicateUsesAllOrNothingLiteralRewrite) {
    const auto file_int_type = i32();
    const auto table_bigint_type = i64();
    auto table_b = field_id_col("b", 11, table_bigint_type);
    auto table_struct = struct_col("s", 10, {table_b});
    auto file_b = field_id_col("b", 11, file_int_type, 0);
    auto file_struct = struct_col("s", 10, {file_b}, 5);

    const auto build_filter = [&](int64_t second_value) {
        auto table_leaf = executable_struct_element(
                table_slot(0, 0, table_struct.type, table_struct.name), table_bigint_type, "b");
        auto predicate = create_in_predicate();
        predicate->add_child(table_leaf);
        predicate->add_child(literal(table_bigint_type, Field::create_field<TYPE_BIGINT>(10)));
        predicate->add_child(
                literal(table_bigint_type, Field::create_field<TYPE_BIGINT>(second_value)));
        return TableFilter {.conjunct = VExprContext::create_shared(predicate),
                            .global_indices = {GlobalIndex(0)}};
    };

    TableColumnMapper exact_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(exact_mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    FileScanRequest exact_request;
    ASSERT_TRUE(
            exact_mapper
                    .create_scan_request({build_filter(20)}, {table_struct}, &exact_request, &state)
                    .ok());
    ASSERT_EQ(exact_request.conjuncts.size(), 1);
    const auto& exact_root = exact_request.conjuncts[0]->root();
    EXPECT_EQ(exact_root->children()[0]->expr_name(), "element_at");
    for (const auto& child : exact_root->children()) {
        EXPECT_TRUE(child->data_type()->equals(*file_int_type));
    }

    TableColumnMapper fallback_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(fallback_mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    FileScanRequest fallback_request;
    ASSERT_TRUE(fallback_mapper
                        .create_scan_request({build_filter(2147483648LL)}, {table_struct},
                                             &fallback_request, &state)
                        .ok());
    ASSERT_EQ(fallback_request.conjuncts.size(), 1);
    const auto& fallback_root = fallback_request.conjuncts[0]->root();
    const auto& fallback_cast = fallback_root->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(fallback_cast.get()), nullptr);
    EXPECT_TRUE(fallback_cast->data_type()->equals(*table_bigint_type));
    EXPECT_TRUE(fallback_cast->children()[0]->data_type()->equals(*file_int_type));
    EXPECT_TRUE(fallback_root->children()[1]->data_type()->equals(*table_bigint_type));
    EXPECT_TRUE(fallback_root->children()[2]->data_type()->equals(*table_bigint_type));
}

// Scenario: struct child access through a computed map/array parent is not localized as a file
// conjunct, because the projected value struct can have a different physical child order.
TEST(ColumnMapperScanRequestTest, MapValuesStructChildConjunctStaysTableLevel) {
    const auto key_type = str();
    const auto string_type = str();
    const auto int_type = i32();

    auto table_gender = field_id_col("gender", 17, string_type);
    auto table_full_name = field_id_col("full_name", 7, string_type);
    auto table_value = struct_col("value", 6, {table_gender, table_full_name});
    auto table_map = map_col("new_map_column", 2, {table_value}, key_type, table_value.type);

    auto file_key = field_id_col("key", 5, key_type, 0);
    auto file_age = field_id_col("age", 8, int_type, 0);
    auto file_full_name = field_id_col("full_name", 7, string_type, 1);
    auto file_gender = field_id_col("gender", 17, string_type, 2);
    auto file_value = struct_col("value", 6, {file_age, file_full_name, file_gender}, 1);
    auto file_map =
            map_col("new_map_column", 2, {file_key, file_value}, key_type, file_value.type, 1);

    const auto map_slot = table_slot(0, 0, table_map.type, "new_map_column");
    const auto values_expr = map_values(map_slot, table_value.type);
    const auto first_value = array_element_at(values_expr, table_value.type, 1);
    const auto full_name_expr = element_at(first_value, string_type, "full_name");
    auto filter_expr = like_expr(full_name_expr, "J%");
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_map}, &request).ok());

    EXPECT_TRUE(request.conjuncts.empty());
    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(1));
}

// Scenario: MAP_KEYS only reads map keys, but localizing it by wrapping the evolved file map slot
// in CAST(file_map AS table_map) would still cast the old value struct to the new value struct.
// Keep the conjunct table-level when the map value schema changed.
TEST(ColumnMapperScanRequestTest, MapKeysConjunctWithEvolvedValueStructStaysTableLevel) {
    const auto key_type = str();
    const auto string_type = str();
    const auto int_type = i32();

    auto table_age = field_id_col("age", 8, int_type);
    auto table_full_name = field_id_col("full_name", 7, string_type);
    auto table_gender = field_id_col("gender", 17, string_type);
    auto table_value = struct_col("value", 6, {table_age, table_full_name, table_gender});
    auto table_key = field_id_col("key", 5, key_type);
    auto table_map =
            map_col("new_map_column", 2, {table_key, table_value}, key_type, table_value.type);

    auto file_key = field_id_col("key", 5, key_type, 0);
    auto file_name = field_id_col("name", 18, string_type, 0);
    auto file_age = field_id_col("age", 8, int_type, 1);
    auto file_value = struct_col("value", 6, {file_name, file_age}, 1);
    auto file_map = map_col("map_column", 2, {file_key, file_value}, key_type, file_value.type, 1);

    const auto map_slot = table_slot(0, 0, table_map.type, "new_map_column");
    const auto keys_expr = map_keys(map_slot, key_type);
    auto filter_expr = array_contains(
            keys_expr, literal(key_type, Field::create_field<TYPE_STRING>("person5")));
    TableFilter filter {.conjunct = VExprContext::create_shared(filter_expr),
                        .global_indices = {GlobalIndex(0)}};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, {table_map}, &request).ok());

    EXPECT_TRUE(request.conjuncts.empty());
    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(1));
}

TEST(ColumnMapperScanRequestTest, ArrayMissingChildOnlyNeedsElementNullMap) {
    const auto int_type = i32();
    const auto string_type = str();

    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, int_type, 1);
    auto file_element = struct_col("element", 0, {file_a, file_b}, 0);
    auto file_array = array_col("xs", 10, file_element, 10);

    auto missing_child = field_id_col("missing_child", 99, string_type);
    auto table_element = struct_col("element", 0, {missing_child});
    auto table_array = array_col("xs", 10, table_element);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_array}, {}, {file_array}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_array}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_EQ(request.non_predicate_columns[0].column_id(), LocalColumnId(10));
    const auto& projection = request.non_predicate_columns[0];
    ASSERT_EQ(projection.children.size(), 1);
    EXPECT_EQ(projection.children[0].local_id(), 0);
    EXPECT_TRUE(projection.children[0].is_null_only());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_FALSE(mapper.mappings()[0].is_trivial);
}

TEST(ColumnMapperScanRequestTest, MapKeyRetainsAllPhysicalChildrenAfterSchemaEvolution) {
    auto file_key = struct_col("key", 0,
                               {field_id_col("a", 1, i32(), 0), field_id_col("b", 2, i32(), 1)}, 0);
    auto table_key = struct_col("key", 0, {field_id_col("added", 99, i32())});
    auto file_value = field_id_col("value", 1, i32(), 1);
    auto table_value = field_id_col("value", 1, i32());
    auto file_map = map_col("m", 10, {file_key, file_value}, file_key.type, file_value.type, 10);
    auto table_map = map_col("m", 10, {table_key, table_value}, table_key.type, table_value.type);
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_map}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns.front();
    if (!projection.is_full()) {
        ASSERT_FALSE(projection.children.empty());
        EXPECT_EQ(projection.children.front().local_id(), 0);
        EXPECT_TRUE(projection.children.front().is_full());
    }
    const auto& mapping = mapper.mappings().front();
    ASSERT_EQ(mapping.child_mappings.size(), 2);
    EXPECT_TRUE(mapping.child_mappings.front().file_type->equals(*file_key.type));
}

TEST(ColumnMapperScanRequestTest, MapMissingChildOnlyNeedsValueNullMap) {
    const auto key_type = i32();
    const auto int_type = i32();
    const auto string_type = str();

    auto file_key = field_id_col("key", 0, key_type, 0);
    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, int_type, 1);
    auto file_value = struct_col("value", 1, {file_a, file_b}, 1);
    auto file_map = map_col("m", 10, {file_key, file_value}, key_type, file_value.type, 10);

    auto missing_child = field_id_col("missing_child", 99, string_type);
    auto table_value = struct_col("value", 1, {missing_child});
    auto table_map = map_col("m", 10, {table_value}, key_type, table_value.type);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_map}, {}, {file_map}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_map}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(10));
    ASSERT_FALSE(projection.is_full());
    ASSERT_EQ(projection.children.size(), 1);
    EXPECT_EQ(projection.children[0].local_id(), 1);
    EXPECT_TRUE(projection.children[0].is_null_only());
    EXPECT_TRUE(projection.children[0].children.empty());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_FALSE(mapper.mappings()[0].is_trivial);
}

// ----------------------------------------------------------------------
// L1 complex schema evolution and split isolation.
// These tests call the mapper repeatedly with different file schemas and
// verify that split-local state is rebuilt instead of leaked.
// ----------------------------------------------------------------------

TEST(ColumnMapperSchemaEvolutionTest, StructChildrenHandleMissingRenameReorderAndDroppedFields) {
    const auto int_type = i32();
    const auto string_type = str();
    auto table_a = field_id_col("a", 1, int_type);
    auto table_renamed_b = field_id_col("renamed_b", 2, string_type);
    auto table_c = field_id_col("c", 3, int_type);
    auto table_struct = struct_col("s", 10, {table_a, table_renamed_b, table_c});

    auto v1_a = field_id_col("a", 1, int_type, 0);
    auto v1_b = field_id_col("b", 2, string_type, 1);
    auto file_v1 = struct_col("s", 10, {v1_a, v1_b}, 5);

    auto v2_b = field_id_col("b", 2, string_type, 0);
    auto v2_a = field_id_col("a", 1, int_type, 1);
    auto v2_c = field_id_col("c", 3, int_type, 2);
    auto file_v2 = struct_col("s", 10, {v2_b, v2_a, v2_c}, 8);

    TableColumnMapper v1_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(v1_mapper.create_mapping({table_struct}, {}, {file_v1}).ok());
    FileScanRequest v1_request;
    ASSERT_TRUE(v1_mapper.create_scan_request({}, {table_struct}, &v1_request).ok());

    const auto& v1_mapping = v1_mapper.mappings()[0];
    ASSERT_EQ(v1_mapping.child_mappings.size(), 3);
    EXPECT_EQ(*v1_mapping.child_mappings[0].file_local_id, 0);
    EXPECT_EQ(*v1_mapping.child_mappings[1].file_local_id, 1);
    EXPECT_FALSE(v1_mapping.child_mappings[2].file_local_id.has_value());
    ASSERT_EQ(v1_request.non_predicate_columns.size(), 1);
    EXPECT_EQ(v1_request.non_predicate_columns[0].column_id(), LocalColumnId(5));
    EXPECT_TRUE(v1_request.non_predicate_columns[0].is_full());

    TableColumnMapper v2_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(v2_mapper.create_mapping({table_struct}, {}, {file_v2}).ok());
    FileScanRequest v2_request;
    ASSERT_TRUE(v2_mapper.create_scan_request({}, {table_struct}, &v2_request).ok());

    const auto& v2_mapping = v2_mapper.mappings()[0];
    ASSERT_EQ(v2_mapping.child_mappings.size(), 3);
    EXPECT_EQ(*v2_mapping.child_mappings[0].file_local_id, 1);
    EXPECT_EQ(*v2_mapping.child_mappings[1].file_local_id, 0);
    EXPECT_EQ(*v2_mapping.child_mappings[2].file_local_id, 2);
    ASSERT_EQ(v2_request.non_predicate_columns.size(), 1);
    EXPECT_EQ(v2_request.non_predicate_columns[0].column_id(), LocalColumnId(8));
    EXPECT_TRUE(v2_request.non_predicate_columns[0].is_full());
}

TEST(ColumnMapperSchemaEvolutionTest, DroppedStructChildrenAreNotRead) {
    const auto int_type = i32();
    const auto string_type = str();
    auto table_a = field_id_col("a", 1, int_type);
    auto table_struct = struct_col("s", 10, {table_a});

    auto file_a = field_id_col("a", 1, int_type, 0);
    auto file_b = field_id_col("b", 2, string_type, 1);
    auto file_c = field_id_col("c", 3, int_type, 2);
    auto file_struct = struct_col("s", 10, {file_a, file_b, file_c}, 5);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({}, {table_struct}, &request).ok());

    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& projection = request.non_predicate_columns[0];
    EXPECT_EQ(projection.column_id(), LocalColumnId(5));
    ASSERT_FALSE(projection.is_full());
    EXPECT_EQ(projection_ids(projection.children), std::vector<int32_t>({0}));
}

TEST(ColumnMapperSchemaEvolutionTest, MissingRequiredFieldPolicyIsOptIn) {
    auto required = field_id_col("required_added", 2, i32());
    required.is_optional = false;

    TableColumnMapper permissive_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(permissive_mapper.create_mapping({required}, {}, {}).ok());

    TableColumnMapper strict_mapper(
            {.mode = TableColumnMappingMode::BY_FIELD_ID, .reject_missing_required_field = true});
    const auto status = strict_mapper.create_mapping({required}, {}, {});
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Missing required field: required_added"), std::string::npos);

    const auto default_expr =
            VExprContext::create_shared(literal(required.type, Field::create_field<TYPE_INT>(7)));
    required.default_expr = default_expr;
    TableColumnMapper default_mapper(
            {.mode = TableColumnMappingMode::BY_FIELD_ID, .reject_missing_required_field = true});
    ASSERT_TRUE(default_mapper.create_mapping({required}, {}, {}).ok());
    ASSERT_EQ(default_mapper.mappings().size(), 1);
    expect_constant(default_mapper, default_mapper.mappings()[0], 0, required.type);
    EXPECT_EQ(default_mapper.mappings()[0].default_expr, default_expr);
}

TEST(ColumnMapperSchemaEvolutionTest, MissingNestedDefaultIsPropagatedAndRequiredIsRejected) {
    auto present = field_id_col("present", 1, i32());
    auto required_added = field_id_col("required_added", 2, str());
    required_added.is_optional = false;
    const auto table_struct = struct_col("s", 10, {present, required_added});

    auto file_present = field_id_col("present", 1, i32(), 0);
    const auto file_struct = struct_col("s", 10, {file_present}, 0);
    TableColumnMapper strict_mapper(
            {.mode = TableColumnMappingMode::BY_FIELD_ID, .reject_missing_required_field = true});
    const auto status = strict_mapper.create_mapping({table_struct}, {}, {file_struct});
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Missing required field: required_added"), std::string::npos);

    const auto default_expr = VExprContext::create_shared(
            literal(required_added.type, Field::create_field<TYPE_STRING>("nested-default")));
    required_added.default_expr = default_expr;
    const auto table_struct_with_default = struct_col("s", 10, {present, required_added});
    TableColumnMapper default_mapper(
            {.mode = TableColumnMappingMode::BY_FIELD_ID, .reject_missing_required_field = true});
    ASSERT_TRUE(default_mapper.create_mapping({table_struct_with_default}, {}, {file_struct}).ok());
    ASSERT_EQ(default_mapper.mappings().size(), 1);
    ASSERT_EQ(default_mapper.mappings()[0].child_mappings.size(), 2);
    const auto& added_mapping = default_mapper.mappings()[0].child_mappings[1];
    EXPECT_FALSE(added_mapping.file_local_id.has_value());
    EXPECT_FALSE(added_mapping.constant_index.has_value());
    EXPECT_EQ(added_mapping.default_expr, default_expr);
    EXPECT_EQ(added_mapping.filter_conversion, FilterConversionType::FINALIZE_ONLY);
}

TEST(ColumnMapperSchemaEvolutionTest, ReusedMapperClearsSplitLocalConstantsAndFileIds) {
    const auto int_type = i32();
    auto id = name_col("id", int_type);
    auto added = name_col("added", int_type);
    added.default_expr =
            VExprContext::create_shared(literal(int_type, Field::create_field<TYPE_INT>(7)));
    const std::vector<ColumnDefinition> table_schema = {id, added};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, {name_col("id", int_type, 0)}).ok());
    ASSERT_EQ(mapper.mappings().size(), 2);
    EXPECT_EQ(*mapper.mappings()[0].file_local_id, 0);
    expect_constant(mapper, mapper.mappings()[1], 1, int_type);

    ASSERT_TRUE(mapper.create_mapping(table_schema, {},
                                      {name_col("id", int_type, 3), name_col("added", int_type, 4)})
                        .ok());
    ASSERT_EQ(mapper.mappings().size(), 2);
    EXPECT_EQ(*mapper.mappings()[0].file_local_id, 3);
    EXPECT_EQ(*mapper.mappings()[1].file_local_id, 4);
    EXPECT_TRUE(mapper.constant_map().empty());
}

// ----------------------------------------------------------------------
// L2 cast-aware filter localization tests.
// These tests belong to TableColumnMapper rather than Cast: they assert when the mapper builds
// projection casts, rewrites table predicates to file-local slot casts, converts literals to the
// current split's file type, and keeps repeated scan-request rewrites idempotent.
// ----------------------------------------------------------------------

// Scenario: table/file primitive types differ, so the visible mapping must build a cast projection.
TEST_F(ColumnMapperCastTest, ColumnMapperBuildsCastProjectionForTypeMismatch) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(mapper.mappings().size(), 1);
    FileScanRequest file_request;
    status = mapper.create_scan_request({}, projected_columns, &file_request);
    ASSERT_TRUE(status.ok()) << status;
    const auto& mapping = mapper.mappings()[0];
    EXPECT_FALSE(mapping.is_trivial);
    ASSERT_NE(mapping.projection, nullptr);

    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({11, 22}));
    int result_column_id = -1;
    status = prepare_open_execute(mapping.projection.get(), &block, &result_column_id);
    ASSERT_TRUE(status.ok()) << status;

    const auto& result_column =
            assert_cast<const ColumnInt64&>(*block.get_by_position(result_column_id).column);
    EXPECT_EQ(result_column.get_data()[0], 11);
    EXPECT_EQ(result_column.get_data()[1], 22);

    mapping.projection->close();
}

TEST_F(ColumnMapperCastTest, PaimonTimestampPrecisionNarrowingTruncatesWithoutRounding) {
    const auto file_type = std::make_shared<DataTypeDateTimeV2>(6);
    const auto table_type = std::make_shared<DataTypeDateTimeV2>(0);
    const std::vector<ColumnDefinition> table_schema = {name_col("ts", table_type)};
    const std::vector<ColumnDefinition> file_schema = {name_col("ts", file_type, 0)};
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME,
                              .truncate_datetimev2_precision_for_paimon = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].truncate_datetimev2_precision);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::FINALIZE_ONLY);

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({}, table_schema, &file_request).ok());
    const auto& mapping = mapper.mappings()[0];
    ASSERT_NE(mapping.projection, nullptr);

    auto source = ColumnDateTimeV2::create();
    DateV2Value<DateTimeV2ValueType> value;
    value.unchecked_set_time(2025, 1, 1, 0, 0, 1, 600000);
    source->get_data().push_back(value);
    Block block;
    block.insert({std::move(source), file_type, "ts"});
    int result_column_id = -1;
    ASSERT_TRUE(prepare_open_execute(mapping.projection.get(), &block, &result_column_id).ok());

    const auto& result =
            assert_cast<const ColumnDateTimeV2&>(*block.get_by_position(result_column_id).column);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result.get_data()[0].second(), 1);
    EXPECT_EQ(result.get_data()[0].microsecond(), 0);
    mapping.projection->close();
}

TEST_F(ColumnMapperCastTest, PaimonTimestampTzPrecisionNarrowingTruncatesWithoutRounding) {
    const auto file_type = timestamptz(6);
    const auto table_type = timestamptz(0);
    const std::vector<ColumnDefinition> table_schema = {name_col("ts", table_type)};
    const std::vector<ColumnDefinition> file_schema = {name_col("ts", file_type, 0)};
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME,
                              .truncate_datetimev2_precision_for_paimon = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].truncate_datetimev2_precision);
    EXPECT_FALSE(mapper.mappings()[0].is_trivial);
    EXPECT_EQ(mapper.mappings()[0].filter_conversion, FilterConversionType::FINALIZE_ONLY);

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({}, table_schema, &file_request).ok());
    const auto& mapping = mapper.mappings()[0];
    ASSERT_NE(mapping.projection, nullptr);

    auto source = ColumnTimeStampTz::create();
    TimestampTzValue value;
    value.unchecked_set_time(2025, 1, 1, 0, 0, 1, 600000);
    source->get_data().push_back(value);
    Block block;
    block.insert({std::move(source), file_type, "ts"});
    int result_column_id = -1;
    ASSERT_TRUE(prepare_open_execute(mapping.projection.get(), &block, &result_column_id).ok());

    const auto& result =
            assert_cast<const ColumnTimeStampTz&>(*block.get_by_position(result_column_id).column);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result.get_data()[0].second(), 1);
    EXPECT_EQ(result.get_data()[0].microsecond(), 0);
    mapping.projection->close();
}

TEST_F(ColumnMapperCastTest, PaimonTimestampPrecisionNarrowingWrapsRequiredFileColumn) {
    const auto file_type = std::make_shared<DataTypeDateTimeV2>(6);
    const auto table_type = make_nullable(std::make_shared<DataTypeDateTimeV2>(0));
    const std::vector<ColumnDefinition> table_schema = {name_col("ts", table_type)};
    const std::vector<ColumnDefinition> file_schema = {name_col("ts", file_type, 0)};
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME,
                              .truncate_datetimev2_precision_for_paimon = true});
    ASSERT_TRUE(mapper.create_mapping(table_schema, {}, file_schema).ok());

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({}, table_schema, &file_request).ok());
    const auto& mapping = mapper.mappings()[0];
    ASSERT_NE(mapping.projection, nullptr);

    auto source = ColumnDateTimeV2::create();
    DateV2Value<DateTimeV2ValueType> value;
    value.unchecked_set_time(2025, 1, 1, 0, 0, 1, 600000);
    source->get_data().push_back(value);
    Block block;
    block.insert({std::move(source), file_type, "ts"});
    int result_column_id = -1;
    ASSERT_TRUE(prepare_open_execute(mapping.projection.get(), &block, &result_column_id).ok());

    const auto& result =
            assert_cast<const ColumnNullable&>(*block.get_by_position(result_column_id).column);
    ASSERT_EQ(result.size(), 1);
    EXPECT_FALSE(result.is_null_at(0));
    const auto& nested = assert_cast<const ColumnDateTimeV2&>(result.get_nested_column());
    EXPECT_EQ(nested.get_data()[0].second(), 1);
    EXPECT_EQ(nested.get_data()[0].microsecond(), 0);
    mapping.projection->close();
}

// Scenario: equivalent table/file types keep the mapping trivial and avoid unnecessary projection casts.
TEST_F(ColumnMapperCastTest, ColumnMapperTreatsEquivalentTypesAsTrivial) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i32());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_TRUE(mapper.mappings()[0].is_trivial);
}

// Scenario: a table predicate on a widened type is localized by casting the file slot to table type.
TEST_F(ColumnMapperCastTest, ColumnMapperBuildsCastFilterForTypeMismatch) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = std::make_shared<Int64ChildGreaterThanExpr>(15);
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    ASSERT_EQ(projection_ids(file_request.predicate_columns), std::vector<int32_t>({0}));
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 1);
    const auto& localized_child = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_child.get()), nullptr);
    ASSERT_EQ(localized_child->get_num_children(), 1);
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_child->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_child->data_type()->equals(*table_column.type));

    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({11, 22}));
    auto* conjunct = file_request.conjuncts[0].get();
    status = conjunct->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = conjunct->open(&state);
    ASSERT_TRUE(status.ok()) << status;
    IColumn::Filter filter(block.rows(), 1);
    bool can_filter_all = false;
    status = conjunct->execute_filter(&block, filter.data(), block.rows(), false, &can_filter_all);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_FALSE(can_filter_all);
    ASSERT_EQ(filter.size(), 2);
    EXPECT_EQ(filter[0], 0);
    EXPECT_EQ(filter[1], 1);

    file_request.conjuncts[0]->close();
}

// Scenario: an already prepared table filter can still be cloned, rewritten, prepared, and opened as a file-local filter.
TEST_F(ColumnMapperCastTest, ColumnMapperRepreparesRewrittenPreparedFilter) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto cast = Cast::create_shared(table_column.type);
    cast->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(cast);
    table_filter.global_indices = {GlobalIndex(0)};
    status = table_filter.conjunct->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = table_filter.conjunct->open(&state);
    ASSERT_TRUE(status.ok()) << status;

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_NE(dynamic_cast<const Cast*>(localized_expr.get()), nullptr);
    ASSERT_EQ(localized_expr->get_num_children(), 1);
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_expr->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));

    status = file_request.conjuncts[0]->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = file_request.conjuncts[0]->open(&state);
    ASSERT_TRUE(status.ok()) << status;

    file_request.conjuncts[0]->close();
}

// Scenario: slot-literal comparison rewrites the literal to the current file type when conversion is safe.
TEST_F(ColumnMapperCastTest, ColumnMapperCastsLiteralForSlotLiteralPredicateTypeMismatch) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = std::make_shared<Int64BinaryPredicateExpr>(TExprOpcode::GT);
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(15)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    ASSERT_EQ(projection_ids(file_request.predicate_columns), std::vector<int32_t>({0}));
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 2);
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_expr->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    const auto& localized_literal = localized_expr->children()[1];
    EXPECT_TRUE(localized_literal->is_literal());
    EXPECT_TRUE(localized_literal->data_type()->equals(*file_field.type));

    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({11, 22}));
    auto* conjunct = file_request.conjuncts[0].get();
    status = conjunct->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = conjunct->open(&state);
    ASSERT_TRUE(status.ok()) << status;
    IColumn::Filter filter(block.rows(), 1);
    bool can_filter_all = false;
    status = conjunct->execute_filter(&block, filter.data(), block.rows(), false, &can_filter_all);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_FALSE(can_filter_all);
    ASSERT_EQ(filter.size(), 2);
    EXPECT_EQ(filter[0], 0);
    EXPECT_EQ(filter[1], 1);

    file_request.conjuncts[0]->close();
}

// Scenario: literal-slot comparison also rewrites the literal side and preserves operand order.
TEST_F(ColumnMapperCastTest, ColumnMapperCastsLiteralForLiteralSlotPredicateTypeMismatch) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = std::make_shared<Int64BinaryPredicateExpr>(TExprOpcode::LT);
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(15)));
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 2);
    const auto& localized_literal = localized_expr->children()[0];
    EXPECT_TRUE(localized_literal->is_literal());
    EXPECT_TRUE(localized_literal->data_type()->equals(*file_field.type));
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_expr->children()[1].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));

    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt32>({11, 22}));
    auto* conjunct = file_request.conjuncts[0].get();
    status = conjunct->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = conjunct->open(&state);
    ASSERT_TRUE(status.ok()) << status;
    IColumn::Filter filter(block.rows(), 1);
    bool can_filter_all = false;
    status = conjunct->execute_filter(&block, filter.data(), block.rows(), false, &can_filter_all);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_FALSE(can_filter_all);
    ASSERT_EQ(filter.size(), 2);
    EXPECT_EQ(filter[0], 0);
    EXPECT_EQ(filter[1], 1);

    file_request.conjuncts[0]->close();
}

// Scenario: a fractional table literal cannot be localized to an integral file type without
// changing the predicate boundary, so the mapper must cast the file slot instead.
TEST_F(ColumnMapperCastTest, ColumnMapperRejectsLossyBinaryLiteralConversion) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", f64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = binary_predicate(
            TExprOpcode::LT, VSlotRef::create_shared(0, 0, -1, table_column.type, "value"),
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_DOUBLE>(1.5)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 2);
    const auto& localized_slot_cast = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_slot_cast.get()), nullptr);
    EXPECT_TRUE(localized_slot_cast->data_type()->equals(*table_column.type));
    ASSERT_EQ(localized_slot_cast->get_num_children(), 1);
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(localized_slot_cast->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(localized_expr->children()[1]->data_type()->equals(*table_column.type));
}

// Scenario: an exactly representable literal is still unsafe to localize when arbitrary file
// values lose information during materialization to the table type.
TEST_F(ColumnMapperCastTest, ColumnMapperRejectsLossyFileToTableConversion) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", f64(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = binary_predicate(
            TExprOpcode::EQ, VSlotRef::create_shared(0, 0, -1, table_column.type, "value"),
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(1)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 2);
    const auto& localized_slot_cast = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_slot_cast.get()), nullptr);
    EXPECT_TRUE(localized_slot_cast->data_type()->equals(*table_column.type));
    ASSERT_EQ(localized_slot_cast->get_num_children(), 1);
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(localized_slot_cast->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_expr->children()[1]->data_type()->equals(*table_column.type));
}

// Scenario: complex Field equality does not compare nested values, so complex literals must not
// use the scalar round-trip guard.
TEST_F(ColumnMapperCastTest, ColumnMapperRejectsComplexLiteralLocalization) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = array_col("value", -1, name_col("element", f64()));
    set_name_identifiers(&table_column, -1);
    const auto& table_type = table_column.type;
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = array_col("value", -1, name_col("element", i32()), 0);
    set_name_identifiers(&file_field, 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    Array literal_values {Field::create_field<TYPE_DOUBLE>(1.5)};
    auto predicate = binary_predicate(
            TExprOpcode::EQ, VSlotRef::create_shared(0, 0, -1, table_type, "value"),
            VLiteral::create_shared(table_type, Field::create_field<TYPE_ARRAY>(literal_values)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    EXPECT_TRUE(file_request.conjuncts.empty());
}

// Scenario: IN predicate literals are all rewritten to file type when every literal conversion is safe.
TEST_F(ColumnMapperCastTest, ColumnMapperCastsInPredicateLiteralsForTypeMismatch) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = create_in_predicate();
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(15)));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(22)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    ASSERT_EQ(projection_ids(file_request.predicate_columns), std::vector<int32_t>({0}));
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 3);
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_expr->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(localized_expr->children()[1]->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_expr->children()[2]->is_literal());
    EXPECT_TRUE(localized_expr->children()[2]->data_type()->equals(*file_field.type));
}

// Scenario: one lossy IN literal prevents the entire predicate from being localized to file type.
TEST_F(ColumnMapperCastTest, ColumnMapperRejectsLossyInPredicateLiteralConversion) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", f64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = create_in_predicate();
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_DOUBLE>(1.0)));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_DOUBLE>(1.5)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 3);
    const auto& localized_slot_cast = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_slot_cast.get()), nullptr);
    EXPECT_TRUE(localized_slot_cast->data_type()->equals(*table_column.type));
    ASSERT_EQ(localized_slot_cast->get_num_children(), 1);
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(localized_slot_cast->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(localized_expr->children()[1]->data_type()->equals(*table_column.type));
    EXPECT_TRUE(localized_expr->children()[2]->is_literal());
    EXPECT_TRUE(localized_expr->children()[2]->data_type()->equals(*table_column.type));
}

// Scenario: IN predicate falls back to casting the file slot when any literal cannot be converted safely.
TEST_F(ColumnMapperCastTest, ColumnMapperFallsBackToSlotCastWhenInPredicateLiteralRewriteFails) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", str());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = create_in_predicate();
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_STRING>("10")));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_STRING>("bad")));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 3);
    const auto& localized_child = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_child.get()), nullptr);
    ASSERT_EQ(localized_child->get_num_children(), 1);
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_child->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_child->data_type()->equals(*table_column.type));
    EXPECT_TRUE(localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(localized_expr->children()[1]->data_type()->equals(*table_column.type));
    EXPECT_TRUE(localized_expr->children()[2]->is_literal());
    EXPECT_TRUE(localized_expr->children()[2]->data_type()->equals(*table_column.type));
}

// Scenario: split-local IN literal rewrites do not mutate the original table filter across different file schemas.
TEST_F(ColumnMapperCastTest, ColumnMapperDoesNotLeakRewrittenInPredicateLiteralAcrossSplits) {
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto predicate = create_in_predicate();
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(15)));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(22)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    auto int_file_field = name_col("value", i32(), 0);
    TableColumnMapper int_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(int_mapper.create_mapping(projected_columns, {}, {int_file_field}).ok());
    FileScanRequest int_request;
    ASSERT_TRUE(
            int_mapper.create_scan_request({table_filter}, projected_columns, &int_request, &state)
                    .ok());
    ASSERT_EQ(int_request.conjuncts.size(), 1);
    const auto& int_localized_expr = int_request.conjuncts[0]->root();
    ASSERT_EQ(int_localized_expr->get_num_children(), 3);
    EXPECT_TRUE(int_localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(int_localized_expr->children()[1]->data_type()->equals(*int_file_field.type));
    EXPECT_TRUE(int_localized_expr->children()[2]->is_literal());
    EXPECT_TRUE(int_localized_expr->children()[2]->data_type()->equals(*int_file_field.type));

    auto bigint_file_field = name_col("value", i64(), 0);
    TableColumnMapper bigint_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(bigint_mapper.create_mapping(projected_columns, {}, {bigint_file_field}).ok());
    FileScanRequest bigint_request;
    ASSERT_TRUE(
            bigint_mapper
                    .create_scan_request({table_filter}, projected_columns, &bigint_request, &state)
                    .ok());
    ASSERT_EQ(bigint_request.conjuncts.size(), 1);
    const auto& bigint_localized_expr = bigint_request.conjuncts[0]->root();
    ASSERT_EQ(bigint_localized_expr->get_num_children(), 3);
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(bigint_localized_expr->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*bigint_file_field.type));
    EXPECT_TRUE(bigint_localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(bigint_localized_expr->children()[1]->data_type()->equals(*bigint_file_field.type));
    EXPECT_TRUE(bigint_localized_expr->children()[2]->is_literal());
    EXPECT_TRUE(bigint_localized_expr->children()[2]->data_type()->equals(*bigint_file_field.type));
}

// Scenario: binary predicate falls back to casting the file slot when literal conversion fails.
TEST_F(ColumnMapperCastTest, ColumnMapperFallsBackToSlotCastWhenLiteralRewriteFails) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", str());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = std::make_shared<Int64BinaryPredicateExpr>(TExprOpcode::GT);
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_STRING>("bad")));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 2);
    const auto& localized_child = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_child.get()), nullptr);
    ASSERT_EQ(localized_child->get_num_children(), 1);
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_child->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
    EXPECT_TRUE(localized_child->data_type()->equals(*table_column.type));
    EXPECT_TRUE(localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(localized_expr->children()[1]->data_type()->equals(*table_column.type));
}

// Scenario: split-local binary literal rewrite does not leak into a later split with a different file type.
TEST_F(ColumnMapperCastTest, ColumnMapperDoesNotLeakRewrittenLiteralAcrossSplits) {
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto predicate = std::make_shared<Int64BinaryPredicateExpr>(TExprOpcode::GT);
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(15)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    auto int_file_field = name_col("value", i32(), 0);
    TableColumnMapper int_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(int_mapper.create_mapping(projected_columns, {}, {int_file_field}).ok());
    FileScanRequest int_request;
    ASSERT_TRUE(
            int_mapper.create_scan_request({table_filter}, projected_columns, &int_request, &state)
                    .ok());
    ASSERT_EQ(int_request.conjuncts.size(), 1);
    const auto& int_localized_expr = int_request.conjuncts[0]->root();
    ASSERT_EQ(int_localized_expr->get_num_children(), 2);
    EXPECT_TRUE(int_localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(int_localized_expr->children()[1]->data_type()->equals(*int_file_field.type));

    auto bigint_file_field = name_col("value", i64(), 0);
    TableColumnMapper bigint_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(bigint_mapper.create_mapping(projected_columns, {}, {bigint_file_field}).ok());
    FileScanRequest bigint_request;
    ASSERT_TRUE(
            bigint_mapper
                    .create_scan_request({table_filter}, projected_columns, &bigint_request, &state)
                    .ok());
    ASSERT_EQ(bigint_request.conjuncts.size(), 1);
    const auto& bigint_localized_expr = bigint_request.conjuncts[0]->root();
    ASSERT_EQ(bigint_localized_expr->get_num_children(), 2);
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(bigint_localized_expr->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*bigint_file_field.type));
    EXPECT_TRUE(bigint_localized_expr->children()[1]->is_literal());
    EXPECT_TRUE(bigint_localized_expr->children()[1]->data_type()->equals(*bigint_file_field.type));
}

// Scenario: an explicit user/table cast is preserved while the underlying slot is localized correctly.
TEST_F(ColumnMapperCastTest, ColumnMapperKeepsExplicitSlotCastInSlotLiteralPredicate) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto explicit_cast = Cast::create_shared(std::make_shared<DataTypeString>());
    explicit_cast->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    auto predicate = std::make_shared<Int64BinaryPredicateExpr>(TExprOpcode::GT);
    predicate->add_child(explicit_cast);
    predicate->add_child(
            VLiteral::create_shared(table_column.type, Field::create_field<TYPE_BIGINT>(15)));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request, &state)
                        .ok());
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto& localized_expr = file_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 2);
    const auto& localized_cast = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_cast.get()), nullptr);
    EXPECT_TRUE(localized_cast->data_type()->equals(DataTypeString()));
    ASSERT_EQ(localized_cast->get_num_children(), 1);
    ASSERT_NE(dynamic_cast<const Cast*>(localized_cast->children()[0].get()), nullptr);
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(localized_cast->children()[0]->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*file_field.type));
}

// Scenario: repeated scan request creation stays idempotent and does not wrap Cast(Cast(slot)).
TEST_F(ColumnMapperCastTest, ColumnMapperDoesNotNestCastFilterAcrossScanRequests) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i32(), 0);
    std::vector<ColumnDefinition> file_schema {file_field};

    auto status = mapper.create_mapping(projected_columns, {}, file_schema);
    ASSERT_TRUE(status.ok()) << status;

    auto predicate = std::make_shared<Int64ChildGreaterThanExpr>(15);
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest first_request;
    ASSERT_TRUE(
            mapper.create_scan_request({table_filter}, projected_columns, &first_request, &state)
                    .ok());
    FileScanRequest second_request;
    ASSERT_TRUE(
            mapper.create_scan_request({table_filter}, projected_columns, &second_request, &state)
                    .ok());

    ASSERT_EQ(second_request.conjuncts.size(), 1);
    const auto& localized_expr = second_request.conjuncts[0]->root();
    ASSERT_EQ(localized_expr->get_num_children(), 1);
    const auto& localized_child = localized_expr->children()[0];
    ASSERT_NE(dynamic_cast<const Cast*>(localized_child.get()), nullptr);
    ASSERT_EQ(localized_child->get_num_children(), 1);
    const auto* localized_slot = assert_cast<const VSlotRef*>(localized_child->children()[0].get());
    EXPECT_EQ(localized_slot->column_id(), 0);
}

// Scenario: a filter cloned from a previous cast rewrite is adjusted to the next split's matching file type.
TEST_F(ColumnMapperCastTest, ColumnMapperRewritesPreviousCastFilterToMatchingSplitType) {
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto predicate = std::make_shared<Int64ChildGreaterThanExpr>(15);
    predicate->add_child(VSlotRef::create_shared(0, 0, -1, table_column.type, "value"));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    auto int_file_field = name_col("value", i32(), 0);

    TableColumnMapper int_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(int_mapper.create_mapping(projected_columns, {}, {int_file_field}).ok());
    FileScanRequest int_request;
    ASSERT_TRUE(
            int_mapper.create_scan_request({table_filter}, projected_columns, &int_request, &state)
                    .ok());

    const auto& int_localized_expr = int_request.conjuncts[0]->root();
    ASSERT_EQ(int_localized_expr->get_num_children(), 1);
    ASSERT_NE(dynamic_cast<const Cast*>(int_localized_expr->children()[0].get()), nullptr);

    auto bigint_file_field = name_col("value", i64(), 0);

    TableColumnMapper bigint_mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(bigint_mapper.create_mapping(projected_columns, {}, {bigint_file_field}).ok());
    FileScanRequest bigint_request;
    ASSERT_TRUE(
            bigint_mapper
                    .create_scan_request({table_filter}, projected_columns, &bigint_request, &state)
                    .ok());

    const auto& bigint_localized_expr = bigint_request.conjuncts[0]->root();
    ASSERT_EQ(bigint_localized_expr->get_num_children(), 1);
    const auto& bigint_localized_child = bigint_localized_expr->children()[0];
    const auto* localized_slot = assert_cast<const VSlotRef*>(bigint_localized_child.get());
    EXPECT_EQ(localized_slot->column_id(), 0);
    EXPECT_TRUE(localized_slot->data_type()->equals(*bigint_file_field.type));

    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({11, 22}));
    auto* conjunct = bigint_request.conjuncts[0].get();
    auto status = conjunct->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = conjunct->open(&state);
    ASSERT_TRUE(status.ok()) << status;
    IColumn::Filter filter(block.rows(), 1);
    bool can_filter_all = false;
    status = conjunct->execute_filter(&block, filter.data(), block.rows(), false, &can_filter_all);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_FALSE(can_filter_all);
    ASSERT_EQ(filter.size(), 2);
    EXPECT_EQ(filter[0], 0);
    EXPECT_EQ(filter[1], 1);
    conjunct->close();
}

// Scenario: localized slot keeps table slot id while column id tracks the file block position.
TEST_F(ColumnMapperCastTest, ColumnMapperKeepsTableSlotIdWhenFileBlockPositionChanges) {
    auto table_column = name_col("value", i64());
    std::vector<ColumnDefinition> projected_columns {table_column};

    auto file_field = name_col("value", i64(), 10);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(projected_columns, {}, {file_field}).ok());

    auto predicate = std::make_shared<Int64ChildGreaterThanExpr>(15);
    predicate->add_child(VSlotRef::create_shared(7, 0, -1, table_column.type, "value"));
    TableFilter table_filter;
    table_filter.conjunct = VExprContext::create_shared(predicate);
    table_filter.global_indices = {GlobalIndex(0)};

    FileScanRequest first_request;
    ASSERT_TRUE(mapper.localize_filters({table_filter}, &first_request, &state).ok());
    ASSERT_EQ(first_request.conjuncts.size(), 1);
    const auto* first_slot =
            assert_cast<const VSlotRef*>(first_request.conjuncts[0]->root()->children()[0].get());
    EXPECT_EQ(first_slot->slot_id(), 7);
    EXPECT_EQ(first_slot->column_id(), 0);

    FileScanRequest second_request;
    second_request.local_positions.emplace(LocalColumnId(9), LocalIndex(0));
    second_request.local_positions.emplace(LocalColumnId(10), LocalIndex(1));
    second_request.non_predicate_columns.push_back(LocalColumnIndex::top_level(LocalColumnId(9)));
    ASSERT_TRUE(mapper.localize_filters({table_filter}, &second_request, &state).ok());
    ASSERT_EQ(second_request.conjuncts.size(), 1);
    const auto* second_slot =
            assert_cast<const VSlotRef*>(second_request.conjuncts[0]->root()->children()[0].get());
    EXPECT_EQ(second_slot->slot_id(), 7);
    EXPECT_EQ(second_slot->column_id(), 1);

    Block block;
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({100, 100}));
    block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({11, 22}));
    auto* conjunct = second_request.conjuncts[0].get();
    auto status = conjunct->prepare(&state, RowDescriptor());
    ASSERT_TRUE(status.ok()) << status;
    status = conjunct->open(&state);
    ASSERT_TRUE(status.ok()) << status;
    IColumn::Filter filter(block.rows(), 1);
    bool can_filter_all = false;
    status = conjunct->execute_filter(&block, filter.data(), block.rows(), false, &can_filter_all);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_FALSE(can_filter_all);
    ASSERT_EQ(filter.size(), 2);
    EXPECT_EQ(filter[0], 0);
    EXPECT_EQ(filter[1], 1);
    conjunct->close();
}

TEST(ColumnMapperTest, VariantAccessPathProjectsTypedLeafWithResidualAndMetadata) {
    auto table_variant = field_id_col("v", 10, variant_v2());
    table_variant.variant_access_paths = {{"typed_col"}};

    auto field_wrapper = struct_name_col(
            "typed_col", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto typed_value = struct_name_col("typed_value", {std::move(field_wrapper)}, 2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(typed_value)};

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& root = request.non_predicate_columns[0];
    ASSERT_FALSE(root.is_full());

    // The root keeps metadata(0) and typed_value(2). Its own value(1) stays unprojected: it holds
    // every unshredded field, so reading it would give back all the pruned I/O.
    ASSERT_EQ(root.children.size(), 2);
    EXPECT_EQ(root.children[0].local_id(), 0);
    EXPECT_TRUE(root.children[0].is_full());
    EXPECT_EQ(root.children[1].local_id(), 2);

    ASSERT_EQ(root.children[1].children.size(), 1);
    const auto& wrapper = root.children[1].children[0];
    EXPECT_EQ(wrapper.local_id(), 0);

    // The wrapper keeps value(0) beside typed_value(1) so rows stored outside the shredded leaf
    // can be merged instead of rejecting the batch.
    ASSERT_EQ(wrapper.children.size(), 2);
    EXPECT_EQ(wrapper.children[0].local_id(), 0);
    EXPECT_TRUE(wrapper.children[0].is_full());
    EXPECT_EQ(wrapper.children[1].local_id(), 1);
    EXPECT_TRUE(wrapper.children[1].is_full());
}

TEST(ColumnMapperTest, ReaderProjectionCapabilitiesGovernBothPlanningAndOpen) {
    class TestReader final : public FileReader {
    public:
        using FileReader::FileReader;
        Status get_schema(std::vector<ColumnDefinition>*) const override {
            return Status::NotSupported("The test supplies the schema directly");
        }
        FileProjectionCapabilities projection_capabilities() const override { return capabilities; }
        FileProjectionCapabilities capabilities;
    };
    auto key = field_id_col("k", 2, i64());
    auto table = struct_col("s", 1, {key, field_id_col("v", 3, i64())});
    table.has_predicate_access_paths = true;
    table.predicate_children = {key};
    auto file =
            struct_col("s", 1, {field_id_col("k", 2, i64(), 0), field_id_col("v", 3, i64(), 1)}, 0);
    std::shared_ptr<io::FileSystemProperties> properties;
    std::unique_ptr<io::FileDescription> description;
    TestReader independent(properties, description, nullptr, nullptr);
    independent.capabilities.independent_predicate_projection = true;
    TestReader shared(properties, description, nullptr, nullptr);
    shared.capabilities.variant_leaf_projection = true;

    for (auto* reader : {&independent, &shared}) {
        auto mapper = reader->create_column_mapper({});
        ASSERT_TRUE(mapper->create_mapping({table}, {}, {file}).ok());
        auto value = struct_element(table_slot(0, 0, table.type, "s"), i64(), "k");
        auto predicate = binary_predicate(TExprOpcode::GT, value,
                                          literal(i64(), Field::create_field<TYPE_BIGINT>(0)));
        TableFilter filter {.conjunct = VExprContext::create_shared(predicate),
                            .global_indices = {GlobalIndex(0)}};
        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(mapper->create_scan_request({filter}, {table}, request.get()).ok());
        EXPECT_EQ(request->has_deferred_non_predicate_column(LocalColumnId(0)),
                  reader == &independent);
        EXPECT_TRUE(reader->open(request).ok());
        if (reader == &independent) {
            EXPECT_TRUE(shared.open(request).is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
        }
    }
}

TEST(ColumnMapperTest, PredicateAccessPathsCreateDeferredStructOutputProjection) {
    auto table_a = field_id_col("a", 2, i64());
    auto table_b = field_id_col("b", 3, i64());
    auto table_struct = struct_col("s", 1, {table_a, table_b});
    table_struct.has_predicate_access_paths = true;
    table_struct.predicate_children = {table_b};

    auto file_a = field_id_col("a", 2, i64(), 0);
    auto file_b = field_id_col("b", 3, i64(), 1);
    auto file_struct = struct_col("s", 1, {file_a, file_b}, 0);

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_struct}, {}, {file_struct}).ok());

    auto b = struct_element(table_slot(0, 0, table_struct.type, "s"), i64(), "b");
    auto predicate = binary_predicate(TExprOpcode::GT, b,
                                      literal(i64(), Field::create_field<TYPE_BIGINT>(0)));
    TableFilter filter {.conjunct = VExprContext::create_shared(predicate),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({filter}, {table_struct}, &request).ok());
    ASSERT_EQ(request.predicate_columns.size(), 1);
    ASSERT_EQ(request.non_predicate_columns.size(), 1) << request.debug_string();
    ASSERT_EQ(request.predicate_columns[0].children.size(), 1);
    EXPECT_EQ(request.predicate_columns[0].children[0].local_id(), 1);
    EXPECT_TRUE(request.non_predicate_columns[0].is_full());
    EXPECT_EQ(request.local_positions.at(LocalColumnId(0)), LocalIndex(0));
    EXPECT_EQ(request.non_predicate_position(LocalColumnId(0)), LocalIndex(1));
    EXPECT_TRUE(request.is_predicate_only(LocalColumnId(0)));
}

TEST(ColumnMapperTest, HiddenKeyGrowthInvalidatesNestedPredicatesWithUnchangedDeferredOutput) {
    auto k = field_id_col("k", 3, i64());
    auto b = field_id_col("b", 4, i64());
    auto nested = struct_col("nested", 2, {k, b});
    auto payload = struct_col("payload", 1, {nested});
    auto predicate_nested = nested;
    predicate_nested.children = {b};
    payload.has_predicate_access_paths = true;
    payload.predicate_children = {predicate_nested};
    auto file_nested = struct_col(
            "nested", 2, {field_id_col("k", 3, i64(), 0), field_id_col("b", 4, i64(), 1)}, 0);
    auto file_payload = struct_col("payload", 1, {file_nested}, 0);
    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({payload}, {}, {file_payload}).ok());
    auto leaf = struct_element(
            struct_element(table_slot(0, 0, payload.type, "payload"), nested.type, "nested"), i64(),
            "b");
    auto predicate = binary_predicate(TExprOpcode::GT, leaf,
                                      literal(i64(), Field::create_field<TYPE_BIGINT>(0)));
    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({{.conjunct = VExprContext::create_shared(predicate),
                                              .global_indices = {GlobalIndex(0)}}},
                                            {payload}, &request)
                        .ok());
    ASSERT_EQ(request.conjuncts.size(), 1);
    ASSERT_TRUE(request.has_deferred_non_predicate_column(LocalColumnId(0)));
    ASSERT_TRUE(request.non_predicate_columns[0].is_full());
    auto key = LocalColumnIndex::partial_local(0);
    auto parent = LocalColumnIndex::partial_local(0);
    parent.children.push_back(LocalColumnIndex::local(0));
    key.children.push_back(std::move(parent));
    ASSERT_TRUE(FileScanRequestBuilder(&request).add_predicate_column(std::move(key)).ok());
    ASSERT_TRUE(mapper->reconcile_scan_request_after_customization(&request).ok());
    // The inner selector declared STRUCT<b> before the key inserted k before b. Scanner retains
    // the original conjunct; a stale localized copy would reject the now wider eager STRUCT.
    EXPECT_TRUE(request.conjuncts.empty());
    EXPECT_TRUE(request.non_predicate_columns[0].is_full());
}

TEST(ColumnMapperTest, EagerLocalizedPredicatesKeepRealCountCarrierValues) {
    const auto table_id = name_col("id", i32());
    const auto file_id = name_col("id", i32(), 0);
    MaterializedColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_id}, {}, {file_id}).ok());
    auto predicate = int_gt(table_slot(0, 0, table_id.type, "id"), 0);
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({{.conjunct = VExprContext::create_shared(predicate),
                                             .global_indices = {GlobalIndex(0)}}},
                                           {table_id}, &request)
                        .ok());
    ASSERT_EQ(request.conjuncts.size(), 1);
    ASSERT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    request.mark_count_star_placeholders();
    // Eager readers place even localized predicate inputs in the non-predicate scan list.
    // Both the physical conjunct and Scanner's original predicate still need the actual id.
    EXPECT_TRUE(request.count_star_placeholder_columns.empty());
}

TEST(ColumnMapperTest, DemotedMissingChildKeepsIndependentConjunctAfterReconciliation) {
    const auto number = make_nullable(i64());
    auto added = field_id_col("x", 5, number);
    added.default_expr =
            VExprContext::create_shared(literal(number, Field::create_field<TYPE_BIGINT>(9)));
    auto parent = struct_col("s", 1, {field_id_col("keep", 4, i32()), added});
    parent.type = make_nullable(parent.type);
    parent.has_predicate_access_paths = true;
    parent.predicate_children = {added};
    const auto key = field_id_col("k", 2, number);
    // The old x has the same name but a different field ID. Only k can run in the file reader.
    auto file_parent = struct_col(
            "s", 1, {field_id_col("x", 3, number, 0), field_id_col("keep", 4, i32(), 1)}, 0);
    file_parent.type = make_nullable(file_parent.type);
    auto positive = [&](const VExprSPtr& value) {
        return VExprContext::create_shared(binary_predicate(
                TExprOpcode::GT, value, literal(number, Field::create_field<TYPE_BIGINT>(0))));
    };
    TableFilter nested {
            .conjunct = positive(element_at(table_slot(0, 0, parent.type, "s"), number, "x")),
            .global_indices = {GlobalIndex(0)}};
    TableFilter scalar {.conjunct = positive(table_slot(1, 1, number, "k")),
                        .global_indices = {GlobalIndex(1)}};
    auto check = [&](const std::vector<TableFilter>& filters, size_t safe_prefix) {
        auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        ASSERT_TRUE(mapper->create_mapping({parent, key}, {},
                                           {file_parent, field_id_col("k", 2, number, 1)})
                            .ok());
        FileScanRequest request;
        ASSERT_TRUE(mapper->create_scan_request(filters, {parent, key}, &request).ok());
        ASSERT_EQ(request.conjuncts.size(), 1) << request.debug_string();
        EXPECT_FALSE(request.is_predicate_column(LocalColumnId(0)));
        EXPECT_TRUE(request.is_predicate_column(LocalColumnId(1)));
        const auto localized = request.conjuncts;
        ASSERT_TRUE(mapper->reconcile_scan_request_after_customization(&request).ok());
        EXPECT_EQ(request.conjuncts, localized) << request.debug_string();
        EXPECT_EQ(request.metadata_pruning_safe_conjunct_count, safe_prefix);
    };
    // A residual predicate ends the safe pruning prefix even if k can still run in the reader.
    check({scalar, nested}, 1);
    check({nested, scalar}, 0);
}

TEST(ColumnMapperTest, RejectedMissingStructPredicateKeepsOnlyOutputChildren) {
    auto table_renamed = field_id_col("renamed", 2, i64());
    auto table_keep = field_id_col("keep", 3, i64());
    auto table_added = field_id_col("added", 6, i64());
    auto table_struct = struct_col("s", 1, {table_renamed, table_keep});
    auto full_table_struct = struct_col("s", 1, {table_renamed, table_keep, table_added});
    table_struct.type = full_table_struct.type;
    table_struct.has_predicate_access_paths = true;
    table_struct.predicate_children = {table_added};

    auto file_removed = field_id_col("removed", 7, i64(), 0);
    auto file_renamed = field_id_col("rename_me", 2, i64(), 1);
    auto file_keep = field_id_col("keep", 3, i64(), 2);
    auto file_struct = struct_col("s", 1, {file_removed, file_renamed, file_keep}, 0);

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_struct}, {}, {file_struct}).ok());

    auto added = struct_element(table_slot(0, 0, table_struct.type, "s"), i64(), "added");
    TableFilter filter {.conjunct = VExprContext::create_shared(null_predicate(added, true)),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({filter}, {table_struct}, &request).ok());
    EXPECT_TRUE(request.predicate_columns.empty());
    ASSERT_EQ(request.non_predicate_columns.size(), 1) << request.debug_string();
    const auto& root = request.non_predicate_columns[0];
    ASSERT_EQ(root.children.size(), 2);
    EXPECT_EQ(root.children[0].local_id(), 1);
    EXPECT_EQ(root.children[1].local_id(), 2);

    ASSERT_EQ(mapper->mappings().size(), 1);
    const auto& mapping = mapper->mappings()[0];
    ASSERT_EQ(mapping.projected_file_children.size(), 2);
    EXPECT_EQ(mapping.projected_file_children[0].name, "rename_me");
    EXPECT_EQ(mapping.projected_file_children[1].name, "keep");
}

TEST(ColumnMapperTest, PredicateAccessPathsCreateDeferredVariantRootProjection) {
    auto table_variant = field_id_col("v", 10, variant_v2());
    table_variant.has_predicate_access_paths = true;
    table_variant.predicate_variant_access_paths = {{"typed_col"}};

    auto field_wrapper = struct_name_col(
            "typed_col", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto typed_value = struct_name_col("typed_value", {std::move(field_wrapper)}, 2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(typed_value)};

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());

    auto typed_col =
            element_at(table_slot(0, 0, table_variant.type, "v"), variant_v2(), "typed_col");
    auto predicate = binary_predicate(TExprOpcode::GT, cast_expr(typed_col, i64()),
                                      literal(i64(), Field::create_field<TYPE_BIGINT>(0)));
    TableFilter filter {.conjunct = VExprContext::create_shared(predicate),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({filter}, {table_variant}, &request).ok());
    ASSERT_EQ(request.predicate_columns.size(), 1);
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_FALSE(request.predicate_columns[0].is_full());
    EXPECT_TRUE(request.non_predicate_columns[0].is_full());
    EXPECT_EQ(request.local_positions.at(LocalColumnId(0)), LocalIndex(0));
    EXPECT_EQ(request.non_predicate_position(LocalColumnId(0)), LocalIndex(1));
    EXPECT_TRUE(request.is_predicate_only(LocalColumnId(0)));
}

TEST(ColumnMapperTest, RowGroupRefreshPreservesTwoDeferredVariantRootLayouts) {
    auto make_file_variant = [](const std::string& name, int32_t field_id, int32_t local_id) {
        auto field_wrapper = struct_name_col(
                "typed_col", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)},
                0);
        auto typed_value = struct_name_col("typed_value", {std::move(field_wrapper)}, 2);
        auto variant = field_id_col(name, field_id, variant_v2(), local_id);
        variant.children = {name_col("metadata", varbinary(), 0), name_col("value", varbinary(), 1),
                            std::move(typed_value)};
        return variant;
    };
    auto first = field_id_col("v1", 10, variant_v2());
    first.has_predicate_access_paths = true;
    first.predicate_variant_access_paths = {{"typed_col"}};
    auto second = field_id_col("v2", 11, variant_v2());
    second.has_predicate_access_paths = true;
    second.predicate_variant_access_paths = {{"typed_col"}};
    const std::vector<ColumnDefinition> table_columns {first, second};
    const std::vector<ColumnDefinition> file_columns {make_file_variant("v1", 10, 0),
                                                      make_file_variant("v2", 11, 1)};

    std::vector<TableFilter> filters;
    for (int32_t index = 0; index < 2; ++index) {
        auto typed_col = element_at(
                table_slot(index, index, table_columns[index].type, table_columns[index].name),
                variant_v2(), "typed_col");
        auto predicate = binary_predicate(TExprOpcode::GT, cast_expr(typed_col, i64()),
                                          literal(i64(), Field::create_field<TYPE_BIGINT>(0)));
        filters.push_back({.conjunct = VExprContext::create_shared(predicate),
                           .global_indices = {GlobalIndex(index)}});
    }

    auto initial_mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(initial_mapper->create_mapping(table_columns, {}, file_columns).ok());
    FileScanRequest initial_request;
    ASSERT_TRUE(initial_mapper->create_scan_request(filters, table_columns, &initial_request).ok());
    EXPECT_EQ(initial_request.local_positions.at(LocalColumnId(0)), LocalIndex(0));
    EXPECT_EQ(initial_request.non_predicate_position(LocalColumnId(0)), LocalIndex(1));
    EXPECT_EQ(initial_request.local_positions.at(LocalColumnId(1)), LocalIndex(2));
    EXPECT_EQ(initial_request.non_predicate_position(LocalColumnId(1)), LocalIndex(3));

    auto refreshed_mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(refreshed_mapper->create_mapping(table_columns, {}, file_columns).ok());
    FileScanRequest refreshed_request;
    ASSERT_TRUE(refreshed_mapper
                        ->create_scan_request(filters, table_columns, &refreshed_request, nullptr,
                                              &initial_request.local_positions,
                                              &initial_request.non_predicate_positions)
                        .ok());
    EXPECT_EQ(refreshed_request.local_positions, initial_request.local_positions);
    EXPECT_EQ(refreshed_request.non_predicate_positions, initial_request.non_predicate_positions);
    ASSERT_EQ(refreshed_request.predicate_columns.size(), 2);
    ASSERT_EQ(refreshed_request.non_predicate_columns.size(), 2);
    for (size_t index = 0; index < 2; ++index) {
        EXPECT_TRUE(same_local_column_index(refreshed_request.predicate_columns[index],
                                            initial_request.predicate_columns[index]));
        EXPECT_TRUE(same_local_column_index(refreshed_request.non_predicate_columns[index],
                                            initial_request.non_predicate_columns[index]));
    }
}

TEST(ColumnMapperTest, NestedVariantAccessPathProjectsPhysicalTypedLeaf) {
    auto table_variant = field_id_col("payload", 2, variant_v2());
    table_variant.variant_access_paths = {{"typed_col"}};
    auto table_struct = struct_col("info", 1, {table_variant});

    auto field_wrapper = struct_name_col(
            "typed_col", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto typed_value = struct_name_col("typed_value", {std::move(field_wrapper)}, 2);
    auto file_variant = field_id_col("payload", 2, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(typed_value)};
    auto file_struct = struct_col("info", 1, {std::move(file_variant)}, 0);

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_struct}, {}, {file_struct}).ok());

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({}, {table_struct}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& root = request.non_predicate_columns[0];
    ASSERT_FALSE(root.is_full());
    ASSERT_EQ(root.children.size(), 1);
    const auto& variant = root.children[0];
    EXPECT_EQ(variant.local_id(), 0);
    // The root dictionary travels with typed_value, and the wrapper keeps its residual beside the
    // typed leaf so rows stored outside the leaf can be merged.
    ASSERT_EQ(variant.children.size(), 2);
    EXPECT_EQ(variant.children[0].local_id(), 0);
    EXPECT_EQ(variant.children[1].local_id(), 2);
    ASSERT_EQ(variant.children[1].children.size(), 1);
    EXPECT_EQ(variant.children[1].children[0].local_id(), 0);
    ASSERT_EQ(variant.children[1].children[0].children.size(), 2);
    EXPECT_EQ(variant.children[1].children[0].children[0].local_id(), 0);
    EXPECT_EQ(variant.children[1].children[0].children[1].local_id(), 1);
}

TEST(ColumnMapperTest, NestedVariantAllAccessPathKeepsPhysicalTypedLeaf) {
    auto table_variant = field_id_col("payload", 2, variant_v2());
    table_variant.variant_access_paths = {{"typed_col"}};
    auto table_struct = struct_col("info", 1, {table_variant});

    auto field_wrapper = struct_name_col(
            "typed_col", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto typed_value = struct_name_col("typed_value", {std::move(field_wrapper)}, 2);
    auto file_variant = field_id_col("payload", 2, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(typed_value)};
    auto file_struct = struct_col("info", 1, {std::move(file_variant)}, 0);

    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_struct}, {}, {file_struct}).ok());

    auto payload =
            struct_element(table_slot(0, 0, table_struct.type, "info"), variant_v2(), "payload");
    auto typed_col = element_at(payload, variant_v2(), "typed_col");
    auto predicate = binary_predicate(TExprOpcode::GT, cast_expr(typed_col, i32()),
                                      literal(i32(), Field::create_field<TYPE_INT>(0)));
    TableFilter filter {.conjunct = VExprContext::create_shared(predicate),
                        .global_indices = {GlobalIndex(0)}};

    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({filter}, {table_struct}, &request).ok());
    ASSERT_EQ(request.predicate_columns.size(), 1);
    const auto& root = request.predicate_columns[0];
    ASSERT_EQ(root.children.size(), 1);
    const auto& variant = root.children[0];
    ASSERT_FALSE(variant.is_full());
    ASSERT_EQ(variant.children.size(), 2);
    EXPECT_EQ(variant.children[0].local_id(), 0);
    EXPECT_EQ(variant.children[1].local_id(), 2);
    ASSERT_EQ(variant.children[1].children.size(), 1);
    ASSERT_EQ(variant.children[1].children[0].children.size(), 2);
    EXPECT_EQ(variant.children[1].children[0].children[1].local_id(), 1);
}

TEST(ColumnMapperTest, ArrayAndMapNestedVariantPathsReachPhysicalTypedLeaf) {
    auto make_file_variant = [](std::string name, int32_t field_id, int32_t local_id) {
        auto wrapper = struct_name_col(
                "typed_col", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)},
                0);
        auto typed = struct_name_col("typed_value", {std::move(wrapper)}, 2);
        auto variant = field_id_col(name, field_id, variant_v2(), local_id);
        variant.children = {name_col("metadata", varbinary(), 0), name_col("value", varbinary(), 1),
                            std::move(typed)};
        return variant;
    };
    auto assert_variant_leaf = [](const LocalColumnIndex& variant) {
        ASSERT_FALSE(variant.is_full());
        ASSERT_EQ(variant.children.size(), 2);
        EXPECT_EQ(variant.children[0].local_id(), 0);
        EXPECT_EQ(variant.children[1].local_id(), 2);
        ASSERT_EQ(variant.children[1].children.size(), 1);
        ASSERT_EQ(variant.children[1].children[0].children.size(), 2);
        EXPECT_EQ(variant.children[1].children[0].children[1].local_id(), 1);
    };

    {
        auto table_element = field_id_col("element", 2, variant_v2());
        table_element.variant_access_paths = {{"typed_col"}};
        auto table_array = array_col("items", 1, table_element);
        auto file_array = array_col("items", 1, make_file_variant("element", 2, 0), 0);

        auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        ASSERT_TRUE(mapper->create_mapping({table_array}, {}, {file_array}).ok());
        FileScanRequest request;
        ASSERT_TRUE(mapper->create_scan_request({}, {table_array}, &request).ok());
        ASSERT_EQ(request.non_predicate_columns.size(), 1);
        ASSERT_EQ(request.non_predicate_columns[0].children.size(), 1);
        assert_variant_leaf(request.non_predicate_columns[0].children[0]);
    }

    {
        auto table_key = field_id_col("key", 2, str());
        auto table_value = field_id_col("value", 3, variant_v2());
        table_value.variant_access_paths = {{"typed_col"}};
        auto table_map = map_col("attributes", 1, {table_key, table_value}, str(), variant_v2());
        auto file_key = field_id_col("key", 2, str(), 0);
        auto file_value = make_file_variant("value", 3, 1);
        auto file_map = map_col("attributes", 1, {file_key, file_value}, str(), variant_v2(), 0);

        auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        ASSERT_TRUE(mapper->create_mapping({table_map}, {}, {file_map}).ok());
        FileScanRequest request;
        ASSERT_TRUE(mapper->create_scan_request({}, {table_map}, &request).ok());
        ASSERT_EQ(request.non_predicate_columns.size(), 1);
        const auto& children = request.non_predicate_columns[0].children;
        const auto value_it = std::ranges::find_if(
                children, [](const LocalColumnIndex& child) { return child.local_id() == 1; });
        ASSERT_NE(value_it, children.end());
        assert_variant_leaf(*value_it);
    }
}

TEST(ColumnMapperTest, VariantLeafProjectionRejectsNumericSegmentsAndMissingPaths) {
    auto field_wrapper = struct_name_col(
            "typed_col", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto dotted_wrapper = struct_name_col(
            "a.b", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 1);
    auto numeric_wrapper = struct_name_col(
            "1", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 2);
    auto negative_numeric_wrapper = struct_name_col(
            "-1", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 3);
    auto positive_numeric_wrapper = struct_name_col(
            "+1", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 4);
    auto null_wrapper = struct_name_col(
            "NULL", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 5);
    auto typed_value =
            struct_name_col("typed_value",
                            {std::move(field_wrapper), std::move(dotted_wrapper),
                             std::move(numeric_wrapper), std::move(negative_numeric_wrapper),
                             std::move(positive_numeric_wrapper), std::move(null_wrapper)},
                            2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(typed_value)};

    for (const std::vector<std::string>& path :
         {std::vector<std::string> {"a", "b"}, std::vector<std::string> {"1"},
          std::vector<std::string> {"-1"}, std::vector<std::string> {"+1"}}) {
        auto table_variant = field_id_col("v", 10, variant_v2());
        table_variant.variant_access_paths = {path};
        auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());
        FileScanRequest request;
        ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
        ASSERT_EQ(request.non_predicate_columns.size(), 1);
        EXPECT_TRUE(request.non_predicate_columns[0].is_full())
                << "unsafe Variant path must fall back to the complete physical subtree";
    }

    for (const std::vector<std::string>& path :
         {std::vector<std::string> {"a.b"}, std::vector<std::string> {"NULL"}}) {
        auto table_variant = field_id_col("v", 10, variant_v2());
        table_variant.variant_access_paths = {path};
        auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
        ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());
        FileScanRequest request;
        ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
        ASSERT_EQ(request.non_predicate_columns.size(), 1);
        EXPECT_FALSE(request.non_predicate_columns[0].is_full())
                << "non-numeric object keys must preserve their exact spelling";
    }

    auto mixed_table_variant = field_id_col("v", 10, variant_v2());
    mixed_table_variant.variant_access_paths = {{"typed_col"}, {"1"}};
    auto mixed_mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mixed_mapper->create_mapping({mixed_table_variant}, {}, {file_variant}).ok());
    FileScanRequest mixed_request;
    ASSERT_TRUE(mixed_mapper->create_scan_request({}, {mixed_table_variant}, &mixed_request).ok());
    ASSERT_EQ(mixed_request.non_predicate_columns.size(), 1);
    EXPECT_TRUE(mixed_request.non_predicate_columns[0].is_full())
            << "one unsupported path must conservatively disable the merged leaf projection";
}

TEST(ColumnMapperTest, VariantDeepObjectPathProjectsPhysicalTypedLeaf) {
    auto city_wrapper = struct_name_col(
            "city", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto age_wrapper = struct_name_col(
            "age", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 1);
    auto object_typed_value =
            struct_name_col("typed_value", {std::move(city_wrapper), std::move(age_wrapper)}, 1);
    auto object_wrapper = struct_name_col(
            "profile", {name_col("value", varbinary(), 0), std::move(object_typed_value)}, 0);
    auto root_typed_value = struct_name_col("typed_value", {std::move(object_wrapper)}, 2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(root_typed_value)};

    auto table_variant = field_id_col("v", 10, variant_v2());
    table_variant.variant_access_paths = {{"profile", "city"}, {"profile", "age"}};
    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& root = request.non_predicate_columns[0];
    ASSERT_FALSE(root.is_full());
    ASSERT_EQ(root.children.size(), 2);
    EXPECT_EQ(root.children[0].local_id(), 0);
    EXPECT_EQ(root.children[1].local_id(), 2);
    ASSERT_EQ(root.children[1].children.size(), 1);
    EXPECT_EQ(root.children[1].children[0].local_id(), 0);
    ASSERT_EQ(root.children[1].children[0].children.size(), 1);
    EXPECT_EQ(root.children[1].children[0].children[0].local_id(), 1);
    const auto& object_typed = root.children[1].children[0].children[0];
    ASSERT_EQ(object_typed.children.size(), 2);
    EXPECT_EQ(object_typed.children[0].local_id(), 0);
    EXPECT_EQ(object_typed.children[1].local_id(), 1);
    // Both leaf wrappers keep their residual beside the typed leaf.
    for (const auto& projected_leaf_wrapper : object_typed.children) {
        ASSERT_EQ(projected_leaf_wrapper.children.size(), 2);
        EXPECT_EQ(projected_leaf_wrapper.children[0].local_id(), 0);
        EXPECT_EQ(projected_leaf_wrapper.children[1].local_id(), 1);
    }
}

TEST(ColumnMapperTest, VariantLeafProjectionRequiresObjectTypedValue) {
    auto element_wrapper = struct_name_col(
            "element", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto array_typed_value = array_col("typed_value", -1, std::move(element_wrapper), 2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(array_typed_value)};

    auto table_variant = field_id_col("v", 10, variant_v2());
    table_variant.variant_access_paths = {{"element"}};
    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_TRUE(request.non_predicate_columns[0].is_full());
}

TEST(ColumnMapperTest, VariantDeepLeafProjectionRejectsRepeatedAncestor) {
    auto element_wrapper = struct_name_col(
            "element", {name_col("value", varbinary(), 0), name_col("typed_value", i64(), 1)}, 0);
    auto array_typed_value = array_col("typed_value", -1, std::move(element_wrapper), 1);
    auto array_wrapper = struct_name_col(
            "arr", {name_col("value", varbinary(), 0), std::move(array_typed_value)}, 0);
    auto root_typed_value = struct_name_col("typed_value", {std::move(array_wrapper)}, 2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(root_typed_value)};

    auto table_variant = field_id_col("v", 10, variant_v2());
    table_variant.variant_access_paths = {{"arr", "element"}};
    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_TRUE(request.non_predicate_columns[0].is_full());
}

TEST(ColumnMapperTest, VariantLeafProjectionAcceptsAmbiguousPrimitiveIdentity) {
    // BYTE_ARRAY carries strings, raw binary and UUID alike. The reader resolves which one a leaf
    // holds from its ParquetColumnSchema, so the mapper only has to decide which columns to read.
    auto field_wrapper = struct_name_col(
            "binary_col",
            {name_col("value", varbinary(), 0), name_col("typed_value", varbinary(), 1)}, 0);
    auto typed_value = struct_name_col("typed_value", {std::move(field_wrapper)}, 2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(typed_value)};

    auto table_variant = field_id_col("v", 10, variant_v2());
    table_variant.variant_access_paths = {{"binary_col"}};
    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    const auto& root = request.non_predicate_columns[0];
    ASSERT_FALSE(root.is_full());
    ASSERT_EQ(root.children.size(), 2);
    EXPECT_EQ(root.children[0].local_id(), 0);
    EXPECT_EQ(root.children[1].local_id(), 2);
}

TEST(ColumnMapperTest, VariantLeafProjectionDeclinesComplexTypedLeaf) {
    // A complex shredded value still needs its wrapper shape to be reconstructed, so the whole
    // Variant stays projected.
    auto inner_typed = struct_name_col("typed_value", {name_col("x", i64(), 0)}, 1);
    auto field_wrapper = struct_name_col(
            "object_col", {name_col("value", varbinary(), 0), std::move(inner_typed)}, 0);
    auto typed_value = struct_name_col("typed_value", {std::move(field_wrapper)}, 2);
    auto file_variant = field_id_col("v", 10, variant_v2(), 0);
    file_variant.children = {name_col("metadata", varbinary(), 0),
                             name_col("value", varbinary(), 1), std::move(typed_value)};

    auto table_variant = field_id_col("v", 10, variant_v2());
    table_variant.variant_access_paths = {{"object_col"}};
    auto mapper = make_parquet_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({table_variant}, {}, {file_variant}).ok());
    FileScanRequest request;
    ASSERT_TRUE(mapper->create_scan_request({}, {table_variant}, &request).ok());
    ASSERT_EQ(request.non_predicate_columns.size(), 1);
    EXPECT_TRUE(request.non_predicate_columns[0].is_full());
}

} // namespace
} // namespace doris::format
