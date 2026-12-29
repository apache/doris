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

#include "format_v2/native_table_reader.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <gtest/gtest.h>
#include <parquet/api/reader.h>
#include <parquet/arrow/writer.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <algorithm>
#include <barrier>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <typeinfo>
#include <vector>

#include "common/consts.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_varbinary.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vcast_expr.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format/table/iceberg_scan_semantics.h"
#include "format_v2/expr/cast.h"
#include "format_v2/predicate_snapshot.h"
#include "format_v2/table/iceberg_reader.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/ExternalTableSchema_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/file_factory.h"
#include "io/io_common.h"
#include "runtime/memory/cache_manager.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/segment/condition_cache.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/scoped_temp_dir.h"
#include "util/hash_util.hpp"
#include "util/timezone_utils.h"

namespace doris::format {

TEST(NativeTableReaderTest, Int96TimezoneOverridePreservesIntermediateSchemas) {
    TFileScanRangeParams params;
    EXPECT_FALSE(NativeTableReader::_get_int96_timezone_override(nullptr).has_value());
    EXPECT_FALSE(NativeTableReader::_get_int96_timezone_override(&params).has_value());
    // Field 36 predates the version marker; its explicit value is already a complete contract.
    for (const std::string zone : {"Asia/Shanghai", "UTC", ""}) {
        using namespace apache::thrift::protocol;
        auto buffer = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
        TBinaryProtocol protocol(buffer);
        protocol.writeStructBegin("TFileScanRangeParams");
        protocol.writeFieldBegin("hive_parquet_time_zone", T_STRING, 36);
        protocol.writeString(zone);
        protocol.writeFieldEnd();
        protocol.writeFieldStop();
        protocol.writeStructEnd();
        params.read(&protocol);
        EXPECT_FALSE(params.__isset.parquet_timestamp_semantics_version);
        ASSERT_TRUE(NativeTableReader::_get_int96_timezone_override(&params).has_value());
        EXPECT_EQ(*NativeTableReader::_get_int96_timezone_override(&params), zone);
    }

    params.__set_hive_parquet_time_zone("Asia/Shanghai");
    params.__set_parquet_timestamp_semantics_version(1);
    ASSERT_TRUE(NativeTableReader::_get_int96_timezone_override(&params).has_value());
    EXPECT_EQ(*NativeTableReader::_get_int96_timezone_override(&params), "Asia/Shanghai");

    params.__isset.hive_parquet_time_zone = false;
    ASSERT_TRUE(NativeTableReader::_get_int96_timezone_override(&params).has_value());
    EXPECT_TRUE(NativeTableReader::_get_int96_timezone_override(&params)->empty());

    params.__set_parquet_timestamp_semantics_version(0);
    EXPECT_FALSE(NativeTableReader::_get_int96_timezone_override(&params).has_value());
    params.__set_hive_parquet_time_zone("UTC");
    ASSERT_TRUE(NativeTableReader::_get_int96_timezone_override(&params).has_value());
    EXPECT_EQ("UTC", *NativeTableReader::_get_int96_timezone_override(&params));
}

namespace {

// Unity can combine this suite with mapper tests; keep their helper names distinct.
std::vector<int32_t> native_reader_projection_ids(
        const std::vector<LocalColumnIndex>& projections) {
    std::vector<int32_t> ids;
    ids.reserve(projections.size());
    for (const auto& projection : projections) {
        ids.push_back(projection.index);
    }
    return ids;
}

TEST(LocalColumnIndexTest, MergeUnionsPartialChildrenAndFullProjectionDominates) {
    LocalColumnIndex target {.index = 10, .mode = ProjectionMode::PARTIAL};
    target.children.push_back({.index = 1});
    target.children.push_back({.index = 2, .mode = ProjectionMode::PARTIAL});
    target.children.back().children.push_back({.index = 20});

    LocalColumnIndex source {.index = 10, .mode = ProjectionMode::PARTIAL};
    source.children.push_back({.index = 2, .mode = ProjectionMode::PARTIAL});
    source.children.back().children.push_back({.index = 21});
    source.children.push_back({.index = 3});

    ASSERT_TRUE(merge_local_column_index(&target, source).ok());
    ASSERT_FALSE(target.is_full());
    ASSERT_EQ(std::vector<int32_t>({1, 2, 3}), native_reader_projection_ids(target.children));
    ASSERT_FALSE(target.children[1].is_full());
    ASSERT_EQ(std::vector<int32_t>({20, 21}),
              native_reader_projection_ids(target.children[1].children));
    ASSERT_TRUE(target.children[2].is_full());

    LocalColumnIndex full_source {.index = 10};
    full_source.children.push_back({.index = 4});
    full_source.children.back().timestamp_is_adjusted_to_utc = true;
    ASSERT_TRUE(merge_local_column_index(&target, full_source).ok());
    ASSERT_TRUE(target.is_full());
    // The full projection makes selection-only children redundant, but child 4 carries semantics.
    ASSERT_EQ(std::vector<int32_t>({4}), native_reader_projection_ids(target.children));
    ASSERT_TRUE(target.children.back().timestamp_is_adjusted_to_utc.has_value());
    EXPECT_TRUE(*target.children.back().timestamp_is_adjusted_to_utc);

    LocalColumnIndex full_target {.index = 10};
    LocalColumnIndex semantic_source {.index = 10, .mode = ProjectionMode::PARTIAL};
    semantic_source.children.push_back({.index = 5});
    semantic_source.children.back().timestamp_is_adjusted_to_utc = false;
    ASSERT_TRUE(merge_local_column_index(&full_target, semantic_source).ok());
    ASSERT_TRUE(full_target.is_full());
    ASSERT_EQ(std::vector<int32_t>({5}), native_reader_projection_ids(full_target.children));
    ASSERT_TRUE(full_target.children[0].timestamp_is_adjusted_to_utc.has_value());
    EXPECT_FALSE(*full_target.children[0].timestamp_is_adjusted_to_utc);
}

// Scenario: a table format that stores two logical timestamp types with one physical encoding
// (Paimon TIMESTAMP vs TIMESTAMP_LTZ as the same INT96) tells the reader them apart through
// per-child `timestamp_is_adjusted_to_utc`. attach_timestamp_semantics() materializes a child on
// the projection for no other reason than to carry that flag, including on a projection that
// selects everything. Collapsing to a full projection therefore must not drop those children: the
// reader would decode a TIMESTAMP_LTZ as a plain DATETIMEV2, disagreeing with the file block
// column the table reader built from the same table format's schema.
TEST(LocalColumnIndexTest, MergeKeepsTimestampSemanticsWhenProjectionBecomesFull) {
    LocalColumnIndex target {.index = 10, .mode = ProjectionMode::PARTIAL};
    target.children.push_back({.index = 1});
    target.children.push_back({.index = 2});
    target.children.back().timestamp_is_adjusted_to_utc = true;

    // A second projection of the same root that selects the whole subtree, as a filter-only nested
    // path merged next to an output projection does.
    LocalColumnIndex full_source {.index = 10};
    full_source.children.push_back({.index = 3});
    full_source.children.back().timestamp_is_adjusted_to_utc = false;

    ASSERT_TRUE(merge_local_column_index(&target, full_source).ok());
    EXPECT_TRUE(target.is_full());
    // Child 1 selected nothing beyond what the full projection already takes, so it goes; the two
    // that name a semantic stay.
    ASSERT_EQ(std::vector<int32_t>({2, 3}), native_reader_projection_ids(target.children));
    ASSERT_TRUE(target.children[0].timestamp_is_adjusted_to_utc.has_value());
    EXPECT_TRUE(*target.children[0].timestamp_is_adjusted_to_utc);
    ASSERT_TRUE(target.children[1].timestamp_is_adjusted_to_utc.has_value());
    EXPECT_FALSE(*target.children[1].timestamp_is_adjusted_to_utc);
}

// The same rule one level down: a child kept only because something below it names a semantic must
// keep the path to it, and nothing else.
TEST(LocalColumnIndexTest, MergeKeepsOnlyThePathToANestedTimestampSemantic) {
    LocalColumnIndex target {.index = 10, .mode = ProjectionMode::PARTIAL};
    target.children.push_back({.index = 1, .mode = ProjectionMode::PARTIAL});
    target.children.back().children.push_back({.index = 11});
    target.children.back().children.push_back({.index = 12});
    target.children.back().children.back().timestamp_is_adjusted_to_utc = true;

    ASSERT_TRUE(merge_local_column_index(&target, LocalColumnIndex {.index = 10}).ok());
    EXPECT_TRUE(target.is_full());
    ASSERT_EQ(std::vector<int32_t>({1}), native_reader_projection_ids(target.children));
    ASSERT_EQ(std::vector<int32_t>({12}),
              native_reader_projection_ids(target.children[0].children));
    ASSERT_TRUE(target.children[0].children[0].timestamp_is_adjusted_to_utc.has_value());
    EXPECT_TRUE(*target.children[0].children[0].timestamp_is_adjusted_to_utc);
}

TEST(LocalColumnIndexTest, FindsProjectedChildren) {
    LocalColumnIndex projection {.index = 10, .mode = ProjectionMode::PARTIAL};
    projection.children.push_back({.index = 1});
    projection.children.push_back({.index = 2});

    EXPECT_TRUE(is_full_projection(nullptr));
    EXPECT_FALSE(is_full_projection(&projection));
    EXPECT_TRUE(is_pruned_projection(&projection));
    ASSERT_NE(find_child_projection(&projection, 2), nullptr);
    EXPECT_EQ(find_child_projection(&projection, 2)->local_id(), 2);
    EXPECT_EQ(find_child_projection(&projection, 3), nullptr);
    EXPECT_TRUE(is_child_projected(nullptr, 3));
    EXPECT_TRUE(is_child_projected(&projection, 1));
    EXPECT_FALSE(is_child_projected(&projection, 3));
}

TEST(LocalColumnIndexTest, ProjectColumnDefinitionMatchesChildrenByLocalId) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto string_type = std::make_shared<DataTypeString>();
    ColumnDefinition field;
    field.identifier = Field::create_field<TYPE_INT>(5);
    field.name = "root";
    field.type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type}, Strings {"a", "b"});
    ColumnDefinition a_child;
    a_child.identifier = Field::create_field<TYPE_INT>(10);
    a_child.local_id = 0;
    a_child.name = "a";
    a_child.type = int_type;
    ColumnDefinition b_child;
    b_child.identifier = Field::create_field<TYPE_INT>(20);
    b_child.local_id = 1;
    b_child.name = "b";
    b_child.type = string_type;
    field.children = {
            a_child,
            b_child,
    };
    LocalColumnIndex projection {.index = 5, .mode = ProjectionMode::PARTIAL};
    projection.children.push_back({.index = 1});

    ColumnDefinition projected_field;
    ASSERT_TRUE(project_column_definition(field, projection, &projected_field).ok());
    ASSERT_EQ(projected_field.children.size(), 1);
    EXPECT_EQ(projected_field.children[0].get_identifier_field_id(), 20);
    EXPECT_EQ(projected_field.children[0].name, "b");

    const auto* projected_type =
            assert_cast<const DataTypeStruct*>(remove_nullable(projected_field.type).get());
    ASSERT_EQ(projected_type->get_elements().size(), 1);
    EXPECT_EQ(projected_type->get_element_name(0), "b");
    EXPECT_TRUE(projected_type->get_element(0)->equals(*string_type));
}

TEST(LocalColumnIndexTest, ProjectColumnDefinitionKeepsFileChildOrder) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto string_type = std::make_shared<DataTypeString>();
    ColumnDefinition a_child;
    a_child.identifier = Field::create_field<TYPE_INT>(10);
    a_child.local_id = 0;
    a_child.name = "a";
    a_child.type = int_type;
    ColumnDefinition b_child;
    b_child.identifier = Field::create_field<TYPE_INT>(20);
    b_child.local_id = 1;
    b_child.name = "b";
    b_child.type = string_type;

    ColumnDefinition field;
    field.identifier = Field::create_field<TYPE_INT>(5);
    field.name = "root";
    field.type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type}, Strings {"a", "b"});
    field.children = {a_child, b_child};

    LocalColumnIndex projection {.index = 5, .mode = ProjectionMode::PARTIAL};
    projection.children.push_back({.index = 1});
    projection.children.push_back({.index = 0});

    ColumnDefinition projected_field;
    ASSERT_TRUE(project_column_definition(field, projection, &projected_field).ok());
    ASSERT_EQ(projected_field.children.size(), 2);
    EXPECT_EQ(projected_field.children[0].name, "a");
    EXPECT_EQ(projected_field.children[1].name, "b");

    const auto* projected_type =
            assert_cast<const DataTypeStruct*>(remove_nullable(projected_field.type).get());
    ASSERT_EQ(projected_type->get_elements().size(), 2);
    EXPECT_EQ(projected_type->get_element_name(0), "a");
    EXPECT_EQ(projected_type->get_element_name(1), "b");
}

VExprSPtr table_int32_slot_ref(int slot_id, int column_id, const std::string& column_name) {
    const auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    return VSlotRef::create_shared(slot_id, column_id, slot_id, nullable_int_type, column_name);
}

VExprSPtr table_int32_literal(int32_t value) {
    return VLiteral::create_shared(std::make_shared<DataTypeInt32>(),
                                   Field::create_field<TYPE_INT>(value));
}

TExprNode table_function_node(const std::string& function_name, const DataTypePtr& return_type,
                              const std::vector<DataTypePtr>& arg_types,
                              TExprNodeType::type node_type,
                              TExprOpcode::type opcode = TExprOpcode::INVALID_OPCODE,
                              bool short_circuit_evaluation = false) {
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    std::vector<TTypeDesc> thrift_arg_types;
    thrift_arg_types.reserve(arg_types.size());
    for (const auto& arg_type : arg_types) {
        thrift_arg_types.push_back(arg_type->to_thrift());
    }
    fn.__set_arg_types(thrift_arg_types);
    fn.__set_ret_type(return_type->to_thrift());
    fn.__set_has_var_args(false);

    TExprNode node;
    node.__set_node_type(node_type);
    node.__set_opcode(opcode);
    node.__set_type(return_type->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(static_cast<int16_t>(arg_types.size()));
    node.__set_is_nullable(return_type->is_nullable());
    if (short_circuit_evaluation) {
        node.__set_short_circuit_evaluation(true);
    }
    return node;
}

VExprSPtr create_expr_from_node(const TExprNode& node) {
    VExprSPtr expr;
    auto status = VExpr::create_expr(node, expr);
    DORIS_CHECK(status.ok()) << status.to_string();
    return expr;
}

VExprSPtr table_function_expr(const std::string& function_name, const DataTypePtr& return_type,
                              const std::vector<DataTypePtr>& arg_types,
                              TExprNodeType::type node_type = TExprNodeType::FUNCTION_CALL,
                              TExprOpcode::type opcode = TExprOpcode::INVALID_OPCODE) {
    const auto node = table_function_node(function_name, return_type, arg_types, node_type, opcode);
    return VectorizedFnCall::create_shared(node);
}

VExprSPtr table_int32_greater_than_expr(int slot_id, int column_id, int32_t value) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    auto expr = table_function_expr("gt", make_nullable(std::make_shared<DataTypeUInt8>()),
                                    {nullable_int_type, int_type}, TExprNodeType::BINARY_PRED,
                                    TExprOpcode::GT);
    expr->add_child(table_int32_slot_ref(slot_id, column_id, "id"));
    expr->add_child(table_int32_literal(value));
    return expr;
}

VExprSPtr table_array_contains_int32_expr(int slot_id, int column_id, const DataTypePtr& array_type,
                                          int32_t value) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    auto expr =
            table_function_expr("array_contains", make_nullable(std::make_shared<DataTypeUInt8>()),
                                {array_type, int_type});
    expr->add_child(VSlotRef::create_shared(slot_id, column_id, slot_id, array_type, "items"));
    expr->add_child(table_int32_literal(value));
    return expr;
}

VExprSPtr table_struct_int32_child_greater_than_expr(int slot_id, int column_id,
                                                     const DataTypePtr& struct_type,
                                                     int32_t child_ordinal, int32_t value) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    auto child_expr = table_function_expr("element_at", nullable_int_type, {struct_type, int_type});
    child_expr->add_child(VSlotRef::create_shared(slot_id, column_id, slot_id, struct_type, "s"));
    child_expr->add_child(table_int32_literal(child_ordinal));

    auto predicate = table_function_expr("gt", make_nullable(std::make_shared<DataTypeUInt8>()),
                                         {nullable_int_type, int_type}, TExprNodeType::BINARY_PRED,
                                         TExprOpcode::GT);
    predicate->add_child(std::move(child_expr));
    predicate->add_child(table_int32_literal(value));
    return predicate;
}

VExprSPtr table_array_struct_int_greater_than_expr(int column_id, const std::string& column_name,
                                                   const DataTypePtr& array_type,
                                                   const DataTypePtr& element_type,
                                                   const DataTypePtr& accessor_type,
                                                   const std::string& child_name, int32_t value) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    auto array_element = table_function_expr("element_at", element_type, {array_type, int_type});
    array_element->add_child(VSlotRef::create_shared(0, column_id, -1, array_type, column_name));
    array_element->add_child(table_int32_literal(1));
    auto struct_element = table_function_expr("element_at", accessor_type,
                                              {element_type, std::make_shared<DataTypeString>()});
    struct_element->add_child(std::move(array_element));
    struct_element->add_child(VLiteral::create_shared(
            std::make_shared<DataTypeString>(), Field::create_field<TYPE_STRING>(child_name)));
    auto greater_than = table_function_expr("gt", make_nullable(std::make_shared<DataTypeUInt8>()),
                                            {accessor_type, int_type}, TExprNodeType::BINARY_PRED,
                                            TExprOpcode::GT);
    greater_than->add_child(std::move(struct_element));
    greater_than->add_child(table_int32_literal(value));
    return greater_than;
}

VExprSPtr runtime_filter_wrapper_expr(VExprSPtr impl) {
    TExprNode node;
    node.__set_node_type(TExprNodeType::SLOT_REF);
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_num_children(1);
    return RuntimeFilterExpr::create_shared(node, std::move(impl), 0, false, /*filter_id=*/1);
}

class RecordingDigestPredicate final : public VExpr {
public:
    RecordingDigestPredicate(size_t* calls, uint64_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL),
              _calls(calls),
              _value(value) {}

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        result_column = ColumnUInt8::create(count, 1);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _name; }
    uint64_t get_digest(uint64_t seed) const override {
        ++*_calls;
        return _value == 0 ? 0 : seed ^ _value;
    }
    Status clone_node(VExprSPtr* cloned_expr) const override {
        *cloned_expr = std::make_shared<RecordingDigestPredicate>(_calls, _value);
        return Status::OK();
    }

private:
    size_t* _calls;
    uint64_t _value;
    const std::string _name = "RecordingDigestPredicate";
};

class NonDeterministicPartitionPredicate final : public VExpr {
public:
    explicit NonDeterministicPartitionPredicate(bool* executed)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL),
              _executed(executed) {}

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        DORIS_CHECK(_executed != nullptr);
        *_executed = true;
        auto result = ColumnUInt8::create();
        result->get_data().resize_fill(count, 0);
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }
    bool is_deterministic() const override { return false; }

    Status clone_node(VExprSPtr* cloned_expr) const override {
        DORIS_CHECK(cloned_expr != nullptr);
        *cloned_expr = std::make_shared<NonDeterministicPartitionPredicate>(_executed);
        return Status::OK();
    }

private:
    bool* const _executed;
    const std::string _expr_name = "NonDeterministicPartitionPredicate";
};

class NonLocalizableInt32Predicate final : public VExpr {
public:
    explicit NonLocalizableInt32Predicate(int column_id)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _column_id(column_id) {
        // The production dependency collector walks slot children. Keep the input in the tree so
        // a rejected file-local rewrite still marks its value as required by the residual filter.
        add_child(table_int32_slot_ref(column_id, column_id, "non_localizable_input"));
    }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        const auto& input = assert_cast<const ColumnInt32&>(
                assert_cast<const ColumnNullable&>(*block->get_by_position(_column_id).column)
                        .get_nested_column());
        auto result = ColumnUInt8::create();
        result->get_data().resize(count);
        for (size_t row = 0; row < count; ++row) {
            result->get_data()[row] =
                    input.get_element(selector == nullptr ? row : (*selector)[row]) > 0;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    const std::string& expr_name() const override { return _expr_name; }
    bool is_deterministic() const override { return false; }

    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        column_ids.insert(_column_id);
    }

    Status clone_node(VExprSPtr* cloned_expr) const override {
        DORIS_CHECK(cloned_expr != nullptr);
        *cloned_expr = std::make_shared<NonLocalizableInt32Predicate>(_column_id);
        return Status::OK();
    }

private:
    const int _column_id;
    const std::string _expr_name = "NonLocalizableInt32Predicate";
};

class NullableArrayBigintDefaultExpr final : public VExpr {
public:
    explicit NullableArrayBigintDefaultExpr(DataTypePtr data_type)
            : _name("single_element_groups") {
        _data_type = std::move(data_type);
    }

    const std::string& expr_name() const override { return _name; }

    bool is_constant() const override { return false; }

    Status execute_column_impl(VExprContext*, const Block*, const Selector* selector, size_t count,
                               ColumnPtr& result_column) const override {
        DCHECK(selector == nullptr || selector->size() == count);
        auto values = ColumnInt64::create();
        auto offsets = ColumnArray::ColumnOffsets::create();
        auto null_map = ColumnUInt8::create();
        for (size_t i = 0; i < count; ++i) {
            values->insert_value(7);
            offsets->insert_value(static_cast<Int64>(i + 1));
            null_map->insert_value(0);
        }
        auto array_column = ColumnArray::create(std::move(values), std::move(offsets));
        result_column = ColumnNullable::create(std::move(array_column), std::move(null_map));
        return Status::OK();
    }

private:
    std::string _name;
};

class TableReaderMaterializeTestHelper final : public NativeTableReader {
public:
    using NativeTableReader::_materialize_mapping_column;
    using NativeTableReader::_materialize_complex_mapping_column;
    using NativeTableReader::_materialize_map_mapping_column;
};

TEST(NativeTableReaderTest, UnknownCollectionChildrenPreserveOffsetsAndParentNulls) {
    auto nested = std::make_shared<DataTypeUInt8>();
    nested->set_null_literal(true);
    const auto null_type = make_nullable(nested);
    const auto string_type = std::make_shared<DataTypeString>();
    ColumnMapping unknown;
    unknown.table_column_name = "value";
    unknown.table_type = null_type;
    unknown.file_type = null_type;

    for (const bool is_map : {false, true}) {
        auto values = ColumnString::create();
        values->insert_value("ignore-one");
        values->insert_value("ignore-two");
        auto offsets = ColumnArray::ColumnOffsets::create();
        for (const auto offset : {2, 2, 2}) {
            offsets->insert_value(offset);
        }
        ColumnMapping mapping;
        mapping.child_mappings = {unknown};
        ColumnPtr source;
        if (is_map) {
            auto keys = ColumnString::create();
            keys->insert_value("a");
            keys->insert_value("b");
            source = ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
            mapping.table_type =
                    make_nullable(std::make_shared<DataTypeMap>(string_type, null_type));
            mapping.file_type =
                    make_nullable(std::make_shared<DataTypeMap>(string_type, string_type));
        } else {
            source = ColumnArray::create(std::move(values), std::move(offsets));
            mapping.table_type = make_nullable(std::make_shared<DataTypeArray>(null_type));
            mapping.file_type = make_nullable(std::make_shared<DataTypeArray>(string_type));
        }
        auto nulls = ColumnUInt8::create();
        nulls->insert_value(0);
        nulls->insert_value(1);
        nulls->insert_value(0);
        source = ColumnNullable::create(IColumn::mutate(std::move(source)), std::move(nulls));
        TableReaderMaterializeTestHelper reader;
        ColumnPtr result;
        ASSERT_TRUE(reader._materialize_complex_mapping_column(mapping, source, 3, &result).ok());
        const auto& nullable = assert_cast<const ColumnNullable&>(*result);
        EXPECT_EQ(nullable.get_null_map_data()[0], 0);
        EXPECT_EQ(nullable.get_null_map_data()[1], 1);
        EXPECT_EQ(nullable.get_null_map_data()[2], 0);
        const auto& parent = nullable.get_nested_column();
        if (is_map) {
            const auto& keys = assert_cast<const ColumnMap&>(parent).get_keys();
            EXPECT_EQ(keys.get_data_at(0).to_string(), "a");
            EXPECT_EQ(keys.get_data_at(1).to_string(), "b");
        }
        const auto& result_values = is_map ? assert_cast<const ColumnMap&>(parent).get_values()
                                           : assert_cast<const ColumnArray&>(parent).get_data();
        const auto& result_offsets = is_map ? assert_cast<const ColumnMap&>(parent).get_offsets()
                                            : assert_cast<const ColumnArray&>(parent).get_offsets();
        ASSERT_EQ(result_offsets.size(), 3);
        EXPECT_EQ(result_offsets[0], 2);
        EXPECT_EQ(result_offsets[1], 2);
        EXPECT_EQ(result_offsets[2], 2);
        ASSERT_EQ(result_values.size(), 2);
        EXPECT_TRUE(result_values[0].is_null());
        EXPECT_TRUE(result_values[1].is_null());
    }
}

TEST(NativeTableReaderTest, LastProjectionDetachesNestedMapWithoutCopyingStrings) {
    auto keys = ColumnString::create();
    keys->insert_data(std::string(1UL << 20, 'k').data(), 1UL << 20);
    auto values = ColumnString::create();
    values->insert_data(std::string(1UL << 20, 'v').data(), 1UL << 20);
    const auto* original_value_bytes = values->get_chars().data();
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(1);
    auto map = ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
    auto null_map = ColumnUInt8::create(1, 0);
    ColumnPtr source = ColumnNullable::create(std::move(map), std::move(null_map));

    const auto string_type = std::make_shared<DataTypeString>();
    const auto map_type = make_nullable(std::make_shared<DataTypeMap>(string_type, string_type));
    Block block;
    block.insert({source, map_type, "large_map"});
    source.reset();

    ColumnMapping mapping;
    mapping.global_index = GlobalIndex(0);
    mapping.table_column_name = "large_map";
    mapping.file_column_name = "large_map";
    mapping.file_local_id = 0;
    mapping.file_type = map_type;
    mapping.table_type = map_type;
    mapping.is_trivial = true;
    mapping.projection =
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, map_type, "large_map"));
    TableReaderMaterializeTestHelper reader;
    ColumnPtr detached;
    ASSERT_TRUE(reader._materialize_mapping_column(mapping, &block, 1, &detached,
                                                   /*take_projection_result=*/true)
                        .ok());
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
    const auto& detached_nullable = assert_cast<const ColumnNullable&>(*detached);
    const auto& detached_map = assert_cast<const ColumnMap&>(detached_nullable.get_nested_column());
    const auto& detached_values = assert_cast<const ColumnString&>(detached_map.get_values());
    EXPECT_EQ(detached_values.get_chars().data(), original_value_bytes);
}

VExprSPtr table_int32_sum_expr(int left_slot_id, int left_column_id, int right_slot_id,
                               int right_column_id) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    auto expr =
            table_function_expr("add", nullable_int_type, {nullable_int_type, nullable_int_type});
    expr->add_child(table_int32_slot_ref(left_slot_id, left_column_id, "id"));
    expr->add_child(table_int32_slot_ref(right_slot_id, right_column_id, "score"));
    return expr;
}

VExprSPtr table_int32_sum_greater_than_expr(int left_slot_id, int left_column_id, int right_slot_id,
                                            int right_column_id, int32_t value) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    auto expr = table_function_expr("gt", make_nullable(std::make_shared<DataTypeUInt8>()),
                                    {nullable_int_type, int_type}, TExprNodeType::BINARY_PRED,
                                    TExprOpcode::GT);
    expr->add_child(
            table_int32_sum_expr(left_slot_id, left_column_id, right_slot_id, right_column_id));
    expr->add_child(table_int32_literal(value));
    return expr;
}

VExprSPtr table_condition_function_expr(const std::string& function_name, bool short_circuit) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    std::vector<DataTypePtr> arg_types;
    if (function_name == "if") {
        arg_types = {std::make_shared<DataTypeUInt8>(), int_type, int_type};
    } else {
        arg_types = {int_type, int_type};
    }
    auto expr = create_expr_from_node(
            table_function_node(function_name, int_type, arg_types, TExprNodeType::FUNCTION_CALL,
                                TExprOpcode::INVALID_OPCODE, short_circuit));
    if (function_name == "if") {
        expr->add_child(table_int32_greater_than_expr(0, 0, 0));
        expr->add_child(table_int32_literal(1));
        expr->add_child(table_int32_literal(0));
    } else {
        expr->add_child(table_int32_slot_ref(0, 0, "id"));
        expr->add_child(table_int32_literal(0));
    }
    return expr;
}

VExprSPtr table_case_expr(bool short_circuit) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    TCaseExpr case_node;
    case_node.__set_has_case_expr(false);
    case_node.__set_has_else_expr(true);

    TExprNode node;
    node.__set_node_type(TExprNodeType::CASE_EXPR);
    node.__set_type(int_type->to_thrift());
    node.__set_is_nullable(false);
    node.__set_num_children(3);
    node.__set_case_expr(case_node);
    if (short_circuit) {
        node.__set_short_circuit_evaluation(true);
    }

    auto expr = create_expr_from_node(node);
    expr->add_child(table_int32_greater_than_expr(0, 0, 0));
    expr->add_child(table_int32_literal(1));
    expr->add_child(table_int32_literal(0));
    return expr;
}

TEST(CloneTableExprTreeTest, ClonesConditionalExpressions) {
    const std::vector<VExprSPtr> expressions {
            table_condition_function_expr("if", false),
            table_condition_function_expr("if", true),
            table_condition_function_expr("ifnull", false),
            table_condition_function_expr("ifnull", true),
            table_condition_function_expr("coalesce", false),
            table_condition_function_expr("coalesce", true),
            table_case_expr(false),
            table_case_expr(true),
    };

    for (const auto& expr : expressions) {
        VExprSPtr cloned;
        const auto status = clone_table_expr_tree(expr, &cloned);
        ASSERT_TRUE(status.ok()) << expr->debug_string() << ": " << status.to_string();
        ASSERT_NE(cloned, nullptr);
        const auto* original_expr = expr.get();
        const auto* cloned_expr = cloned.get();
        EXPECT_TRUE(typeid(*original_expr) == typeid(*cloned_expr))
                << expr->expr_name() << " cloned as " << typeid(*cloned_expr).name();
        EXPECT_EQ(expr->expr_name(), cloned->expr_name());
        EXPECT_EQ(expr->get_num_children(), cloned->get_num_children());
        EXPECT_NE(original_expr, cloned_expr);
    }
}

// Scenario: cloning a VectorizedFnCall whose return type is complex must not reconstruct the expr
// from TExprNode, because DataTypeFactory rejects nested types through the primitive-type path.
TEST(CloneTableExprTreeTest, ClonesVectorizedFnCallWithComplexReturnType) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    const auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type}, Strings {"a", "b"});
    const auto array_type = std::make_shared<DataTypeArray>(struct_type);

    auto expr = table_function_expr("element_at", struct_type, {array_type, int_type});
    expr->add_child(VSlotRef::create_shared(0, 0, -1, array_type, "array_of_struct"));
    expr->add_child(table_int32_literal(1));

    VExprSPtr cloned;
    const auto status = clone_table_expr_tree(expr, &cloned);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(cloned, nullptr);
    EXPECT_EQ(cloned->expr_name(), expr->expr_name());
    EXPECT_TRUE(cloned->data_type()->equals(*struct_type));
    EXPECT_EQ(cloned->get_num_children(), 2);
    EXPECT_NE(cloned.get(), expr.get());
}

std::shared_ptr<arrow::Array> finish_array(arrow::ArrayBuilder* builder) {
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(builder->Finish(&array).ok());
    return array;
}

std::shared_ptr<arrow::Array> build_int32_array(const std::vector<int32_t>& values) {
    arrow::Int32Builder builder;
    for (const auto value : values) {
        EXPECT_TRUE(builder.Append(value).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_string_array(const std::vector<std::string>& values) {
    arrow::StringBuilder builder;
    for (const auto& value : values) {
        EXPECT_TRUE(builder.Append(value).ok());
    }
    return finish_array(&builder);
}

void write_parquet_file(const std::string& file_path, int32_t id, const std::string& value) {
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false),
            arrow::field("value", arrow::utf8(), false),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array({id}), build_string_array({value})});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder builder;
    builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 1,
                                                      builder.build()));
}

void write_struct_parquet_file(const std::string& file_path, int32_t id) {
    auto struct_type = arrow::struct_({arrow::field("id", arrow::int32(), false)});
    arrow::StructBuilder builder(
            struct_type, arrow::default_memory_pool(),
            {std::make_shared<arrow::Int32Builder>(arrow::default_memory_pool())});
    auto* id_builder = assert_cast<arrow::Int32Builder*>(builder.field_builder(0));
    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(id_builder->Append(id).ok());

    auto schema = arrow::schema({
            arrow::field("s", struct_type, false),
    });
    auto table = arrow::Table::Make(schema, {finish_array(&builder)});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 1,
                                                      writer_builder.build()));
}

void write_struct_parquet_file(const std::string& file_path, const std::vector<int32_t>& ids,
                               int64_t row_group_size = -1) {
    auto struct_type = arrow::struct_({arrow::field("id", arrow::int32(), false)});
    arrow::StructBuilder builder(
            struct_type, arrow::default_memory_pool(),
            {std::make_shared<arrow::Int32Builder>(arrow::default_memory_pool())});
    auto* id_builder = assert_cast<arrow::Int32Builder*>(builder.field_builder(0));
    for (const auto id : ids) {
        EXPECT_TRUE(builder.Append().ok());
        EXPECT_TRUE(id_builder->Append(id).ok());
    }

    auto schema = arrow::schema({
            arrow::field("s", struct_type, false),
    });
    auto table = arrow::Table::Make(schema, {finish_array(&builder)});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    const auto write_row_group_size =
            row_group_size > 0 ? row_group_size : static_cast<int64_t>(ids.size());
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out,
                                                      write_row_group_size,
                                                      writer_builder.build()));
}

void write_struct_with_nullable_child_parquet_file(const std::string& file_path) {
    auto struct_type = arrow::struct_({
            arrow::field("id", arrow::int32(), false),
            arrow::field("note", arrow::utf8(), true),
    });
    std::vector<std::shared_ptr<arrow::ArrayBuilder>> field_builders;
    auto id_builder = std::make_unique<arrow::Int32Builder>();
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(std::move(id_builder)));
    auto note_builder = std::make_unique<arrow::StringBuilder>();
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(std::move(note_builder)));
    arrow::StructBuilder builder(struct_type, arrow::default_memory_pool(),
                                 std::move(field_builders));
    auto* struct_id_builder = assert_cast<arrow::Int32Builder*>(builder.field_builder(0));
    auto* struct_note_builder = assert_cast<arrow::StringBuilder*>(builder.field_builder(1));

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_id_builder->Append(7).ok());
    EXPECT_TRUE(struct_note_builder->Append("seven").ok());
    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_id_builder->Append(8).ok());
    EXPECT_TRUE(struct_note_builder->AppendNull().ok());

    auto schema = arrow::schema({
            arrow::field("s", struct_type, false),
    });
    auto table = arrow::Table::Make(schema, {finish_array(&builder)});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 2,
                                                      writer_builder.build()));
}

void write_list_struct_parquet_file(const std::string& file_path) {
    auto struct_type = arrow::struct_(
            {arrow::field("a", arrow::int32(), false), arrow::field("b", arrow::int32(), false)});
    std::vector<std::shared_ptr<arrow::ArrayBuilder>> field_builders;
    auto a_array_builder = std::make_unique<arrow::Int32Builder>();
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(std::move(a_array_builder)));
    auto b_array_builder = std::make_unique<arrow::Int32Builder>();
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(std::move(b_array_builder)));
    auto struct_builder = std::make_shared<arrow::StructBuilder>(
            struct_type, arrow::default_memory_pool(), std::move(field_builders));
    auto list_type = arrow::list(arrow::field("element", struct_type, true));
    arrow::ListBuilder builder(arrow::default_memory_pool(), struct_builder, list_type);
    auto* a_builder = assert_cast<arrow::Int32Builder*>(struct_builder->field_builder(0));
    auto* b_builder = assert_cast<arrow::Int32Builder*>(struct_builder->field_builder(1));

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(10).ok());
    EXPECT_TRUE(b_builder->Append(11).ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(20).ok());
    EXPECT_TRUE(b_builder->Append(21).ok());

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(30).ok());
    EXPECT_TRUE(b_builder->Append(31).ok());

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(40).ok());
    EXPECT_TRUE(b_builder->Append(41).ok());

    auto schema = arrow::schema({
            arrow::field("xs", list_type, false),
    });
    auto table = arrow::Table::Make(schema, {finish_array(&builder)});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 3,
                                                      writer_builder.build()));
}

void write_nullable_list_struct_parquet_file(const std::string& file_path, bool first_a_is_null) {
    auto struct_type = arrow::struct_(
            {arrow::field("a", arrow::int32(), true), arrow::field("b", arrow::int32(), true)});
    std::vector<std::shared_ptr<arrow::ArrayBuilder>> field_builders;
    field_builders.push_back(std::make_shared<arrow::Int32Builder>());
    field_builders.push_back(std::make_shared<arrow::Int32Builder>());
    auto struct_builder = std::make_shared<arrow::StructBuilder>(
            struct_type, arrow::default_memory_pool(), std::move(field_builders));
    auto list_type = arrow::list(arrow::field("element", struct_type, true));
    arrow::ListBuilder builder(arrow::default_memory_pool(), struct_builder, list_type);
    auto* a_builder = assert_cast<arrow::Int32Builder*>(struct_builder->field_builder(0));
    auto* b_builder = assert_cast<arrow::Int32Builder*>(struct_builder->field_builder(1));

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    if (first_a_is_null) {
        EXPECT_TRUE(a_builder->AppendNull().ok());
    } else {
        EXPECT_TRUE(a_builder->Append(0).ok());
    }
    EXPECT_TRUE(b_builder->AppendNull().ok());

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(20).ok());
    EXPECT_TRUE(b_builder->Append(1).ok());

    auto schema = arrow::schema({arrow::field("items", list_type, false)});
    auto table = arrow::Table::Make(schema, {finish_array(&builder)});
    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 2,
                                                      writer_builder.build()));
}

void write_narrowing_list_struct_parquet_file(const std::string& file_path) {
    auto struct_type = arrow::struct_(
            {arrow::field("a", arrow::int32(), false), arrow::field("b", arrow::int64(), false)});
    std::vector<std::shared_ptr<arrow::ArrayBuilder>> field_builders;
    field_builders.push_back(std::make_shared<arrow::Int32Builder>());
    field_builders.push_back(std::make_shared<arrow::Int64Builder>());
    auto struct_builder = std::make_shared<arrow::StructBuilder>(
            struct_type, arrow::default_memory_pool(), std::move(field_builders));
    auto list_type = arrow::list(arrow::field("element", struct_type, true));
    arrow::ListBuilder builder(arrow::default_memory_pool(), struct_builder, list_type);
    auto* a_builder = assert_cast<arrow::Int32Builder*>(struct_builder->field_builder(0));
    auto* b_builder = assert_cast<arrow::Int64Builder*>(struct_builder->field_builder(1));

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(0).ok());
    EXPECT_TRUE(b_builder->Append(2147483648LL).ok());

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(struct_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(20).ok());
    EXPECT_TRUE(b_builder->Append(1).ok());

    auto schema = arrow::schema({arrow::field("items", list_type, false)});
    auto table = arrow::Table::Make(schema, {finish_array(&builder)});
    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 2,
                                                      writer_builder.build()));
}

void write_map_struct_parquet_file(const std::string& file_path) {
    auto key_builder = std::make_shared<arrow::Int32Builder>();
    auto struct_type = arrow::struct_(
            {arrow::field("a", arrow::int32(), false), arrow::field("b", arrow::utf8(), false)});
    std::vector<std::shared_ptr<arrow::ArrayBuilder>> field_builders;
    auto a_array_builder = std::make_unique<arrow::Int32Builder>();
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(std::move(a_array_builder)));
    auto b_array_builder = std::make_unique<arrow::StringBuilder>();
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(std::move(b_array_builder)));
    auto value_builder = std::make_shared<arrow::StructBuilder>(
            struct_type, arrow::default_memory_pool(), std::move(field_builders));
    auto map_type = arrow::map(arrow::int32(), arrow::field("value", struct_type, false));
    arrow::MapBuilder builder(arrow::default_memory_pool(), key_builder, value_builder, map_type);
    auto* a_builder = assert_cast<arrow::Int32Builder*>(value_builder->field_builder(0));
    auto* b_builder = assert_cast<arrow::StringBuilder*>(value_builder->field_builder(1));

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(key_builder->Append(1).ok());
    EXPECT_TRUE(value_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(10).ok());
    EXPECT_TRUE(b_builder->Append("ma").ok());
    EXPECT_TRUE(key_builder->Append(2).ok());
    EXPECT_TRUE(value_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(20).ok());
    EXPECT_TRUE(b_builder->Append("mb").ok());

    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(key_builder->Append(3).ok());
    EXPECT_TRUE(value_builder->Append().ok());
    EXPECT_TRUE(a_builder->Append(30).ok());
    EXPECT_TRUE(b_builder->Append("mc").ok());

    EXPECT_TRUE(builder.AppendEmptyValue().ok());

    auto schema = arrow::schema({
            arrow::field("kv", map_type, false),
    });
    auto table = arrow::Table::Make(schema, {finish_array(&builder)});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 3,
                                                      writer_builder.build()));
}

void write_nullable_nested_struct_parquet_file(const std::string& file_path) {
    const auto struct_type = arrow::struct_({arrow::field("a", arrow::int32(), false)});

    arrow::StructBuilder struct_builder(
            struct_type, arrow::default_memory_pool(),
            {std::make_shared<arrow::Int32Builder>(arrow::default_memory_pool())});
    auto* struct_a_builder = assert_cast<arrow::Int32Builder*>(struct_builder.field_builder(0));
    EXPECT_TRUE(struct_builder.AppendNull().ok());
    EXPECT_TRUE(struct_builder.Append().ok());
    EXPECT_TRUE(struct_a_builder->Append(2).ok());
    EXPECT_TRUE(struct_builder.Append().ok());
    EXPECT_TRUE(struct_a_builder->Append(3).ok());

    auto list_element_builder = std::make_shared<arrow::StructBuilder>(
            struct_type, arrow::default_memory_pool(),
            std::vector<std::shared_ptr<arrow::ArrayBuilder>> {
                    std::make_shared<arrow::Int32Builder>(arrow::default_memory_pool())});
    const auto list_type = arrow::list(arrow::field("element", struct_type, true));
    arrow::ListBuilder list_builder(arrow::default_memory_pool(), list_element_builder, list_type);
    auto* list_a_builder =
            assert_cast<arrow::Int32Builder*>(list_element_builder->field_builder(0));
    EXPECT_TRUE(list_builder.Append().ok());
    EXPECT_TRUE(list_element_builder->AppendNull().ok());
    EXPECT_TRUE(list_element_builder->Append().ok());
    EXPECT_TRUE(list_a_builder->Append(11).ok());
    EXPECT_TRUE(list_builder.AppendNull().ok());
    EXPECT_TRUE(list_builder.AppendEmptyValue().ok());

    auto map_key_builder = std::make_shared<arrow::Int32Builder>();
    auto map_value_builder = std::make_shared<arrow::StructBuilder>(
            struct_type, arrow::default_memory_pool(),
            std::vector<std::shared_ptr<arrow::ArrayBuilder>> {
                    std::make_shared<arrow::Int32Builder>(arrow::default_memory_pool())});
    const auto map_type = arrow::map(arrow::int32(), arrow::field("value", struct_type, true));
    arrow::MapBuilder map_builder(arrow::default_memory_pool(), map_key_builder, map_value_builder,
                                  map_type);
    auto* map_a_builder = assert_cast<arrow::Int32Builder*>(map_value_builder->field_builder(0));
    EXPECT_TRUE(map_builder.Append().ok());
    EXPECT_TRUE(map_key_builder->Append(1).ok());
    EXPECT_TRUE(map_value_builder->AppendNull().ok());
    EXPECT_TRUE(map_key_builder->Append(2).ok());
    EXPECT_TRUE(map_value_builder->Append().ok());
    EXPECT_TRUE(map_a_builder->Append(21).ok());
    EXPECT_TRUE(map_builder.AppendNull().ok());
    EXPECT_TRUE(map_builder.AppendEmptyValue().ok());

    auto schema = arrow::schema({
            arrow::field("s", struct_type, true),
            arrow::field("xs", list_type, true),
            arrow::field("kv", map_type, true),
    });
    auto table =
            arrow::Table::Make(schema, {finish_array(&struct_builder), finish_array(&list_builder),
                                        finish_array(&map_builder)});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder writer_builder;
    writer_builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    writer_builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    writer_builder.compression(::parquet::Compression::UNCOMPRESSED);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 3,
                                                      writer_builder.build()));
}

void write_int_pair_parquet_file(const std::string& file_path, const std::vector<int32_t>& ids,
                                 const std::vector<int32_t>& scores,
                                 const std::vector<std::string>& values,
                                 int64_t row_group_size = -1) {
    const auto id_metadata = arrow::key_value_metadata({"PARQUET:field_id"}, {"0"});
    const auto score_metadata = arrow::key_value_metadata({"PARQUET:field_id"}, {"1"});
    const auto value_metadata = arrow::key_value_metadata({"PARQUET:field_id"}, {"2"});
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false)->WithMetadata(id_metadata),
            arrow::field("score", arrow::int32(), false)->WithMetadata(score_metadata),
            arrow::field("value", arrow::utf8(), false)->WithMetadata(value_metadata),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array(ids), build_int32_array(scores),
                                             build_string_array(values)});

    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder builder;
    builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    builder.data_page_version(::parquet::ParquetDataPageVersion::V2);
    builder.compression(::parquet::Compression::UNCOMPRESSED);
    const auto write_row_group_size =
            row_group_size > 0 ? row_group_size : static_cast<int64_t>(ids.size());
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out,
                                                      write_row_group_size, builder.build()));
}

Block build_table_block(const std::vector<ColumnDefinition>& columns) {
    Block block;
    for (const auto& column : columns) {
        block.insert({column.type->create_column(), column.type, column.name});
    }
    return block;
}

const IColumn& expect_not_null_nullable_nested_column(const IColumn& column) {
    if (!column.is_nullable()) {
        return column;
    }
    const auto& nullable_column = assert_cast<const ColumnNullable&>(column);
    for (const auto is_null : nullable_column.get_null_map_data()) {
        EXPECT_EQ(is_null, 0);
    }
    return nullable_column.get_nested_column();
}

void expect_nullable_column_all_null(const IColumn& column) {
    const auto full_column = column.convert_to_full_column_if_const();
    const auto& nullable_column = assert_cast<const ColumnNullable&>(*full_column);
    for (const auto is_null : nullable_column.get_null_map_data()) {
        EXPECT_EQ(is_null, 1);
    }
}

const IColumn& expect_not_null_table_column(const Block& block, size_t position) {
    return expect_not_null_nullable_nested_column(*block.get_by_position(position).column);
}

ColumnDefinition make_table_column(int32_t id, const std::string& name, const DataTypePtr& type);

void expect_int32_column_values(const IColumn& column,
                                const std::vector<int32_t>& expected_values) {
    const auto full_column = column.convert_to_full_column_if_const();
    const auto& nested_column = expect_not_null_nullable_nested_column(*full_column);
    const auto& values = assert_cast<const ColumnInt32&>(nested_column).get_data();
    ASSERT_EQ(values.size(), expected_values.size());
    for (size_t row = 0; row < expected_values.size(); ++row) {
        EXPECT_EQ(values[row], expected_values[row]);
    }
}

SplitReadOptions build_split_options(const std::string& file_path) {
    SplitReadOptions options;
    options.current_range.__set_path(file_path);
    options.current_range.__set_file_size(
            static_cast<int64_t>(std::filesystem::file_size(file_path)));
    return options;
}

void set_table_level_row_count(SplitReadOptions* split_options, int64_t row_count) {
    split_options->current_range.__isset.table_format_params = true;
    split_options->current_range.table_format_params.__isset.table_level_row_count = true;
    split_options->current_range.table_format_params.table_level_row_count = row_count;
}

int64_t parquet_column_start_offset(const ::parquet::ColumnChunkMetaData& column_metadata) {
    return column_metadata.has_dictionary_page()
                   ? static_cast<int64_t>(column_metadata.dictionary_page_offset())
                   : static_cast<int64_t>(column_metadata.data_page_offset());
}

SplitReadOptions build_split_options_for_row_group_mid(const std::string& file_path,
                                                       int row_group_idx) {
    auto options = build_split_options(file_path);
    auto reader = ::parquet::ParquetFileReader::OpenFile(file_path, false);
    auto metadata = reader->metadata();
    auto row_group_metadata = metadata->RowGroup(row_group_idx);
    auto first_column = row_group_metadata->ColumnChunk(0);
    auto last_column = row_group_metadata->ColumnChunk(row_group_metadata->num_columns() - 1);
    const int64_t row_group_start_offset = parquet_column_start_offset(*first_column);
    const int64_t row_group_end_offset =
            parquet_column_start_offset(*last_column) + last_column->total_compressed_size();
    const int64_t row_group_mid_offset =
            row_group_start_offset + (row_group_end_offset - row_group_start_offset) / 2;
    options.current_range.__set_start_offset(row_group_mid_offset);
    options.current_range.__set_size(1);
    return options;
}

DataTypePtr make_table_test_type(const DataTypePtr& type, bool nullable_root = true) {
    DORIS_CHECK(type != nullptr);
    const auto nested_type = remove_nullable(type);
    DataTypePtr result;
    if (const auto* struct_type = typeid_cast<const DataTypeStruct*>(nested_type.get())) {
        DataTypes child_types;
        child_types.reserve(struct_type->get_elements().size());
        for (const auto& child_type : struct_type->get_elements()) {
            child_types.push_back(make_table_test_type(child_type));
        }
        result = std::make_shared<DataTypeStruct>(child_types, struct_type->get_element_names());
    } else if (const auto* array_type = typeid_cast<const DataTypeArray*>(nested_type.get())) {
        result = std::make_shared<DataTypeArray>(
                make_table_test_type(array_type->get_nested_type()));
    } else if (const auto* map_type = typeid_cast<const DataTypeMap*>(nested_type.get())) {
        result = std::make_shared<DataTypeMap>(make_table_test_type(map_type->get_key_type()),
                                               make_table_test_type(map_type->get_value_type()));
    } else {
        result = nested_type;
    }
    return nullable_root ? make_nullable(result) : result;
}

ColumnDefinition make_table_column(int32_t id, const std::string& name, const DataTypePtr& type) {
    ColumnDefinition column;
    if (id >= 0) {
        column.identifier = Field::create_field<TYPE_INT>(id);
    }
    column.name = name;
    // NativeTableReader tests model external table scan descriptors. Those table columns are nullable
    // even when the Parquet file field itself is required, so keep the test schema aligned with
    // the real scan contract at the construction boundary.
    column.type = make_table_test_type(type);
    return column;
}

ColumnDefinition make_file_column(int32_t id, const std::string& name, const DataTypePtr& type) {
    ColumnDefinition field;
    field.identifier = Field::create_field<TYPE_INT>(id);
    field.local_id = id;
    field.name = name;
    field.type = make_table_test_type(type);
    return field;
}

schema::external::TFieldPtr external_schema_field(std::string name, int32_t id,
                                                  std::vector<std::string> aliases = {}) {
    auto field = std::make_shared<schema::external::TField>();
    field->__set_name(std::move(name));
    field->__set_id(id);
    if (!aliases.empty()) {
        field->__set_name_mapping(std::move(aliases));
    }
    schema::external::TFieldPtr field_ptr;
    field_ptr.field_ptr = std::move(field);
    field_ptr.__isset.field_ptr = true;
    return field_ptr;
}

schema::external::TFieldPtr external_array_field(std::string name, int32_t id,
                                                 schema::external::TFieldPtr item_field,
                                                 std::vector<std::string> aliases = {}) {
    auto field = external_schema_field(std::move(name), id, std::move(aliases));
    schema::external::TArrayField array_field;
    array_field.__set_item_field(std::move(item_field));
    field.field_ptr->nestedField.__set_array_field(std::move(array_field));
    field.field_ptr->__isset.nestedField = true;
    return field;
}

schema::external::TFieldPtr external_map_field(std::string name, int32_t id,
                                               schema::external::TFieldPtr key_field,
                                               schema::external::TFieldPtr value_field,
                                               std::vector<std::string> aliases = {}) {
    auto field = external_schema_field(std::move(name), id, std::move(aliases));
    schema::external::TMapField map_field;
    map_field.__set_key_field(std::move(key_field));
    map_field.__set_value_field(std::move(value_field));
    field.field_ptr->nestedField.__set_map_field(std::move(map_field));
    field.field_ptr->__isset.nestedField = true;
    return field;
}

schema::external::TFieldPtr external_struct_field(std::string name, int32_t id,
                                                  std::vector<schema::external::TFieldPtr> fields,
                                                  std::vector<std::string> aliases = {}) {
    auto field = external_schema_field(std::move(name), id, std::move(aliases));
    schema::external::TStructField struct_field;
    struct_field.__set_fields(std::move(fields));
    field.field_ptr->nestedField.__set_struct_field(std::move(struct_field));
    field.field_ptr->__isset.nestedField = true;
    return field;
}

schema::external::TSchema external_schema(int64_t schema_id,
                                          std::vector<schema::external::TFieldPtr> fields) {
    schema::external::TStructField root_field;
    root_field.__set_fields(std::move(fields));
    schema::external::TSchema schema;
    schema.__set_schema_id(schema_id);
    schema.__set_root_field(std::move(root_field));
    return schema;
}

ColumnDefinition make_nullable_column_definition(ColumnDefinition column) {
    column.type = make_table_test_type(column.type);
    for (auto& child : column.children) {
        child = make_nullable_column_definition(std::move(child));
    }
    return column;
}

MutableColumnPtr make_not_null_nullable_column(MutableColumnPtr nested_column) {
    auto null_map = ColumnUInt8::create();
    for (size_t i = 0; i < nested_column->size(); ++i) {
        null_map->insert_value(0);
    }
    return ColumnNullable::create(std::move(nested_column), std::move(null_map));
}

class TableReaderCharVarcharTestHelper final : public NativeTableReader {
public:
    using NativeTableReader::_should_truncate_char_or_varchar_column;
    using NativeTableReader::_truncate_char_or_varchar_column;
};

class TableReaderCastTestHelper final : public NativeTableReader {
public:
    using NativeTableReader::_cast_column_to_type;
    using NativeTableReader::_materialize_array_mapping_column;
    using NativeTableReader::_materialize_map_mapping_column;
    using NativeTableReader::_materialize_mapping_column;
    using NativeTableReader::_materialize_present_child_mapping_column;
    using NativeTableReader::_materialize_struct_mapping_column;
    using NativeTableReader::_project_collection_parent_null_map_for_hidden_entries;
    using NativeTableReader::_requires_collection_parent_null_map;
    using NativeTableReader::_requires_parent_null_map_for_alignment;
};

TEST(NativeTableReaderTest, TruncateCharOrVarcharPredicateOnlyAppliesToParquetStringWidthMismatch) {
    ColumnMapping mapping;
    mapping.table_type = std::make_shared<DataTypeString>(3, TYPE_VARCHAR);
    mapping.file_type = std::make_shared<DataTypeString>(10, TYPE_VARCHAR);
    EXPECT_TRUE(TableReaderCharVarcharTestHelper::_should_truncate_char_or_varchar_column(mapping));

    mapping.file_type = std::make_shared<DataTypeString>(2, TYPE_VARCHAR);
    EXPECT_FALSE(
            TableReaderCharVarcharTestHelper::_should_truncate_char_or_varchar_column(mapping));

    mapping.file_type = std::make_shared<DataTypeString>();
    EXPECT_TRUE(TableReaderCharVarcharTestHelper::_should_truncate_char_or_varchar_column(mapping));

    mapping.file_type = std::make_shared<DataTypeInt32>();
    EXPECT_TRUE(TableReaderCharVarcharTestHelper::_should_truncate_char_or_varchar_column(mapping));

    mapping.table_type = std::make_shared<DataTypeString>();
    EXPECT_FALSE(
            TableReaderCharVarcharTestHelper::_should_truncate_char_or_varchar_column(mapping));
}

TEST(NativeTableReaderTest, TruncateCharOrVarcharColumnKeepsNullMap) {
    auto nested = ColumnString::create();
    nested->insert_data("abcdef", 6);
    nested->insert_data("xyz", 3);
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(1);

    auto type = make_nullable(std::make_shared<DataTypeString>(3, TYPE_VARCHAR));
    Block block;
    block.insert({ColumnNullable::create(std::move(nested), std::move(null_map)), type, "v"});

    TableReaderCharVarcharTestHelper::_truncate_char_or_varchar_column(&block, 0, 3);

    ASSERT_EQ(block.columns(), 1);
    ASSERT_EQ(block.rows(), 2);
    const auto* nullable_column =
            assert_cast<const ColumnNullable*>(block.get_by_position(0).column.get());
    EXPECT_EQ(nullable_column->get_nested_column().get_data_at(0).to_string(), "abc");
    EXPECT_FALSE(nullable_column->is_null_at(0));
    EXPECT_TRUE(nullable_column->is_null_at(1));
}

void set_name_identifiers(std::vector<ColumnDefinition>* columns);

void set_name_identifier(ColumnDefinition* column) {
    DORIS_CHECK(column != nullptr);
    column->identifier = Field::create_field<TYPE_STRING>(column->name);
    set_name_identifiers(&column->children);
}

void set_name_identifiers(std::vector<ColumnDefinition>* columns) {
    DORIS_CHECK(columns != nullptr);
    for (auto& column : *columns) {
        set_name_identifier(&column);
    }
}

VExprContextSPtr prepared_conjunct(RuntimeState* state, const VExprSPtr& expr) {
    auto ctx = VExprContext::create_shared(expr);
    auto status = ctx->prepare(state, RowDescriptor());
    EXPECT_TRUE(status.ok()) << status;
    status = ctx->open(state);
    EXPECT_TRUE(status.ok()) << status;
    return ctx;
}

struct FakeFileReaderState {
    int init_count = 0;
    int open_count = 0;
    int close_count = 0;
    int refresh_count = 0;
    int64_t total_rows = 2;
    int64_t aggregate_count = -1;
    int64_t metadata_aggregate_count = -1;
    int64_t condition_cache_base_granule = 0;
    size_t condition_cache_num_granules = 0;
    bool eof_with_first_batch = true;
    bool inject_delete_conjunct = false;
    bool stop_during_aggregate = false;
    bool stop_during_read = false;
    bool not_found_during_init = false;
    bool physical_split_error = false;
    bool accept_runtime_filters = true;
    int scan_request_count = 0;
    int physical_split_count = -1;
    std::vector<int64_t> physical_split_sizes;
    std::vector<int64_t> physical_split_ids;
    bool physical_split_saw_open_request = false;
    std::optional<LocalColumnId> unsupported_projection;
    int build_physical_splits_count = 0;
    std::chrono::milliseconds lifecycle_delay {0};
    std::shared_ptr<FileScanRequest> last_request;
    std::shared_ptr<FileScanRequest> pending_request;
    std::optional<FileAggregateRequest> last_aggregate_request;
    std::shared_ptr<ConditionCacheContext> condition_cache_ctx;
    std::shared_ptr<io::IOContext> io_ctx;
};

class FakeFileReader final : public FileReader {
public:
    FakeFileReader(std::shared_ptr<io::FileSystemProperties>& system_properties,
                   std::unique_ptr<io::FileDescription>& file_description,
                   std::vector<ColumnDefinition> schema, std::shared_ptr<FakeFileReaderState> state)
            : FileReader(system_properties, file_description, state->io_ctx, nullptr),
              _schema(std::move(schema)),
              _state(std::move(state)) {}

    Status init(RuntimeState* state) override {
        (void)state;
        if (_state->lifecycle_delay.count() > 0) {
            std::this_thread::sleep_for(_state->lifecycle_delay);
        }
        ++_state->init_count;

        if (_state->not_found_during_init) {
            return Status::NotFound("fake table reader input is missing");
        }
        _eof = false;
        return Status::OK();
    }

    Status get_schema(std::vector<ColumnDefinition>* file_schema) const override {
        DORIS_CHECK(file_schema != nullptr);
        *file_schema = _schema;
        for (auto& column : *file_schema) {
            column = make_nullable_column_definition(std::move(column));
        }
        return Status::OK();
    }

    Status open(std::shared_ptr<FileScanRequest> request) override {
        if (_state->lifecycle_delay.count() > 0) {
            std::this_thread::sleep_for(_state->lifecycle_delay);
        }
        RETURN_IF_ERROR(FileReader::open(std::move(request)));
        _state->last_request = _request;
        if (_state->unsupported_projection.has_value() &&
            !_request->is_count_star_placeholder(*_state->unsupported_projection)) {
            return Status::NotSupported("fake unsupported projection requires a placeholder");
        }
        ++_state->open_count;

        _returned_batch = false;
        return Status::OK();
    }

    RuntimeFilterUpdater runtime_filter_updater() override {
        if (!_state->accept_runtime_filters) {
            return FileReader::runtime_filter_updater();
        }
        return [this](std::shared_ptr<FileScanRequest> request) {
            _state->pending_request = std::move(request);
            ++_state->refresh_count;
            return Status::OK();
        };
    }

    Status get_block(Block* file_block, size_t* rows, bool* eof) override {
        DORIS_CHECK(file_block != nullptr);
        DORIS_CHECK(rows != nullptr);
        DORIS_CHECK(eof != nullptr);
        DORIS_CHECK(_request != nullptr);
        if (_returned_batch) {
            *rows = 0;
            *eof = true;
            return Status::OK();
        }

        for (const auto& [file_column_id, block_position] : _request->local_positions) {
            if (file_column_id == LocalColumnId(0)) {
                auto column = ColumnInt32::create();
                column->insert_value(1);
                column->insert_value(2);
                file_block->replace_by_position(block_position.value(),
                                                make_not_null_nullable_column(std::move(column)));
            } else if (file_column_id == LocalColumnId(1)) {
                auto column = ColumnString::create();
                column->insert_data("one", 3);
                column->insert_data("two", 3);
                file_block->replace_by_position(block_position.value(),
                                                make_not_null_nullable_column(std::move(column)));
            } else if (file_column_id == LocalColumnId(2)) {
                auto country_values = ColumnString::create();
                country_values->insert_data("USA", 3);
                country_values->insert_data("UK", 2);
                auto country_column = make_not_null_nullable_column(std::move(country_values));

                auto city_column = ColumnString::create();
                city_column->insert_data("New York", 8);
                city_column->insert_data("London", 6);

                MutableColumns struct_children;
                struct_children.push_back(std::move(country_column));
                struct_children.push_back(make_not_null_nullable_column(std::move(city_column)));
                auto struct_column = ColumnStruct::create(std::move(struct_children));

                file_block->replace_by_position(
                        block_position.value(),
                        make_not_null_nullable_column(std::move(struct_column)));
            } else if (file_column_id == LocalColumnId(3)) {
                auto values = ColumnInt32::create();
                values->insert_value(1);
                values->insert_value(2);
                auto nullable_values = make_not_null_nullable_column(std::move(values));
                auto offsets = ColumnArray::ColumnOffsets::create();
                offsets->get_data().assign({1, 2});
                auto array_column =
                        ColumnArray::create(std::move(nullable_values), std::move(offsets));
                file_block->replace_by_position(
                        block_position.value(),
                        make_not_null_nullable_column(std::move(array_column)));
            } else {
                return Status::InvalidArgument("Unexpected fake file column id {}",
                                               file_column_id.value());
            }
        }

        if (_state->stop_during_read) {
            DORIS_CHECK(_state->io_ctx != nullptr);
            _state->io_ctx->should_stop = true;
        }
        _returned_batch = true;
        *rows = 2;
        *eof = _state->eof_with_first_batch;
        if (_state->condition_cache_ctx != nullptr && !_state->condition_cache_ctx->is_hit &&
            _state->condition_cache_ctx->filter_result != nullptr &&
            !_state->condition_cache_ctx->filter_result->empty()) {
            // The real file reader marks a granule after local row-level predicates keep at least
            // one row from that granule. The fake reader does it here so NativeTableReader tests can
            // focus on condition-cache lifecycle decisions without depending on Parquet internals.
            (*_state->condition_cache_ctx->filter_result)[0] = true;
        }
        return Status::OK();
    }

    Status get_aggregate_result(const FileAggregateRequest& request,
                                FileAggregateResult* result) override {
        DORIS_CHECK(result != nullptr);
        if (_state->aggregate_count < 0) {
            return FileReader::get_aggregate_result(request, result);
        }
        if (request.agg_type != TPushAggOp::type::COUNT) {
            return Status::NotSupported("fake reader only supports COUNT aggregate pushdown");
        }
        _state->last_aggregate_request = request;
        if (_state->stop_during_aggregate) {
            DORIS_CHECK(_state->io_ctx != nullptr);
            _state->io_ctx->should_stop = true;
            return Status::EndOfFile("stop");
        }
        result->count = _state->aggregate_count;
        result->columns.clear();
        _record_scan_rows(_state->aggregate_count);
        _eof = true;
        return Status::OK();
    }

    Status get_metadata_aggregate_result(const FileAggregateRequest& request,
                                         FileAggregateResult* result) override {
        if (_state->metadata_aggregate_count < 0) {
            return FileReader::get_metadata_aggregate_result(request, result);
        }
        if (request.agg_type != TPushAggOp::type::COUNT) {
            return Status::NotSupported("fake reader only supports metadata COUNT pushdown");
        }
        result->count = _state->metadata_aggregate_count;
        result->columns.clear();
        return Status::OK();
    }

    void set_condition_cache_context(std::shared_ptr<ConditionCacheContext> ctx) override {
        _state->condition_cache_ctx = std::move(ctx);
        if (_state->condition_cache_ctx != nullptr && !_state->condition_cache_ctx->is_hit) {
            _state->condition_cache_ctx->base_granule = _state->condition_cache_base_granule;
            if (_state->condition_cache_num_granules > 0) {
                _state->condition_cache_ctx->num_granules = _state->condition_cache_num_granules;
            }
        }
    }

    int64_t get_total_rows() const override { return _state->total_rows; }

    Result<PhysicalSplitPlan> build_physical_splits() const override {
        if (_state->physical_split_count < 0) {
            return FileReader::build_physical_splits();
        }
        if (_state->lifecycle_delay.count() > 0) {
            std::this_thread::sleep_for(_state->lifecycle_delay);
        }
        ++_state->build_physical_splits_count;
        _state->physical_split_saw_open_request = _request != nullptr;
        if (_state->physical_split_error) {
            return ResultError(Status::InternalError("injected physical split planning failure"));
        }
        std::vector<PhysicalFileSplit> splits;
        DORIS_CHECK(_state->physical_split_sizes.empty() ||
                    _state->physical_split_sizes.size() ==
                            cast_set<size_t>(_state->physical_split_count));
        DORIS_CHECK(_state->physical_split_ids.empty() ||
                    _state->physical_split_ids.size() ==
                            cast_set<size_t>(_state->physical_split_count));
        int64_t next_start_offset = 0;
        for (int index = 0; index < _state->physical_split_count; ++index) {
            PhysicalFileSplit child;
            child.start_offset = next_start_offset;
            child.size = _state->physical_split_sizes.empty()
                                 ? 100
                                 : _state->physical_split_sizes[cast_set<size_t>(index)];
            child.format_split_id = _state->physical_split_ids.empty()
                                            ? index
                                            : _state->physical_split_ids[cast_set<size_t>(index)];
            next_start_offset += child.size;
            splits.push_back(std::move(child));
        }
        return splits;
    }

    Status close() override {
        if (_state->lifecycle_delay.count() > 0) {
            std::this_thread::sleep_for(_state->lifecycle_delay);
        }
        ++_state->close_count;
        _request.reset();
        _eof = true;
        return Status::OK();
    }

private:
    std::vector<ColumnDefinition> _schema;
    std::shared_ptr<FakeFileReaderState> _state;
    bool _returned_batch = false;
};

class FakeTableReader final : public NativeTableReader {
public:
    FakeTableReader(std::vector<ColumnDefinition> file_schema,
                    std::shared_ptr<FakeFileReaderState> state)
            : _file_schema(std::move(file_schema)), _state(std::move(state)) {}

    using NativeTableReader::mark_current_data_file_immutable;
    const segment_v2::ConditionCache::ExternalCacheKey& TEST_condition_cache_key() const {
        return _condition_cache_key;
    }

    VExprContextSPtr TEST_mapping_projection(size_t index) const {
        DORIS_CHECK(_data_reader.column_mapper != nullptr);
        DORIS_CHECK_LT(index, _data_reader.column_mapper->mappings().size());
        return _data_reader.column_mapper->mappings()[index].projection;
    }

protected:
    Status create_file_reader(std::unique_ptr<FileReader>* reader) override {
        DORIS_CHECK(reader != nullptr);
        auto system_properties = std::make_shared<io::FileSystemProperties>();
        system_properties->system_type = TFileType::FILE_LOCAL;
        auto file_description = std::make_unique<io::FileDescription>();
        file_description->path = "fake-table-reader-input";
        *reader = std::make_unique<FakeFileReader>(system_properties, file_description,
                                                   _file_schema, _state);
        return Status::OK();
    }

    Status customize_file_scan_request(FileScanRequest* file_request) override {
        ++_state->scan_request_count;
        RETURN_IF_ERROR(NativeTableReader::customize_file_scan_request(file_request));
        if (_state->inject_delete_conjunct) {
            // Table-format delete handling is represented in v2 by NativeTableReader injecting
            // delete_conjuncts into the file scan request. The fake reader does not execute it;
            // this only tests that condition cache is disabled once such table-level delete state
            // is present in the request.
            file_request->delete_conjuncts.push_back(
                    VExprContext::create_shared(table_int32_literal(1)));
        }
        return Status::OK();
    }

private:
    std::vector<ColumnDefinition> _file_schema;
    std::shared_ptr<FakeFileReaderState> _state;
};

// BE_TEST replaces registrations by cache type and skips unregister. Keep temporary
// caches out of the process registry so later sweeps cannot visit a destroyed cache.
class ScopedCacheManagerForTest {
public:
    ScopedCacheManagerForTest() { ExecEnv::GetInstance()->set_cache_manager(&_manager); }
    ~ScopedCacheManagerForTest() { ExecEnv::GetInstance()->set_cache_manager(_previous); }

private:
    CacheManager* _previous = CacheManager::instance();
    CacheManager _manager;
};

class ScopedConditionCacheForTest {
public:
    explicit ScopedConditionCacheForTest(size_t capacity = 1024 * 1024)
            : _previous(ExecEnv::GetInstance()->get_condition_cache()),
              _cache(segment_v2::ConditionCache::create_global_cache(capacity, 4)) {
        ExecEnv::GetInstance()->_condition_cache = _cache.get();
    }

    ~ScopedConditionCacheForTest() { ExecEnv::GetInstance()->_condition_cache = _previous; }

    segment_v2::ConditionCache* get() { return _cache.get(); }

private:
    ScopedCacheManagerForTest _registry;
    segment_v2::ConditionCache* _previous = nullptr;
    std::unique_ptr<segment_v2::ConditionCache> _cache;
};

class TransportRecordingTableReader final : public NativeTableReader {
public:
    std::vector<std::shared_ptr<io::FileSystemProperties>> observed;

    Status create_file_reader(std::unique_ptr<FileReader>* reader) override {
        observed.push_back(_system_properties);
        return Status::Cancelled("stop after recording split transport");
    }
};

void check_transport_split(TransportRecordingTableReader& table, TFileType::type type) {
    SplitReadOptions split;
    split.current_split_format = FileFormat::AVRO;
    split.current_range.__set_path("data.avro");
    split.current_range.__set_file_type(type);
    ASSERT_TRUE(table.prepare_split(split).ok());
    Block block;
    bool eof = false;
    const auto status = table.get_block(&block, &eof);
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status;
    ASSERT_FALSE(table.observed.empty());
    const auto& properties = table.observed.back();
    EXPECT_EQ(properties->system_type, type);
    EXPECT_EQ(properties->properties.at("storage.setting"), "object-store");
    EXPECT_EQ(properties->hdfs_params.hdfs_conf[0].value, "hdfs");
}

void check_split_transport_lifetime(TFileType::type shared_type) {
    TFileScanRangeParams params;
    params.__set_file_type(shared_type);
    params.__set_properties({{"storage.setting", "object-store"}});
    THdfsConf conf;
    conf.__set_key("hadoop.setting");
    conf.__set_value("hdfs");
    THdfsParams hdfs;
    hdfs.__set_hdfs_conf({conf});
    params.__set_hdfs_params(hdfs);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("scanner");
    TransportRecordingTableReader table;
    ASSERT_TRUE(table.init({.projected_columns = {},
                            .conjuncts = {},
                            .format = FileFormat::AVRO,
                            .scan_params = &params,
                            .io_ctx = nullptr,
                            .runtime_state = &state,
                            .scanner_profile = &profile})
                        .ok());
    const auto original = table._system_properties;
    for (const auto type : {TFileType::FILE_HDFS, TFileType::FILE_S3, TFileType::FILE_HDFS}) {
        check_transport_split(table, type);
    }
    SplitReadOptions legacy;
    legacy.current_split_format = FileFormat::AVRO;
    legacy.current_range.__set_path("legacy.avro");
    ASSERT_TRUE(table.prepare_split(legacy).ok());
    Block block;
    bool eof = false;
    const auto legacy_status = table.get_block(&block, &eof);
    EXPECT_TRUE(legacy_status.is<ErrorCode::CANCELLED>()) << legacy_status;
    ASSERT_EQ(table.observed.size(), 4);
    EXPECT_EQ(table.observed[0]->system_type, TFileType::FILE_HDFS);
    EXPECT_EQ(table.observed[1]->system_type, TFileType::FILE_S3);
    EXPECT_EQ(table.observed[2]->system_type, TFileType::FILE_HDFS);
    EXPECT_EQ(table.observed[3]->system_type, shared_type);
    EXPECT_EQ(original->system_type, shared_type);
    EXPECT_TRUE(table.close().ok());
}

TEST(NativeTableReaderTest, EachSplitSelectsItsOwnTransportWithoutChangingPriorReaders) {
    for (const auto shared_type : {TFileType::FILE_S3, TFileType::FILE_HDFS}) {
        check_split_transport_lifetime(shared_type);
    }
}

TEST(NativeTableReaderTest, PartitionPruningUsesMaterializedStringWidth) {
    auto check_value = [](bool truncate, const Field& value, const std::string& expected) {
        TQueryOptions options;
        options.__set_truncate_char_or_varchar_columns(truncate);
        RuntimeState state {options, TQueryGlobals()};
        auto city = make_table_column(0, "city", std::make_shared<DataTypeString>(3, TYPE_VARCHAR));
        city.is_partition_key = true;
        set_name_identifier(&city);
        NativeTableReader reader;
        reader._runtime_state = &state;
        reader._projected_columns = {city};
        reader._partition_values.emplace("city", value);

        Block partition;
        ASSERT_TRUE(reader._build_partition_prune_block(&partition).ok());
        auto& mapper = reader._data_reader.column_mapper;
        mapper = std::make_unique<TableColumnMapper>(
                TableColumnMapperOptions {.mode = TableColumnMappingMode::BY_NAME});
        ASSERT_TRUE(mapper->create_mapping({city}, reader._partition_values, {}).ok());
        TableFilter filter {.conjunct = VExprContext::create_shared(
                                    VSlotRef::create_shared(0, 0, -1, city.type, "city")),
                            .global_indices = {GlobalIndex(0)}};
        FileScanRequest request;
        ASSERT_TRUE(mapper->create_scan_request({filter}, {city}, &request, &state).ok());
        Block constant;
        ASSERT_TRUE(reader._build_constant_filter_block(filter, &constant).ok());
        for (const auto* block : {&partition, &constant}) {
            ASSERT_EQ(block->columns(), 1);
            ASSERT_EQ(block->rows(), 1);
            const auto& column = block->get_by_position(0).column;
            ASSERT_EQ(column->is_null_at(0), value.is_null());
            if (!value.is_null()) {
                EXPECT_EQ(column->get_data_at(0).to_string(), expected);
            }
        }
    };
    check_value(false, Field::create_field<TYPE_STRING>("hangzhou"), "hangzhou");
    check_value(true, Field::create_field<TYPE_STRING>("hangzhou"), "han");
    check_value(true, Field::create_field<TYPE_STRING>("han"), "han");
    check_value(true, Field {}, "");
}

TEST(CloneTableExprTreeTest, PreservesForcedStrictTimestampNsCast) {
    TQueryOptions options;
    options.__set_enable_strict_cast(false);
    RuntimeState state {options, TQueryGlobals()};
    const auto source = make_nullable(std::make_shared<DataTypeDateV2>());
    const auto target = make_nullable(std::make_shared<DataTypeTimeStampNs>());
    auto check_cast = [&](bool force_strict, uint16_t year) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::CAST_EXPR);
        node.__set_opcode(TExprOpcode::CAST);
        node.__set_type(target->to_thrift());
        node.__set_is_nullable(true);
        node.__set_is_strict_cast(force_strict);
        node.__set_num_children(1);
        auto expr = VCastExpr::create_shared(node);
        expr->add_child(VSlotRef::create_shared(0, 0, -1, source, "d"));
        VExprSPtr split;
        VExprSPtr file;
        ASSERT_TRUE(clone_table_expr_tree(expr, &split).ok());
        ASSERT_TRUE(clone_table_expr_tree(split, &file).ok());
        if (force_strict) {
            // Reader diagnostics print both copies before their contexts are prepared.
            EXPECT_NE(split->debug_string().find(target->get_name()), std::string::npos);
            EXPECT_NE(file->debug_string().find(target->get_name()), std::string::npos);
        }
        auto ctx = prepared_conjunct(&state, file);
        DateV2Value<DateV2ValueType> date;
        date.unchecked_set_time(year, 1, 1, 0, 0, 0, 0);
        Block block;
        auto dates = source->create_column();
        dates->insert(Field::create_field<TYPE_DATEV2>(date));
        block.insert({std::move(dates), source, "d"});
        int result = -1;
        auto status = ctx->execute(&block, &result);
        if (force_strict && year == 2500) {
            ASSERT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("TIMESTAMP_NS overflow"), std::string::npos);
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(block.get_by_position(result).column->is_null_at(0), year == 2500);
        }
    };
    check_cast(true, 2500);
    check_cast(true, 2020);
    check_cast(false, 2500);
}

TEST(NativeTableReaderTest, PrepareSplitPrunesPartitionRuntimeFilter) {
    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(0, "part", std::make_shared<DataTypeInt32>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("scanner");
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = &profile,
                            })
                        .ok());

    SplitReadOptions pruned_split;
    pruned_split.current_range.__set_path("unused-pruned-file");
    pruned_split.partition_values.emplace("part", Field::create_field<TYPE_INT>(7));
    pruned_split.partition_prune_conjuncts.push_back(VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 10))));
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "pruned-split");
    ASSERT_TRUE(SplitPayloadCharge::acquire(pruned_split.current_range, tracker,
                                            &pruned_split.payload_charge)
                        .ok());
    tracker->set_limit(tracker->consumption());
    int mappings = 0;
    pruned_split.init_global_rowid_context = [&](auto*) {
        ++mappings;
        return Status::OK();
    };
    EXPECT_TRUE(reader.prepare_split(pruned_split).is<ErrorCode::SPLIT_PRUNED>());
    EXPECT_EQ(mappings, 0);
    pruned_split.payload_charge.reset();
    EXPECT_EQ(tracker->consumption(), 0);
    ASSERT_NE(profile.get_counter("RuntimeFilterPartitionPrunedRangeNum"), nullptr);
    EXPECT_EQ(profile.get_counter("RuntimeFilterPartitionPrunedRangeNum")->value(), 1);

    SplitReadOptions retained_split;
    retained_split.current_range.__set_path("unused-retained-file");
    retained_split.partition_values.emplace("part", Field::create_field<TYPE_INT>(11));
    retained_split.partition_prune_conjuncts.push_back(VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 10))));
    retained_split.init_global_rowid_context = pruned_split.init_global_rowid_context;
    ASSERT_TRUE(reader.prepare_split(retained_split).ok());
    EXPECT_EQ(mappings, 1);
    EXPECT_EQ(profile.get_counter("RuntimeFilterPartitionPrunedRangeNum")->value(), 1);
}

TEST(NativeTableReaderTest, DecodedPartitionChargesEndAtFileEof) {
    auto partition = make_table_column(0, "part", std::make_shared<DataTypeString>());
    partition.is_partition_key = true;
    std::vector<ColumnDefinition> columns {partition};
    set_name_identifiers(&columns);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "decoded-partition");
    auto file = std::make_shared<FakeFileReaderState>();
    file->eof_with_first_batch = false;
    FakeTableReader reader({}, file);
    ASSERT_TRUE(reader.init({.projected_columns = columns,
                             .conjuncts = {},
                             .format = FileFormat::PARQUET,
                             .scan_params = nullptr,
                             .io_ctx = nullptr,
                             .runtime_state = &state,
                             .scanner_profile = nullptr})
                        .ok());
    constexpr int64_t bytes = 64 * 1024;
    SplitReadOptions split;
    split.current_range.__set_path("fake-table-reader-input");
    split.partition_values.emplace("part",
                                   Field::create_field<TYPE_STRING>(std::string(bytes, 'x')));
    ASSERT_TRUE(SplitPayloadCharge::reserve(bytes, tracker, &split.partition_charge).ok());
    tracker->set_limit(bytes);
    EXPECT_TRUE(reader.prepare_split(split).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    tracker->set_limit(3 * bytes);
    ASSERT_TRUE(reader.prepare_split(split).ok());
    EXPECT_EQ(tracker->consumption(), 2 * bytes);
    bool eos = false;
    Block block = build_table_block(columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(tracker->consumption(), 3 * bytes);
    block = build_table_block(columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_TRUE(eos);
    // A later batch can now use the memory held by both the runtime and its mapper.
    EXPECT_EQ(tracker->consumption(), bytes);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PrepareSplitDoesNotEvaluateNonDeterministicPartitionPredicate) {
    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(0, "part", std::make_shared<DataTypeInt32>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("scanner");
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = &profile,
                            })
                        .ok());

    bool predicate_executed = false;
    auto predicate = std::make_shared<NonDeterministicPartitionPredicate>(&predicate_executed);
    predicate->add_child(table_int32_slot_ref(0, 0, "part"));
    SplitReadOptions split;
    split.current_range.__set_path("unused-nondeterministic-file");
    split.partition_values.emplace("part", Field::create_field<TYPE_INT>(7));
    split.partition_prune_conjuncts.push_back(
            VExprContext::create_shared(runtime_filter_wrapper_expr(std::move(predicate))));
    split.partition_prune_conjuncts.push_back(VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 10))));

    ASSERT_TRUE(reader.prepare_split(split).ok());
    EXPECT_FALSE(predicate_executed);
    ASSERT_NE(profile.get_counter("RuntimeFilterPartitionPrunedRangeNum"), nullptr);
    EXPECT_EQ(profile.get_counter("RuntimeFilterPartitionPrunedRangeNum")->value(), 0);
}

TEST(NativeTableReaderTest, ConstantPruningStopsAtUnsafePredicate) {
    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(0, "part", std::make_shared<DataTypeInt32>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    bool predicate_executed = false;
    auto unsafe_predicate =
            std::make_shared<NonDeterministicPartitionPredicate>(&predicate_executed);
    unsafe_predicate->add_child(table_int32_slot_ref(0, 0, "part"));
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader({}, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts =
                                            {
                                                    prepared_conjunct(&state, unsafe_predicate),
                                                    prepared_conjunct(&state,
                                                                      table_int32_greater_than_expr(
                                                                              0, 0, 10)),
                                            },
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split;
    split.current_range.__set_path("fake-table-reader-input");
    split.partition_values.emplace("part", Field::create_field<TYPE_INT>(7));
    ASSERT_TRUE(reader.prepare_split(split).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(predicate_executed);
    EXPECT_FALSE(eos);
    EXPECT_EQ(fake_state->open_count, 1);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, UnsafePredicateStaysOnScannerPath) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    bool predicate_executed = false;
    auto unsafe_predicate =
            std::make_shared<NonDeterministicPartitionPredicate>(&predicate_executed);
    unsafe_predicate->add_child(table_int32_slot_ref(0, 0, "id"));
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts =
                                            {
                                                    prepared_conjunct(&state, unsafe_predicate),
                                                    prepared_conjunct(&state,
                                                                      table_int32_greater_than_expr(
                                                                              0, 0, 10)),
                                            },
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split;
    split.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_NE(fake_state->last_request, nullptr);
    ASSERT_EQ(fake_state->last_request->conjuncts.size(), 1);
    EXPECT_EQ(fake_state->last_request->metadata_pruning_safe_conjunct_count, 0);
    EXPECT_FALSE(predicate_executed);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, ArrayContainsReachesMetadataPruningSafeRequestPrefix) {
    const auto raw_array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(3, "items", raw_array_type));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(3, "items", raw_array_type));
    set_name_identifiers(&projected_columns);
    const auto array_type = projected_columns[0].type;

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state,
                                            table_array_contains_int32_expr(0, 0, array_type, 1))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split;
    split.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_NE(fake_state->last_request, nullptr);
    ASSERT_EQ(fake_state->last_request->conjuncts.size(), 1);
    EXPECT_EQ(fake_state->last_request->metadata_pruning_safe_conjunct_count, 1);
    EXPECT_TRUE(fake_state->last_request->conjuncts[0]->root()->can_evaluate_zonemap_filter());
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, ComplexArrayContainsIsUnsafeForMetadataPruning) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto inner_array_type = std::make_shared<DataTypeArray>(int_type);
    const auto outer_array_type = std::make_shared<DataTypeArray>(inner_array_type);
    auto expr = table_function_expr("array_contains", std::make_shared<DataTypeUInt8>(),
                                    {outer_array_type, inner_array_type});
    expr->add_child(VSlotRef::create_shared(0, 0, 0, outer_array_type, "nested_items"));
    expr->add_child(VLiteral::create_shared(
            inner_array_type,
            Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_INT>(1)})));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto conjunct = prepared_conjunct(&state, expr);
    EXPECT_FALSE(conjunct->root()->is_safe_to_execute_on_selected_rows());
    conjunct->close();
}

TEST(NativeTableReaderTest, ConstantPruningStopsAtUnsafeSlotlessPredicate) {
    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(0, "part", std::make_shared<DataTypeInt32>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    bool predicate_executed = false;
    auto unsafe_slotless_predicate =
            std::make_shared<NonDeterministicPartitionPredicate>(&predicate_executed);
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader({}, fake_state);
    ASSERT_TRUE(
            reader
                    .init({
                            .projected_columns = projected_columns,
                            .conjuncts =
                                    {
                                            prepared_conjunct(&state, unsafe_slotless_predicate),
                                            prepared_conjunct(&state, table_int32_greater_than_expr(
                                                                              0, 0, 10)),
                                    },
                            .format = FileFormat::PARQUET,
                            .scan_params = nullptr,
                            .io_ctx = nullptr,
                            .runtime_state = &state,
                            .scanner_profile = nullptr,
                    })
                    .ok());

    SplitReadOptions split;
    split.current_range.__set_path("fake-table-reader-input");
    split.partition_values.emplace("part", Field::create_field<TYPE_INT>(7));
    ASSERT_TRUE(reader.prepare_split(split).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(predicate_executed);
    EXPECT_FALSE(eos);
    // The later partition predicate is false for part=7. Opening the file proves constant pruning
    // stopped at the earlier unsafe expression even though that expression had no slot and thus no
    // entry in `_table_filters`.
    EXPECT_EQ(fake_state->open_count, 1);
    ASSERT_NE(fake_state->last_request, nullptr);
    // A slotless unsafe conjunct is an ordering barrier even though it has no TableFilter entry.
    // The later predicate must stay on the scanner's row-level path instead of running inside the
    // file reader before the unsafe conjunct.
    EXPECT_TRUE(fake_state->last_request->conjuncts.empty());
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, MetadataPruningBoundaryKeepsUnsafeSlotlessBarrier) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    bool predicate_executed = false;
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(
            reader
                    .init({
                            .projected_columns = projected_columns,
                            .conjuncts =
                                    {prepared_conjunct(
                                             &state,
                                             std::make_shared<NonDeterministicPartitionPredicate>(
                                                     &predicate_executed)),
                                     prepared_conjunct(&state,
                                                       table_int32_greater_than_expr(0, 0, 10))},
                            .format = FileFormat::PARQUET,
                            .scan_params = nullptr,
                            .io_ctx = nullptr,
                            .runtime_state = &state,
                            .scanner_profile = nullptr,
                    })
                    .ok());

    SplitReadOptions split;
    split.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_NE(fake_state->last_request, nullptr);
    ASSERT_EQ(fake_state->last_request->conjuncts.size(), 1);
    EXPECT_EQ(fake_state->last_request->metadata_pruning_safe_conjunct_count, 0);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, CanUseInjectedFileReaderForStandaloneUnitTest) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    file_schema.push_back(make_file_column(1, "value", std::make_shared<DataTypeString>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(1, "value", std::make_shared<DataTypeString>()));
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);

    ASSERT_EQ(fake_state->init_count, 1);
    ASSERT_EQ(fake_state->open_count, 1);
    ASSERT_EQ(fake_state->close_count, 1);
    ASSERT_NE(fake_state->last_request, nullptr);
    ASSERT_EQ(fake_state->last_request->local_positions.at(LocalColumnId(1)).value(), 0);
    ASSERT_EQ(fake_state->last_request->local_positions.at(LocalColumnId(0)).value(), 1);
    EXPECT_EQ(native_reader_projection_ids(fake_state->last_request->non_predicate_columns),
              std::vector<int32_t>({1, 0}));
    EXPECT_TRUE(fake_state->last_request->predicate_columns.empty());

    const auto& value_column =
            assert_cast<const ColumnString&>(expect_not_null_table_column(block, 0));
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 1));
    ASSERT_EQ(block.rows(), 2);
    EXPECT_EQ(value_column.get_data_at(0).to_string(), "one");
    EXPECT_EQ(value_column.get_data_at(1).to_string(), "two");
    EXPECT_EQ(id_column.get_element(0), 1);
    EXPECT_EQ(id_column.get_element(1), 2);

    block = build_table_block(projected_columns);
    eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
}

// Keep one snapshot across splits and refreshes. GTest expands each digest assertion into branches.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(NativeTableReaderTest, PredicateSnapshotDigestIsLazyAndSharedAcrossSplitsAndRefresh) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    std::vector<ColumnDefinition> file_schema {
            make_file_column(0, "id", std::make_shared<DataTypeInt32>())};
    std::vector<ColumnDefinition> projected_columns {
            make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
    set_name_identifiers(&projected_columns);
    size_t first_calls = 0;
    const auto recording_conjunct = [&] {
        auto root = std::make_shared<RecordingDigestPredicate>(&first_calls, 17);
        root->add_child(table_int32_greater_than_expr(0, 0, 0));
        return prepared_conjunct(&state, std::move(root));
    };
    auto snapshot =
            std::make_shared<PredicateSnapshot>(VExprContextSPtrs {VExprContext::create_shared(
                    std::make_shared<RecordingDigestPredicate>(&first_calls, 17))});
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {recording_conjunct()},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .predicate_snapshot = snapshot,
                            })
                        .ok());
    // Nonconsuming readers must not hash even the first payload. Changing the executable clones
    // at each split must not invalidate the scanner's unchanged semantic snapshot.
    for (auto format : {FileFormat::CSV, FileFormat::ORC, FileFormat::PARQUET}) {
        for (int split = 0; split < 3; ++split) {
            SplitReadOptions options;
            options.current_range.__set_path("fake-table-reader-input");
            options.current_split_format = format;
            options.conjuncts = VExprContextSPtrs {recording_conjunct()};
            options.predicate_snapshot = snapshot;
            ASSERT_TRUE(reader.prepare_split(options).ok());
            Block block = build_table_block(projected_columns);
            bool eos = false;
            ASSERT_TRUE(reader.get_block(&block, &eos).ok());
            ASSERT_EQ(fake_state->last_request->predicate_snapshot, snapshot);
            if (format == FileFormat::PARQUET) {
                // Even the first Parquet request leaves hashing to its adaptive consumer.
                EXPECT_EQ(first_calls, split == 0 ? 0 : 1);
                EXPECT_TRUE(fake_state->last_request->predicate_snapshot->digest().has_value());
            }
            EXPECT_EQ(first_calls, format == FileFormat::PARQUET ? 1 : 0);
        }
    }
    const auto first_digest = snapshot->digest();
    ASSERT_TRUE(first_digest.has_value());
    size_t refreshed_calls = 0;
    auto refreshed_snapshot =
            std::make_shared<PredicateSnapshot>(VExprContextSPtrs {VExprContext::create_shared(
                    std::make_shared<RecordingDigestPredicate>(&refreshed_calls, 19))});
    // Keep the last split open so the second refresh reaches the physical reader.
    fake_state->eof_with_first_batch = false;
    SplitReadOptions options;
    options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(options).ok());
    ASSERT_TRUE(reader.refresh_conjuncts(
                              {prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 1))},
                              std::nullopt, true, refreshed_snapshot)
                        .ok());
    EXPECT_EQ(refreshed_calls, 0);
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(refreshed_calls, 0);
    ASSERT_EQ(fake_state->last_request->predicate_snapshot, refreshed_snapshot);
    EXPECT_NE(refreshed_snapshot->digest(), first_digest);
    EXPECT_EQ(refreshed_calls, 1);
    ASSERT_TRUE(reader.refresh_conjuncts(
                              {prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 1))},
                              std::nullopt, true, refreshed_snapshot)
                        .ok());
    ASSERT_NE(fake_state->pending_request, nullptr);
    ASSERT_EQ(fake_state->pending_request->predicate_snapshot, refreshed_snapshot);
    EXPECT_EQ(fake_state->pending_request->predicate_snapshot->digest(),
              refreshed_snapshot->digest());
    EXPECT_EQ(refreshed_calls, 1);
    EXPECT_EQ(first_calls, 1);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PredicateSnapshotMemoizesUndigestibleResult) {
    size_t calls = 0;
    PredicateSnapshot snapshot(
            {VExprContext::create_shared(std::make_shared<RecordingDigestPredicate>(&calls, 0))});
    EXPECT_EQ(calls, 0);
    for (int split = 0; split < 10; ++split) {
        EXPECT_FALSE(snapshot.digest().has_value());
    }
    EXPECT_EQ(calls, 1);
}

TEST(NativeTableReaderTest, SinglePhysicalSplitReusesPlanningReader) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("single_physical_split");
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->physical_split_count = 1;
    fake_state->lifecycle_delay = std::chrono::milliseconds(2);
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = &profile,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    FileScanSplit source_split;
    source_split.range = split_options.current_range;
    source_split.is_source_split = true;
    const auto plan = TEST_TRY(reader.build_physical_splits(source_split));
    EXPECT_FALSE(plan.has_value());
    EXPECT_EQ(fake_state->init_count, 1);
    EXPECT_EQ(fake_state->close_count, 0);
    for (const auto* counter_name :
         {"TableReader", "CreateReaderTime", "FileReader", "FileReaderInitTime", "OpenReaderTime",
          "FileReaderOpenTime"}) {
        const auto* counter = profile.get_counter(counter_name);
        ASSERT_NE(counter, nullptr) << counter_name;
        EXPECT_GT(counter->value(), 0) << counter_name;
    }

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(fake_state->init_count, 1);
    EXPECT_EQ(fake_state->open_count, 1);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, MetadataAggregateKeepsPlanningReaderInsteadOfGeneratingChildren) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->physical_split_count = 3;
    fake_state->metadata_aggregate_count = 7;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    FileScanSplit source_split;
    source_split.range = split_options.current_range;
    source_split.is_source_split = true;
    const auto plan = TEST_TRY(reader.build_physical_splits(source_split));
    EXPECT_FALSE(plan.has_value());
    EXPECT_EQ(fake_state->build_physical_splits_count, 0);
    EXPECT_EQ(fake_state->close_count, 0);
    EXPECT_TRUE(reader.current_split_uses_aggregate_pushdown());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(block.rows(), 7);
    EXPECT_EQ(fake_state->close_count, 1);
}

enum class NativeCachedAggregateTransition { REFRESH, ABORT, CLOSE };

class NativeCachedAggregateTest : public testing::TestWithParam<NativeCachedAggregateTransition> {
protected:
    void SetUp() override {
        auto type = std::make_shared<DataTypeInt32>();
        _projection = {make_table_column(0, "id", type)};
        set_name_identifiers(&_projection);
        auto fake_state = std::make_shared<FakeFileReaderState>();
        fake_state->metadata_aggregate_count = 7;
        _reader = std::make_unique<FakeTableReader>(
                std::vector<ColumnDefinition> {make_file_column(0, "id", type)}, fake_state);
        ASSERT_TRUE(_reader->init({.projected_columns = _projection,
                                   .conjuncts = {},
                                   .format = FileFormat::PARQUET,
                                   .scan_params = nullptr,
                                   .io_ctx = nullptr,
                                   .runtime_state = &_state,
                                   .scanner_profile = nullptr,
                                   .push_down_agg_type = TPushAggOp::type::COUNT,
                                   .push_down_count_columns = std::vector<GlobalIndex> {}})
                            .ok());
        SplitReadOptions options;
        options.current_range.__set_path("fake-table-reader-input");
        ASSERT_TRUE(_reader->prepare_split(options).ok());
        FileScanSplit source;
        source.range = options.current_range;
        const auto plan = TEST_TRY(_reader->build_physical_splits(source));
        EXPECT_FALSE(plan.has_value());
        EXPECT_TRUE(_reader->current_split_uses_aggregate_pushdown());
    }

    void TearDown() override { EXPECT_TRUE(_reader->close().ok()); }

    RuntimeState _state {TQueryOptions(), TQueryGlobals()};
    std::vector<ColumnDefinition> _projection;
    std::unique_ptr<FakeTableReader> _reader;
};

TEST_P(NativeCachedAggregateTest, ClearsModeOnTransition) {
    // Cached footer results cannot keep an invalidated or retired session in aggregate mode.
    if (GetParam() == NativeCachedAggregateTransition::REFRESH) {
        ASSERT_TRUE(_reader->refresh_conjuncts({}).ok());
        Block block = build_table_block(_projection);
        bool eos = false;
        ASSERT_TRUE(_reader->get_block(&block, &eos).ok());
        EXPECT_EQ(block.rows(), 2);
    } else if (GetParam() == NativeCachedAggregateTransition::ABORT) {
        ASSERT_TRUE(_reader->abort_split().ok());
    } else {
        ASSERT_TRUE(_reader->close().ok());
    }
    EXPECT_FALSE(_reader->current_split_uses_aggregate_pushdown());
}

INSTANTIATE_TEST_SUITE_P(RefreshAbortAndClose, NativeCachedAggregateTest,
                         testing::Values(NativeCachedAggregateTransition::REFRESH,
                                         NativeCachedAggregateTransition::ABORT,
                                         NativeCachedAggregateTransition::CLOSE));

TEST(NativeTableReaderTest, PhysicalSplitPlanningProfilesZeroAndManyChildren) {
    for (const int child_count : {0, 2}) {
        SCOPED_TRACE(child_count);
        std::vector<ColumnDefinition> file_schema;
        file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
        std::vector<ColumnDefinition> projected_columns;
        projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
        set_name_identifiers(&projected_columns);

        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        RuntimeProfile profile("temporary_physical_split_reader");
        auto fake_state = std::make_shared<FakeFileReaderState>();
        fake_state->physical_split_count = child_count;
        fake_state->lifecycle_delay = std::chrono::milliseconds(2);
        FakeTableReader reader(file_schema, fake_state);
        ASSERT_TRUE(reader.init({
                                        .projected_columns = projected_columns,
                                        .conjuncts = {},
                                        .format = FileFormat::PARQUET,
                                        .scan_params = nullptr,
                                        .io_ctx = nullptr,
                                        .runtime_state = &state,
                                        .scanner_profile = &profile,
                                })
                            .ok());

        SplitReadOptions split_options;
        split_options.current_range.__set_path("fake-table-reader-input");
        split_options.current_range.__set_start_offset(17);
        split_options.current_range.__set_size(400);
        split_options.current_range.__set_file_size(400);
        TTableFormatFileDesc table_format;
        table_format.__set_table_level_row_count(123);
        split_options.current_range.__set_table_format_params(table_format);
        ASSERT_TRUE(reader.prepare_split(split_options).ok());
        FileScanSplit source_split;
        source_split.range = split_options.current_range;
        source_split.is_source_split = true;
        const auto plan = TEST_TRY(reader.build_physical_splits(source_split));
        ASSERT_TRUE(plan.has_value());
        const auto& children = *plan;
        EXPECT_EQ(children.size(), child_count);
        if (child_count > 1) {
            ASSERT_NE(children[0].source_range, nullptr);
            ASSERT_NE(children[0].condition_cache_split_context, nullptr);
            for (size_t index = 0; index < children.size(); ++index) {
                EXPECT_EQ(children[index].source_range, children[0].source_range);
                EXPECT_EQ(children[index].condition_cache_split_context,
                          children[0].condition_cache_split_context);
                EXPECT_EQ(children[index].start_offset, cast_set<int64_t>(index * 100));
                EXPECT_EQ(children[index].size, 100);
                EXPECT_EQ(children[index].format_split_id, cast_set<int64_t>(index));
                EXPECT_FALSE(children[index].is_source_split);
                EXPECT_FALSE(children[index]
                                     .materialize_range()
                                     .table_format_params.__isset.table_level_row_count);
            }
        }
        EXPECT_TRUE(fake_state->physical_split_saw_open_request);
        EXPECT_EQ(fake_state->close_count, 1);
        for (const auto* counter_name : {"TableReader", "CreateReaderTime", "FileReader",
                                         "FileReaderInitTime", "FileReaderCloseTime"}) {
            const auto* counter = profile.get_counter(counter_name);
            ASSERT_NE(counter, nullptr) << counter_name;
            EXPECT_GT(counter->value(), 0) << counter_name;
        }
    }
}

TEST(NativeTableReaderTest, PhysicalSplitsUseFeTargetAndMergeSmallTail) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->physical_split_count = 5;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.current_range.__set_start_offset(0);
    split_options.current_range.__set_size(500);
    split_options.current_range.__set_file_size(500);
    split_options.current_range.__set_target_split_size(250);
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    FileScanSplit source_split;
    source_split.range = split_options.current_range;
    source_split.is_source_split = true;
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "shared-source");
    ASSERT_TRUE(
            SplitPayloadCharge::acquire(source_split.range, tracker, &source_split.payload_charge)
                    .ok());
    const auto source_bytes = tracker->consumption();
    const auto plan = TEST_TRY(reader.build_physical_splits(source_split));
    ASSERT_TRUE(plan.has_value());
    const auto& children = *plan;
    ASSERT_EQ(children.size(), 2);
    // Refinement creates exactly one additional descriptor shared by all physical children.
    ASSERT_NE(children[0].payload_charge, nullptr);
    EXPECT_EQ(children[0].payload_charge, children[1].payload_charge);
    EXPECT_NE(children[0].payload_charge, source_split.payload_charge);
    EXPECT_EQ(tracker->consumption(), 2 * source_bytes);
    source_split.payload_charge.reset();
    EXPECT_EQ(tracker->consumption(), source_bytes);
    EXPECT_EQ(children[0].start_offset, 0);
    EXPECT_EQ(children[0].size, 200);
    EXPECT_EQ(children[0].format_split_id, 0);
    EXPECT_EQ(children[0].format_split_id_end, 1);
    EXPECT_EQ(children[1].start_offset, 200);
    EXPECT_EQ(children[1].size, 300);
    EXPECT_EQ(children[1].format_split_id, 2);
    EXPECT_EQ(children[1].format_split_id_end, 4);

    fake_state->physical_split_count = 2;
    fake_state->physical_split_sizes = {300, 50};
    split_options.current_range.__set_size(350);
    split_options.current_range.__set_file_size(350);
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    source_split.range = split_options.current_range;
    const auto oversized_plan = TEST_TRY(reader.build_physical_splits(source_split));
    ASSERT_TRUE(oversized_plan.has_value());
    const auto& oversized_children = *oversized_plan;
    // A row group is indivisible; exceeding the target must not pull the following group into it.
    ASSERT_EQ(oversized_children.size(), 2);
    EXPECT_EQ(oversized_children[0].size, 300);
    EXPECT_EQ(oversized_children[1].size, 50);

    fake_state->physical_split_sizes = {100, 100};
    fake_state->physical_split_ids = {0, 2};
    split_options.current_range.__set_size(200);
    split_options.current_range.__set_file_size(200);
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    source_split.range = split_options.current_range;
    const auto gap_plan = TEST_TRY(reader.build_physical_splits(source_split));
    ASSERT_TRUE(gap_plan.has_value());
    const auto& gap_children = *gap_plan;
    // Non-consecutive ids represent a pruned row-group gap and must remain separate ownership.
    ASSERT_EQ(gap_children.size(), 2);
    EXPECT_EQ(gap_children[0].format_split_id, 0);
    EXPECT_EQ(gap_children[1].format_split_id, 2);
}

TEST(NativeTableReaderTest, OrcPhysicalSplitsUseFeTargetSize) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->physical_split_count = 5;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::ORC,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-orc-table-reader-input");
    split_options.current_range.__set_start_offset(0);
    split_options.current_range.__set_size(500);
    split_options.current_range.__set_file_size(500);
    split_options.current_range.__set_target_split_size(250);
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    FileScanSplit source_split;
    source_split.range = split_options.current_range;
    source_split.is_source_split = true;
    const auto plan = TEST_TRY(reader.build_physical_splits(source_split));
    ASSERT_TRUE(plan.has_value());
    const auto& children = *plan;
    ASSERT_EQ(children.size(), 2);
    EXPECT_EQ(children[0].start_offset, 0);
    EXPECT_EQ(children[0].size, 200);
    EXPECT_EQ(children[0].format_split_id, 0);
    EXPECT_EQ(children[0].format_split_id_end, 1);
    EXPECT_EQ(children[1].start_offset, 200);
    EXPECT_EQ(children[1].size, 300);
    EXPECT_EQ(children[1].format_split_id, 2);
    EXPECT_EQ(children[1].format_split_id_end, 4);
}

TEST(NativeTableReaderTest, PrepareSplitProfilesPreviousReaderTeardown) {
    const auto file = make_file_column(0, "id", std::make_shared<DataTypeInt32>());
    std::vector<ColumnDefinition> projected {
            make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
    set_name_identifiers(&projected);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("split_teardown");
    auto fake = std::make_shared<FakeFileReaderState>();
    fake->eof_with_first_batch = false;
    fake->lifecycle_delay = std::chrono::milliseconds(2);
    FakeTableReader reader({file}, fake);
    ASSERT_TRUE(reader.init({.projected_columns = projected,
                             .conjuncts = {},
                             .format = FileFormat::PARQUET,
                             .scan_params = nullptr,
                             .io_ctx = nullptr,
                             .runtime_state = &state,
                             .scanner_profile = &profile})
                        .ok());
    SplitReadOptions split;
    split.current_range.__set_path("first-reader");
    ASSERT_TRUE(reader.prepare_split(split).ok());
    auto block = build_table_block(projected);
    bool eof = false;
    ASSERT_TRUE(reader.get_block(&block, &eof).ok());
    ASSERT_FALSE(eof);
    const auto preparation = profile.get_counter("PrepareSplitTime")->value();
    const auto physical_close = profile.get_counter("FileReaderCloseTime")->value();
    split.current_range.__set_path("second-reader");
    ASSERT_TRUE(reader.prepare_split(split).ok());
    EXPECT_EQ(fake->close_count, 1);
    EXPECT_GE(profile.get_counter("PrepareSplitTime")->value() - preparation,
              profile.get_counter("FileReaderCloseTime")->value() - physical_close);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PhysicalSplitPlanningProfilesAndClosesFailedReaders) {
    for (const bool fail_during_init : {true, false}) {
        SCOPED_TRACE(fail_during_init ? "init" : "build");
        std::vector<ColumnDefinition> file_schema;
        file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
        std::vector<ColumnDefinition> projected_columns;
        projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
        set_name_identifiers(&projected_columns);

        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        RuntimeProfile profile("failed_physical_split_reader");
        auto fake_state = std::make_shared<FakeFileReaderState>();
        fake_state->physical_split_count = 2;
        fake_state->not_found_during_init = fail_during_init;
        fake_state->physical_split_error = !fail_during_init;
        fake_state->lifecycle_delay = std::chrono::milliseconds(2);
        FakeTableReader reader(file_schema, fake_state);
        ASSERT_TRUE(reader.init({
                                        .projected_columns = projected_columns,
                                        .conjuncts = {},
                                        .format = FileFormat::PARQUET,
                                        .scan_params = nullptr,
                                        .io_ctx = nullptr,
                                        .runtime_state = &state,
                                        .scanner_profile = &profile,
                                })
                            .ok());

        SplitReadOptions split_options;
        split_options.current_range.__set_path("fake-table-reader-input");
        ASSERT_TRUE(reader.prepare_split(split_options).ok());
        FileScanSplit source_split;
        source_split.range = split_options.current_range;
        source_split.is_source_split = true;
        const auto error = TEST_RESULT_ERROR(reader.build_physical_splits(source_split));
        EXPECT_EQ(error.code(),
                  fail_during_init ? ErrorCode::NOT_FOUND : ErrorCode::INTERNAL_ERROR);
        EXPECT_EQ(fake_state->close_count, 1);
        for (const auto* counter_name : {"TableReader", "CreateReaderTime", "FileReader",
                                         "FileReaderInitTime", "FileReaderCloseTime"}) {
            const auto* counter = profile.get_counter(counter_name);
            ASSERT_NE(counter, nullptr) << counter_name;
            EXPECT_GT(counter->value(), 0) << counter_name;
        }
    }
}

TEST(NativeTableReaderTest, PrepareSplitReplacesInitialConjunctSnapshot) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {VExprContext::create_shared(
                                            table_int32_greater_than_expr(0, 0, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.conjuncts = VExprContextSPtrs {VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 1)))};
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_NE(fake_state->last_request, nullptr);
    ASSERT_EQ(fake_state->last_request->conjuncts.size(), 1);
    EXPECT_TRUE(fake_state->last_request->conjuncts.front()->root()->is_rf_wrapper());
    ASSERT_TRUE(reader.close().ok());
}

void check_refreshed_count_request(const FakeFileReaderState& state, FileFormat format,
                                   RuntimeProfile& profile) {
    EXPECT_EQ(state.scan_request_count, 2);
    ASSERT_EQ(state.refresh_count, 1);
    ASSERT_NE(state.pending_request, nullptr);
    EXPECT_FALSE(state.pending_request->is_count_star_placeholder(LocalColumnId(0)));
    EXPECT_EQ(state.pending_request->is_count_star_placeholder(LocalColumnId(1)),
              format == FileFormat::AVRO);
    EXPECT_EQ(state.pending_request->local_positions, state.last_request->local_positions);
    EXPECT_EQ(native_reader_projection_ids(state.pending_request->predicate_columns),
              std::vector<int32_t>({0}));
    EXPECT_EQ(native_reader_projection_ids(state.pending_request->non_predicate_columns),
              std::vector<int32_t>({1}));
    ASSERT_EQ(state.pending_request->conjuncts.size(), 1);
    EXPECT_TRUE(state.pending_request->conjuncts.front()->root()->is_rf_wrapper());
    EXPECT_NE(profile.get_counter("RefreshConjunctsTime"), nullptr);
    EXPECT_NE(profile.get_counter("FileReaderRefreshScanRequestTime"), nullptr);
}

void check_active_count_filter_refresh(FileFormat format) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    file_schema.push_back(make_file_column(1, "value", std::make_shared<DataTypeString>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "value", std::make_shared<DataTypeString>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("scanner");
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->eof_with_first_batch = false;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = format,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = &profile,
                                    .push_down_agg_type = TPushAggOp::NONE,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                                    .count_star_projection_only = true,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.current_split_format = format;
    split_options.all_runtime_filters_applied = false;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_GT(block.rows(), 0);
    ASSERT_NE(fake_state->last_request, nullptr);
    EXPECT_FALSE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(1)));

    // A reader with no updater leaves filtering to the scanner without rebuilding the request.
    fake_state->accept_runtime_filters = false;
    ASSERT_TRUE(reader.refresh_conjuncts({VExprContext::create_shared(runtime_filter_wrapper_expr(
                                                 table_int32_greater_than_expr(0, 0, 0)))})
                        .ok());
    EXPECT_EQ(fake_state->scan_request_count, 1);
    EXPECT_EQ(fake_state->refresh_count, 0);

    fake_state->accept_runtime_filters = true;
    VExprContextSPtrs refreshed {VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 1)))};
    ASSERT_TRUE(reader.refresh_conjuncts(std::move(refreshed), std::nullopt,
                                         /*all_runtime_filters_applied=*/true)
                        .ok());
    check_refreshed_count_request(*fake_state, format, profile);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, ActiveReaderQueuesRefreshedRuntimeFilterRequest) {
    for (auto format : {FileFormat::AVRO, FileFormat::PARQUET, FileFormat::ORC}) {
        SCOPED_TRACE(static_cast<int>(format));
        ASSERT_NO_FATAL_FAILURE(check_active_count_filter_refresh(format));
    }
}

TEST(NativeTableReaderTest, RefreshKeepsActiveMappingProjectionSnapshot) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->eof_with_first_batch = false;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto active_projection = reader.TEST_mapping_projection(0);
    ASSERT_NE(active_projection, nullptr);
    ASSERT_TRUE(active_projection->root()->ready_status().ok());
    VExprContextSPtrs refreshed {VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 1)))};
    ASSERT_TRUE(reader.refresh_conjuncts(std::move(refreshed)).ok());

    EXPECT_EQ(reader.TEST_mapping_projection(0), active_projection);
    EXPECT_TRUE(reader.TEST_mapping_projection(0)->root()->ready_status().ok());
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, RefreshedConjunctDisablesTableLevelCount) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.conjuncts = VExprContextSPtrs {VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 1)))};
    set_table_level_row_count(&split_options, 5);
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    // The metadata count advertises five rows, while the fake reader contains two. Opening the
    // reader and returning its rows proves the fresh runtime filter did not take the synthetic
    // table-level COUNT path that would bypass all row predicates.
    EXPECT_EQ(fake_state->open_count, 1);
    EXPECT_EQ(block.rows(), 2);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PendingRuntimeFilterDisablesTableLevelCount) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = state.batch_size() + 5;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    // A pending runtime filter makes metadata COUNT ineligible before its first synthetic batch.
    // This prevents the filter from arriving between scheduler reads after unfiltered rows have
    // already escaped.
    split_options.all_runtime_filters_applied = false;
    set_table_level_row_count(&split_options, state.batch_size() + 5);
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(fake_state->open_count, 1);
    EXPECT_EQ(block.rows(), 2);
    ASSERT_NE(fake_state->last_request, nullptr);
    // A pending runtime filter may later target the retained output slot. The fallback reader must
    // keep its real values until the refreshed physical request reaches a row-group boundary.
    EXPECT_FALSE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(0)));
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, CountStarFallbackKeepsLateRuntimeFilterCarrierValues) {
    const doris::test::ScopedTempDirectory test_dir("doris_table_reader_count_star_late_rf_test");
    const auto file_path = (test_dir.path() / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3, 4, 5, 6}, {10, 20, 30, 40, 50, 60},
                                {"one", "two", "three", "four", "five", "six"}, 2);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    RuntimeState state {query_options, TQueryGlobals()};
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());
    auto split_options = build_split_options(file_path);
    split_options.all_runtime_filters_applied = false;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block first_block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&first_block, &eos).ok());
    ASSERT_EQ(first_block.rows(), 2);
    EXPECT_EQ(assert_cast<const ColumnInt32&>(expect_not_null_table_column(first_block, 0))
                      .get_data(),
              (ColumnInt32::Container {1, 2}));

    VExprContextSPtrs refreshed {VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 4)))};
    ASSERT_TRUE(reader.refresh_conjuncts(std::move(refreshed)).ok());
    std::vector<int32_t> remaining_ids;
    while (!eos) {
        Block block = build_table_block(projected_columns);
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        const auto& ids = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
        remaining_ids.insert(remaining_ids.end(), ids.get_data().begin(), ids.get_data().end());
    }
    EXPECT_EQ(remaining_ids, std::vector<int32_t>({5, 6}));
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, FinalRuntimeFilterRefreshRestoresCountStarPlaceholder) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(
            make_file_column(0, "planner_carrier", std::make_shared<DataTypeInt32>()));
    file_schema.push_back(make_file_column(1, "rf_key", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(
            make_table_column(0, "planner_carrier", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "rf_key", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->unsupported_projection = LocalColumnId(0);
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.all_runtime_filters_applied = false;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    VExprContextSPtrs refreshed {VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(1, 1, 1)))};
    ASSERT_TRUE(reader.refresh_conjuncts(std::move(refreshed), std::nullopt,
                                         /*all_runtime_filters_applied=*/true)
                        .ok());

    // create_next_reader() establishes the concrete-reader lifecycle that open_reader() requires.
    bool eos = false;
    ASSERT_TRUE(reader.create_next_reader(&eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_NE(fake_state->last_request, nullptr);
    EXPECT_TRUE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(0)));
    EXPECT_FALSE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(1)));
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, FinalRuntimeFilterKeepsResidualPredicateInputMaterialized) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "residual_key", std::make_shared<DataTypeInt32>()));
    file_schema.push_back(make_file_column(1, "rf_key", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(
            make_table_column(0, "residual_key", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "rf_key", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto residual = prepared_conjunct(&state, std::make_shared<NonLocalizableInt32Predicate>(0));
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {residual},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.all_runtime_filters_applied = false;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    VExprContextSPtrs refreshed {residual, VExprContext::create_shared(runtime_filter_wrapper_expr(
                                                   table_int32_greater_than_expr(1, 1, 1)))};
    ASSERT_TRUE(reader.refresh_conjuncts(std::move(refreshed), std::nullopt,
                                         /*all_runtime_filters_applied=*/true)
                        .ok());
    // Keep the late-filter test on the same create/init/open lifecycle used by FileScannerV2.
    bool eos = false;
    ASSERT_TRUE(reader.create_next_reader(&eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_NE(fake_state->last_request, nullptr);
    EXPECT_FALSE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(0)));
    EXPECT_FALSE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(1)));
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, SinglePhysicalSplitUsesFinalRuntimeFilterPlaceholderSnapshot) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(
            make_file_column(0, "planner_carrier", std::make_shared<DataTypeInt32>()));
    file_schema.push_back(make_file_column(1, "rf_key", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(
            make_table_column(0, "planner_carrier", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "rf_key", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->physical_split_count = 1;
    fake_state->unsupported_projection = LocalColumnId(0);
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.conjuncts = VExprContextSPtrs {VExprContext::create_shared(
            runtime_filter_wrapper_expr(table_int32_greater_than_expr(1, 1, 1)))};
    split_options.all_runtime_filters_applied = true;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    FileScanSplit source_split;
    source_split.range = split_options.current_range;
    source_split.is_source_split = true;
    const auto plan = TEST_TRY(reader.build_physical_splits(source_split));
    EXPECT_FALSE(plan.has_value());
    ASSERT_NE(fake_state->last_request, nullptr);
    EXPECT_TRUE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(0)));
    EXPECT_FALSE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(1)));
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PendingRuntimeFilterDisablesMinMaxPushdown) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_pending_rf_minmax_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);
    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {3, 1, 5, 2}, {30, 10, 50, 20},
                                {"three", "one", "five", "two"}, 2);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "score", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    auto split_options = build_split_options(file_path);
    split_options.all_runtime_filters_applied = false;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    bool eos = false;
    size_t total_rows = 0;
    bool checked_first_batch = false;
    while (!eos) {
        Block block = build_table_block(projected_columns);
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        total_rows += block.rows();
        if (!checked_first_batch && block.rows() > 0) {
            const auto& ids =
                    assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
            ASSERT_EQ(ids.size(), 2);
            EXPECT_EQ(ids.get_element(0), 3);
            EXPECT_EQ(ids.get_element(1), 1);
            checked_first_batch = true;
        }
    }
    // MIN/MAX pushdown would return the two synthetic extrema [1, 5]. Reading the original first
    // row group [3, 1] and all four rows proves a pending RF kept the physical reader active.
    EXPECT_TRUE(checked_first_batch);
    EXPECT_EQ(total_rows, 4);
    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, SlotlessConjunctDisablesAggregatePushdown) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    bool predicate_executed = false;
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state,
                                            std::make_shared<NonDeterministicPartitionPredicate>(
                                                    &predicate_executed))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    // The slotless predicate cannot become a TableFilter or a file-reader conjunct, but its
    // presence still prevents the fake aggregate count (3) from replacing the two physical rows.
    ASSERT_NE(fake_state->last_request, nullptr);
    EXPECT_TRUE(fake_state->last_request->conjuncts.empty());
    EXPECT_EQ(block.rows(), 2);
    EXPECT_TRUE(predicate_executed);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, AbortSplitClearsReaderAfterIgnorableNotFound) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->not_found_during_init = true;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("missing-fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.is<ErrorCode::NOT_FOUND>()) << status;
    ASSERT_TRUE(reader.abort_split().ok());
    EXPECT_EQ(fake_state->init_count, 1);
    EXPECT_EQ(fake_state->close_count, 1);

    fake_state->not_found_during_init = false;
    split_options.current_range.__set_path("existing-fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(fake_state->init_count, 2);
    EXPECT_EQ(fake_state->close_count, 2);
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PushDownCountRecordsReaderRowsBeforeClosingReader) {
    const auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", nullable_int_type));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", nullable_int_type));
    set_name_identifiers(&projected_columns);

    io::FileReaderStats file_reader_stats;
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->file_reader_stats = &file_reader_stats;

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    fake_state->io_ctx = io_ctx;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = io_ctx,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns =
                                            std::vector<GlobalIndex> {GlobalIndex(0)},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(block.rows(), 3);
    ASSERT_TRUE(block.check_type_and_column().ok()) << block.dump_structure();
    EXPECT_EQ(file_reader_stats.read_rows, 3);
    EXPECT_EQ(fake_state->close_count, 1);
    EXPECT_TRUE(reader.current_split_uses_aggregate_pushdown());
    ASSERT_TRUE(fake_state->last_request != nullptr);
    EXPECT_TRUE(fake_state->last_request->count_star_placeholder_columns.empty());
    ASSERT_TRUE(fake_state->last_aggregate_request.has_value());
    ASSERT_EQ(fake_state->last_aggregate_request->columns.size(), 1);
    // A primitive COUNT(col) projection must reach the file reader just like a complex one.
    EXPECT_EQ(fake_state->last_aggregate_request->columns[0].projection.local_id(), 0);
}

TEST(NativeTableReaderTest, PushDownCountEmitsAtMostOneRuntimeBatch) {
    const auto nullable_bigint_type = make_nullable(std::make_shared<DataTypeInt64>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", nullable_bigint_type));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", nullable_bigint_type));
    set_name_identifiers(&projected_columns);

    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    RuntimeState state {query_options, TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 5;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns =
                                            std::vector<GlobalIndex> {GlobalIndex(0)},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    bool eos = false;
    for (const size_t expected_rows : {2, 2, 1}) {
        Block block = build_table_block(projected_columns);
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        EXPECT_FALSE(eos);
        EXPECT_EQ(block.rows(), expected_rows);
        ASSERT_TRUE(block.check_type_and_column().ok()) << block.dump_structure();
    }

    Block block = build_table_block(projected_columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(block.rows(), 0);
    EXPECT_EQ(fake_state->open_count, 1);
    EXPECT_EQ(fake_state->close_count, 1);
    EXPECT_TRUE(reader.current_split_uses_aggregate_pushdown());
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PushDownCountStarIgnoresProjectedPlaceholderColumn) {
    const auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "nullable_id", nullable_int_type));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "nullable_id", nullable_int_type));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(
            reader.init({
                                .projected_columns = projected_columns,
                                .conjuncts = {},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                                .push_down_agg_type = TPushAggOp::type::COUNT,
                                // COUNT(*) deliberately has no explicit count columns. The
                                // nullable_id projection is only the planner's scan placeholder.
                                .push_down_count_columns = std::vector<GlobalIndex> {},
                        })
                    .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(block.rows(), 3);
    ASSERT_TRUE(block.check_type_and_column().ok()) << block.dump_structure();
    ASSERT_TRUE(fake_state->last_request != nullptr);
    ASSERT_EQ(fake_state->last_request->count_star_placeholder_columns.size(), 1);
    EXPECT_TRUE(fake_state->last_request->is_count_star_placeholder(LocalColumnId(0)));
    ASSERT_TRUE(fake_state->last_aggregate_request.has_value());
    // Passing nullable_id here would implement COUNT(nullable_id) and reproduce the external ORC
    // and Parquet failures where footer row counts were reduced by null values.
    EXPECT_TRUE(fake_state->last_aggregate_request->columns.empty());
}

TEST(NativeTableReaderTest, PushDownCountFallsBackWhenSemanticArgumentsAreAbsent) {
    const auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", nullable_int_type));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", nullable_int_type));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    // Simulate an old FE: it can request COUNT pushdown but cannot
                                    // serialize push_down_count_slot_ids.
                                    .push_down_count_columns = std::nullopt,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(block.rows(), 2);
    // The explicit aggregate_count=3 would be returned if absence were confused with COUNT(*).
    EXPECT_FALSE(fake_state->last_aggregate_request.has_value());
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());
}

TEST(NativeTableReaderTest, PushDownCountFallsBackForMultipleArguments) {
    const auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto nullable_string_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", nullable_int_type));
    file_schema.push_back(make_file_column(1, "name", nullable_string_type));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", nullable_int_type));
    projected_columns.push_back(make_table_column(1, "name", nullable_string_type));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(
            reader.init({
                                .projected_columns = projected_columns,
                                .conjuncts = {},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                                .push_down_agg_type = TPushAggOp::type::COUNT,
                                .push_down_count_columns =
                                        std::vector<GlobalIndex> {GlobalIndex(0), GlobalIndex(1)},
                        })
                    .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(block.rows(), 2);
    EXPECT_FALSE(fake_state->last_aggregate_request.has_value());
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());
}

TEST(NativeTableReaderTest, PushDownCountFallsBackForNullableToRequiredMapping) {
    const auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", nullable_int_type));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    // make_table_column models the usual nullable external-table descriptor. Override it here to
    // reproduce an evolved table contract that declares the mapped physical column required.
    projected_columns[0].type = std::make_shared<DataTypeInt32>();
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns =
                                            std::vector<GlobalIndex> {GlobalIndex(0)},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    // Keep footer COUNT disabled so the normal scan observes every value and enforces the required
    // table contract from the actual null map. This batch contains no NULL and therefore
    // materializes successfully instead of returning the injected footer count of 3.
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(block.rows(), 2);
    EXPECT_FALSE(fake_state->last_aggregate_request.has_value());
}

TEST(NativeTableReaderTest, PushDownCountFallsBackForCastMapping) {
    const auto nullable_int_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto nullable_bigint_type = make_nullable(std::make_shared<DataTypeInt64>());
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", nullable_int_type));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", nullable_bigint_type));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns =
                                            std::vector<GlobalIndex> {GlobalIndex(0)},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(block.rows(), 2);
    EXPECT_TRUE(block.get_by_position(0).type->equals(*nullable_bigint_type));
    // INT->BIGINT is a non-trivial mapping, so COUNT must not skip the cast/materialization path.
    EXPECT_FALSE(fake_state->last_aggregate_request.has_value());
}

TEST(NativeTableReaderTest, PushDownCountStopConvertsAggregateEndOfFileToEos) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    auto io_ctx = std::make_shared<io::IOContext>();

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->aggregate_count = 3;
    fake_state->io_ctx = io_ctx;
    fake_state->stop_during_aggregate = true;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = io_ctx,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(block.rows(), 0);
    // The legacy stop path leaves cleanup to the scanner's explicit close phase.
    EXPECT_EQ(fake_state->close_count, 0);
    ASSERT_TRUE(reader.close().ok());
    EXPECT_EQ(fake_state->close_count, 1);
}

TEST(NativeTableReaderTest, NormalizesPhysicalDataLocationAndPreservesLogicalIdentity) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RuntimeProfile profile("physical_data_location");
    TFileScanRangeParams params;
    params.__set_file_type(TFileType::FILE_HDFS);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({.projected_columns = {},
                             .conjuncts = {},
                             .format = FileFormat::AVRO,
                             .scan_params = &params,
                             .io_ctx = std::make_shared<io::IOContext>(),
                             .runtime_state = &state,
                             .scanner_profile = &profile})
                        .ok());
    SplitReadOptions split;
    split.current_split_format = FileFormat::AVRO;
    split.current_range.__set_path("viewfs:/warehouse/data.avro");
    split.current_range.__set_file_type(TFileType::FILE_HDFS);
    split.current_range.__set_fs_name("viewfs://");
    split.current_range.__set_file_size(512);
    split.current_range.__set_start_offset(37);
    split.current_range.__set_size(64);
    ASSERT_TRUE(reader.prepare_split(split).ok());
    const auto& physical = *reader._current_task->data_file;
    EXPECT_EQ(physical.path, "viewfs:///warehouse/data.avro");
    EXPECT_EQ(physical.fs_name, "viewfs:///");
    EXPECT_EQ(physical.range_start_offset, 37);
    EXPECT_EQ(physical.range_size, 64);
    EXPECT_EQ(physical.file_size, 512);
    // Iceberg delete matching and the _file virtual column use the unmodified metadata identity.
    ASSERT_TRUE(reader._current_task->data_file != nullptr);
    EXPECT_EQ(reader._current_task->data_file->path, "viewfs:///warehouse/data.avro");
    EXPECT_EQ(reader._current_file_range_desc.path, "viewfs:/warehouse/data.avro");
    EXPECT_EQ(split.current_range.path, "viewfs:/warehouse/data.avro");
    EXPECT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, DebugStringCoversReaderStateAndEnumNames) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    file_schema.push_back(make_file_column(1, "value", std::make_shared<DataTypeString>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "value", std::make_shared<DataTypeString>()));
    projected_columns[0].name_mapping = {"legacy_id"};
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->eof_with_first_batch = false;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = std::make_shared<io::IOContext>(),
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.partition_values.emplace("dt", Field::create_field<TYPE_STRING>("2026-06-29"));
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.current_range.__set_file_size(64);
    split_options.current_range.__set_start_offset(7);
    split_options.current_range.__set_size(11);
    split_options.current_range.__set_modification_time(13);
    split_options.current_range.__set_fs_name("local-fs");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto debug = reader.debug_string();
    EXPECT_NE(debug.find("format=PARQUET"), std::string::npos);
    EXPECT_NE(debug.find("push_down_agg_type=COUNT"), std::string::npos);
    EXPECT_NE(debug.find("current_file=FileDescription{path=fake-table-reader-input"),
              std::string::npos);
    EXPECT_NE(debug.find("partition_values={dt}"), std::string::npos);
    EXPECT_NE(debug.find("table_filters=[TableFilter{conjunct=VExprContext"), std::string::npos);
    EXPECT_NE(debug.find("ColumnDefinition{name=id"), std::string::npos);
    EXPECT_NE(debug.find("name_mapping=[legacy_id]"), std::string::npos);
    EXPECT_NE(debug.find("ColumnMapping{global_index=0"), std::string::npos);
    EXPECT_NE(debug.find("FileBlockColumn{file_column_id=0"), std::string::npos);
    ASSERT_TRUE(reader.close().ok());

    const std::vector<FileFormat> formats {FileFormat::ORC,  FileFormat::CSV, FileFormat::JSON,
                                           FileFormat::TEXT, FileFormat::JNI, FileFormat::ARROW};
    const std::vector<std::string> format_names {"ORC", "CSV", "JSON", "TEXT", "JNI", "ARROW"};
    for (size_t idx = 0; idx < formats.size(); ++idx) {
        NativeTableReader enum_reader;
        ASSERT_TRUE(enum_reader
                            .init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = formats[idx],
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                            .ok());
        EXPECT_NE(enum_reader.debug_string().find("format=" + format_names[idx]),
                  std::string::npos);
    }

    const std::vector<TPushAggOp::type> agg_ops {TPushAggOp::type::NONE, TPushAggOp::type::MINMAX,
                                                 TPushAggOp::type::MIX,
                                                 TPushAggOp::type::COUNT_ON_INDEX};
    const std::vector<std::string> agg_names {"NONE", "MINMAX", "MIX", "COUNT_ON_INDEX"};
    for (size_t idx = 0; idx < agg_ops.size(); ++idx) {
        NativeTableReader enum_reader;
        ASSERT_TRUE(enum_reader
                            .init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = agg_ops[idx],
                            })
                            .ok());
        EXPECT_NE(enum_reader.debug_string().find("push_down_agg_type=" + agg_names[idx]),
                  std::string::npos);
    }
}

TEST(NativeTableReaderTest, AnnotateProjectedColumnUsesCurrentHistorySchemaForNestedTypes) {
    TFileScanRangeParams scan_params;
    scan_params.__set_current_schema_id(200);

    auto profile_field = external_struct_field(
            "profile", 20,
            {external_array_field("old_scores", 21, external_schema_field("old_score", 22),
                                  {"scores"}),
             external_map_field("old_props", 23, external_schema_field("old_key", 24),
                                external_schema_field("old_value", 25), {"props"})},
            {"user_profile"});
    scan_params.__set_history_schema_info(
            {external_schema(100, {external_schema_field("ignored_profile", 10)}),
             external_schema(200, {profile_field})});

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    auto scores_type = std::make_shared<DataTypeArray>(int_type);
    auto props_type = std::make_shared<DataTypeMap>(string_type, string_type);
    auto profile_type = std::make_shared<DataTypeStruct>(DataTypes {scores_type, props_type},
                                                         Strings {"scores", "props"});

    ColumnDefinition profile_column = make_table_column(-1, "user_profile", profile_type);
    ProjectedColumnBuildContext context;
    context.scan_params = &scan_params;
    TFileScanSlotInfo slot_info;
    NativeTableReader reader;
    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &profile_column).ok());

    EXPECT_EQ(profile_column.get_identifier_field_id(), 20);
    EXPECT_EQ(profile_column.name_mapping, std::vector<std::string>({"user_profile"}));
    ASSERT_TRUE(context.schema_column.has_value());
    ASSERT_EQ(context.schema_column->children.size(), 2);
    EXPECT_EQ(context.schema_column->children[0].name, "old_scores");
    EXPECT_EQ(context.schema_column->children[0].get_identifier_field_id(), 21);
    ASSERT_EQ(context.schema_column->children[0].children.size(), 1);
    EXPECT_EQ(context.schema_column->children[0].children[0].name, "element");
    EXPECT_EQ(context.schema_column->children[0].children[0].get_identifier_field_id(), 22);
    ASSERT_EQ(context.schema_column->children[1].children.size(), 2);
    EXPECT_EQ(context.schema_column->children[1].name, "old_props");
    EXPECT_EQ(context.schema_column->children[1].children[0].name, "key");
    EXPECT_EQ(context.schema_column->children[1].children[0].get_identifier_field_id(), 24);
    EXPECT_EQ(context.schema_column->children[1].children[1].name, "value");
    EXPECT_EQ(context.schema_column->children[1].children[1].get_identifier_field_id(), 25);
}

TEST(NativeTableReaderTest, NestedCurrentNameWinsBeforeHistoricalAliasForComplexTypes) {
    auto profile_field = external_struct_field(
            "profile", 20,
            {external_array_field("renamed_payload", 21, external_schema_field("element", 22),
                                  {"payload"}),
             external_map_field("payload", 23, external_schema_field("key", 24),
                                external_schema_field("value", 25))});
    TFileScanRangeParams scan_params;
    scan_params.__set_iceberg_scan_semantics_version(ICEBERG_SCAN_SEMANTICS_VERSION_1);
    scan_params.__set_current_schema_id(200);
    scan_params.__set_history_schema_info({external_schema(200, {profile_field})});

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    auto payload_type = std::make_shared<DataTypeMap>(string_type, string_type);
    auto renamed_payload_type = std::make_shared<DataTypeArray>(int_type);
    auto profile_type = std::make_shared<DataTypeStruct>(
            DataTypes {payload_type, renamed_payload_type}, Strings {"payload", "renamed_payload"});
    ColumnDefinition profile_column = make_table_column(-1, "profile", profile_type);
    ProjectedColumnBuildContext context {.scan_params = &scan_params};
    TFileScanSlotInfo slot_info;
    NativeTableReader reader;

    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &profile_column).ok());

    ASSERT_TRUE(context.schema_column.has_value());
    ASSERT_EQ(context.schema_column->children.size(), 2);
    EXPECT_EQ(remove_nullable(context.schema_column->children[0].type)->get_primitive_type(),
              TYPE_ARRAY);
    ASSERT_EQ(context.schema_column->children[0].children.size(), 1);
    EXPECT_EQ(remove_nullable(context.schema_column->children[1].type)->get_primitive_type(),
              TYPE_MAP);
    ASSERT_EQ(context.schema_column->children[1].children.size(), 2);
}

TEST(NativeTableReaderTest, SchemaEvolutionRestoresSpatialIdentityWithoutProjection) {
    const DataTypes types {
            std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY),
            std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY, "EPSG:3857"),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "EPSG:4326", "karney")};
    for (const auto& type : types) {
        const auto& spatial = assert_cast<const DataTypeSpatial&>(*type);
        TColumnType carrier;
        carrier.__set_type(spatial.get_primitive_type() == TYPE_GEOMETRY
                                   ? TPrimitiveType::GEOMETRY
                                   : TPrimitiveType::GEOGRAPHY);
        carrier.__set_spatial_crs(spatial.crs());
        if (spatial.get_primitive_type() == TYPE_GEOGRAPHY) {
            carrier.__set_spatial_algorithm(spatial.algorithm());
        }
        for (bool nullable : {false, true}) {
            SCOPED_TRACE(type->get_name());
            auto field = external_schema_field("shape", 1);
            field.field_ptr->__set_type(carrier);
            field.field_ptr->__set_is_optional(nullable);
            TFileScanRangeParams params;
            params.__set_iceberg_scan_semantics_version(ICEBERG_SCAN_SEMANTICS_VERSION_2);
            params.__set_current_schema_id(100);
            params.__set_history_schema_info({external_schema(100, {field})});
            NativeTableReader reader;
            reader._scan_params = &params;
            DataTypePtr fallback = std::make_shared<DataTypeVarbinary>();
            if (nullable) {
                fallback = make_nullable(fallback);
            }
            const auto resolved = reader._find_table_column_by_field_id(1, fallback, true);
            ASSERT_TRUE(resolved.has_value());
            EXPECT_EQ(resolved->type->is_nullable(), nullable);
            EXPECT_TRUE(remove_nullable(resolved->type)->equals(*type));
            EXPECT_EQ(resolved->is_optional, nullable);
        }
    }
}

TEST(NativeTableReaderTest, SchemaEvolutionKeepsResolvedSpatialIdentity) {
    const DataTypes types {
            std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY),
            std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY, "EPSG:3857"),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "EPSG:4326", "karney")};
    TColumnType carrier;
    carrier.__set_type(TPrimitiveType::STRING);
    NativeTableReader reader;
    TFileScanSlotInfo slot_info;
    for (const auto& spatial : types) {
        for (bool nullable : {false, true}) {
            const DataTypePtr resolved = nullable ? make_nullable(spatial) : spatial;
            SCOPED_TRACE(resolved->get_name());
            auto field = external_schema_field("shape", 1);
            field.field_ptr->__set_type(carrier);
            field.field_ptr->__set_is_optional(nullable);
            TFileScanRangeParams scan_params;
            scan_params.__set_iceberg_scan_semantics_version(ICEBERG_SCAN_SEMANTICS_VERSION_2);
            scan_params.__set_current_schema_id(100);
            scan_params.__set_history_schema_info({external_schema(100, {field})});
            ColumnDefinition column {.identifier = {}, .name = "shape", .type = resolved};
            ProjectedColumnBuildContext context {.scan_params = &scan_params};
            ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &column).ok());
            ASSERT_TRUE(context.schema_column.has_value());
            EXPECT_EQ(context.schema_column->type, resolved);
            EXPECT_EQ(context.schema_column->is_optional, nullable);

            // Each recursive leaf has the same STRING placeholder, including a MAP's
            // spatial value beside an ordinary key. Preserve all parameterized types.
            auto element = external_schema_field("element", 6);
            element.field_ptr->__set_type(carrier);
            element.field_ptr->__set_is_optional(nullable);
            auto value = external_schema_field("value", 7);
            value.field_ptr->__set_type(carrier);
            value.field_ptr->__set_is_optional(nullable);
            auto nested_field = external_struct_field(
                    "payload", 2,
                    {external_array_field("items", 3, element),
                     external_map_field("props", 4, external_schema_field("key", 5), value)});
            const auto array = std::make_shared<DataTypeArray>(resolved);
            const auto map =
                    std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(), resolved);
            const auto nested = std::make_shared<DataTypeStruct>(DataTypes {array, map},
                                                                 Strings {"items", "props"});
            scan_params.__set_history_schema_info({external_schema(100, {nested_field})});
            ColumnDefinition payload {.identifier = {}, .name = "payload", .type = nested};
            ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &payload).ok());
            ASSERT_TRUE(context.schema_column.has_value());
            ASSERT_EQ(context.schema_column->children.size(), 2);
            ASSERT_EQ(context.schema_column->children[0].children.size(), 1);
            ASSERT_EQ(context.schema_column->children[1].children.size(), 2);
            // Array elements use their canonical nullable type independently of Iceberg optionality.
            EXPECT_EQ(context.schema_column->children[0].children[0].type,
                      array->get_nested_type());
            EXPECT_EQ(context.schema_column->children[0].children[0].is_optional, nullable);
            EXPECT_EQ(context.schema_column->children[1].children[1].type, resolved);
            EXPECT_EQ(context.schema_column->children[1].children[1].is_optional, nullable);
            EXPECT_TRUE(context.schema_column->children[1].children[0].type->equals(
                    *map->get_key_type()));
        }
    }
}

TEST(NativeTableReaderTest, AnnotateProjectedColumnPrefersCurrentNameOverHistoricalAlias) {
    auto renamed_field = external_schema_field("renamed_b", 1, {"b"});
    renamed_field.field_ptr->__set_name_mapping_is_authoritative(true);
    auto current_field = external_schema_field("b", 2);
    current_field.field_ptr->__set_name_mapping({});
    current_field.field_ptr->__set_name_mapping_is_authoritative(true);

    TFileScanRangeParams scan_params;
    scan_params.__set_iceberg_scan_semantics_version(ICEBERG_SCAN_SEMANTICS_VERSION_1);
    scan_params.__set_current_schema_id(100);
    scan_params.__set_history_schema_info({external_schema(100, {renamed_field, current_field})});

    ColumnDefinition projected = make_table_column(-1, "b", std::make_shared<DataTypeInt32>());
    ProjectedColumnBuildContext context {.scan_params = &scan_params};
    TFileScanSlotInfo slot_info;
    NativeTableReader reader;
    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &projected).ok());

    EXPECT_EQ(projected.get_identifier_field_id(), 2);
    ASSERT_TRUE(projected.has_name_mapping);
    EXPECT_TRUE(projected.name_mapping.empty());
}

TEST(NativeTableReaderTest, LegacyPlanRetainsOrderedCurrentNameAndAliasLookup) {
    auto renamed_field = external_schema_field("renamed_b", 1, {"b"});
    renamed_field.field_ptr->__set_name_mapping_is_authoritative(true);
    auto current_field = external_schema_field("b", 2);
    current_field.field_ptr->__set_name_mapping({});
    current_field.field_ptr->__set_name_mapping_is_authoritative(true);

    TFileScanRangeParams old_fe_scan_params;
    old_fe_scan_params.__set_current_schema_id(100);
    old_fe_scan_params.__set_history_schema_info(
            {external_schema(100, {renamed_field, current_field})});

    ColumnDefinition projected = make_table_column(-1, "b", std::make_shared<DataTypeInt32>());
    ProjectedColumnBuildContext context {.scan_params = &old_fe_scan_params};
    TFileScanSlotInfo slot_info;
    NativeTableReader reader;
    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &projected).ok());

    EXPECT_EQ(projected.get_identifier_field_id(), 1);
    ASSERT_TRUE(projected.has_name_mapping);
    EXPECT_EQ(projected.name_mapping, std::vector<std::string>({"b"}));
}

TEST(NativeTableReaderTest, IcebergInitialDefaultMetadataOverridesGenericBinaryDefaultExpr) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_top_level_binary_initial_default_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);
    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 7, "unused");

    auto binary_field = external_schema_field("added_binary", 2);
    binary_field.field_ptr->__set_initial_default_value("Ej5FZ+ibEtOkVkJmFBdAAA==");
    binary_field.field_ptr->__set_initial_default_value_is_base64(true);
    TFileScanRangeParams scan_params;
    scan_params.__set_iceberg_scan_semantics_version(ICEBERG_SCAN_SEMANTICS_VERSION_2);
    scan_params.__set_current_schema_id(1);
    scan_params.__set_history_schema_info({external_schema(1, {binary_field})});

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto varbinary_type = std::make_shared<DataTypeVarbinary>(16);
    auto id_column = make_table_column(-1, "id", int_type);
    auto binary_column = make_table_column(-1, "added_binary", varbinary_type);
    binary_column.default_expr = VExprContext::create_shared(VLiteral::create_shared(
            binary_column.type,
            Field::create_field<TYPE_VARBINARY>(StringView("Ej5FZ+ibEtOkVkJmFBdAAA=="))));
    ProjectedColumnBuildContext context {.scan_params = &scan_params};
    TFileScanSlotInfo slot_info;
    iceberg::IcebergTableReader annotation_reader;
    ASSERT_TRUE(
            annotation_reader.annotate_projected_column(slot_info, &context, &binary_column).ok());
    ASSERT_TRUE(binary_column.initial_default_value.has_value());
    ASSERT_TRUE(binary_column.initial_default_value_is_base64);

    std::vector<ColumnDefinition> projected_columns = {id_column, binary_column};
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({.projected_columns = projected_columns,
                             .conjuncts = {},
                             .format = FileFormat::PARQUET,
                             .scan_params = &scan_params,
                             .io_ctx = nullptr,
                             .runtime_state = &state,
                             .scanner_profile = nullptr})
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(block.get_by_position(1).column->get_data_at(0).to_string(),
              std::string("\x12\x3e\x45\x67\xe8\x9b\x12\xd3\xa4\x56\x42\x66\x14\x17\x40\x00", 16));

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, IcebergLegacyPlanKeepsGenericBinaryDefaultExpr) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_legacy_binary_default_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);
    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 7, "unused");

    auto binary_field = external_schema_field("added_binary", 2);
    binary_field.field_ptr->__set_initial_default_value("Ej5FZ+ibEtOkVkJmFBdAAA==");
    binary_field.field_ptr->__set_initial_default_value_is_base64(true);
    TFileScanRangeParams old_fe_scan_params;
    old_fe_scan_params.__set_current_schema_id(1);
    old_fe_scan_params.__set_history_schema_info({external_schema(1, {binary_field})});

    const auto varbinary_type = std::make_shared<DataTypeVarbinary>(16);
    auto binary_column = make_table_column(-1, "added_binary", varbinary_type);
    binary_column.default_expr = VExprContext::create_shared(VLiteral::create_shared(
            binary_column.type,
            Field::create_field<TYPE_VARBINARY>(StringView("Ej5FZ+ibEtOkVkJmFBdAAA=="))));
    ProjectedColumnBuildContext context {.scan_params = &old_fe_scan_params};
    TFileScanSlotInfo slot_info;
    NativeTableReader reader;
    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &binary_column).ok());

    EXPECT_FALSE(binary_column.initial_default_value.has_value());
    ASSERT_TRUE(context.schema_column.has_value());
    EXPECT_FALSE(context.schema_column->initial_default_value.has_value());

    auto nested_child = external_schema_field("added_binary", 2);
    nested_child.field_ptr->__set_initial_default_value("Ej5FZ+ibEtOkVkJmFBdAAA==");
    nested_child.field_ptr->__set_initial_default_value_is_base64(true);
    auto nested_field = external_struct_field("s", 10, {nested_child});
    TFileScanRangeParams old_fe_nested_params;
    old_fe_nested_params.__set_current_schema_id(1);
    old_fe_nested_params.__set_history_schema_info({external_schema(1, {nested_field})});
    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {varbinary_type}, Strings {"added_binary"});
    auto struct_column = make_table_column(-1, "s", struct_type);
    ProjectedColumnBuildContext nested_context {.scan_params = &old_fe_nested_params};
    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &nested_context, &struct_column).ok());
    ASSERT_TRUE(nested_context.schema_column.has_value());
    ASSERT_EQ(nested_context.schema_column->children.size(), 1);
    EXPECT_FALSE(nested_context.schema_column->children[0].initial_default_value.has_value());

    auto id_column = make_table_column(-1, "id", std::make_shared<DataTypeInt32>());
    std::vector<ColumnDefinition> projected_columns = {id_column, binary_column};
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    NativeTableReader data_reader;
    ASSERT_TRUE(data_reader
                        .init({.projected_columns = projected_columns,
                               .conjuncts = {},
                               .format = FileFormat::PARQUET,
                               .scan_params = &old_fe_scan_params,
                               .io_ctx = nullptr,
                               .runtime_state = &state,
                               .scanner_profile = nullptr})
                        .ok());
    ASSERT_TRUE(data_reader.prepare_split(build_split_options(file_path)).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(data_reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(block.get_by_position(1).column->get_data_at(0).to_string(),
              "Ej5FZ+ibEtOkVkJmFBdAAA==");
    ASSERT_TRUE(data_reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ExplicitEmptyNameMappingDoesNotMatchCurrentFileName) {
    auto unmapped_field = external_schema_field("b", 2);
    unmapped_field.field_ptr->__set_name_mapping({});
    unmapped_field.field_ptr->__set_name_mapping_is_authoritative(true);
    TFileScanRangeParams scan_params;
    scan_params.__set_current_schema_id(1);
    scan_params.__set_history_schema_info({external_schema(1, {unmapped_field})});

    const auto int_type = std::make_shared<DataTypeInt32>();
    ColumnDefinition table_column = make_table_column(-1, "b", int_type);
    ProjectedColumnBuildContext context;
    context.scan_params = &scan_params;
    TFileScanSlotInfo slot_info;
    NativeTableReader reader;
    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &table_column).ok());
    ASSERT_TRUE(table_column.has_name_mapping);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(
            mapper.create_mapping({table_column}, {}, {make_file_column(0, "b", int_type)}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    EXPECT_FALSE(mapper.mappings()[0].file_local_id.has_value());
}

TEST(NativeTableReaderTest, LegacyFeEmptyNameMappingStillMatchesCurrentFileName) {
    auto legacy_field = external_schema_field("b", 2);
    legacy_field.field_ptr->__set_name_mapping({});
    TFileScanRangeParams scan_params;
    scan_params.__set_current_schema_id(1);
    scan_params.__set_history_schema_info({external_schema(1, {legacy_field})});

    const auto int_type = std::make_shared<DataTypeInt32>();
    ColumnDefinition table_column = make_table_column(-1, "b", int_type);
    ProjectedColumnBuildContext context;
    context.scan_params = &scan_params;
    TFileScanSlotInfo slot_info;
    NativeTableReader reader;
    ASSERT_TRUE(reader.annotate_projected_column(slot_info, &context, &table_column).ok());
    ASSERT_FALSE(table_column.has_name_mapping);

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(
            mapper.create_mapping({table_column}, {}, {make_file_column(0, "b", int_type)}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    ASSERT_TRUE(mapper.mappings()[0].file_local_id.has_value());
    EXPECT_EQ(*mapper.mappings()[0].file_local_id, 0);
}

TEST(NativeTableReaderTest, ComplexRematerializeCastsScalarChildToTableType) {
    const auto string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    const auto file_struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {nullable_string_type, string_type}, Strings {"country", "city"}));
    auto file_struct_column = make_file_column(2, "struct_column", file_struct_type);
    file_struct_column.children = {make_file_column(0, "country", nullable_string_type),
                                   make_file_column(1, "city", string_type)};
    std::vector<ColumnDefinition> file_schema = {file_struct_column};

    const auto table_struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {nullable_string_type, nullable_string_type}, Strings {"country", "city"}));
    auto country_child = make_table_column(0, "country", nullable_string_type);
    auto city_child = make_table_column(1, "city", nullable_string_type);
    auto table_struct_column = make_table_column(2, "struct_column", table_struct_type);
    table_struct_column.children = {country_child, city_child};
    std::vector<ColumnDefinition> projected_columns = {table_struct_column};
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(eos);
    ASSERT_TRUE(block.check_type_and_column().ok()) << block.dump_structure();

    const auto& result_nullable =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    const auto& struct_result =
            assert_cast<const ColumnStruct&>(result_nullable.get_nested_column());
    ASSERT_EQ(struct_result.get_columns().size(), 2);
    const auto& country_column = assert_cast<const ColumnNullable&>(struct_result.get_column(0));
    const auto& city_column = assert_cast<const ColumnNullable&>(struct_result.get_column(1));
    const auto& country_values =
            assert_cast<const ColumnString&>(country_column.get_nested_column());
    const auto& city_values = assert_cast<const ColumnString&>(city_column.get_nested_column());
    ASSERT_EQ(city_column.size(), 2);
    EXPECT_FALSE(city_column.is_null_at(0));
    EXPECT_FALSE(city_column.is_null_at(1));
    EXPECT_EQ(country_values.get_data_at(0).to_string(), "USA");
    EXPECT_EQ(country_values.get_data_at(1).to_string(), "UK");
    EXPECT_EQ(city_values.get_data_at(0).to_string(), "New York");
    EXPECT_EQ(city_values.get_data_at(1).to_string(), "London");
}

TEST(NativeTableReaderTest, ComplexRematerializeCastsNonNullableScalarChildWithNullableFileType) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto nullable_bigint_type = make_nullable(bigint_type);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto column = ColumnInt32::create();
    column->insert_value(10);
    column->insert_value(20);
    ColumnPtr result_column = std::move(column);
    const auto status = reader._cast_column_to_type(&result_column, nullable_int_type,
                                                    nullable_bigint_type, "struct_column.a");
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto& result_nullable = assert_cast<const ColumnNullable&>(*result_column);
    const auto& child_values = assert_cast<const ColumnInt64&>(result_nullable.get_nested_column());
    ASSERT_EQ(result_nullable.size(), 2);
    EXPECT_FALSE(result_nullable.is_null_at(0));
    EXPECT_FALSE(result_nullable.is_null_at(1));
    EXPECT_EQ(child_values.get_element(0), 10);
    EXPECT_EQ(child_values.get_element(1), 20);
}

TEST(NativeTableReaderTest, ScalarCastUsesRuntimeNullableDateTimeColumnShape) {
    const auto file_type = std::make_shared<DataTypeDateTimeV2>(6);
    const auto table_type = make_nullable(file_type);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto nested = file_type->create_column();
    nested->insert_default();
    auto null_map = ColumnUInt8::create(1, 0);
    Block block;
    block.insert({ColumnNullable::create(std::move(nested), std::move(null_map)),
                  make_nullable(file_type), "event_time"});

    auto cast_expr = Cast::create_shared(table_type);
    cast_expr->add_child(VSlotRef::create_shared(0, 0, -1, file_type, "event_time"));
    ColumnMapping mapping;
    mapping.global_index = GlobalIndex(0);
    mapping.table_column_name = "event_time";
    mapping.file_local_id = 0;
    mapping.file_column_name = "event_time";
    mapping.file_type = file_type;
    mapping.table_type = table_type;
    mapping.projection = VExprContext::create_shared(std::move(cast_expr));
    mapping.is_trivial = false;
    RowDescriptor row_desc;
    ASSERT_TRUE(mapping.projection->prepare(&state, row_desc).ok());
    ASSERT_TRUE(mapping.projection->open(&state).ok());

    ColumnPtr result;
    const auto status = reader._materialize_mapping_column(mapping, &block, 1, &result);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(result.get(), nullptr);
    EXPECT_TRUE(result->is_nullable());
    EXPECT_EQ(result->size(), 1);
}

TEST(NativeTableReaderTest, ScalarCastHandlesNullableRuntimeColumnForRequiredDateTime) {
    const auto table_type = std::make_shared<DataTypeDateTimeV2>(6);
    const auto file_type = table_type;
    const auto runtime_type = make_nullable(file_type);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto nested = table_type->create_column();
    nested->insert_default();
    auto null_map = ColumnUInt8::create(1, 0);
    Block block;
    block.insert({ColumnNullable::create(std::move(nested), std::move(null_map)), runtime_type,
                  "event_time"});

    auto cast_expr = Cast::create_shared(table_type);
    cast_expr->add_child(VSlotRef::create_shared(0, 0, -1, file_type, "event_time"));
    ColumnMapping mapping;
    mapping.global_index = GlobalIndex(0);
    mapping.table_column_name = "event_time";
    mapping.file_local_id = 0;
    mapping.file_column_name = "event_time";
    mapping.file_type = file_type;
    mapping.table_type = table_type;
    mapping.projection = VExprContext::create_shared(std::move(cast_expr));
    mapping.is_trivial = false;
    RowDescriptor row_desc;
    ASSERT_TRUE(mapping.projection->prepare(&state, row_desc).ok());
    ASSERT_TRUE(mapping.projection->open(&state).ok());

    ColumnPtr result;
    const auto status = reader._materialize_mapping_column(mapping, &block, 1, &result);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(result.get(), nullptr);
    EXPECT_FALSE(result->is_nullable());
    EXPECT_EQ(result->size(), 1);
}

TEST(NativeTableReaderTest, ScalarCastPromotesRequiredTargetForNullableRuntimeColumn) {
    const auto file_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto table_type = std::make_shared<DataTypeInt64>();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto values = ColumnInt32::create();
    values->insert_value(10);
    values->insert_value(20);
    ColumnPtr result = ColumnNullable::create(std::move(values), ColumnUInt8::create(2, 0));
    const auto status =
            reader._cast_column_to_type(&result, file_type, table_type, "required_value");
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto& nullable_result = assert_cast<const ColumnNullable&>(*result);
    const auto& nested_result =
            assert_cast<const ColumnInt64&>(nullable_result.get_nested_column());
    EXPECT_EQ(nested_result.get_element(0), 10);
    EXPECT_EQ(nested_result.get_element(1), 20);
}

TEST(NativeTableReaderTest, ScalarProjectionMaterializesNullableFileColumnAsRequiredTableColumn) {
    const auto file_type = make_nullable(std::make_shared<DataTypeInt64>());
    const auto table_type = std::make_shared<DataTypeInt64>();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto values = ColumnInt64::create();
    values->insert_value(10);
    values->insert_value(20);
    Block block;
    block.insert({ColumnNullable::create(std::move(values), ColumnUInt8::create(2, 0)), file_type,
                  "required_value"});

    auto cast_expr = Cast::create_shared(table_type);
    cast_expr->add_child(VSlotRef::create_shared(0, 0, -1, file_type, "required_value"));
    ColumnMapping mapping;
    mapping.global_index = GlobalIndex(0);
    mapping.table_column_name = "required_value";
    mapping.file_local_id = 0;
    mapping.file_column_name = "required_value";
    mapping.file_type = file_type;
    mapping.table_type = table_type;
    mapping.projection = VExprContext::create_shared(std::move(cast_expr));
    mapping.is_trivial = false;
    RowDescriptor row_desc;
    ASSERT_TRUE(mapping.projection->prepare(&state, row_desc).ok());
    ASSERT_TRUE(mapping.projection->open(&state).ok());

    ColumnPtr result;
    const auto status = reader._materialize_mapping_column(mapping, &block, 2, &result);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(result.get(), nullptr);
    EXPECT_FALSE(result->is_nullable());
    const auto& required_result = assert_cast<const ColumnInt64&>(*result);
    EXPECT_EQ(required_result.get_element(0), 10);
    EXPECT_EQ(required_result.get_element(1), 20);
}

TEST(NativeTableReaderTest, ScalarProjectionRejectsNullInRequiredTableColumn) {
    const auto file_type = make_nullable(std::make_shared<DataTypeInt64>());
    const auto table_type = std::make_shared<DataTypeInt64>();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto values = ColumnInt64::create();
    values->insert_value(10);
    values->insert_value(20);
    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(1);
    Block block;
    block.insert({ColumnNullable::create(std::move(values), std::move(null_map)), file_type,
                  "required_value"});

    auto cast_expr = Cast::create_shared(table_type);
    cast_expr->add_child(VSlotRef::create_shared(0, 0, -1, file_type, "required_value"));
    ColumnMapping mapping;
    mapping.global_index = GlobalIndex(0);
    mapping.table_column_name = "required_value";
    mapping.file_local_id = 0;
    mapping.file_column_name = "required_value";
    mapping.file_type = file_type;
    mapping.table_type = table_type;
    mapping.projection = VExprContext::create_shared(std::move(cast_expr));
    mapping.is_trivial = false;
    RowDescriptor row_desc;
    ASSERT_TRUE(mapping.projection->prepare(&state, row_desc).ok());
    ASSERT_TRUE(mapping.projection->open(&state).ok());

    ColumnPtr result;
    const auto status = reader._materialize_mapping_column(mapping, &block, 2, &result);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find(
                      "Default expression produced NULL for non-nullable table column"),
              std::string::npos);
}

TEST(NativeTableReaderTest, CollectionParentMaskSkipsLargeArrayWhenNearerMaskCoversVisibleNull) {
    constexpr size_t visible_entries = 500000;
    const size_t entries = visible_entries + 1;
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"value"});
    const auto nullable_struct_type = make_nullable(struct_type);

    auto values = ColumnInt32::create(entries, 0);
    auto value_null_map = ColumnUInt8::create(entries, 0);
    value_null_map->get_data().back() = 1;
    MutableColumns struct_children;
    struct_children.push_back(ColumnNullable::create(std::move(values), std::move(value_null_map)));
    auto element_null_map = ColumnUInt8::create(entries, 0);
    element_null_map->get_data().back() = 1;
    ColumnPtr nullable_elements = ColumnNullable::create(
            ColumnStruct::create(std::move(struct_children)), std::move(element_null_map));
    NullMap parent_null_map {1, 0};
    ColumnArray::Offsets64 offsets {1, entries};

    EXPECT_FALSE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            &parent_null_map, nullable_elements, nullable_struct_type, 2, offsets));
}

TEST(NativeTableReaderTest, CollectionParentMaskSkipsLargeMapWhenNearerMaskCoversVisibleNull) {
    constexpr size_t visible_entries = 500000;
    const size_t entries = visible_entries + 1;
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"value"});
    const auto nullable_struct_type = make_nullable(struct_type);

    auto values = ColumnInt32::create(entries, 0);
    auto value_null_map = ColumnUInt8::create(entries, 0);
    value_null_map->get_data().back() = 1;
    MutableColumns struct_children;
    struct_children.push_back(ColumnNullable::create(std::move(values), std::move(value_null_map)));
    auto value_struct_null_map = ColumnUInt8::create(entries, 0);
    value_struct_null_map->get_data().back() = 1;
    ColumnPtr nullable_value_structs = ColumnNullable::create(
            ColumnStruct::create(std::move(struct_children)), std::move(value_struct_null_map));
    NullMap parent_null_map {1, 0};
    ColumnArray::Offsets64 offsets {1, entries};

    EXPECT_FALSE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            &parent_null_map, nullable_value_structs, nullable_struct_type, 2, offsets));
}

TEST(NativeTableReaderTest, CollectionParentMaskKeepsRequiredNullInHiddenEntry) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"value"});
    const auto nullable_struct_type = make_nullable(struct_type);

    auto values = ColumnInt32::create(2, 0);
    auto value_null_map = ColumnUInt8::create();
    value_null_map->get_data().assign({1, 1});
    MutableColumns struct_children;
    struct_children.push_back(ColumnNullable::create(std::move(values), std::move(value_null_map)));
    auto element_null_map = ColumnUInt8::create();
    element_null_map->get_data().assign({0, 1});
    ColumnPtr nullable_elements = ColumnNullable::create(
            ColumnStruct::create(std::move(struct_children)), std::move(element_null_map));
    NullMap parent_null_map {1, 0};
    ColumnArray::Offsets64 offsets {1, 2};

    EXPECT_TRUE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            &parent_null_map, nullable_elements, nullable_struct_type, 2, offsets));
}

TEST(NativeTableReaderTest, ReopenSplitAfterClose) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const std::vector<std::string> file_paths = {
            (test_dir / "split_1.parquet").string(),
            (test_dir / "split_2.parquet").string(),
            (test_dir / "split_3.parquet").string(),
    };
    write_parquet_file(file_paths[0], 1, "one");
    write_parquet_file(file_paths[1], 2, "two");
    write_parquet_file(file_paths[2], 3, "three");

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(1, "value", std::make_shared<DataTypeString>()));
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(1, 1, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    // Simulate the scanner lifecycle for three different splits:
    // init() once, then repeat prepare_split() -> get_block() -> close().
    // This verifies NativeTableReader::close() fully releases the previous low-level reader and task
    // state, so a later prepare_split() can open and read a new split on the same NativeTableReader.
    // The table-level conjunct is also rebuilt for each split. The projection order puts value
    // before id, so the pushed conjunct has to be rewritten to the ParquetReader file-local block
    // position every time a new split is opened.
    std::vector<int32_t> ids;
    std::vector<std::string> values;
    for (const auto& file_path : file_paths) {
        auto split_options = build_split_options(file_path);
        ASSERT_TRUE(reader.prepare_split(split_options).ok());

        Block block = build_table_block(projected_columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_FALSE(eos);

        const auto& value_column =
                assert_cast<const ColumnString&>(expect_not_null_table_column(block, 0));
        const auto& id_column =
                assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 1));
        ASSERT_EQ(id_column.size(), 1);
        ASSERT_EQ(value_column.size(), 1);
        ids.push_back(id_column.get_element(0));
        values.push_back(value_column.get_data_at(0).to_string());

        ASSERT_TRUE(reader.close().ok());
    }

    EXPECT_EQ(ids, std::vector<int32_t>({1, 2, 3}));
    EXPECT_EQ(values, std::vector<std::string>({"one", "two", "three"}));

    std::filesystem::remove_all(test_dir);
}

// Scenario: requests without file-local row conjuncts do not produce a row-level survivor bitmap,
// so NativeTableReader must not enable condition cache.
TEST(NativeTableReaderTest, ConditionCacheSkipsRequestWithoutFileLocalConjuncts) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .condition_cache_digest = 7,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(fake_state->condition_cache_ctx, nullptr);
    EXPECT_EQ(reader.condition_cache_hit_count(), 0);
    ASSERT_TRUE(reader.close().ok());
}

// A scanner predicate can localize to P AND Q in one schema and only Q after evolution.
// Both the localized subset and the scanner/session/RF seed must distinguish cached bitmaps.
TEST(NativeTableReaderTest, ConditionCacheSeparatesLocalizedPredicatesAndScannerSeeds) {
    ScopedConditionCacheForTest cache;
    std::vector<ColumnDefinition> schema {
            make_file_column(0, "id", std::make_shared<DataTypeInt32>())};
    std::vector<ColumnDefinition> columns {
            make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
    set_name_identifiers(&columns);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto scan = [&](bool include_p, uint64_t seed, bool expect_hit) {
        auto fake = std::make_shared<FakeFileReaderState>();
        fake->total_rows = ConditionCacheContext::GRANULE_SIZE;
        FakeTableReader reader(schema, fake);
        VExprContextSPtrs conjuncts;
        if (include_p) {
            conjuncts.push_back(prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 9)));
        }
        conjuncts.push_back(prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 0)));
        ASSERT_TRUE(reader.init({.projected_columns = columns,
                                 .conjuncts = std::move(conjuncts),
                                 .format = FileFormat::PARQUET,
                                 .scan_params = nullptr,
                                 .io_ctx = nullptr,
                                 .runtime_state = &state,
                                 .scanner_profile = nullptr,
                                 .condition_cache_digest = 7})
                            .ok());
        SplitReadOptions split;
        split.current_range.__set_path("localized-subset-input");
        split.condition_cache_digest = seed;
        ASSERT_TRUE(reader.prepare_split(split).ok());
        Block block = build_table_block(columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_NE(fake->last_request, nullptr);
        EXPECT_EQ(fake->last_request->conjuncts.size(), include_p ? 2 : 1);
        ASSERT_NE(fake->condition_cache_ctx, nullptr);
        EXPECT_EQ(fake->condition_cache_ctx->is_hit, expect_hit);
        EXPECT_EQ(reader.condition_cache_hit_count(), expect_hit ? 1 : 0);
        ASSERT_TRUE(reader.close().ok());
    };
    scan(true, 11, false);
    scan(true, 11, true);
    scan(false, 11, false);
    scan(false, 11, true);
    scan(false, 19, false);
    scan(false, 19, true);
}

TEST(NativeTableReaderTest, ConditionCacheHashesLocalPredicatesOnceAndRejectsZeroDigest) {
    ScopedConditionCacheForTest cache;
    std::vector<ColumnDefinition> schema {
            make_file_column(0, "id", std::make_shared<DataTypeInt32>())};
    std::vector<ColumnDefinition> columns {
            make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
    set_name_identifiers(&columns);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    for (uint64_t digest : {17, 0}) {
        size_t calls = 0;
        auto predicate = std::make_shared<RecordingDigestPredicate>(&calls, digest);
        predicate->add_child(table_int32_greater_than_expr(0, 0, 0));
        auto fake = std::make_shared<FakeFileReaderState>();
        fake->total_rows = ConditionCacheContext::GRANULE_SIZE;
        FakeTableReader reader(schema, fake);
        ASSERT_TRUE(reader.init({.projected_columns = columns,
                                 .conjuncts = {prepared_conjunct(&state, predicate)},
                                 .format = FileFormat::PARQUET,
                                 .scan_params = nullptr,
                                 .io_ctx = nullptr,
                                 .runtime_state = &state,
                                 .scanner_profile = nullptr,
                                 .condition_cache_digest = 7})
                            .ok());
        SplitReadOptions split;
        split.current_range.__set_path("localized-digest-input");
        split.condition_cache_digest = 11;
        ASSERT_TRUE(reader.prepare_split(split).ok());
        Block block = build_table_block(columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        // Reuse the admission digest instead of hashing a potentially large RF payload twice.
        EXPECT_EQ(calls, 1);
        EXPECT_EQ(fake->condition_cache_ctx != nullptr, digest != 0);
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST(NativeTableReaderTest, ConditionCacheSeparatesInt96TimezoneContracts) {
    ScopedConditionCacheForTest cache;
    std::vector<ColumnDefinition> file_schema {
            make_file_column(0, "id", std::make_shared<DataTypeInt32>())};
    std::vector<ColumnDefinition> projected_columns {
            make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
    set_name_identifiers(&projected_columns);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto scan = [&](TFileScanRangeParams params, bool expect_hit) {
        auto fake_state = std::make_shared<FakeFileReaderState>();
        FakeTableReader reader(file_schema, fake_state);
        ASSERT_TRUE(reader.init({
                                        .projected_columns = projected_columns,
                                        .conjuncts = {prepared_conjunct(
                                                &state, table_int32_greater_than_expr(0, 0, 0))},
                                        .format = FileFormat::PARQUET,
                                        .scan_params = &params,
                                        .io_ctx = nullptr,
                                        .runtime_state = &state,
                                        .scanner_profile = nullptr,
                                        .condition_cache_digest = 7,
                                })
                            .ok());
        SplitReadOptions split;
        split.current_range.__set_path("int96-contract-cache-input");
        split.condition_cache_digest = 11;
        ASSERT_TRUE(reader.prepare_split(split).ok());
        Block block = build_table_block(projected_columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_NE(fake_state->condition_cache_ctx, nullptr);
        EXPECT_EQ(expect_hit, fake_state->condition_cache_ctx->is_hit);
        ASSERT_TRUE(reader.close().ok());
    };
    TFileScanRangeParams params;
    scan(params, false);
    scan(params, true);
    // Same file, predicate and session seed, but a different INT96 interpretation must miss.
    params.__set_hive_parquet_time_zone("");
    scan(params, false);
    scan(params, true);
    params.__set_hive_parquet_time_zone("Asia/Shanghai");
    scan(params, false);
    scan(params, true);
    params.__set_hive_parquet_time_zone("UTC");
    scan(params, false);
    params.__isset.hive_parquet_time_zone = false;
    params.__set_parquet_timestamp_semantics_version(1);
    // An omitted timezone under version 1 is the same wall-clock contract as explicit empty.
    scan(params, true);
    params.__set_parquet_timestamp_semantics_version(0);
    scan(params, true);
}

TEST(NativeTableReaderTest, Int96ConditionCacheCannotHideRowsUnderAnotherTimezone) {
    ScopedConditionCacheForTest cache;
    TimezoneUtils::load_timezones_to_cache();
    const doris::test::ScopedTempDirectory scoped_path("table_reader_test");
    const auto path =
            (scoped_path.path() / "doris_int96_condition_cache_contract.parquet").string();
    const auto arrow_type = arrow::timestamp(arrow::TimeUnit::MICRO);
    arrow::TimestampBuilder builder(arrow_type, arrow::default_memory_pool());
    constexpr int64_t ROWS = ConditionCacheContext::GRANULE_SIZE;
    for (int64_t i = 0; i < ROWS; ++i) {
        ASSERT_TRUE(builder.Append(0).ok());
    }
    std::shared_ptr<arrow::Array> values;
    ASSERT_TRUE(builder.Finish(&values).ok());
    auto table = arrow::Table::Make(arrow::schema({arrow::field("ts", arrow_type)}), {values});
    auto output = arrow::io::FileOutputStream::Open(path);
    ASSERT_TRUE(output.ok());
    ::parquet::WriterProperties::Builder props;
    props.disable_statistics();
    ::parquet::ArrowWriterProperties::Builder arrow_props;
    // The regular compatibility flag can retain INT64 for microsecond timestamps.
    arrow_props.enable_force_write_int96_timestamps();
    ASSERT_TRUE(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, ROWS,
                                             props.build(), arrow_props.build())
                        .ok());
    ASSERT_TRUE((*output)->Close().ok());
    auto physical_reader = ::parquet::ParquetFileReader::OpenFile(path, false);
    ASSERT_EQ(::parquet::Type::INT96,
              physical_reader->metadata()->schema()->Column(0)->physical_type());
    physical_reader->Close();

    auto ts_type = make_nullable(std::make_shared<DataTypeDateTimeV2>(6));
    auto int_type = std::make_shared<DataTypeInt8>();
    auto hour_type = make_nullable(int_type);
    std::vector<ColumnDefinition> columns {make_table_column(0, "ts", ts_type)};
    set_name_identifiers(&columns);
    TQueryGlobals globals;
    globals.__set_time_zone("UTC");
    RuntimeState state {TQueryOptions(), globals};
    for (const auto& [zone, expected] : std::vector<std::pair<std::string, std::string>> {
                 {"", "1970-01-01 00:00:00.000000"},
                 {"Asia/Shanghai", "1970-01-01 08:00:00.000000"}}) {
        TFileScanRangeParams params;
        params.__set_hive_parquet_time_zone(zone);
        NativeTableReader reader;
        ASSERT_TRUE(reader.init({.projected_columns = columns,
                                 .conjuncts = {},
                                 .format = FileFormat::PARQUET,
                                 .scan_params = &params,
                                 .io_ctx = nullptr,
                                 .runtime_state = &state,
                                 .scanner_profile = nullptr})
                            .ok());
        ASSERT_TRUE(reader.prepare_split(build_split_options(path)).ok());
        Block block = build_table_block(columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_EQ(ROWS, block.rows());
        EXPECT_EQ(expected, ts_type->to_string(*block.get_by_position(0).column, 0));
        ASSERT_TRUE(reader.close().ok());
    }
    auto scan = [&](const std::string& zone, int64_t expected_rows, bool expected_hit) {
        SCOPED_TRACE(zone);
        auto hour = table_function_expr("hour", hour_type, {ts_type});
        hour->add_child(VSlotRef::create_shared(0, 0, -1, ts_type, "ts"));
        auto predicate = table_function_expr("gt", make_nullable(std::make_shared<DataTypeUInt8>()),
                                             {hour_type, int_type}, TExprNodeType::BINARY_PRED,
                                             TExprOpcode::GT);
        predicate->add_child(hour);
        predicate->add_child(
                VLiteral::create_shared(int_type, Field::create_field<TYPE_TINYINT>(4)));
        TFileScanRangeParams params;
        params.__set_hive_parquet_time_zone(zone);
        NativeTableReader reader;
        ASSERT_TRUE(reader.init({.projected_columns = columns,
                                 .conjuncts = {prepared_conjunct(&state, predicate)},
                                 .format = FileFormat::PARQUET,
                                 .scan_params = &params,
                                 .io_ctx = nullptr,
                                 .runtime_state = &state,
                                 .scanner_profile = nullptr,
                                 .condition_cache_digest = 101})
                            .ok());
        ASSERT_TRUE(reader.prepare_split(build_split_options(path)).ok());
        Block block = build_table_block(columns);
        bool eos = false;
        int64_t rows = 0;
        while (!eos) {
            auto status = reader.get_block(&block, &eos);
            ASSERT_TRUE(status.ok()) << status;
            rows += block.rows();
        }
        EXPECT_EQ(expected_rows, rows);
        EXPECT_EQ(expected_hit, reader.condition_cache_hit_count() > 0);
        ASSERT_TRUE(reader.close().ok());
    };
    // The first scan caches an all-false granule. Reusing it for UTC+8 would lose every row.
    scan("", 0, false);
    scan("", 0, true);
    scan("Asia/Shanghai", ROWS, false);
    scan("Asia/Shanghai", ROWS, true);
    std::filesystem::remove(path);
}

// Scenario: a standalone caller has only the initial digest for stable predicate P, while its
// current conjunct snapshot also contains an RF. Without an explicit split digest, NativeTableReader must
// not store P AND RF under P's stale key.
TEST(NativeTableReaderTest, ConditionCacheSkipsRuntimeFilterWithoutSplitDigest) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(
            reader.init({
                                .projected_columns = projected_columns,
                                .conjuncts = {prepared_conjunct(
                                        &state, runtime_filter_wrapper_expr(
                                                        table_int32_greater_than_expr(0, 0, 0)))},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                                .condition_cache_digest = 7,
                        })
                    .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(fake_state->condition_cache_ctx, nullptr);
    EXPECT_EQ(reader.condition_cache_hit_count(), 0);
    ASSERT_TRUE(reader.close().ok());
}

// Scenario: FileScannerV2 supplies a non-zero digest computed from the exact Ready RF payload in
// this split. The RF wrapper is no longer a reason to disable condition cache; a MISS context is
// created and can be published under that payload-specific key after EOF.
TEST(NativeTableReaderTest, ConditionCacheAllowsRuntimeFilterCoveredBySplitDigest) {
    ScopedConditionCacheForTest cache;
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->total_rows = ConditionCacheContext::GRANULE_SIZE;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(
            reader.init({
                                .projected_columns = projected_columns,
                                .conjuncts = {prepared_conjunct(
                                        &state, runtime_filter_wrapper_expr(
                                                        table_int32_greater_than_expr(0, 0, 0)))},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                                .condition_cache_digest = 7,
                        })
                    .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    split_options.condition_cache_digest = 11;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_NE(fake_state->condition_cache_ctx, nullptr);
    EXPECT_FALSE(fake_state->condition_cache_ctx->is_hit);

    segment_v2::ConditionCacheHandle handle;
    segment_v2::ConditionCache::ExternalCacheKey split_digest_key(
            "fake-table-reader-input", 0, -1, reader.TEST_condition_cache_key().digest, 0, -1,
            segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
    EXPECT_TRUE(cache.get()->lookup(split_digest_key, &handle));
    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, ConditionCacheChildrenMustMatchPruningParent) {
    const test::ScopedTempDirectory directory("condition_cache_parent");
    const auto path = (directory.path() / "input.parquet").string();
    constexpr int64_t rows = ConditionCacheContext::GRANULE_SIZE;
    std::vector<int32_t> ids(3 * rows, 2);
    std::fill_n(ids.begin() + rows, rows, 1);
    write_int_pair_parquet_file(path, ids, ids, std::vector<std::string>(ids.size(), "x"), rows);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    std::vector<ColumnDefinition> columns {
            make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
    set_name_identifiers(&columns);
    TFileScanRangeParams params;
    auto source = build_split_options(path);
    source.current_range.__set_modification_time(17);
    source.current_range.__set_start_offset(0);
    source.current_range.__set_size(source.current_range.file_size);
    source.condition_cache_source_range = std::pair<int64_t, int64_t>(0, source.current_range.size);
    auto open = [&](NativeTableReader& reader, SplitReadOptions options, bool with_rf) {
        VExprContextSPtrs predicates {
                prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 0))};
        if (with_rf) {
            predicates.push_back(prepared_conjunct(
                    &state, runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 1))));
        }
        options.all_runtime_filters_applied = with_rf;
        options.condition_cache_digest = with_rf ? 23 : 17;
        ASSERT_TRUE(reader.init({.projected_columns = columns,
                                 .conjuncts = std::move(predicates),
                                 .format = FileFormat::PARQUET,
                                 .scan_params = &params,
                                 .io_ctx = nullptr,
                                 .runtime_state = &state,
                                 .scanner_profile = nullptr,
                                 .condition_cache_digest = 17})
                            .ok());
        ASSERT_TRUE(reader.prepare_split(options).ok());
    };
    auto read = [&](SplitReadOptions options, bool with_rf, int64_t expected, bool hit) {
        NativeTableReader reader;
        ASSERT_NO_FATAL_FAILURE(open(reader, options, with_rf));
        bool eof = false;
        int64_t count = 0;
        while (!eof) {
            auto block = build_table_block(columns);
            auto status = reader.get_block(&block, &eof);
            ASSERT_TRUE(status.ok()) << status;
            count += block.rows();
        }
        EXPECT_EQ(count, expected);
        EXPECT_EQ(reader.condition_cache_hit_count(), hit ? 1 : 0);
        ASSERT_TRUE(reader.close().ok());
    };

    // P matches all three groups. P + RF removes the middle one before refinement.
    for (bool warm : {false, true}) {
        SCOPED_TRACE(warm);
        ScopedConditionCacheForTest cache;
        if (warm) read(source, true, 2 * rows, false);
        NativeTableReader parent;
        ASSERT_NO_FATAL_FAILURE(open(parent, source, true));
        FileScanSplit split;
        split.range = source.current_range;
        split.is_source_split = true;
        const auto plan = TEST_TRY(parent.build_physical_splits(split));
        ASSERT_TRUE(plan.has_value());
        const auto& children = *plan;
        EXPECT_EQ(parent.condition_cache_hit_count(), warm ? 1 : 0);
        ASSERT_EQ(children.size(), 2);
        ASSERT_EQ(children[0].format_split_id, 0);
        ASSERT_EQ(children[1].format_split_id, 2);
        ASSERT_TRUE(parent.close().ok());
        // Both workers still see P. Their agreement cannot prove the missing group is empty.
        for (const auto& child : children) {
            auto options = source;
            options.current_range = child.materialize_range();
            options.file_context = child.file_context;
            options.condition_cache_split_context = child.condition_cache_split_context;
            options.format_split_id = child.format_split_id;
            options.format_split_id_end = child.format_split_id_end;
            read(options, false, rows, false);
        }
        read(source, false, 3 * rows, false);
        read(source, false, 3 * rows, true);
    }
}

TEST(NativeTableReaderTest, ConditionCacheRefinedChildrenPublishOneSourceRangeEntry) {
    ScopedConditionCacheForTest cache;
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto predicate = prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 0));
    constexpr int64_t FILE_SIZE = 4096;
    constexpr int64_t MTIME = 17;
    constexpr uint64_t DIGEST = 23;
    segment_v2::ConditionCache::ExternalCacheKey source_key(
            "fake-table-reader-input", MTIME, FILE_SIZE, DIGEST, 0, FILE_SIZE,
            segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);

    auto init = [&](FakeTableReader& reader) {
        ASSERT_TRUE(reader.init({
                                        .projected_columns = projected_columns,
                                        .conjuncts = {predicate},
                                        .format = FileFormat::PARQUET,
                                        .scan_params = nullptr,
                                        .io_ctx = nullptr,
                                        .runtime_state = &state,
                                        .scanner_profile = nullptr,
                                        .condition_cache_digest = DIGEST,
                                })
                            .ok());
    };
    SplitReadOptions options;
    options.current_range.__set_path(source_key.path);
    options.current_range.__set_file_size(FILE_SIZE);
    options.current_range.__set_modification_time(MTIME);
    options.current_range.__set_start_offset(0);
    options.current_range.__set_size(FILE_SIZE);
    options.condition_cache_digest = DIGEST;
    options.condition_cache_source_range = std::pair<int64_t, int64_t>(0, FILE_SIZE);
    auto planning = std::make_shared<FakeFileReaderState>();
    planning->physical_split_count = 2;
    planning->total_rows = 2 * ConditionCacheContext::GRANULE_SIZE;
    FakeTableReader parent(file_schema, planning);
    ASSERT_NO_FATAL_FAILURE(init(parent));
    ASSERT_TRUE(parent.prepare_split(options).ok());
    FileScanSplit source;
    source.range = options.current_range;
    source.is_source_split = true;
    const auto plan = TEST_TRY(parent.build_physical_splits(source));
    ASSERT_TRUE(plan.has_value());
    const auto& children = *plan;
    ASSERT_EQ(children.size(), 2);
    source_key.digest = parent.TEST_condition_cache_key().digest;
    ASSERT_TRUE(parent.close().ok());

    for (int child = 0; child < 2; ++child) {
        auto fake_state = std::make_shared<FakeFileReaderState>();
        fake_state->total_rows = ConditionCacheContext::GRANULE_SIZE;
        fake_state->condition_cache_base_granule = child;
        fake_state->condition_cache_num_granules = 1;
        FakeTableReader reader(file_schema, fake_state);
        ASSERT_NO_FATAL_FAILURE(init(reader));
        options.current_range = children[child].materialize_range();
        options.condition_cache_split_context = children[child].condition_cache_split_context;
        ASSERT_TRUE(reader.prepare_split(options).ok());

        Block block = build_table_block(projected_columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        EXPECT_EQ(reader.TEST_condition_cache_key().encode(), source_key.encode());
        segment_v2::ConditionCacheHandle handle;
        EXPECT_EQ(cache.get()->lookup(source_key, &handle), child == 1);
        ASSERT_TRUE(reader.close().ok());
    }

    segment_v2::ConditionCacheHandle handle;
    ASSERT_TRUE(cache.get()->lookup(source_key, &handle));
    ASSERT_NE(handle.get_filter_result(), nullptr);
    EXPECT_EQ(*handle.get_filter_result(), std::vector<bool>({true, true}));
    EXPECT_EQ(handle.get_base_granule(), 0);
}

// The parent hashes the file-local predicate, whose slot identity can differ from the table
// slot. Build the expected key independently of the child readers under test.
void localize_fragment_key(const std::vector<ColumnDefinition>& columns,
                           const std::vector<ColumnDefinition>& schema,
                           const VExprContextSPtr& predicate,
                           segment_v2::ConditionCache::ExternalCacheKey* key) {
    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(columns, {}, schema).ok());
    TableFilter filter {.conjunct = predicate, .global_indices = {GlobalIndex(0)}};
    FileScanRequest request;
    ASSERT_TRUE(mapper.create_scan_request({filter}, columns, &request).ok());
    ASSERT_EQ(request.conjuncts.size(), 1);
    const auto localized = request.conjuncts.front()->get_digest(0xcbf29ce484222325ULL);
    ASSERT_NE(localized, 0);
    key->digest = HashUtil::xxHash64WithSeed(reinterpret_cast<const char*>(&localized),
                                             sizeof(localized), key->digest);
}

TEST(NativeTableReaderTest, ConditionCacheRefinedChildrenAssembleFragmentsOnceInAnyOrder) {
    constexpr int CHILDREN = 128;
    constexpr int64_t FILE_SIZE = CHILDREN * 100;
    constexpr uint64_t DIGEST = 23;
    for (int order = 0; order < 3; ++order) {
        ScopedConditionCacheForTest cache;
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        std::vector<ColumnDefinition> file_schema {
                make_file_column(0, "id", std::make_shared<DataTypeInt32>())};
        std::vector<ColumnDefinition> projected_columns {
                make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
        set_name_identifiers(&projected_columns);
        auto predicate = prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 0));
        segment_v2::ConditionCache::ExternalCacheKey key(
                "fragment-input", 17, FILE_SIZE, DIGEST, 0, FILE_SIZE,
                segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
        ASSERT_NO_FATAL_FAILURE(
                localize_fragment_key(projected_columns, file_schema, predicate, &key));
        auto context = std::make_shared<ConditionCacheSplitContext>(CHILDREN, key.encode());
        std::vector<const std::vector<bool>*> buffers;
        for (int completed = 0; completed < CHILDREN; ++completed) {
            // Growing prefixes, growing suffixes, and alternating extremes all need linear
            // assembly. Two neighboring children overlap in their boundary granule.
            int child = order == 0 ? completed : CHILDREN - completed - 1;
            if (order == 2) {
                child = completed % 2 == 0 ? completed / 2 : CHILDREN - 1 - completed / 2;
            }
            auto fake = std::make_shared<FakeFileReaderState>();
            fake->total_rows = 2 * ConditionCacheContext::GRANULE_SIZE;
            fake->condition_cache_base_granule = 10 + 2 * child;
            fake->condition_cache_num_granules = 3;
            FakeTableReader reader(file_schema, fake);
            ASSERT_TRUE(reader.init({
                                            .projected_columns = projected_columns,
                                            .conjuncts = {predicate},
                                            .format = FileFormat::PARQUET,
                                            .scan_params = nullptr,
                                            .io_ctx = nullptr,
                                            .runtime_state = &state,
                                            .scanner_profile = nullptr,
                                            .condition_cache_digest = DIGEST,
                                    })
                                .ok());
            SplitReadOptions options;
            options.current_range.__set_path("fragment-input");
            options.current_range.__set_file_size(FILE_SIZE);
            options.current_range.__set_modification_time(17);
            options.current_range.__set_start_offset(100 * child);
            options.current_range.__set_size(100);
            options.condition_cache_digest = DIGEST;
            options.condition_cache_source_range = std::pair<int64_t, int64_t>(0, FILE_SIZE);
            options.condition_cache_split_context = context;
            ASSERT_TRUE(reader.prepare_split(options).ok());
            Block block = build_table_block(projected_columns);
            bool eos = false;
            ASSERT_TRUE(reader.get_block(&block, &eos).ok());
            buffers.push_back(fake->condition_cache_ctx->filter_result.get());
            EXPECT_EQ(reader.TEST_condition_cache_key().encode(), key.encode());
            segment_v2::ConditionCacheHandle handle;
            EXPECT_EQ(cache.get()->lookup(key, &handle), completed == CHILDREN - 1);
            if (completed != CHILDREN - 1) {
                ASSERT_EQ(context->fragments.size(), completed + 1);
                // No completed bitmap is copied or rewritten while the source is incomplete.
                for (size_t index = 0; index < buffers.size(); ++index) {
                    EXPECT_EQ(context->fragments[index]->filter_result.get(), buffers[index]);
                    EXPECT_EQ(*context->fragments[index]->filter_result,
                              std::vector<bool>({true, false, false}));
                }
            }
            ASSERT_TRUE(reader.close().ok());
        }
        EXPECT_TRUE(context->fragments.empty());
        segment_v2::ConditionCacheHandle handle;
        ASSERT_TRUE(cache.get()->lookup(key, &handle));
        EXPECT_EQ(handle.get_base_granule(), 10);
        const auto& result = *handle.get_filter_result();
        ASSERT_EQ(result.size(), 2 * CHILDREN + 1);
        for (size_t index = 0; index < result.size(); ++index) {
            EXPECT_EQ(result[index], index < 2 * CHILDREN && index % 2 == 0);
        }
    }
}

TEST(NativeTableReaderTest, ConditionCacheRefinedChildrenRejectMismatchedOrIncompleteFragments) {
    for (int failure = 0; failure < 3; ++failure) {
        ScopedConditionCacheForTest cache;
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        std::vector<ColumnDefinition> schema {
                make_file_column(0, "id", std::make_shared<DataTypeInt32>())};
        std::vector<ColumnDefinition> columns {
                make_table_column(0, "id", std::make_shared<DataTypeInt32>())};
        set_name_identifiers(&columns);
        auto predicate = prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 0));
        constexpr uint64_t digest_seed = 23;
        segment_v2::ConditionCache::ExternalCacheKey parent_key(
                "incomplete-fragment-input", 0, -1, digest_seed, 0, 200,
                segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
        ASSERT_NO_FATAL_FAILURE(localize_fragment_key(columns, schema, predicate, &parent_key));
        auto context = std::make_shared<ConditionCacheSplitContext>(2, parent_key.encode());
        std::vector<segment_v2::ConditionCache::ExternalCacheKey> keys;
        for (int child = 0; child < 2; ++child) {
            auto fake = std::make_shared<FakeFileReaderState>();
            fake->total_rows = ConditionCacheContext::GRANULE_SIZE;
            fake->condition_cache_base_granule = child;
            fake->condition_cache_num_granules = 1;
            fake->eof_with_first_batch = !(child == 1 && failure == 1);
            fake->stop_during_read = child == 1 && failure == 2;
            fake->io_ctx = std::make_shared<io::IOContext>();
            FakeTableReader reader(schema, fake);
            ASSERT_TRUE(reader.init({
                                            .projected_columns = columns,
                                            .conjuncts = {predicate},
                                            .format = FileFormat::PARQUET,
                                            .scan_params = nullptr,
                                            .io_ctx = fake->io_ctx,
                                            .runtime_state = &state,
                                            .scanner_profile = nullptr,
                                            .condition_cache_digest = 23,
                                    })
                                .ok());
            SplitReadOptions options;
            options.current_range.__set_path("incomplete-fragment-input");
            options.condition_cache_digest = child == 1 && failure == 0 ? 29 : 23;
            options.condition_cache_source_range = std::pair<int64_t, int64_t>(0, 200);
            options.condition_cache_split_context = context;
            ASSERT_TRUE(reader.prepare_split(options).ok());
            Block block = build_table_block(columns);
            bool eos = false;
            ASSERT_TRUE(reader.get_block(&block, &eos).ok());
            keys.push_back(reader.TEST_condition_cache_key());
            if (child == 1 && failure == 0) {
                EXPECT_NE(keys.back().encode(), parent_key.encode());
            } else {
                EXPECT_EQ(keys.back().encode(), parent_key.encode());
            }
            if (child == 0) {
                EXPECT_TRUE(context->valid);
            }
            ASSERT_TRUE(reader.close().ok());
        }
        EXPECT_EQ(context->remaining_children, 0);
        EXPECT_FALSE(context->valid);
        EXPECT_TRUE(context->fragments.empty());
        for (const auto& key : keys) {
            segment_v2::ConditionCacheHandle handle;
            EXPECT_FALSE(cache.get()->lookup(key, &handle));
        }
    }
}

TEST(NativeTableReaderTest, ConditionCacheSerialEntryIsReusedByRefinedChild) {
    ScopedConditionCacheForTest cache;
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto predicate = prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 0));
    constexpr int64_t FILE_SIZE = 4096;
    constexpr int64_t MTIME = 29;
    constexpr uint64_t DIGEST = 31;
    auto serial_state = std::make_shared<FakeFileReaderState>();
    serial_state->total_rows = ConditionCacheContext::GRANULE_SIZE * 2;
    serial_state->condition_cache_num_granules = 2;
    FakeTableReader serial_reader(file_schema, serial_state);
    ASSERT_TRUE(serial_reader
                        .init({
                                .projected_columns = projected_columns,
                                .conjuncts = {predicate},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                                .condition_cache_digest = DIGEST,
                        })
                        .ok());
    SplitReadOptions serial_options;
    serial_options.current_range.__set_path("fake-table-reader-input");
    serial_options.current_range.__set_file_size(FILE_SIZE);
    serial_options.current_range.__set_modification_time(MTIME);
    serial_options.current_range.__set_start_offset(0);
    serial_options.current_range.__set_size(FILE_SIZE);
    serial_options.condition_cache_digest = DIGEST;
    ASSERT_TRUE(serial_reader.prepare_split(serial_options).ok());
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(serial_reader.get_block(&block, &eos).ok());
    ASSERT_TRUE(serial_reader.close().ok());

    auto child_state = std::make_shared<FakeFileReaderState>();
    child_state->total_rows = ConditionCacheContext::GRANULE_SIZE;
    FakeTableReader child_reader(file_schema, child_state);
    ASSERT_TRUE(child_reader
                        .init({
                                .projected_columns = projected_columns,
                                .conjuncts = {predicate},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                                .condition_cache_digest = DIGEST,
                        })
                        .ok());
    SplitReadOptions child_options = serial_options;
    child_options.current_range.__set_start_offset(100);
    child_options.current_range.__set_size(100);
    child_options.condition_cache_source_range = std::pair<int64_t, int64_t>(0, FILE_SIZE);
    child_options.condition_cache_split_context = std::make_shared<ConditionCacheSplitContext>(1);
    ASSERT_TRUE(child_reader.prepare_split(child_options).ok());
    block = build_table_block(projected_columns);
    eos = false;
    ASSERT_TRUE(child_reader.get_block(&block, &eos).ok());
    EXPECT_EQ(child_reader.condition_cache_hit_count(), 1);
    ASSERT_TRUE(child_reader.close().ok());
}

TEST(NativeTableReaderTest, ConditionCacheLateRefreshBeforeOpenUsesRefreshedDigest) {
    ScopedConditionCacheForTest cache;
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->total_rows = ConditionCacheContext::GRANULE_SIZE;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .condition_cache_digest = 7,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("late-runtime-filter-input");
    split_options.condition_cache_digest = 11;
    ASSERT_TRUE(reader.prepare_split(split_options).ok());
    VExprContextSPtrs refreshed {
            prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 0)),
            prepared_conjunct(&state,
                              runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 1)))};
    ASSERT_TRUE(reader.refresh_conjuncts(std::move(refreshed), 19).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    segment_v2::ConditionCacheHandle handle;
    segment_v2::ConditionCache::ExternalCacheKey refreshed_key(
            "late-runtime-filter-input", 0, -1, reader.TEST_condition_cache_key().digest, 0, -1,
            segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
    EXPECT_TRUE(cache.get()->lookup(refreshed_key, &handle));
    ASSERT_TRUE(reader.close().ok());

    auto hit_state = std::make_shared<FakeFileReaderState>();
    hit_state->total_rows = ConditionCacheContext::GRANULE_SIZE;
    FakeTableReader hit_reader(file_schema, hit_state);
    ASSERT_TRUE(
            hit_reader
                    .init({
                            .projected_columns = projected_columns,
                            .conjuncts =
                                    {
                                            prepared_conjunct(
                                                    &state, table_int32_greater_than_expr(0, 0, 0)),
                                            prepared_conjunct(&state,
                                                              runtime_filter_wrapper_expr(
                                                                      table_int32_greater_than_expr(
                                                                              0, 0, 1))),
                                    },
                            .format = FileFormat::PARQUET,
                            .scan_params = nullptr,
                            .io_ctx = nullptr,
                            .runtime_state = &state,
                            .scanner_profile = nullptr,
                            .condition_cache_digest = 7,
                    })
                    .ok());
    split_options.condition_cache_digest = 19;
    ASSERT_TRUE(hit_reader.prepare_split(split_options).ok());
    block = build_table_block(projected_columns);
    eos = false;
    ASSERT_TRUE(hit_reader.get_block(&block, &eos).ok());
    ASSERT_NE(hit_state->condition_cache_ctx, nullptr);
    EXPECT_TRUE(hit_state->condition_cache_ctx->is_hit);
    EXPECT_EQ(hit_reader.condition_cache_hit_count(), 1);
    ASSERT_TRUE(hit_reader.close().ok());
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Vary one property at a time on the same cached range.
TEST(NativeTableReaderTest, ConditionCacheFineScope) {
    ScopedConditionCacheForTest cache;
    // Match the FE fixture in nativeParquetFingerprintUsesEffectiveStorageSettings for ok.example.
    const std::string original_identity = "a5627b938942abcdb61eaf2b4e1618ea";
    std::string identity = original_identity;
    bool dynamic_auth = false;
    bool small_cache = false;

    auto query = MockQueryContext::create();
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));
    std::vector<ColumnDefinition> columns;
    columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&columns);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state._query_ctx = query.get();
    auto predicate = prepared_conjunct(
            &state, runtime_filter_wrapper_expr(table_int32_greater_than_expr(0, 0, 0)));

    struct Scan {
        bool hit = false;
        int cancel_child = -1;
        bool mixed = false;
        bool serial = false;
        bool filters_ready = true;
        bool no_budget = false;
        bool coalesce = false;
        bool peer_fill = false;
        bool coarse_hit = false;
    };
    // NOLINTNEXTLINE(readability-function-cognitive-complexity): Check the same split lifecycle on hits and misses.
    auto scan = [&](const std::string& endpoint, Scan scenario = {},
                    const std::function<void()>& before_eof = {}) {
        const auto [hit, cancel_child, mixed, serial, filters_ready, no_budget, coalesce, peer_fill,
                    coarse_hit] = scenario;
        const uint8_t marker = identity == std::string(32, 'b') ? 2 : 1;
        SCOPED_TRACE(endpoint);
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_S3);
        params.properties["AWS_ENDPOINT"] = endpoint;
        if (!identity.empty()) {
            params.properties["doris.fs.cache.key"] = identity;
        }
        if (!dynamic_auth) {
            params.properties["AWS_CREDENTIALS_PROVIDER_TYPE"] = "ANONYMOUS";
        }
        const auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                              "fine-test", no_budget ? 1 : 512);
        state.set_query_mem_tracker(tracker);
        auto init = [&](FakeTableReader& reader) {
            ASSERT_TRUE(reader.init({.projected_columns = columns,
                                     .conjuncts = {predicate},
                                     .format = FileFormat::PARQUET,
                                     .scan_params = &params,
                                     .io_ctx = nullptr,
                                     .runtime_state = &state,
                                     .scanner_profile = nullptr,
                                     .condition_cache_digest = 23})
                                .ok());
        };
        SplitReadOptions options;
        options.current_range.__set_path("s3://bucket/test.parquet");
        options.current_range.__set_file_size(200);
        options.current_range.__set_start_offset(0);
        options.current_range.__set_size(200);
        options.all_runtime_filters_applied = filters_ready;
        options.condition_cache_digest = 23;
        constexpr int64_t base = 7;
        if (!serial) {
            auto fake = std::make_shared<FakeFileReaderState>();
            fake->physical_split_count = 2;
            fake->total_rows = 2 * ConditionCacheContext::GRANULE_SIZE;
            fake->condition_cache_base_granule = base;
            fake->condition_cache_num_granules = 2;
            FakeTableReader parent(file_schema, fake);
            ASSERT_NO_FATAL_FAILURE(init(parent));
            if (coalesce) {
                options.current_range.__set_target_split_size(200);
            }
            ASSERT_TRUE(parent.prepare_split(options).ok());
            parent.mark_current_data_file_immutable();
            FileScanSplit source;
            source.range = options.current_range;
            source.is_source_split = true;
            const auto plan = TEST_TRY(parent.build_physical_splits(source));
            if (segment_v2::ConditionCache::instance()->get_capacity() == 0) {
                ASSERT_TRUE(plan.has_value());
                const auto& children = *plan;
                ASSERT_EQ(children.size(), 2);
                ASSERT_TRUE(children[0].condition_cache_split_context);
                EXPECT_FALSE(children[0].condition_cache_split_context->fine);
                EXPECT_FALSE(fake->condition_cache_ctx);
                EXPECT_EQ(tracker->consumption(), 0);
                ASSERT_TRUE(parent.close().ok());
                return;
            }
            ASSERT_NE(fake->condition_cache_ctx, nullptr);
            ASSERT_EQ(fake->condition_cache_ctx->is_hit, hit);
            if (coalesce) {
                EXPECT_FALSE(plan.has_value());
                EXPECT_EQ(tracker->consumption(), 0);
                EXPECT_NE(fake->condition_cache_ctx->filter_result, nullptr);
                ASSERT_TRUE(parent.close().ok());
                return;
            }
            ASSERT_TRUE(plan.has_value());
            const auto& children = *plan;
            ASSERT_EQ(children.size(), 2);
            auto ctx = children[0].condition_cache_split_context;
            ASSERT_TRUE(ctx);
            ASSERT_EQ(ctx, children[1].condition_cache_split_context);
            const bool build = !hit && !no_budget && filters_ready && !dynamic_auth &&
                               !identity.empty() && !small_cache;
            ASSERT_EQ(bool(ctx->fine), build);
            EXPECT_EQ(tracker->consumption(), 0);
            if (build) {
                EXPECT_EQ(ctx->fine->first_byte, base * 256);
                // The optional hint must leave the required page buffer affordable.
                ASSERT_TRUE(tracker->try_consume(512));
                tracker->release(512);
            }
            if (peer_fill) {
                // A second query publishes after planning and before the first child opens.
                cache.get()->insert(parent.TEST_condition_cache_key(),
                                    std::make_shared<std::vector<bool>>(2, true), base);
            }
            options.condition_cache_split_context = ctx;
            options.condition_cache_source_range = std::pair<int64_t, int64_t>(0, 200);
            ASSERT_TRUE(parent.close().ok());
        }
        const int children = serial ? 1 : 2;
        for (int child = 0; child < children; ++child) {
            auto fake = std::make_shared<FakeFileReaderState>();
            fake->total_rows = (serial ? 2 : 1) * ConditionCacheContext::GRANULE_SIZE;
            fake->condition_cache_base_granule = base + child;
            fake->condition_cache_num_granules = serial ? 2 : 1;
            fake->eof_with_first_batch = false;
            FakeTableReader reader(file_schema, fake);
            ASSERT_NO_FATAL_FAILURE(init(reader));
            options.current_range.__set_start_offset(child * 100);
            options.current_range.__set_size(serial ? 200 : 100);
            options.all_runtime_filters_applied = filters_ready && (!mixed || child == 0);
            ASSERT_TRUE(reader.prepare_split(options).ok());
            reader.mark_current_data_file_immutable();
            Block block = build_table_block(columns);
            bool eos = false;
            ASSERT_TRUE(reader.get_block(&block, &eos).ok());

            const auto& ctx = fake->condition_cache_ctx;
            ASSERT_NE(ctx, nullptr);
            EXPECT_EQ(ctx->is_hit, hit || (peer_fill && child == 0));
            if (peer_fill || (cancel_child == 0 && child == 1)) {
                EXPECT_FALSE(options.condition_cache_split_context->fine);
                EXPECT_FALSE(ctx->fine);
                EXPECT_EQ(tracker->consumption(), 0);
            } else if (!hit && !serial && options.all_runtime_filters_applied) {
                ASSERT_EQ(ctx->fine, options.condition_cache_split_context->fine);
                if (ctx->fine) ctx->fine->keep[child * 256] = marker;
            }
            if (coarse_hit) {
                // The serial reader marked only the first of the two granules.
                ASSERT_TRUE(ctx->is_hit);
                EXPECT_EQ(ctx->base_granule, base);
                ASSERT_TRUE(ctx->filter_result);
                EXPECT_EQ(*ctx->filter_result, (std::vector<bool> {true, false}));
                EXPECT_FALSE(ctx->fine);
            } else if (hit && filters_ready && !no_budget && !small_cache) {
                ASSERT_TRUE(ctx->fine);
                EXPECT_EQ(ctx->fine->keep[0], marker);
                EXPECT_EQ(ctx->fine->keep[256], marker);
            } else if (hit) {
                EXPECT_FALSE(ctx->fine);
            }
            if (before_eof) {
                ASSERT_FALSE(eos);
                ASSERT_NO_FATAL_FAILURE(before_eof());
            }
            if (child != cancel_child) {
                auto last = build_table_block(columns);
                ASSERT_TRUE(reader.get_block(&last, &eos).ok());
            }
            auto key = reader.TEST_condition_cache_key();
            ASSERT_TRUE(reader.close().ok());
            segment_v2::ConditionCacheHandle handle;
            if (peer_fill && child == 0) cache.get()->erase(key.encode());
            ASSERT_EQ(cache.get()->lookup(key, &handle),
                      hit || (child + 1 == children && cancel_child < 0 && !peer_fill));
        }
    };
    // A disabled RF can become ready without changing the predicate digest. Let the
    // ready peer publish between the pending reader's miss and its coarse publication.
    ASSERT_NO_FATAL_FAILURE(scan("late.example", {.serial = true, .filters_ready = false}, [&] {
        ASSERT_NO_FATAL_FAILURE(scan("late.example"));
        ASSERT_NO_FATAL_FAILURE(scan("late.example", {.hit = true}));
    }));
    ASSERT_NO_FATAL_FAILURE(scan("late.example", {.hit = true, .coarse_hit = true}));
    scan("merged.example", {.coalesce = true});
    scan("limited.example", {.no_budget = true});
    scan("limited.example", {.hit = true, .no_budget = true});
    scan("ok.example");
    identity.assign(32, 'b');
    scan("ok.example");
    scan("ok.example", {.hit = true});
    identity = original_identity;
    scan("ok.example", {.hit = true});
    scan("ok.example", {.hit = true, .serial = true});
    scan("ok.example", {.hit = true, .filters_ready = false});
    scan("cancel-first.example", {.cancel_child = 0});
    scan("cancel-last.example", {.cancel_child = 1});
    scan("peer.example", {.peer_fill = true});
    scan("mixed.example", {.mixed = true});
    scan("serial.example", {.serial = true});
    scan("serial.example", {.hit = true, .filters_ready = false});
    identity.assign(32, 'b');
    scan("ok.example", {.hit = true, .filters_ready = false});
    scan("ok.example", {.hit = true});
    dynamic_auth = true;
    scan("ok.example");
    dynamic_auth = false;
    identity.clear();
    scan("ok.example", {.hit = true, .filters_ready = false});
    identity = original_identity;
    // 2 KiB / four shards / four = 128 bytes per complete fine entry.
    // Neither bitmap representation fits with the key and coarse charge.
    cache.get()->adjust_capacity_weighted(1.0 / 512);
    ASSERT_EQ(cache.get()->get_capacity(), 2048);
    small_cache = true;
    scan("small-cache.example");
    scan("small-cache.example", {.hit = true});
    ScopedConditionCacheForTest disabled(0);
    scan("disabled.example");
}

TEST(NativeTableReaderTest, ConditionCacheCompetingFillsPublishWholeEntries) {
    ScopedConditionCacheForTest cache;
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-test");
    for (int order : {0, 1, 2}) {
        segment_v2::ConditionCache::ExternalCacheKey key("race", 1, 1, order, 0, 1, 1);
        auto coarse_only = std::make_shared<std::vector<bool>>(2, true);
        auto coarse = std::make_shared<std::vector<bool>>(2, true);
        auto fine = FineFilter::create(4, 2, tracker);
        ASSERT_TRUE(fine);
        fine->keep[0] = 1;
        // Both readers missed before either published. Exercise both orders and a race.
        auto publish_coarse = [&] { cache.get()->insert(key, coarse_only, 4); };
        if (order == 2) {
            std::barrier start(2);
            auto writer = std::async(std::launch::async, [&] {
                start.arrive_and_wait();
                publish_coarse();
            });
            start.arrive_and_wait();
            cache.get()->insert(key, coarse, 4, fine);
            writer.get();
        } else {
            if (order == 0) publish_coarse();
            cache.get()->insert(key, coarse, 4, fine);
            if (order == 1) publish_coarse();
        }
        segment_v2::ConditionCacheHandle handle;
        ASSERT_TRUE(cache.get()->lookup(key, &handle));
        // Either writer can win the race, but the hint must belong to the winning bitmap.
        const auto result = handle.get_filter_result();
        ASSERT_TRUE(result == coarse || result == coarse_only);
        if (order == 0) EXPECT_EQ(result, coarse);
        if (order == 1) EXPECT_EQ(result, coarse_only);
        EXPECT_EQ(handle.get_base_granule(), 4);
        EXPECT_EQ(handle.get_fine(), result == coarse ? fine : nullptr);
        EXPECT_EQ(tracker->consumption(), 0);
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Track one allocation across changes of owner.
TEST(NativeTableReaderTest, ConditionCacheFineFallbackAndOwnership) {
    ScopedConditionCacheForTest cache;
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-test");
    for (int kind : {0, 1, 2}) {
        const size_t n = kind == 2 ? 8192 : 2;
        auto hint = FineFilter::create(4, n, tracker);
        ASSERT_TRUE(hint);
        if (kind) {
            hint->keep[0] = 1;
        }
        segment_v2::ConditionCache::ExternalCacheKey key("test", 1, 1, kind, 0, 1, 1);
        auto coarse = std::make_shared<std::vector<bool>>(n, true);
        const auto baseline = cache.get()->mem_consumption();
        cache.get()->insert(key, coarse, 4, std::move(hint));
        EXPECT_EQ(tracker->consumption(), 0);
        segment_v2::ConditionCacheHandle handle;
        ASSERT_TRUE(cache.get()->lookup(key, &handle));
        EXPECT_EQ(handle.get_filter_result(), coarse);
        EXPECT_EQ(handle.get_base_granule(), 4);
        auto value = handle.get_fine();
        EXPECT_EQ(value != nullptr, kind == 1);
        if (value) {
            handle = segment_v2::ConditionCacheHandle();
            cache.get()->erase(key.encode());
            EXPECT_EQ(value->keep[0], 1);
            EXPECT_EQ(value->keep[1], 0xff);
            // Eviction releases the entry, but the reader still owns the cache charge.
            EXPECT_EQ(cache.get()->mem_consumption(),
                      baseline + static_cast<int64_t>(value->bytes));
            value.reset();
            EXPECT_EQ(cache.get()->mem_consumption(), baseline);
        }
    }
}

TEST(NativeTableReaderTest, ConditionCacheFineRequiresExtraPruning) {
    ScopedConditionCacheForTest cache;
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-test");
    // Fine coverage starts one granule before the coarse map, which keeps only granule 6.
    for (bool useful : {false, true}) {
        auto fine = FineFilter::create(4, 3, tracker);
        ASSERT_TRUE(fine);
        fine->keep[256] = 0;
        if (useful) fine->keep[512] = 1;
        auto coarse =
                std::make_shared<std::vector<bool>>(std::initializer_list<bool> {false, true});
        segment_v2::ConditionCache::ExternalCacheKey key("extra", 1, 1, useful, 0, 1, 1);
        cache.get()->insert(key, coarse, 5, std::move(fine));
        segment_v2::ConditionCacheHandle handle;
        ASSERT_TRUE(cache.get()->lookup(key, &handle));
        EXPECT_EQ(handle.get_filter_result(), coarse);
        EXPECT_EQ(bool(handle.get_fine()), useful);
        EXPECT_EQ(tracker->consumption(), 0);
    }
}

TEST(NativeTableReaderTest, ConditionCacheFineFallsBackDuringResize) {
    ScopedConditionCacheForTest cache;
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-test");
    // 64 granules need 16 KiB. They fit before the shrink but not after it.
    auto coarse = std::make_shared<std::vector<bool>>(64, true);
    auto publish = [&](int id) {
        auto fine = FineFilter::create(0, coarse->size(), tracker);
        ASSERT_TRUE(fine);
        fine->keep[0] = 1;
        cache.get()->insert(
                segment_v2::ConditionCache::ExternalCacheKey("resize", 1, 1, id, 0, 1, 1), coarse,
                0, std::move(fine));
    };
    const auto key_bytes = segment_v2::ConditionCache::ExternalCacheKey("resize", 1, 1, 1, 0, 1, 1)
                                   .encode()
                                   .size();
    cache.get()->adjust_capacity_weighted(0);
    EXPECT_FALSE(cache.get()->try_build_fine(0, 1, tracker, key_bytes));
    cache.get()->adjust_capacity_weighted(1.0);
    EXPECT_TRUE(cache.get()->try_build_fine(0, coarse->size(), tracker, key_bytes));
    // A busy resize lock must not stall publication of a coarse result.
    std::unique_lock guard(cache.get()->_resize_guard);
    auto planner = std::async(std::launch::async, [&] {
        return cache.get()->try_build_fine(0, coarse->size(), tracker, key_bytes);
    });
    EXPECT_EQ(planner.wait_for(std::chrono::seconds(3)), std::future_status::ready);
    auto writer = std::async(std::launch::async, publish, 1);
    EXPECT_EQ(writer.wait_for(std::chrono::seconds(3)), std::future_status::ready);
    guard.unlock();
    auto planned = planner.get();
    writer.get();
    // The resize finished before this reader reached EOF. Its hint can still be used.
    ASSERT_TRUE(planned);
    planned->keep[0] = 1;
    segment_v2::ConditionCache::ExternalCacheKey planned_key("resize", 1, 1, 0, 0, 1, 1);
    cache.get()->insert(planned_key, coarse, 0, planned);
    segment_v2::ConditionCacheHandle planned_handle;
    ASSERT_TRUE(cache.get()->lookup(planned_key, &planned_handle));
    EXPECT_EQ(planned_handle.get_fine(), planned);
    cache.get()->adjust_capacity_weighted(0.1);
    auto grouped = cache.get()->try_build_fine(0, coarse->size(), tracker, key_bytes);
    ASSERT_TRUE(grouped);
    EXPECT_EQ(grouped->bytes, coarse->size() * 16);
    grouped.reset();
    publish(2);
    cache.get()->adjust_capacity_weighted(1.0);
    {
        // A different publisher must not cause the same fallback.
        std::shared_lock peer(cache.get()->_resize_guard);
        auto next = std::async(std::launch::async, publish, 3);
        EXPECT_EQ(next.wait_for(std::chrono::seconds(3)), std::future_status::ready);
        peer.unlock();
        next.get();
    }
    cache.get()->reset_initial_capacity(0.1);
    publish(4);
    for (int id : {1, 2, 3, 4}) {
        segment_v2::ConditionCacheHandle handle;
        segment_v2::ConditionCache::ExternalCacheKey key("resize", 1, 1, id, 0, 1, 1);
        ASSERT_TRUE(cache.get()->lookup(key, &handle));
        EXPECT_EQ(handle.get_filter_result(), coarse);
        EXPECT_EQ(bool(handle.get_fine()), id == 3);
    }
}

TEST(NativeTableReaderTest, ConditionCacheFineRetriesGroupedWithinEitherBudget) {
    ScopedConditionCacheForTest cache;
    const auto key_bytes =
            segment_v2::ConditionCache::ExternalCacheKey("budget", 1, 1, 0, 0, 1).encode().size();
    // 64 granules need 16 KiB exact or 1 KiB grouped. Exhaust each budget independently.
    for (bool query_limited : {true, false}) {
        auto query =
                MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "budget", 32768);
        auto budget = query_limited ? query : cache.get()->_fine_builders;
        const auto held = budget->limit() - budget->consumption() - 1024;
        budget->consume(held);
        auto fine = cache.get()->try_build_fine(7, 64, query, key_bytes);
        budget->release(held);
        ASSERT_TRUE(fine);
        EXPECT_EQ(fine->rows_per_bit, FineFilter::GROUPED_ROWS);
        EXPECT_EQ(fine->first_byte, 7 * 16);
        EXPECT_EQ(fine->bytes, 1024);
        fine.reset();
        budget->consume(held + 1);
        EXPECT_FALSE(cache.get()->try_build_fine(7, 64, query, key_bytes));
        budget->release(held + 1);
        EXPECT_EQ(cache.get()->_fine_builders->consumption(), 0);
    }
}

TEST(NativeTableReaderTest, ConditionCacheFoldsExactOnShrink) {
    ScopedConditionCacheForTest cache;
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "shrink");
    segment_v2::ConditionCache::ExternalCacheKey key("shrink", 1, 1, 0, 0, 1, 1);
    auto fine = cache.get()->try_build_fine(7, 64, query, key.encode().size());
    ASSERT_TRUE(fine);
    ASSERT_EQ(fine->rows_per_bit, 1);
    // Rows 15 and 127 are candidates. Leave all later bytes unknown.
    memset(fine->keep.get(), 0, 16);
    fine->keep[1] = fine->keep[15] = 0x80;
    cache.get()->adjust_capacity_weighted(0.1);
    auto coarse = std::make_shared<std::vector<bool>>(64, true);
    cache.get()->insert(key, coarse, 7, std::move(fine));
    segment_v2::ConditionCacheHandle handle;
    ASSERT_TRUE(cache.get()->lookup(key, &handle));
    auto grouped = handle.get_fine();
    ASSERT_TRUE(grouped);
    EXPECT_EQ(grouped->rows_per_bit, FineFilter::GROUPED_ROWS);
    EXPECT_EQ(grouped->first_byte, 7 * 16);
    ASSERT_EQ(grouped->bytes, 1024);
    EXPECT_EQ(grouped->keep[0], 0x81);
    EXPECT_EQ(grouped->keep[1], 0xff);
    EXPECT_EQ(cache.get()->_fine_builders->consumption(), 0);
}

TEST(NativeTableReaderTest, ConditionCachePublicationUsesLruAdmissionAndReplacement) {
    ScopedCacheManagerForTest registry;
    segment_v2::ConditionCache cache(1024 * 1024, 1);
    auto* shard = static_cast<ShardedLRUCache*>(cache._cache.get())->_shards[0];
    auto query = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "publish");
    segment_v2::ConditionCache::ExternalCacheKey key("old", 1, 1, 1, 0, 1, 1);
    segment_v2::ConditionCache::ExternalCacheKey peer("new", 1, 1, 2, 0, 1, 1);
    auto coarse = std::make_shared<std::vector<bool>>(2, true);
    auto grouped = FineFilter::reserve(4, 2, query, FineFilter::GROUPED_ROWS);
    ASSERT_TRUE(grouped && grouped->initialize());
    grouped->keep[0] = 1;
    auto exact = FineFilter::create(4, 2, query);
    ASSERT_TRUE(exact);
    memset(exact->keep.get(), 0, 16);
    exact->keep[0] = 1;
    cache.insert(key, coarse, 4, exact);
    cache.insert(peer, coarse, 4);
    // At capacity, LRU-K rejects the first competing insert without promoting the key.
    const auto usage = cache.get_usage();
    cache.adjust_capacity_weighted(static_cast<double>(usage) / cache.get_capacity());
    ASSERT_EQ(cache.get_capacity(), usage);
    cache.insert(key, coarse, 4);
    EXPECT_EQ(cache.get_usage(), usage);
    EXPECT_EQ(shard->get_stampede_count(), 0);
    ASSERT_NE(shard->_lru_normal.next, &shard->_lru_normal);
    EXPECT_EQ(shard->_lru_normal.next->key().to_string(), key.encode());

    // With space available, even a less selective grouped hint replaces the exact entry.
    cache.adjust_capacity_weighted(1.0);
    cache.insert(key, coarse, 4, grouped);
    EXPECT_EQ(cache.get_usage(), usage - exact->bytes + grouped->bytes);
    EXPECT_EQ(shard->get_stampede_count(), 1);
    EXPECT_EQ(shard->get_lookup_count(), 0);
    EXPECT_EQ(shard->get_hit_count(), 0);
    EXPECT_EQ(shard->get_miss_count(), 0);
    ASSERT_NE(shard->_lru_normal.next, &shard->_lru_normal);
    EXPECT_EQ(shard->_lru_normal.next->key().to_string(), peer.encode());
    segment_v2::ConditionCacheHandle reader;
    ASSERT_TRUE(cache.lookup(key, &reader));
    EXPECT_EQ(reader.get_fine(), grouped);
    EXPECT_EQ(shard->get_hit_count(), 1);

    // A reader can still use its old span after a new exact fill replaces it.
    auto next = FineFilter::create(6, 2, query);
    ASSERT_TRUE(next);
    next->keep[0] = 1;
    cache.insert(key, coarse, 6, next);
    segment_v2::ConditionCacheHandle handle;
    ASSERT_TRUE(cache.lookup(key, &handle));
    EXPECT_EQ(handle.get_base_granule(), 6);
    EXPECT_EQ(handle.get_fine(), next);
    EXPECT_EQ(reader.get_base_granule(), 4);
    EXPECT_EQ(reader.get_fine(), grouped);
}

TEST(NativeTableReaderTest, ConditionCacheFineProtectsBothResizePaths) {
    // Probe from a different thread while the policy reads the current capacity.
    struct CheckedCache : segment_v2::ConditionCache {
        using ConditionCache::ConditionCache;
        int probes = 0;
        size_t get_capacity() override {
            ++probes;
            EXPECT_FALSE(std::async(std::launch::async, [this] {
                             return std::shared_lock(_resize_guard, std::try_to_lock).owns_lock();
                         }).get());
            return ConditionCache::get_capacity();
        }
    };
    ScopedCacheManagerForTest registry;
    CheckedCache cache(1024 * 1024, 4);
    cache.adjust_capacity_weighted(0.5);
    EXPECT_GT(cache.probes, 0);
    cache.probes = 0;
    cache.reset_initial_capacity(0.5);
    EXPECT_GT(cache.probes, 0);
}

TEST(NativeTableReaderTest, ConditionCacheRestoresRegistry) {
    auto* previous = CacheManager::instance();
    auto* condition_cache = ExecEnv::GetInstance()->get_condition_cache();
    {
        ScopedConditionCacheForTest cache;
        EXPECT_NE(CacheManager::instance(), previous);
        EXPECT_EQ(ExecEnv::GetInstance()->get_condition_cache(), cache.get());
    }
    EXPECT_EQ(CacheManager::instance(), previous);
    EXPECT_EQ(ExecEnv::GetInstance()->get_condition_cache(), condition_cache);
}

TEST(NativeTableReaderTest, ConditionCacheFineSharesBuilderBudgetAcrossQueries) {
    ScopedConditionCacheForTest cache;
    auto first = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "first");
    auto second = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "second");
    segment_v2::ConditionCache::ExternalCacheKey key("builder", 1, 1, 0, 0, 1, 1);
    const auto key_bytes = key.encode().size();
    // 256 exact granules fill the entry limit before the coarse/key/handle
    // charge. Reserve the publishable grouped representation instead.
    auto grouped = cache.get()->try_build_fine(0, 256, first, key_bytes);
    ASSERT_TRUE(grouped);
    EXPECT_EQ(grouped->bytes, 256 * 16);
    grouped->keep[0] = 1;
    auto coarse = std::make_shared<std::vector<bool>>(256, true);
    cache.get()->insert(key, coarse, 0, std::move(grouped));
    segment_v2::ConditionCacheHandle handle;
    ASSERT_TRUE(cache.get()->lookup(key, &handle));
    ASSERT_TRUE(handle.get_fine());
    EXPECT_EQ(handle.get_fine()->bytes, 256 * 16);
    EXPECT_FALSE(cache.get()->try_build_fine(0, 1, first, 65536));

    // Four 240-granule builders plus 64 granules occupy all 256 KiB of
    // in-flight capacity. Each exact entry still fits its full entry budget.
    std::vector<std::shared_ptr<FineFilter>> held;
    for (int i = 0; i < 4; ++i) {
        held.push_back(cache.get()->try_build_fine(i, 240, first, key_bytes));
        ASSERT_TRUE(held.back());
        EXPECT_EQ(held.back()->bytes, 240 * 256);
    }
    held.push_back(cache.get()->try_build_fine(0, 64, second, key_bytes));
    ASSERT_TRUE(held.back());
    EXPECT_FALSE(cache.get()->try_build_fine(0, 1, second, key_bytes));
    held.pop_back();
    EXPECT_TRUE(cache.get()->try_build_fine(0, 64, second, key_bytes));
    cache.get()->reset_initial_capacity(0.5);
    EXPECT_FALSE(cache.get()->try_build_fine(0, 1, second, key_bytes));
    held.clear();
    EXPECT_TRUE(cache.get()->try_build_fine(0, 120, second, key_bytes));
    EXPECT_EQ(first->consumption(), 0);
    EXPECT_EQ(second->consumption(), 0);
}

TEST(NativeTableReaderTest, ConditionCacheFineBudget) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-test", 2048);
    auto hint = FineFilter::create(1LL << 22, 8, tracker);
    ASSERT_TRUE(hint);
    EXPECT_EQ(hint->first_byte, 1LL << 30);
    EXPECT_EQ(tracker->consumption(), 2048);
    EXPECT_FALSE(FineFilter::create(0, 1, tracker));
    hint.reset();
    EXPECT_EQ(tracker->consumption(), 0);

    auto unlimited = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-cap");
    EXPECT_FALSE(FineFilter::create(0, 8193, unlimited));
    auto largest = FineFilter::create(0, 8192, unlimited);
    ASSERT_TRUE(largest);
    EXPECT_EQ(largest->bytes, 2 * 1024 * 1024);
    EXPECT_EQ(unlimited->consumption(), 2 * 1024 * 1024);
}

// Scenario: table-format delete files/deletion vectors are outside the data-file cache key. When
// NativeTableReader injects delete conjuncts into the file scan request, condition cache must be disabled
// for that split.
TEST(NativeTableReaderTest, ConditionCacheSkipsRequestWithDeleteConjuncts) {
    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->inject_delete_conjunct = true;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .condition_cache_digest = 7,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_EQ(fake_state->condition_cache_ctx, nullptr);
    EXPECT_EQ(reader.condition_cache_hit_count(), 0);
    ASSERT_TRUE(reader.close().ok());
}

// Scenario: a MISS bitmap is safe to publish only after the physical reader reaches EOF. This test
// returns EOF together with the first batch and verifies NativeTableReader publishes the marked bitmap.
TEST(NativeTableReaderTest, ConditionCacheMissPublishesBitmapAfterReaderEof) {
    ScopedConditionCacheForTest cache;

    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->total_rows = ConditionCacheContext::GRANULE_SIZE;
    fake_state->condition_cache_base_granule = 7;
    fake_state->condition_cache_num_granules = 1;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .condition_cache_digest = 7,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_NE(fake_state->condition_cache_ctx, nullptr);
    EXPECT_FALSE(fake_state->condition_cache_ctx->is_hit);

    const auto consumed_key = reader.TEST_condition_cache_key();
    segment_v2::ConditionCache::ExternalCacheKey legacy_key("fake-table-reader-input", 0, -1,
                                                            consumed_key.digest, 0, -1);
    segment_v2::ConditionCacheHandle handle;
    EXPECT_FALSE(cache.get()->lookup(legacy_key, &handle));
    segment_v2::ConditionCache::ExternalCacheKey key(
            "fake-table-reader-input", 0, -1, consumed_key.digest, 0, -1,
            segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
    ASSERT_TRUE(cache.get()->lookup(key, &handle));
    const auto cached_bitmap = handle.get_filter_result();
    ASSERT_NE(cached_bitmap, nullptr);
    ASSERT_FALSE(cached_bitmap->empty());
    EXPECT_EQ(cached_bitmap->size(), 1);
    EXPECT_TRUE((*cached_bitmap)[0]);
    EXPECT_EQ(handle.get_base_granule(), 7);

    ASSERT_TRUE(reader.close().ok());
}

// Scenario: LIMIT/cancel can close a reader before it reaches EOF. NativeTableReader must drop the MISS
// bitmap because unvisited granules would still be false and unsafe for future cache hits.
TEST(NativeTableReaderTest, ConditionCacheMissIsDroppedWhenReaderClosesBeforeEof) {
    ScopedConditionCacheForTest cache;

    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->total_rows = ConditionCacheContext::GRANULE_SIZE;
    fake_state->eof_with_first_batch = false;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .condition_cache_digest = 7,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_NE(fake_state->condition_cache_ctx, nullptr);
    EXPECT_FALSE(fake_state->condition_cache_ctx->is_hit);

    const auto consumed_key = reader.TEST_condition_cache_key();
    ASSERT_TRUE(reader.close().ok());
    segment_v2::ConditionCache::ExternalCacheKey key(
            "fake-table-reader-input", 0, -1, consumed_key.digest, 0, -1,
            segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
    segment_v2::ConditionCacheHandle handle;
    EXPECT_FALSE(cache.get()->lookup(key, &handle));
}

// Scenario: a stop request can arrive while a physical read is in progress. Even if the reader
// converts that stop into eof=true, NativeTableReader must not publish the partially visited MISS bitmap.
TEST(NativeTableReaderTest, ConditionCacheMissIsDroppedWhenStopTurnsReadIntoEof) {
    ScopedConditionCacheForTest cache;

    std::vector<ColumnDefinition> file_schema;
    file_schema.push_back(make_file_column(0, "id", std::make_shared<DataTypeInt32>()));

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    auto io_ctx = std::make_shared<io::IOContext>();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto fake_state = std::make_shared<FakeFileReaderState>();
    fake_state->total_rows = ConditionCacheContext::GRANULE_SIZE * 2;
    fake_state->condition_cache_num_granules = 2;
    fake_state->stop_during_read = true;
    fake_state->io_ctx = io_ctx;
    FakeTableReader reader(file_schema, fake_state);
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 0))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = io_ctx,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .condition_cache_digest = 7,
                            })
                        .ok());

    SplitReadOptions split_options;
    split_options.current_range.__set_path("fake-table-reader-input");
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(io_ctx->should_stop);
    EXPECT_EQ(block.rows(), 2);
    ASSERT_NE(fake_state->condition_cache_ctx, nullptr);
    EXPECT_FALSE(fake_state->condition_cache_ctx->is_hit);

    segment_v2::ConditionCache::ExternalCacheKey key(
            "fake-table-reader-input", 0, -1, reader.TEST_condition_cache_key().digest, 0, -1,
            segment_v2::ConditionCache::ExternalCacheKey::BASE_GRANULE_AWARE_VERSION);
    segment_v2::ConditionCacheHandle handle;
    EXPECT_FALSE(cache.get()->lookup(key, &handle));

    ASSERT_TRUE(reader.close().ok());
}

TEST(NativeTableReaderTest, PushDownCountFromNewParquetReader) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_count_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3, 4, 5}, {10, 20, 30, 40, 50},
                                {"one", "two", "three", "four", "five"}, 2);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 5);
    EXPECT_FALSE(is_column_const(*block.get_by_position(0).column));

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, TableLevelCountUsesAssignedRowCount) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_table_count_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {10, 20, 30}, {"one", "two", "three"});

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    TQueryOptions query_options;
    query_options.__set_batch_size(2);
    RuntimeState state {query_options, TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());
    auto split_options = build_split_options(file_path);
    set_table_level_row_count(&split_options, 5);
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(block.rows(), 2);

    block = build_table_block(projected_columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(block.rows(), 2);

    block = build_table_block(projected_columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(block.rows(), 1);

    block = build_table_block(projected_columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(block.rows(), 0);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, TableLevelCountRequiresExplicitCountStarArguments) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_table_count_arguments_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {10, 20, 30}, {"one", "two", "three"});

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    set_name_identifiers(&projected_columns);

    const std::vector<std::optional<std::vector<GlobalIndex>>> unsafe_count_arguments {
            std::nullopt, std::vector<GlobalIndex> {GlobalIndex(0)}};
    for (const auto& count_arguments : unsafe_count_arguments) {
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        NativeTableReader reader;
        ASSERT_TRUE(reader.init({
                                        .projected_columns = projected_columns,
                                        .conjuncts = {},
                                        .format = FileFormat::PARQUET,
                                        .scan_params = nullptr,
                                        .io_ctx = nullptr,
                                        .runtime_state = &state,
                                        .scanner_profile = nullptr,
                                        .push_down_agg_type = TPushAggOp::type::COUNT,
                                        .push_down_count_columns = count_arguments,
                                })
                            .ok());
        auto split_options = build_split_options(file_path);
        // Five metadata rows deliberately disagree with the three physical rows. nullopt models an
        // old FE, while the non-empty vector models COUNT(id); neither may be treated as COUNT(*).
        set_table_level_row_count(&split_options, 5);
        ASSERT_TRUE(reader.prepare_split(split_options).ok());

        size_t total_rows = 0;
        bool eos = false;
        while (!eos) {
            Block block = build_table_block(projected_columns);
            ASSERT_TRUE(reader.get_block(&block, &eos).ok());
            total_rows += block.rows();
        }
        EXPECT_EQ(3, total_rows);
        ASSERT_TRUE(reader.close().ok());
    }

    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownMinMaxFromNewParquetReader) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_minmax_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {3, 1, 5, 2}, {30, 10, 50, 20},
                                {"three", "one", "five", "two"}, 2);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "score", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 2);
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
    const auto& score_column =
            assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 1));
    EXPECT_EQ(id_column.get_element(0), 1);
    EXPECT_EQ(id_column.get_element(1), 5);
    EXPECT_EQ(score_column.get_element(0), 10);
    EXPECT_EQ(score_column.get_element(1), 50);
    // Extrema are aggregate candidates, not samples of physical row width.
    EXPECT_TRUE(reader.current_split_uses_aggregate_pushdown());

    block = build_table_block(projected_columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_TRUE(reader.current_split_uses_aggregate_pushdown());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());
    ASSERT_TRUE(reader.abort_split().ok());
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());

    ASSERT_TRUE(reader.close().ok());
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownMinMaxFallsBackForFileToTableCast) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_minmax_cast_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {3, 1, 5, 2}, {30, 10, 50, 20},
                                {"three", "one", "five", "two"}, 2);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt64>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 2);
    EXPECT_FALSE(reader.current_split_uses_aggregate_pushdown());
    const auto& id_column = assert_cast<const ColumnInt64&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(id_column.get_element(0), 3);
    EXPECT_EQ(id_column.get_element(1), 1);

    block = build_table_block(projected_columns);
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 2);
    const auto& second_id_column =
            assert_cast<const ColumnInt64&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(second_id_column.get_element(0), 5);
    EXPECT_EQ(second_id_column.get_element(1), 2);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownMinMaxFromProjectedStructLeaf) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_minmax_struct_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_struct_parquet_file(file_path, {3, 1, 5, 2}, 2);

    const auto int_type = std::make_shared<DataTypeInt32>();
    auto id_child = make_table_column(0, "id", int_type);
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"id"});
    auto struct_column = make_table_column(100, "s", struct_type);
    struct_column.children = {id_child};
    std::vector<ColumnDefinition> projected_columns = {struct_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 2);
    const auto& struct_result =
            assert_cast<const ColumnStruct&>(expect_not_null_table_column(block, 0));
    ASSERT_EQ(struct_result.get_columns().size(), 1);
    const auto& ids = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(struct_result.get_column(0)));
    EXPECT_EQ(ids.get_element(0), 1);
    EXPECT_EQ(ids.get_element(1), 5);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownMinMaxFallsBackForProjectedListStructLeaf) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_minmax_list_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_list_struct_parquet_file(file_path);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    auto element_type = std::make_shared<DataTypeStruct>(
            DataTypes {nullable_int_type, nullable_int_type}, Strings {"a", "b"});
    auto nullable_element_type = make_nullable(element_type);
    auto list_column =
            make_table_column(100, "xs", std::make_shared<DataTypeArray>(nullable_element_type));
    std::vector<ColumnDefinition> projected_columns = {list_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);
    const auto& array_result =
            assert_cast<const ColumnArray&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(array_result.get_offsets()[0], 2);
    EXPECT_EQ(array_result.get_offsets()[1], 3);
    EXPECT_EQ(array_result.get_offsets()[2], 4);
    const auto& nullable_elements = assert_cast<const ColumnNullable&>(array_result.get_data());
    for (const auto is_null : nullable_elements.get_null_map_data()) {
        EXPECT_EQ(is_null, 0);
    }
    const auto& element_struct =
            assert_cast<const ColumnStruct&>(nullable_elements.get_nested_column());
    ASSERT_EQ(element_struct.get_columns().size(), 2);
    const auto& a_values = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(element_struct.get_column(0)));
    EXPECT_EQ(a_values.get_element(0), 10);
    EXPECT_EQ(a_values.get_element(1), 20);
    EXPECT_EQ(a_values.get_element(2), 30);
    EXPECT_EQ(a_values.get_element(3), 40);
    const auto& b_values = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(element_struct.get_column(1)));
    EXPECT_EQ(b_values.get_element(0), 11);
    EXPECT_EQ(b_values.get_element(1), 21);
    EXPECT_EQ(b_values.get_element(2), 31);
    EXPECT_EQ(b_values.get_element(3), 41);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedListStructReadsSelectedElementChild) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_list_projection_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_list_struct_parquet_file(file_path);

    const auto int_type = std::make_shared<DataTypeInt32>();
    auto a_child = make_table_column(0, "a", int_type);
    auto element_type = std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"a"});
    auto nullable_element_type = make_nullable(element_type);
    auto element_child = make_table_column(0, "element", nullable_element_type);
    element_child.children = {a_child};
    auto list_column =
            make_table_column(100, "xs", std::make_shared<DataTypeArray>(nullable_element_type));
    list_column.children = {element_child};
    std::vector<ColumnDefinition> projected_columns = {list_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);
    const auto& array_result =
            assert_cast<const ColumnArray&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(array_result.get_offsets()[0], 2);
    EXPECT_EQ(array_result.get_offsets()[1], 3);
    EXPECT_EQ(array_result.get_offsets()[2], 4);
    const auto& nullable_elements = assert_cast<const ColumnNullable&>(array_result.get_data());
    const auto& element_struct =
            assert_cast<const ColumnStruct&>(nullable_elements.get_nested_column());
    ASSERT_EQ(element_struct.get_columns().size(), 1);
    const auto& a_values = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(element_struct.get_column(0)));
    EXPECT_EQ(a_values.get_element(0), 10);
    EXPECT_EQ(a_values.get_element(1), 20);
    EXPECT_EQ(a_values.get_element(2), 30);
    EXPECT_EQ(a_values.get_element(3), 40);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, NestedEqualityReachesParquetBloomProbe) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_nested_bloom_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);
    const auto file_path = (test_dir / "split.parquet").string();
    write_list_struct_parquet_file(file_path);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    auto element_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {nullable_int_type, nullable_int_type}, Strings {"a", "b"}));
    auto list_column = make_table_column(100, "xs", std::make_shared<DataTypeArray>(element_type));
    std::vector<ColumnDefinition> projected_columns = {list_column};
    set_name_identifiers(&projected_columns);

    const auto root_type = projected_columns[0].type;
    auto array_element = table_function_expr("element_at", element_type, {root_type, int_type});
    array_element->add_child(VSlotRef::create_shared(0, 0, -1, root_type, "xs"));
    array_element->add_child(table_int32_literal(1));
    auto struct_element = table_function_expr("element_at", nullable_int_type,
                                              {element_type, std::make_shared<DataTypeString>()});
    struct_element->add_child(std::move(array_element));
    struct_element->add_child(VLiteral::create_shared(std::make_shared<DataTypeString>(),
                                                      Field::create_field<TYPE_STRING>("a")));
    auto equality = table_function_expr("eq", make_nullable(std::make_shared<DataTypeUInt8>()),
                                        {nullable_int_type, int_type}, TExprNodeType::BINARY_PRED,
                                        TExprOpcode::EQ);
    equality->add_child(std::move(struct_element));
    equality->add_child(table_int32_literal(10));

    RuntimeProfile profile("profile");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(&state, equality)},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = &profile,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    auto* attempts = profile.get_counter("BloomFilterProbeAttempts");
    auto* fallbacks = profile.get_counter("BloomFilterConservativeFallbacks");
    ASSERT_NE(attempts, nullptr);
    ASSERT_NE(fallbacks, nullptr);
    EXPECT_EQ(attempts->value(), 1);
    EXPECT_EQ(fallbacks->value(), 1);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ArrayAccessorDoesNotHideRequiredUnreferencedSibling) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_array_sibling_nullability_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);
    const auto file_path = (test_dir / "split.parquet").string();
    write_nullable_list_struct_parquet_file(file_path, false);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto table_element = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {nullable_int_type, int_type}, Strings {"a", "b"}));
    const auto table_array = std::make_shared<DataTypeArray>(table_element);
    auto a_child = make_table_column(0, "a", nullable_int_type);
    ColumnDefinition b_child;
    b_child.name = "b";
    b_child.type = int_type;
    ColumnDefinition element_child;
    element_child.name = "element";
    element_child.type = table_element;
    element_child.children = {std::move(a_child), std::move(b_child)};
    ColumnDefinition list_column;
    list_column.name = "items";
    list_column.type = make_nullable(table_array);
    list_column.children = {std::move(element_child)};
    std::vector<ColumnDefinition> projected_columns = {std::move(list_column)};
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    const auto root_type = projected_columns[0].type;
    auto predicate = table_array_struct_int_greater_than_expr(0, "items", root_type, table_element,
                                                              nullable_int_type, "a", 5);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(&state, predicate)},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    EXPECT_FALSE(status.ok()) << "A file-local filter must not hide a required sibling NULL";

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ArrayAccessorDoesNotHideLossyUnreferencedSiblingConversion) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_array_sibling_conversion_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);
    const auto file_path = (test_dir / "split.parquet").string();
    write_narrowing_list_struct_parquet_file(file_path);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto table_element = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {int_type, int_type}, Strings {"a", "b"}));
    const auto table_array = std::make_shared<DataTypeArray>(table_element);
    auto a_child = make_table_column(0, "a", int_type);
    auto b_child = make_table_column(1, "b", int_type);
    ColumnDefinition element_child;
    element_child.name = "element";
    element_child.type = table_element;
    element_child.children = {std::move(a_child), std::move(b_child)};
    ColumnDefinition list_column;
    list_column.name = "items";
    list_column.type = make_nullable(table_array);
    list_column.children = {std::move(element_child)};
    std::vector<ColumnDefinition> projected_columns = {std::move(list_column)};
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    const auto root_type = projected_columns[0].type;
    auto predicate = table_array_struct_int_greater_than_expr(0, "items", root_type, table_element,
                                                              make_nullable(int_type), "a", 5);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(&state, predicate)},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    EXPECT_FALSE(status.ok()) << "A file-local filter must not hide a lossy sibling conversion";

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, RejectedArrayAccessorFencesLaterDefaultConstantPruning) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_array_constant_pruning_barrier_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);
    const auto file_path = (test_dir / "split.parquet").string();
    write_nullable_list_struct_parquet_file(file_path, true);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto table_element = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {int_type, nullable_int_type}, Strings {"a", "b"}));
    const auto table_array = std::make_shared<DataTypeArray>(table_element);
    ColumnDefinition a_child;
    a_child.name = "a";
    a_child.type = int_type;
    auto b_child = make_table_column(1, "b", nullable_int_type);
    ColumnDefinition element_child;
    element_child.name = "element";
    element_child.type = table_element;
    element_child.children = {std::move(a_child), std::move(b_child)};
    ColumnDefinition list_column;
    list_column.name = "items";
    list_column.type = make_nullable(table_array);
    list_column.children = {std::move(element_child)};
    auto missing_default = make_table_column(101, "z", nullable_int_type);
    missing_default.default_expr = VExprContext::create_shared(
            VLiteral::create_shared(nullable_int_type, Field::create_field<TYPE_INT>(0)));
    std::vector<ColumnDefinition> projected_columns = {std::move(list_column),
                                                       std::move(missing_default)};
    set_name_identifiers(&projected_columns);

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    const auto root_type = projected_columns[0].type;
    auto accessor_predicate = table_array_struct_int_greater_than_expr(
            0, "items", root_type, table_element, nullable_int_type, "a", 10);
    auto default_predicate = table_function_expr(
            "eq", make_nullable(std::make_shared<DataTypeUInt8>()), {nullable_int_type, int_type},
            TExprNodeType::BINARY_PRED, TExprOpcode::EQ);
    default_predicate->add_child(VSlotRef::create_shared(1, 1, -1, nullable_int_type, "z"));
    default_predicate->add_child(table_int32_literal(7));

    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(&state, accessor_predicate),
                                                  prepared_conjunct(&state, default_predicate)},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    EXPECT_FALSE(status.ok())
            << "A later false default predicate must not bypass required-child validation";

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedListStructReordersRenamedAndMissingElementChildren) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_list_schema_evolution_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_list_struct_parquet_file(file_path);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto string_type = std::make_shared<DataTypeString>();
    auto b_child = make_table_column(1, "renamed_b", nullable_int_type);
    b_child.name_mapping = {"b"};
    auto missing_child = make_table_column(99, "missing_child", string_type);
    auto a_child = make_table_column(0, "renamed_a", nullable_int_type);
    a_child.name_mapping = {"a"};
    auto element_type = std::make_shared<DataTypeStruct>(
            DataTypes {nullable_int_type, string_type, nullable_int_type},
            Strings {"renamed_b", "missing_child", "renamed_a"});
    auto nullable_element_type = make_nullable(element_type);
    auto element_child = make_table_column(0, "element", nullable_element_type);
    element_child.children = {b_child, missing_child, a_child};
    auto list_column =
            make_table_column(100, "xs", std::make_shared<DataTypeArray>(nullable_element_type));
    list_column.children = {element_child};
    std::vector<ColumnDefinition> projected_columns = {list_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);
    const auto& array_result =
            assert_cast<const ColumnArray&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(array_result.get_offsets()[0], 2);
    EXPECT_EQ(array_result.get_offsets()[1], 3);
    EXPECT_EQ(array_result.get_offsets()[2], 4);
    const auto& nullable_elements = assert_cast<const ColumnNullable&>(array_result.get_data());
    const auto& element_struct =
            assert_cast<const ColumnStruct&>(nullable_elements.get_nested_column());
    ASSERT_EQ(element_struct.get_columns().size(), 3);
    const auto& b_values = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(element_struct.get_column(0)));
    const auto& missing_values = element_struct.get_column(1);
    const auto& a_values = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(element_struct.get_column(2)));
    EXPECT_EQ(b_values.get_element(0), 11);
    EXPECT_EQ(b_values.get_element(1), 21);
    EXPECT_EQ(b_values.get_element(2), 31);
    EXPECT_EQ(b_values.get_element(3), 41);
    expect_nullable_column_all_null(missing_values);
    EXPECT_EQ(a_values.get_element(0), 10);
    EXPECT_EQ(a_values.get_element(1), 20);
    EXPECT_EQ(a_values.get_element(2), 30);
    EXPECT_EQ(a_values.get_element(3), 40);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

// Scenario: when every projected array-element struct child is missing/default-only, the reader
// still receives a full element projection and can materialize the default child without crashing.
TEST(NativeTableReaderTest, ProjectedListStructOnlyMissingElementChildFallsBackToFullElement) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_list_only_missing_child_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_list_struct_parquet_file(file_path);

    const auto string_type = std::make_shared<DataTypeString>();
    auto missing_child = make_table_column(99, "missing_child", string_type);
    auto element_type =
            std::make_shared<DataTypeStruct>(DataTypes {string_type}, Strings {"missing_child"});
    auto nullable_element_type = make_nullable(element_type);
    auto element_child = make_table_column(0, "element", nullable_element_type);
    element_child.children = {missing_child};
    auto list_column =
            make_table_column(100, "xs", std::make_shared<DataTypeArray>(nullable_element_type));
    list_column.children = {element_child};
    std::vector<ColumnDefinition> projected_columns = {list_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);
    const auto& array_result =
            assert_cast<const ColumnArray&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(array_result.get_offsets()[0], 2);
    EXPECT_EQ(array_result.get_offsets()[1], 3);
    EXPECT_EQ(array_result.get_offsets()[2], 4);
    const auto& nullable_elements = assert_cast<const ColumnNullable&>(array_result.get_data());
    const auto& element_struct =
            assert_cast<const ColumnStruct&>(nullable_elements.get_nested_column());
    ASSERT_EQ(element_struct.get_columns().size(), 1);
    expect_nullable_column_all_null(element_struct.get_column(0));

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownMinMaxFallsBackForProjectedMapValueStructLeaf) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_minmax_map_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_map_struct_parquet_file(file_path);

    const auto key_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    auto b_child = make_table_column(1, "b", nullable_string_type);
    auto value_type =
            std::make_shared<DataTypeStruct>(DataTypes {nullable_string_type}, Strings {"b"});
    auto nullable_value_type = make_nullable(value_type);
    auto value_child = make_table_column(1, "value", nullable_value_type);
    value_child.children = {b_child};
    auto map_column = make_table_column(
            100, "kv", std::make_shared<DataTypeMap>(key_type, nullable_value_type));
    map_column.children = {value_child};
    std::vector<ColumnDefinition> projected_columns = {map_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);
    const auto& map_result = assert_cast<const ColumnMap&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(map_result.get_offsets()[0], 2);
    EXPECT_EQ(map_result.get_offsets()[1], 3);
    EXPECT_EQ(map_result.get_offsets()[2], 3);
    const auto& keys = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(map_result.get_keys()));
    EXPECT_EQ(keys.get_element(0), 1);
    EXPECT_EQ(keys.get_element(1), 2);
    EXPECT_EQ(keys.get_element(2), 3);
    const auto& nullable_values = assert_cast<const ColumnNullable&>(map_result.get_values());
    for (const auto is_null : nullable_values.get_null_map_data()) {
        EXPECT_EQ(is_null, 0);
    }
    const auto& value_struct =
            assert_cast<const ColumnStruct&>(nullable_values.get_nested_column());
    ASSERT_EQ(value_struct.get_columns().size(), 1);
    const auto& b_values = assert_cast<const ColumnString&>(
            expect_not_null_nullable_nested_column(value_struct.get_column(0)));
    EXPECT_EQ(b_values.get_data_at(0).to_string(), "ma");
    EXPECT_EQ(b_values.get_data_at(1).to_string(), "mb");
    EXPECT_EQ(b_values.get_data_at(2).to_string(), "mc");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedMapValueStructReordersRenamedAndMissingChildren) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_map_schema_evolution_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_map_struct_parquet_file(file_path);

    const auto key_type = std::make_shared<DataTypeInt32>();
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    auto b_child = make_table_column(1, "renamed_b", nullable_string_type);
    b_child.name_mapping = {"b"};
    auto missing_child = make_table_column(99, "missing_child", string_type);
    auto a_child = make_table_column(0, "renamed_a", nullable_int_type);
    a_child.name_mapping = {"a"};
    auto value_type = std::make_shared<DataTypeStruct>(
            DataTypes {nullable_string_type, string_type, nullable_int_type},
            Strings {"renamed_b", "missing_child", "renamed_a"});
    auto nullable_value_type = make_nullable(value_type);
    auto value_child = make_table_column(1, "value", nullable_value_type);
    value_child.children = {b_child, missing_child, a_child};
    auto map_column = make_table_column(
            100, "kv", std::make_shared<DataTypeMap>(key_type, nullable_value_type));
    map_column.children = {value_child};
    std::vector<ColumnDefinition> projected_columns = {map_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);
    const auto& map_result = assert_cast<const ColumnMap&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(map_result.get_offsets()[0], 2);
    EXPECT_EQ(map_result.get_offsets()[1], 3);
    EXPECT_EQ(map_result.get_offsets()[2], 3);
    const auto& keys = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(map_result.get_keys()));
    EXPECT_EQ(keys.get_element(0), 1);
    EXPECT_EQ(keys.get_element(1), 2);
    EXPECT_EQ(keys.get_element(2), 3);
    const auto& nullable_values = assert_cast<const ColumnNullable&>(map_result.get_values());
    const auto& value_struct =
            assert_cast<const ColumnStruct&>(nullable_values.get_nested_column());
    ASSERT_EQ(value_struct.get_columns().size(), 3);
    const auto& b_values = assert_cast<const ColumnString&>(
            expect_not_null_nullable_nested_column(value_struct.get_column(0)));
    const auto& missing_values = value_struct.get_column(1);
    const auto& a_values = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(value_struct.get_column(2)));
    EXPECT_EQ(b_values.get_data_at(0).to_string(), "ma");
    EXPECT_EQ(b_values.get_data_at(1).to_string(), "mb");
    EXPECT_EQ(b_values.get_data_at(2).to_string(), "mc");
    expect_nullable_column_all_null(missing_values);
    EXPECT_EQ(a_values.get_element(0), 10);
    EXPECT_EQ(a_values.get_element(1), 20);
    EXPECT_EQ(a_values.get_element(2), 30);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, MaterializeMapKeyStructReordersRenamedChildren) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    const auto file_key_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type}, Strings {"a", "b"});
    const auto table_key_type = std::make_shared<DataTypeStruct>(
            DataTypes {string_type, int_type}, Strings {"renamed_b", "renamed_a"});
    const auto file_map_type = std::make_shared<DataTypeMap>(file_key_type, int_type);
    const auto table_map_type = std::make_shared<DataTypeMap>(table_key_type, int_type);

    ColumnMapping a_mapping;
    a_mapping.table_column_name = "renamed_a";
    a_mapping.file_column_name = "a";
    a_mapping.file_local_id = 0;
    a_mapping.table_type = int_type;
    a_mapping.file_type = int_type;
    a_mapping.is_trivial = true;

    ColumnMapping b_mapping;
    b_mapping.table_column_name = "renamed_b";
    b_mapping.file_column_name = "b";
    b_mapping.file_local_id = 1;
    b_mapping.table_type = string_type;
    b_mapping.file_type = string_type;
    b_mapping.is_trivial = true;

    ColumnMapping key_mapping;
    key_mapping.table_column_name = "key";
    key_mapping.file_column_name = "key";
    key_mapping.file_local_id = 0;
    key_mapping.table_type = table_key_type;
    key_mapping.file_type = file_key_type;
    key_mapping.is_trivial = false;
    key_mapping.child_mappings = {b_mapping, a_mapping};

    ColumnMapping value_mapping;
    value_mapping.table_column_name = "value";
    value_mapping.file_column_name = "value";
    value_mapping.file_local_id = 1;
    value_mapping.table_type = int_type;
    value_mapping.file_type = int_type;
    value_mapping.is_trivial = true;

    ColumnMapping map_mapping;
    map_mapping.table_column_name = "kv";
    map_mapping.file_column_name = "kv";
    map_mapping.table_type = table_map_type;
    map_mapping.file_type = file_map_type;
    map_mapping.is_trivial = false;
    map_mapping.child_mappings = {key_mapping, value_mapping};

    auto a_keys = ColumnInt32::create();
    a_keys->insert_value(10);
    a_keys->insert_value(20);
    a_keys->insert_value(30);
    auto b_keys = ColumnString::create();
    b_keys->insert_value("x");
    b_keys->insert_value("y");
    b_keys->insert_value("z");
    MutableColumns key_children;
    key_children.push_back(std::move(a_keys));
    key_children.push_back(std::move(b_keys));
    auto key_column = ColumnStruct::create(std::move(key_children));

    auto value_column = ColumnInt32::create();
    value_column->insert_value(100);
    value_column->insert_value(200);
    value_column->insert_value(300);
    auto offsets_column = ColumnArray::ColumnOffsets::create();
    offsets_column->insert_value(2);
    offsets_column->insert_value(3);
    ColumnPtr file_column = ColumnMap::create(std::move(key_column), std::move(value_column),
                                              std::move(offsets_column));

    TableReaderMaterializeTestHelper reader;
    ColumnPtr result_column;
    ASSERT_TRUE(reader._materialize_map_mapping_column(map_mapping, file_column, 2, &result_column)
                        .ok());

    const auto& result_map = assert_cast<const ColumnMap&>(*result_column);
    EXPECT_EQ(result_map.get_offsets()[0], 2);
    EXPECT_EQ(result_map.get_offsets()[1], 3);
    const auto& result_key = assert_cast<const ColumnStruct&>(result_map.get_keys());
    ASSERT_EQ(result_key.get_columns().size(), 2);
    const auto& b_result = assert_cast<const ColumnString&>(result_key.get_column(0));
    const auto& a_result = assert_cast<const ColumnInt32&>(result_key.get_column(1));
    EXPECT_EQ(b_result.get_data_at(0).to_string(), "x");
    EXPECT_EQ(b_result.get_data_at(1).to_string(), "y");
    EXPECT_EQ(b_result.get_data_at(2).to_string(), "z");
    EXPECT_EQ(a_result.get_element(0), 10);
    EXPECT_EQ(a_result.get_element(1), 20);
    EXPECT_EQ(a_result.get_element(2), 30);

    const auto& result_value = assert_cast<const ColumnInt32&>(result_map.get_values());
    EXPECT_EQ(result_value.get_element(0), 100);
    EXPECT_EQ(result_value.get_element(1), 200);
    EXPECT_EQ(result_value.get_element(2), 300);
}

// Scenario: map value struct materialization follows DataTypeStruct field order even when
// ColumnMapping children arrive in a different order from projected ColumnDefinition children.
TEST(NativeTableReaderTest, MaterializeMapValueStructUsesTableTypeOrder) {
    const auto key_type = std::make_shared<DataTypeString>();
    const auto string_type = std::make_shared<DataTypeString>();
    const auto file_value_type = std::make_shared<DataTypeStruct>(
            DataTypes {string_type, string_type}, Strings {"full_name", "gender"});
    const auto table_value_type = std::make_shared<DataTypeStruct>(
            DataTypes {string_type, string_type}, Strings {"full_name", "gender"});
    const auto file_map_type = std::make_shared<DataTypeMap>(key_type, file_value_type);
    const auto table_map_type = std::make_shared<DataTypeMap>(key_type, table_value_type);

    ColumnMapping full_name_mapping;
    full_name_mapping.table_column_name = "full_name";
    full_name_mapping.file_column_name = "full_name";
    full_name_mapping.file_local_id = 0;
    full_name_mapping.table_type = string_type;
    full_name_mapping.file_type = string_type;
    full_name_mapping.is_trivial = true;

    ColumnMapping gender_mapping;
    gender_mapping.table_column_name = "gender";
    gender_mapping.file_column_name = "gender";
    gender_mapping.file_local_id = 1;
    gender_mapping.table_type = string_type;
    gender_mapping.file_type = string_type;
    gender_mapping.is_trivial = true;

    ColumnMapping value_mapping;
    value_mapping.table_column_name = "value";
    value_mapping.file_column_name = "value";
    value_mapping.file_local_id = 1;
    value_mapping.table_type = table_value_type;
    value_mapping.file_type = file_value_type;
    value_mapping.is_trivial = false;
    value_mapping.child_mappings = {gender_mapping, full_name_mapping};

    ColumnMapping key_mapping;
    key_mapping.table_column_name = "key";
    key_mapping.file_column_name = "key";
    key_mapping.file_local_id = 0;
    key_mapping.table_type = key_type;
    key_mapping.file_type = key_type;
    key_mapping.is_trivial = true;

    ColumnMapping map_mapping;
    map_mapping.table_column_name = "new_map_column";
    map_mapping.file_column_name = "new_map_column";
    map_mapping.table_type = table_map_type;
    map_mapping.file_type = file_map_type;
    map_mapping.is_trivial = false;
    map_mapping.child_mappings = {key_mapping, value_mapping};

    auto key_column = ColumnString::create();
    key_column->insert_value("person10");
    key_column->insert_value("person20");

    auto full_name_column = ColumnString::create();
    full_name_column->insert_value("Jack");
    full_name_column->insert_value("James Lee");
    auto gender_column = ColumnString::create();
    gender_column->insert_value("Male");
    gender_column->insert_value("Male");
    MutableColumns value_children;
    value_children.push_back(std::move(full_name_column));
    value_children.push_back(std::move(gender_column));
    auto value_column = ColumnStruct::create(std::move(value_children));

    auto offsets_column = ColumnArray::ColumnOffsets::create();
    offsets_column->insert_value(1);
    offsets_column->insert_value(2);
    ColumnPtr file_column = ColumnMap::create(std::move(key_column), std::move(value_column),
                                              std::move(offsets_column));

    TableReaderMaterializeTestHelper reader;
    ColumnPtr result_column;
    ASSERT_TRUE(reader._materialize_map_mapping_column(map_mapping, file_column, 2, &result_column)
                        .ok());

    const auto& result_map = assert_cast<const ColumnMap&>(*result_column);
    const auto& result_value = assert_cast<const ColumnStruct&>(result_map.get_values());
    ASSERT_EQ(result_value.get_columns().size(), 2);
    const auto& full_name_result = assert_cast<const ColumnString&>(result_value.get_column(0));
    const auto& gender_result = assert_cast<const ColumnString&>(result_value.get_column(1));
    EXPECT_EQ(full_name_result.get_data_at(0).to_string(), "Jack");
    EXPECT_EQ(full_name_result.get_data_at(1).to_string(), "James Lee");
    EXPECT_EQ(gender_result.get_data_at(0).to_string(), "Male");
    EXPECT_EQ(gender_result.get_data_at(1).to_string(), "Male");
}

TEST(NativeTableReaderTest, PushDownMinMaxOnlyUsesSelectedRowGroupInFileRange) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_minmax_range_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {10, 1, 100}, {100, 10, 1000}, {"ten", "one", "hundred"},
                                1);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options_for_row_group_mid(file_path, 1)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 2);
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(id_column.get_element(0), 1);
    EXPECT_EQ(id_column.get_element(1), 1);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownCountOnlyUsesSelectedRowGroupInFileRange) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_count_range_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {10, 20, 30}, {"one", "two", "three"}, 1);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options_for_row_group_mid(file_path, 2)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 1);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownCountFallsBackWithTableConjunct) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_count_conjunct_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {10, 20, 30}, {"one", "two", "three"});

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 2))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 1);
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(id_column.get_element(0), 3);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownCountFallsBackWithFilter) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_count_predicate_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {10, 20, 30}, {"one", "two", "three"}, 1);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 2))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::COUNT,
                                    .push_down_count_columns = std::vector<GlobalIndex> {},
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 1);
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
    EXPECT_EQ(id_column.get_element(0), 3);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, NestedStructPredicateAcceptsTableNullableChildren) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_nested_struct_predicate_nullability_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_struct_parquet_file(file_path, {1, 3, 2});

    const auto int_type = std::make_shared<DataTypeInt32>();
    auto id_child = make_table_column(0, "id", int_type);
    auto struct_column = make_table_column(
            100, "s", std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"id"}));
    struct_column.children = {id_child};
    std::vector<ColumnDefinition> projected_columns = {struct_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(
            reader.init({
                                .projected_columns = projected_columns,
                                .conjuncts = {prepared_conjunct(
                                        &state, table_struct_int32_child_greater_than_expr(
                                                        0, 0, projected_columns[0].type, 1, 1))},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                        })
                    .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 2);
    const auto& result = assert_cast<const ColumnStruct&>(expect_not_null_table_column(block, 0));
    const auto& ids = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(result.get_column(0)));
    EXPECT_EQ(std::vector<int32_t>(ids.get_data().begin(), ids.get_data().end()),
              std::vector<int32_t>({3, 2}));

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PushDownMinMaxFallsBackWithoutDirectFileMapping) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_minmax_missing_mapping_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(
            make_table_column(99, "missing_id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                                    .push_down_agg_type = TPushAggOp::type::MINMAX,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 1);
    expect_nullable_column_all_null(*block.get_by_position(0).column);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, OpenReaderBuildsTableFiltersFromConjuncts) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_conjunct_filter_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 3, "three");

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(1, "value", std::make_shared<DataTypeString>()));
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(1, 1, 2))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    // open_reader() should convert the table-level conjunct on projected column id 1 into
    // _table_filters before ColumnMapper creates the FileScanRequest. ColumnMapper then rewrites
    // the conjunct's slot ref from table column id 1 to the file-local block position used by
    // ParquetReader. The projection order intentionally puts value before id, so the id filter
    // column is not at position 0 in the file block.
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 1));
    ASSERT_EQ(id_column.size(), 1);
    EXPECT_EQ(id_column.get_element(0), 3);

    ASSERT_TRUE(reader.close().ok());

    NativeTableReader filtered_reader;
    ASSERT_TRUE(filtered_reader
                        .init({
                                .projected_columns = projected_columns,
                                .conjuncts = {prepared_conjunct(
                                        &state, table_int32_greater_than_expr(1, 1, 4))},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                        })
                        .ok());
    ASSERT_TRUE(filtered_reader.prepare_split(build_split_options(file_path)).ok());

    block = build_table_block(projected_columns);
    eos = false;
    ASSERT_TRUE(filtered_reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(block.get_by_position(1).column->size(), 0);

    ASSERT_TRUE(filtered_reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, OpenReaderPushesVExprPredicateToParquetReader) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_column_predicate_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    // Keep one row per row group so the VExpr ZoneMap path can prune the first two row groups and
    // leave only id = 3.
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {1, 5, 8}, {"one", "two", "three"}, 1);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(2, "value", std::make_shared<DataTypeString>()));
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(1, 1, 2))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto& value_column =
            assert_cast<const ColumnString&>(expect_not_null_table_column(block, 0));
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 1));
    ASSERT_EQ(id_column.size(), 1);
    ASSERT_EQ(value_column.size(), 1);
    EXPECT_EQ(id_column.get_element(0), 3);
    EXPECT_EQ(value_column.get_data_at(0).to_string(), "three");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, VExprPredicateSurvivesReopenSplit) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_predicate_reopen_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const std::vector<std::string> file_paths = {
            (test_dir / "split_1.parquet").string(),
            (test_dir / "split_2.parquet").string(),
    };
    write_int_pair_parquet_file(file_paths[0], {1, 3}, {10, 30}, {"one", "three"}, 1);
    write_int_pair_parquet_file(file_paths[1], {2, 4}, {20, 40}, {"two", "four"}, 1);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 2))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    std::vector<int32_t> ids;
    for (const auto& file_path : file_paths) {
        ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

        Block block = build_table_block(projected_columns);
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_FALSE(eos);
        const auto& id_column =
                assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
        ASSERT_EQ(id_column.size(), 1);
        ids.push_back(id_column.get_element(0));

        ASSERT_TRUE(reader.close().ok());
    }

    EXPECT_EQ(ids, std::vector<int32_t>({3, 4}));
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, CreateScanRequestDeduplicatesSharedPredicateColumns) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const std::vector<ColumnDefinition> projected_columns = {
            make_table_column(0, "a", int_type),
            make_table_column(1, "b", int_type),
            make_table_column(2, "c", int_type),
            make_table_column(3, "value", std::make_shared<DataTypeString>()),
    };
    const std::vector<ColumnDefinition> file_schema = {
            make_file_column(0, "a", int_type),
            make_file_column(1, "b", int_type),
            make_file_column(2, "c", int_type),
            make_file_column(3, "value", std::make_shared<DataTypeString>()),
    };

    TableColumnMapper mapper;
    ASSERT_TRUE(mapper.create_mapping(projected_columns, {}, file_schema).ok());

    std::vector<TableFilter> table_filters;
    table_filters.push_back({
            .conjunct =
                    VExprContext::create_shared(table_int32_sum_greater_than_expr(0, 0, 1, 1, 1)),
            .global_indices = {GlobalIndex(0), GlobalIndex(1)},
    });
    table_filters.push_back({
            .conjunct =
                    VExprContext::create_shared(table_int32_sum_greater_than_expr(0, 0, 2, 2, 1)),
            .global_indices = {GlobalIndex(0), GlobalIndex(2)},
    });

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request(table_filters, projected_columns, &file_request).ok());

    // Both filters reference column a. It must still be read once as a predicate column, and a
    // predicate column must not be repeated as a non-predicate column.
    EXPECT_EQ(native_reader_projection_ids(file_request.predicate_columns),
              std::vector<int32_t>({0, 1, 2}));
    EXPECT_EQ(native_reader_projection_ids(file_request.non_predicate_columns),
              std::vector<int32_t>({3}));
    ASSERT_EQ(file_request.local_positions.size(), 4);
    EXPECT_EQ(file_request.local_positions.at(LocalColumnId(3)).value(), 0);
    EXPECT_EQ(file_request.local_positions.at(LocalColumnId(0)).value(), 1);
    EXPECT_EQ(file_request.local_positions.at(LocalColumnId(1)).value(), 2);
    EXPECT_EQ(file_request.local_positions.at(LocalColumnId(2)).value(), 3);
    const auto predicate_column_ids = native_reader_projection_ids(file_request.predicate_columns);
    const auto non_predicate_column_ids =
            native_reader_projection_ids(file_request.non_predicate_columns);
    for (const auto predicate_column_id : predicate_column_ids) {
        EXPECT_TRUE(std::find(non_predicate_column_ids.begin(), non_predicate_column_ids.end(),
                              predicate_column_id) == non_predicate_column_ids.end());
    }
}

TEST(NativeTableReaderTest, TrivialArrayChildProjectsNullableStructParentMask) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto element_struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"value"});
    const auto nullable_element_struct_type = make_nullable(element_struct_type);
    const auto array_type = std::make_shared<DataTypeArray>(nullable_element_struct_type);
    const auto table_struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {array_type, int_type}, Strings {"items", "added"}));
    const auto file_struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {array_type}, Strings {"items"}));

    auto table_items = make_table_column(0, "items", array_type);
    table_items.type = array_type;
    auto table_element = make_table_column(0, "element", element_struct_type);
    table_element.type = element_struct_type;
    auto table_value = make_table_column(0, "value", int_type);
    table_value.type = int_type;
    table_element.children = {table_value};
    table_items.children = {table_element};
    auto table_added = make_table_column(1, "added", int_type);
    table_added.type = int_type;
    auto table_struct = make_table_column(0, "payload", table_struct_type);
    table_struct.type = table_struct_type;
    table_struct.children = {table_items, table_added};

    auto file_items = make_file_column(0, "items", array_type);
    file_items.type = array_type;
    auto file_element = make_file_column(0, "element", element_struct_type);
    file_element.type = element_struct_type;
    auto file_value = make_file_column(0, "value", int_type);
    file_value.type = int_type;
    file_element.children = {file_value};
    file_items.children = {file_element};
    auto file_struct = make_file_column(0, "payload", file_struct_type);
    file_struct.type = file_struct_type;
    file_struct.children = {file_items};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_struct}, {}, {file_struct}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    ASSERT_FALSE(mapper.mappings()[0].is_trivial);
    ASSERT_TRUE(mapper.mappings()[0].child_mappings[0].is_trivial);

    auto values = ColumnInt32::create();
    values->get_data().assign({0, 7});
    auto value_null_map = ColumnUInt8::create();
    value_null_map->get_data().assign({1, 0});
    MutableColumns element_children;
    element_children.push_back(
            ColumnNullable::create(std::move(values), std::move(value_null_map)));
    auto element_null_map = ColumnUInt8::create(2, 0);
    auto array_values = ColumnNullable::create(ColumnStruct::create(std::move(element_children)),
                                               std::move(element_null_map));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({1, 2});
    MutableColumns struct_children;
    struct_children.push_back(ColumnArray::create(std::move(array_values), std::move(offsets)));
    auto parent_null_map = ColumnUInt8::create();
    parent_null_map->get_data().assign({1, 0});
    ColumnPtr file_data = ColumnNullable::create(ColumnStruct::create(std::move(struct_children)),
                                                 std::move(parent_null_map));

    TableReaderCastTestHelper reader;
    ColumnPtr result;
    const auto status =
            reader._materialize_struct_mapping_column(mapper.mappings()[0], file_data, 2, &result);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result_struct = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(*result).get_nested_column());
    const auto& result_array = assert_cast<const ColumnArray&>(result_struct.get_column(0));
    const auto& result_elements = assert_cast<const ColumnNullable&>(result_array.get_data());
    const auto& result_element_struct =
            assert_cast<const ColumnStruct&>(result_elements.get_nested_column());
    ASSERT_FALSE(result_element_struct.get_column(0).is_nullable());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(result_element_struct.get_column(0)).get_element(1),
              7);
}

TEST(NativeTableReaderTest, ParentMaskProjectionOnlyWhenRequiredDescendantCanConsumeIt) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    auto mutable_values = ColumnInt32::create();
    mutable_values->get_data().assign({1, 2});
    ColumnPtr values = std::move(mutable_values);
    EXPECT_FALSE(
            TableReaderCastTestHelper::_requires_parent_null_map_for_alignment(values, int_type));

    ColumnPtr nullable_values = ColumnNullable::create(values->clone(), ColumnUInt8::create(2, 0));
    EXPECT_FALSE(TableReaderCastTestHelper::_requires_parent_null_map_for_alignment(nullable_values,
                                                                                    int_type));
    auto null_map = ColumnUInt8::create(2, 0);
    null_map->get_data()[0] = 1;
    ColumnPtr nullable_values_with_null =
            ColumnNullable::create(values->clone(), std::move(null_map));
    EXPECT_TRUE(TableReaderCastTestHelper::_requires_parent_null_map_for_alignment(
            nullable_values_with_null, int_type));

    NullMap all_clear_parent_mask(2, 0);
    EXPECT_FALSE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            &all_clear_parent_mask, nullable_values_with_null, int_type));
    NullMap hidden_parent_mask {1, 0};
    EXPECT_TRUE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            &hidden_parent_mask, nullable_values_with_null, int_type));
    EXPECT_FALSE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            nullptr, nullable_values_with_null, int_type));
}

TEST(NativeTableReaderTest, CreateScanRequestPromotesProjectedColumnToPredicateColumn) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const std::vector<ColumnDefinition> projected_columns = {
            make_table_column(0, "id", int_type),
            make_table_column(1, "score", int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            make_file_column(0, "id", int_type),
            make_file_column(1, "score", int_type),
    };

    TableColumnMapper mapper;
    ASSERT_TRUE(mapper.create_mapping(projected_columns, {}, file_schema).ok());

    TableFilter table_filter {
            .conjunct = VExprContext::create_shared(table_int32_greater_than_expr(0, 0, 1)),
            .global_indices = {GlobalIndex(0)},
    };

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request).ok());

    EXPECT_EQ(native_reader_projection_ids(file_request.predicate_columns),
              std::vector<int32_t>({0}));
    EXPECT_EQ(native_reader_projection_ids(file_request.non_predicate_columns),
              std::vector<int32_t>({1}));
    EXPECT_TRUE(file_request.predicate_only_columns.empty());
    ASSERT_EQ(file_request.local_positions.size(), 2);
    EXPECT_EQ(file_request.local_positions.at(LocalColumnId(0)).value(), 1);
    EXPECT_EQ(file_request.local_positions.at(LocalColumnId(1)).value(), 0);
}

TEST(NativeTableReaderTest, CreateScanRequestUsesColumnNameForByNamePredicateMapping) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    std::vector<ColumnDefinition> projected_columns = {
            make_table_column(10, "id", int_type),
            make_table_column(11, "score", int_type),
    };
    const std::vector<ColumnDefinition> file_schema = {
            make_file_column(0, "ID", int_type),
            make_file_column(1, "score", int_type),
    };

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    set_name_identifiers(&projected_columns);
    ASSERT_TRUE(mapper.create_mapping(projected_columns, {}, file_schema).ok());

    TableFilter table_filter {
            .conjunct = VExprContext::create_shared(table_int32_greater_than_expr(0, 0, 1)),
            .global_indices = {GlobalIndex(0)},
    };

    FileScanRequest file_request;
    ASSERT_TRUE(mapper.create_scan_request({table_filter}, projected_columns, &file_request).ok());

    EXPECT_EQ(native_reader_projection_ids(file_request.predicate_columns),
              std::vector<int32_t>({0}));
    EXPECT_EQ(native_reader_projection_ids(file_request.non_predicate_columns),
              std::vector<int32_t>({1}));
    ASSERT_EQ(file_request.conjuncts.size(), 1);
    const auto* localized_slot =
            assert_cast<const VSlotRef*>(file_request.conjuncts[0]->root()->children()[0].get());
    EXPECT_EQ(localized_slot->slot_id(), 0);
    EXPECT_EQ(localized_slot->column_id(), 1);
}

TEST(NativeTableReaderTest, OpenReaderPushesMultiColumnConjunctToParquetReader) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_multi_conjunct_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {1, 5, 8}, {"one", "two", "three"});

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(2, "value", std::make_shared<DataTypeString>()));
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(1, "score", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(
            reader.init({
                                .projected_columns = projected_columns,
                                .conjuncts = {prepared_conjunct(
                                        &state, table_int32_sum_greater_than_expr(1, 1, 2, 2, 8))},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                        })
                    .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    // The conjunct references both id and score, so ColumnMapper must put both file columns into
    // predicate_columns and rewrite both slot refs to ParquetReader's file-local block positions.
    // ParquetReader then evaluates the expression after all predicate columns have been read.
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto& value_column =
            assert_cast<const ColumnString&>(expect_not_null_table_column(block, 0));
    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 1));
    const auto& score_column =
            assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 2));
    ASSERT_EQ(id_column.size(), 1);
    ASSERT_EQ(score_column.size(), 1);
    ASSERT_EQ(value_column.size(), 1);
    EXPECT_EQ(id_column.get_element(0), 3);
    EXPECT_EQ(score_column.get_element(0), 8);
    EXPECT_EQ(value_column.get_data_at(0).to_string(), "three");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedColumnsFillDefaultForParquetSchemaMismatch) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_schema_mismatch_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(
            make_table_column(99, "missing_value", std::make_shared<DataTypeString>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    // The table projection asks for field id 99, but the ParquetReader exposes only file-local
    // fields 0 and 1. Missing columns are allowed by the current mapper options, so NativeTableReader
    // should still use the Parquet row count and fill a default column in table schema.
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_EQ(block.get_by_position(0).column->size(), 1);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, DefaultExprResultMatchesNullableTableType) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_nullable_default_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    const auto int_type = std::make_shared<DataTypeInt32>();
    auto missing_column = make_table_column(99, "c_new", make_nullable(int_type));
    missing_column.default_expr = VExprContext::create_shared(
            VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(42)));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(std::move(missing_column));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(eos);

    const auto& result = block.get_by_position(0);
    ASSERT_TRUE(result.check_type_and_column_match().ok());
    EXPECT_TRUE(result.type->is_nullable());
    ASSERT_TRUE(result.column->is_nullable());
    const auto& nullable_column = assert_cast<const ColumnNullable&>(*result.column);
    ASSERT_EQ(nullable_column.size(), 1);
    EXPECT_EQ(nullable_column.get_null_map_data()[0], 0);
    const auto& values = assert_cast<const ColumnInt32&>(nullable_column.get_nested_column());
    EXPECT_EQ(values.get_element(0), 42);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, DefaultExprAlignsNestedNullableArrayTableType) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_nested_nullable_array_default_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto array_type = std::make_shared<DataTypeArray>(make_nullable(bigint_type));
    const auto table_type = make_nullable(array_type);
    auto missing_column = make_table_column(99, "single_element_groups", table_type);
    missing_column.default_expr = VExprContext::create_shared(
            std::make_shared<NullableArrayBigintDefaultExpr>(table_type));
    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(std::move(missing_column));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(eos);

    const auto& result = block.get_by_position(0);
    ASSERT_TRUE(result.check_type_and_column_match().ok());
    ASSERT_TRUE(result.column->is_nullable());
    const auto& nullable_column = assert_cast<const ColumnNullable&>(*result.column);
    ASSERT_EQ(nullable_column.size(), 1);
    EXPECT_EQ(nullable_column.get_null_map_data()[0], 0);

    const auto& array_column = assert_cast<const ColumnArray&>(nullable_column.get_nested_column());
    ASSERT_EQ(array_column.size(), 1);
    EXPECT_EQ(array_column.get_offsets()[0], 1);
    ASSERT_TRUE(array_column.get_data().is_nullable());
    const auto& nested_nullable = assert_cast<const ColumnNullable&>(array_column.get_data());
    ASSERT_EQ(nested_nullable.size(), 1);
    EXPECT_EQ(nested_nullable.get_null_map_data()[0], 0);
    const auto& values = assert_cast<const ColumnInt64&>(nested_nullable.get_nested_column());
    EXPECT_EQ(values.get_element(0), 7);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedColumnsFillMissingParquetColumnWithDefault) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_schema_mismatch_reject_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(
            make_table_column(99, "missing_value", std::make_shared<DataTypeString>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(eos);

    const auto& result = block.get_by_position(0);
    ASSERT_TRUE(result.check_type_and_column_match().ok());
    // A missing scalar column without an explicit default is materialized as a default-value
    // column. It may stay constant, so verify through the IColumn interface instead of assuming a
    // concrete ColumnString instance.
    ASSERT_EQ(result.column->size(), 1);
    EXPECT_EQ(result.column->get_data_at(0).to_string(), "");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, PrunesRowGroupBesidePresenceOnlyStruct) {
    const doris::test::ScopedTempDirectory dir("table_reader_test");
    const auto path = (dir.path() / "presence.parquet").string();
    const auto ids = build_int32_array({1, 2, 42, 43});
    // Only the last parent is null. The predicate skips the first two rows as one group.
    const auto parents = arrow::StructArray::Make(
            {ids}, {arrow::field("old", arrow::int32(), false)}, arrow::Buffer::FromString("\x07"));
    ASSERT_TRUE(parents.ok()) << parents.status();
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), false),
                                 arrow::field("s", (*parents)->type(), true)});
    auto table = arrow::Table::Make(schema, {ids, *parents});
    auto out = arrow::io::FileOutputStream::Open(path);
    ASSERT_TRUE(out.ok()) << out.status();
    PARQUET_THROW_NOT_OK(
            ::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *out, 2));
    ASSERT_TRUE((*out)->Close().ok());

    const auto number = std::make_shared<DataTypeInt32>();
    auto added = make_table_column(2, "added", number);
    added.default_expr = VExprContext::create_shared(
            VLiteral::create_shared(added.type, Field::create_field<TYPE_INT>(7)));
    auto parent = make_table_column(
            1, "s", std::make_shared<DataTypeStruct>(DataTypes {added.type}, Strings {"added"}));
    parent.children = {added};
    std::vector<ColumnDefinition> columns {make_table_column(0, "id", number), parent};
    set_name_identifiers(&columns);
    RuntimeProfile profile("presence");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    NativeTableReader reader;
    const auto predicate = prepared_conjunct(&state, table_int32_greater_than_expr(0, 0, 40));
    ASSERT_TRUE(reader.init({.projected_columns = columns,
                             .conjuncts = {predicate},
                             .format = FileFormat::PARQUET,
                             .scan_params = nullptr,
                             .io_ctx = nullptr,
                             .runtime_state = &state,
                             .scanner_profile = &profile})
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(path)).ok());
    Block block = build_table_block(columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 2);
    expect_int32_column_values(*block.get_by_position(0).column, {42, 43});
    const auto& result = block.get_by_position(1).get_nullable_column();
    EXPECT_FALSE(result.is_null_at(0));
    EXPECT_TRUE(result.is_null_at(1));
    const auto& tuple = assert_cast<const ColumnStruct&>(result.get_nested_column());
    const auto& child = assert_cast<const ColumnNullable&>(tuple.get_column(0));
    EXPECT_FALSE(child.is_null_at(0));
    EXPECT_EQ(assert_cast<const ColumnInt32&>(child.get_nested_column()).get_element(0), 7);
    ASSERT_TRUE(reader.close().ok());
    const auto* pruned = profile.get_counter("RowGroupsFilteredByMinMax");
    ASSERT_NE(pruned, nullptr);
    EXPECT_EQ(pruned->value(), 1);
}

TEST(NativeTableReaderTest, ProjectedStructFillsMissingChildWithBinaryInitialDefault) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_struct_missing_child_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_struct_parquet_file(file_path, 7);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto varbinary_type = std::make_shared<DataTypeVarbinary>(16);
    auto id_child = make_table_column(0, "id", int_type);
    auto missing_child = make_table_column(99, "missing_child", varbinary_type);
    missing_child.initial_default_value = "Ej5FZ+ibEtOkVkJmFBdAAA==";
    missing_child.initial_default_value_is_base64 = true;
    missing_child.default_expr = VExprContext::create_shared(VLiteral::create_shared(
            missing_child.type,
            Field::create_field<TYPE_VARBINARY>(StringView(
                    "\x12\x3e\x45\x67\xe8\x9b\x12\xd3\xa4\x56\x42\x66\x14\x17\x40\x00", 16))));
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, varbinary_type},
                                                        Strings {"id", "missing_child"});
    auto struct_column = make_table_column(100, "s", struct_type);
    struct_column.children = {id_child, missing_child};
    std::vector<ColumnDefinition> projected_columns = {struct_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto& struct_result =
            assert_cast<const ColumnStruct&>(expect_not_null_table_column(block, 0));
    ASSERT_EQ(struct_result.get_columns().size(), 2);
    const auto& ids = assert_cast<const ColumnInt32&>(
            expect_not_null_nullable_nested_column(struct_result.get_column(0)));
    ASSERT_EQ(struct_result.size(), 1);
    EXPECT_EQ(ids.get_element(0), 7);
    const auto& defaults = assert_cast<const ColumnVarbinary&>(
            expect_not_null_nullable_nested_column(struct_result.get_column(1)));
    EXPECT_EQ(defaults.get_data_at(0).to_string(),
              std::string("\x12\x3e\x45\x67\xe8\x9b\x12\xd3\xa4\x56\x42\x66\x14\x17\x40\x00", 16));

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, NestedMissingChildDefaultPreservesStructListAndMapNulls) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_nested_missing_child_default_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_nullable_nested_struct_parquet_file(file_path);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    const auto raw_struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type},
                                                                  Strings {"a", "added"});
    const auto add_default = [](ColumnDefinition* column, const std::string& value) {
        DORIS_CHECK(column != nullptr);
        column->default_expr = VExprContext::create_shared(
                VLiteral::create_shared(column->type, Field::create_field<TYPE_STRING>(value)));
    };

    auto struct_a = make_table_column(0, "a", int_type);
    auto struct_added = make_table_column(1, "added", string_type);
    add_default(&struct_added, "struct-default");
    auto struct_column = make_table_column(10, "s", raw_struct_type);
    struct_column.children = {struct_a, struct_added};

    auto element_a = make_table_column(0, "a", int_type);
    auto element_added = make_table_column(1, "added", string_type);
    add_default(&element_added, "list-default");
    auto element = make_table_column(0, "element", raw_struct_type);
    element.children = {element_a, element_added};
    auto list_column =
            make_table_column(11, "xs", std::make_shared<DataTypeArray>(raw_struct_type));
    list_column.children = {element};

    auto value_a = make_table_column(0, "a", int_type);
    auto value_added = make_table_column(1, "added", string_type);
    add_default(&value_added, "map-default");
    auto value = make_table_column(1, "value", raw_struct_type);
    value.children = {value_a, value_added};
    auto map_column =
            make_table_column(12, "kv", std::make_shared<DataTypeMap>(int_type, raw_struct_type));
    map_column.children = {value};

    std::vector<ColumnDefinition> projected_columns = {struct_column, list_column, map_column};
    set_name_identifiers(&projected_columns);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());
    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);

    const auto struct_full = block.get_by_position(0).column->convert_to_full_column_if_const();
    const auto& nullable_struct = assert_cast<const ColumnNullable&>(*struct_full);
    EXPECT_TRUE(nullable_struct.is_null_at(0));
    EXPECT_FALSE(nullable_struct.is_null_at(1));
    EXPECT_FALSE(nullable_struct.is_null_at(2));
    const auto& struct_result =
            assert_cast<const ColumnStruct&>(nullable_struct.get_nested_column());
    ASSERT_EQ(struct_result.get_columns().size(), 2);
    for (size_t row = 0; row < 3; ++row) {
        EXPECT_EQ(struct_result.get_column(1).get_data_at(row).to_string(), "struct-default");
    }

    const auto list_full = block.get_by_position(1).column->convert_to_full_column_if_const();
    const auto& nullable_list = assert_cast<const ColumnNullable&>(*list_full);
    EXPECT_FALSE(nullable_list.is_null_at(0));
    EXPECT_TRUE(nullable_list.is_null_at(1));
    EXPECT_FALSE(nullable_list.is_null_at(2));
    const auto& list_result = assert_cast<const ColumnArray&>(nullable_list.get_nested_column());
    EXPECT_EQ(list_result.get_offsets()[0], 2);
    EXPECT_EQ(list_result.get_offsets()[1], 2);
    EXPECT_EQ(list_result.get_offsets()[2], 2);
    const auto& nullable_elements = assert_cast<const ColumnNullable&>(list_result.get_data());
    ASSERT_EQ(nullable_elements.size(), 2);
    EXPECT_TRUE(nullable_elements.is_null_at(0));
    EXPECT_FALSE(nullable_elements.is_null_at(1));
    const auto& element_result =
            assert_cast<const ColumnStruct&>(nullable_elements.get_nested_column());
    ASSERT_EQ(element_result.get_columns().size(), 2);
    EXPECT_EQ(element_result.get_column(1).get_data_at(0).to_string(), "list-default");
    EXPECT_EQ(element_result.get_column(1).get_data_at(1).to_string(), "list-default");

    const auto map_full = block.get_by_position(2).column->convert_to_full_column_if_const();
    const auto& nullable_map = assert_cast<const ColumnNullable&>(*map_full);
    EXPECT_FALSE(nullable_map.is_null_at(0));
    EXPECT_TRUE(nullable_map.is_null_at(1));
    EXPECT_FALSE(nullable_map.is_null_at(2));
    const auto& map_result = assert_cast<const ColumnMap&>(nullable_map.get_nested_column());
    EXPECT_EQ(map_result.get_offsets()[0], 2);
    EXPECT_EQ(map_result.get_offsets()[1], 2);
    EXPECT_EQ(map_result.get_offsets()[2], 2);
    const auto& nullable_values = assert_cast<const ColumnNullable&>(map_result.get_values());
    ASSERT_EQ(nullable_values.size(), 2);
    EXPECT_TRUE(nullable_values.is_null_at(0));
    EXPECT_FALSE(nullable_values.is_null_at(1));
    const auto& value_result =
            assert_cast<const ColumnStruct&>(nullable_values.get_nested_column());
    ASSERT_EQ(value_result.get_columns().size(), 2);
    EXPECT_EQ(value_result.get_column(1).get_data_at(0).to_string(), "map-default");
    EXPECT_EQ(value_result.get_column(1).get_data_at(1).to_string(), "map-default");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ReusedBlockClearsProjectedStructWithNullableChild) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_struct_nullable_child_reuse_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_struct_with_nullable_child_parquet_file(file_path);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    auto id_child = make_table_column(0, "id", int_type);
    auto note_child = make_table_column(1, "note", nullable_string_type);
    auto missing_child = make_table_column(99, "missing_child", string_type);
    auto struct_type = std::make_shared<DataTypeStruct>(
            DataTypes {int_type, nullable_string_type, string_type},
            Strings {"id", "note", "missing_child"});
    auto struct_column = make_table_column(100, "s", struct_type);
    struct_column.children = {id_child, note_child, missing_child};
    std::vector<ColumnDefinition> projected_columns = {struct_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 2);
    const auto& struct_result =
            assert_cast<const ColumnStruct&>(expect_not_null_table_column(block, 0));
    const auto& notes = assert_cast<const ColumnNullable&>(struct_result.get_column(1));
    EXPECT_FALSE(notes.is_null_at(0));
    EXPECT_TRUE(notes.is_null_at(1));

    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(block.rows(), 0);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedRenamedStructPreservesParentDeclaredChildNullability) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_struct_parent_child_nullability_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_struct_with_nullable_child_parquet_file(file_path);

    const auto string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    auto renamed_note = make_table_column(1, "renamed_note", nullable_string_type);
    renamed_note.name_mapping = {"note"};
    // Iceberg nested schema metadata can omit nullability on this child while the parent DataType
    // remains authoritative and declares it nullable.
    renamed_note.type = string_type;
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {nullable_string_type},
                                                        Strings {"renamed_note"});
    auto struct_column = make_table_column(100, "s", struct_type);
    struct_column.children = {renamed_note};
    std::vector<ColumnDefinition> projected_columns = {struct_column};

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(eos);

    const auto& struct_result =
            assert_cast<const ColumnStruct&>(expect_not_null_table_column(block, 0));
    ASSERT_EQ(struct_result.get_columns().size(), 1);
    const auto& notes = assert_cast<const ColumnNullable&>(struct_result.get_column(0));
    EXPECT_FALSE(notes.is_null_at(0));
    EXPECT_EQ(notes.get_data_at(0).to_string(), "seven");
    EXPECT_TRUE(notes.is_null_at(1));
    ASSERT_TRUE(block.get_by_position(0).check_type_and_column_match().ok());

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedPartitionColumnUsesSplitPartitionValue) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_partition_value_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(1, "value", std::make_shared<DataTypeString>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto split_options = build_split_options(file_path);
    split_options.partition_values.emplace("value", Field::create_field<TYPE_STRING>("p1"));
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    // The file has a physical column with the same id/name. The split partition value should still
    // take precedence and be materialized by NativeTableReader.
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto partition_value = block.get_by_position(0).column->convert_to_full_column_if_const();
    const auto& partition_value_data = assert_cast<const ColumnString&>(
            expect_not_null_nullable_nested_column(*partition_value));
    ASSERT_EQ(partition_value_data.size(), 1);
    EXPECT_EQ(partition_value_data.get_data_at(0).to_string(), "p1");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ConstantPartitionFilterSkipsSplitWhenFalse) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_constant_partition_filter_skip_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(0, "part", std::make_shared<DataTypeInt32>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 10))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto split_options = build_split_options(file_path);
    split_options.partition_values.emplace("part", Field::create_field<TYPE_INT>(7));
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ConstantPartitionFilterKeepsSplitWhenTrue) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir =
            scoped_test_dir.path() / "doris_table_reader_constant_partition_filter_keep_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(0, "part", std::make_shared<DataTypeInt32>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {prepared_conjunct(
                                            &state, table_int32_greater_than_expr(0, 0, 1))},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto split_options = build_split_options(file_path);
    split_options.partition_values.emplace("part", Field::create_field<TYPE_INT>(7));
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    expect_int32_column_values(*block.get_by_position(0).column, {7});

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, RuntimeFilterOnConstantPartitionIsNotPreExecuted) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_constant_runtime_filter";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    auto partition_column = make_table_column(0, "part", std::make_shared<DataTypeInt32>());
    partition_column.is_partition_key = true;
    projected_columns.push_back(std::move(partition_column));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(
            reader.init({
                                .projected_columns = projected_columns,
                                .conjuncts = {prepared_conjunct(
                                        &state, runtime_filter_wrapper_expr(
                                                        table_int32_greater_than_expr(0, 0, 1)))},
                                .format = FileFormat::PARQUET,
                                .scan_params = nullptr,
                                .io_ctx = nullptr,
                                .runtime_state = &state,
                                .scanner_profile = nullptr,
                        })
                    .ok());

    auto split_options = build_split_options(file_path);
    split_options.partition_values.emplace("part", Field::create_field<TYPE_INT>(7));
    ASSERT_TRUE(reader.prepare_split(split_options).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(eos);
    expect_int32_column_values(*block.get_by_position(0).column, {7});

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ParquetReaderReadsOnlyRowGroupsInFileRange) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_file_range_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_int_pair_parquet_file(file_path, {1, 2, 3}, {10, 20, 30},
                                {"range_group_one", "range_group_two", "range_group_three"}, 1);

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt32>()));
    projected_columns.push_back(make_table_column(2, "value", std::make_shared<DataTypeString>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options_for_row_group_mid(file_path, 1)).ok());

    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
    const auto& value_column =
            assert_cast<const ColumnString&>(expect_not_null_table_column(block, 1));
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(id_column.get_element(0), 2);
    EXPECT_EQ(value_column.get_data_at(0).to_string(), "range_group_two");

    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(block.rows(), 0);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest,
     ProjectedColumnsUseMapperExpressionForSameNameDifferentIdParquetSchema) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_same_name_diff_id_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 1, "one");

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(99, "id", std::make_shared<DataTypeInt32>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    // The table column has the same name as the Parquet field, but a different field id.
    // ColumnMapper should still resolve it by name and build a SlotRef projection from the file
    // column into the requested table column.
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    const auto& id_column = assert_cast<const ColumnInt32&>(expect_not_null_table_column(block, 0));
    ASSERT_EQ(id_column.size(), 1);
    EXPECT_EQ(id_column.get_element(0), 1);

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

TEST(NativeTableReaderTest, ProjectedColumnsUseMapperExpressionsForParquetSchemaMismatch) {
    const doris::test::ScopedTempDirectory scoped_test_dir("table_reader_test");
    const auto test_dir = scoped_test_dir.path() / "doris_table_reader_mapper_expr_test";
    std::filesystem::remove_all(test_dir);
    std::filesystem::create_directories(test_dir);

    const auto file_path = (test_dir / "split.parquet").string();
    write_parquet_file(file_path, 7, "seven");

    std::vector<ColumnDefinition> projected_columns;
    projected_columns.push_back(make_table_column(0, "id", std::make_shared<DataTypeInt64>()));
    projected_columns.push_back(make_table_column(1, "value", std::make_shared<DataTypeString>()));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    set_name_identifiers(&projected_columns);
    NativeTableReader reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = projected_columns,
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ASSERT_TRUE(reader.prepare_split(build_split_options(file_path)).ok());

    // The table projection requests id as BIGINT instead of the file INT, so ColumnMapper should
    // build a Cast expression. The second field has the same type and should build a SlotRef
    // projection. Both columns should still materialize in table schema order.
    Block block = build_table_block(projected_columns);
    bool eos = false;
    ASSERT_TRUE(reader.get_block(&block, &eos).ok());
    ASSERT_FALSE(eos);

    ASSERT_EQ(block.get_by_position(0).name, "id");
    ASSERT_EQ(block.get_by_position(1).name, "value");
    const auto& id_column = assert_cast<const ColumnInt64&>(expect_not_null_table_column(block, 0));
    const auto& value_column =
            assert_cast<const ColumnString&>(expect_not_null_table_column(block, 1));
    ASSERT_EQ(id_column.size(), 1);
    ASSERT_EQ(value_column.size(), 1);
    EXPECT_EQ(id_column.get_element(0), 7);
    EXPECT_EQ(value_column.get_data_at(0).to_string(), "seven");

    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove_all(test_dir);
}

} // namespace

TEST(NativeTableReaderTest, ComplexRematerializeCastsNullableScalarChildToRequiredTableType) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_int_type = make_nullable(int_type);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    auto values = ColumnInt32::create();
    values->insert_value(10);
    values->insert_value(20);
    ColumnPtr file_column = ColumnNullable::create(std::move(values), ColumnUInt8::create(2, 0));
    ColumnMapping mapping;
    mapping.file_column_name = "struct_column.a";
    mapping.file_type = nullable_int_type;
    mapping.table_type = bigint_type;
    mapping.is_trivial = false;

    ColumnPtr result_column;
    const auto status = reader._materialize_present_child_mapping_column(mapping, file_column, 2,
                                                                         &result_column);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(result_column->is_nullable());
    const auto& result_values = assert_cast<const ColumnInt64&>(*result_column);
    EXPECT_EQ(result_values.get_element(0), 10);
    EXPECT_EQ(result_values.get_element(1), 20);
}

TEST(NativeTableReaderTest, ComplexRematerializeAllowsRequiredChildNullMaskedByParent) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"a"}));
    const auto table_struct_type =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {bigint_type}, Strings {"a"}));

    ColumnMapping child_mapping;
    child_mapping.file_local_id = 0;
    child_mapping.file_column_name = "struct_column.a";
    child_mapping.table_column_name = "a";
    child_mapping.file_type = nullable_int_type;
    child_mapping.table_type = bigint_type;
    child_mapping.is_trivial = false;

    ColumnMapping struct_mapping;
    struct_mapping.file_type = file_struct_type;
    struct_mapping.table_type = table_struct_type;
    struct_mapping.child_mappings = {child_mapping};

    auto child_values = ColumnInt32::create();
    child_values->insert_value(0);
    child_values->insert_value(10);
    auto child_null_map = ColumnUInt8::create();
    child_null_map->get_data().assign({1, 0});
    MutableColumns file_children;
    file_children.push_back(
            ColumnNullable::create(std::move(child_values), std::move(child_null_map)));
    auto parent_null_map = ColumnUInt8::create();
    parent_null_map->get_data().assign({1, 0});
    ColumnPtr file_column = ColumnNullable::create(ColumnStruct::create(std::move(file_children)),
                                                   std::move(parent_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status = reader._materialize_struct_mapping_column(struct_mapping, file_column, 2,
                                                                  &result_column);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result_parent = assert_cast<const ColumnNullable&>(*result_column);
    const auto& result_struct = assert_cast<const ColumnStruct&>(result_parent.get_nested_column());
    ASSERT_FALSE(result_struct.get_column(0).is_nullable());
    EXPECT_TRUE(result_parent.is_null_at(0));
    EXPECT_FALSE(result_parent.is_null_at(1));
    EXPECT_EQ(assert_cast<const ColumnInt64&>(result_struct.get_column(0)).get_element(1), 10);
}

TEST(NativeTableReaderTest, ComplexRematerializeRejectsRequiredChildNullUnderPresentParent) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"a"}));
    const auto table_struct_type =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {bigint_type}, Strings {"a"}));

    ColumnMapping child_mapping;
    child_mapping.file_local_id = 0;
    child_mapping.file_column_name = "struct_column.a";
    child_mapping.table_column_name = "a";
    child_mapping.file_type = nullable_int_type;
    child_mapping.table_type = bigint_type;
    child_mapping.is_trivial = false;

    ColumnMapping struct_mapping;
    struct_mapping.file_type = file_struct_type;
    struct_mapping.table_type = table_struct_type;
    struct_mapping.child_mappings = {child_mapping};

    auto child_values = ColumnInt32::create();
    child_values->insert_value(0);
    child_values->insert_value(0);
    auto child_null_map = ColumnUInt8::create();
    child_null_map->get_data().assign({1, 1});
    MutableColumns file_children;
    file_children.push_back(
            ColumnNullable::create(std::move(child_values), std::move(child_null_map)));
    auto parent_null_map = ColumnUInt8::create();
    parent_null_map->get_data().assign({1, 0});
    ColumnPtr file_column = ColumnNullable::create(ColumnStruct::create(std::move(file_children)),
                                                   std::move(parent_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status = reader._materialize_struct_mapping_column(struct_mapping, file_column, 2,
                                                                  &result_column);
    ASSERT_FALSE(status.ok());
}

TEST(NativeTableReaderTest, ComplexRematerializeRejectsNullableFileStructForRequiredTableStruct) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"a"}));
    const auto table_struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {bigint_type}, Strings {"a"});

    ColumnMapping child_mapping;
    child_mapping.file_local_id = 0;
    child_mapping.file_column_name = "struct_column.a";
    child_mapping.table_column_name = "a";
    child_mapping.file_type = nullable_int_type;
    child_mapping.table_type = bigint_type;
    child_mapping.is_trivial = false;

    ColumnMapping struct_mapping;
    struct_mapping.file_type = file_struct_type;
    struct_mapping.table_type = table_struct_type;
    struct_mapping.child_mappings = {child_mapping};

    auto child_values = ColumnInt32::create();
    child_values->insert_value(0);
    child_values->insert_value(10);
    auto child_null_map = ColumnUInt8::create();
    child_null_map->get_data().assign({1, 0});
    MutableColumns file_children;
    file_children.push_back(
            ColumnNullable::create(std::move(child_values), std::move(child_null_map)));
    auto parent_null_map = ColumnUInt8::create();
    parent_null_map->get_data().assign({1, 0});
    ColumnPtr file_column = ColumnNullable::create(ColumnStruct::create(std::move(file_children)),
                                                   std::move(parent_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status = reader._materialize_struct_mapping_column(struct_mapping, file_column, 2,
                                                                  &result_column);
    ASSERT_FALSE(status.ok());
}

TEST(NativeTableReaderTest, ComplexRematerializeAcceptsPresentFileStructForRequiredTableStruct) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"a"}));
    const auto table_struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {bigint_type}, Strings {"a"});

    ColumnMapping child_mapping;
    child_mapping.file_local_id = 0;
    child_mapping.file_column_name = "struct_column.a";
    child_mapping.table_column_name = "a";
    child_mapping.file_type = nullable_int_type;
    child_mapping.table_type = bigint_type;
    child_mapping.is_trivial = false;

    ColumnMapping struct_mapping;
    struct_mapping.file_type = file_struct_type;
    struct_mapping.table_type = table_struct_type;
    struct_mapping.child_mappings = {child_mapping};

    auto child_values = ColumnInt32::create();
    child_values->insert_value(10);
    child_values->insert_value(20);
    MutableColumns file_children;
    file_children.push_back(
            ColumnNullable::create(std::move(child_values), ColumnUInt8::create(2, 0)));
    ColumnPtr file_column = ColumnNullable::create(ColumnStruct::create(std::move(file_children)),
                                                   ColumnUInt8::create(2, 0));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status = reader._materialize_struct_mapping_column(struct_mapping, file_column, 2,
                                                                  &result_column);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result_struct = assert_cast<const ColumnStruct&>(*result_column);
    const auto& result_values = assert_cast<const ColumnInt64&>(result_struct.get_column(0));
    EXPECT_EQ(result_values.get_element(0), 10);
    EXPECT_EQ(result_values.get_element(1), 20);
}

static ColumnPtr make_binary_read_container(const DataTypePtr& leaf, int container,
                                            const std::string& wkb) {
    const auto key_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto values = leaf->create_column();
    values->insert_data(wkb.data(), wkb.size());
    values->insert_default();
    MutableColumnPtr nested;
    if (container < 2) {
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->get_data().assign({2, 2, 2});
        if (container == 0) {
            nested = ColumnArray::create(std::move(values), std::move(offsets));
        } else {
            auto keys = key_type->create_column();
            int first = 1, second = 2;
            keys->insert_data(reinterpret_cast<const char*>(&first), sizeof(first));
            keys->insert_data(reinterpret_cast<const char*>(&second), sizeof(second));
            nested = ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
        }
    } else {
        values->insert_default();
        MutableColumns children;
        children.push_back(std::move(values));
        nested = ColumnStruct::create(std::move(children));
    }
    auto nulls = ColumnUInt8::create();
    nulls->get_data().assign({0, 1, 0});
    return ColumnNullable::create(std::move(nested), std::move(nulls));
}

static void expect_nested_spatial_binary_read(TableReaderCastTestHelper& reader,
                                              PrimitiveType primitive, int container,
                                              const std::string& wkb) {
    const auto source_leaf = make_nullable(std::make_shared<DataTypeSpatial>(primitive));
    const auto target_leaf = make_nullable(std::make_shared<DataTypeVarbinary>());
    SCOPED_TRACE(testing::Message() << primitive << " container=" << container);
    const auto key_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto type = [&](const DataTypePtr& leaf) -> DataTypePtr {
        if (container == 0) return make_nullable(std::make_shared<DataTypeArray>(leaf));
        if (container == 1) return make_nullable(std::make_shared<DataTypeMap>(key_type, leaf));
        return make_nullable(std::make_shared<DataTypeStruct>(DataTypes {leaf}, Strings {"shape"}));
    };
    ColumnMapping leaf;
    leaf.file_local_id = container == 1 ? 1 : 0;
    leaf.table_column_name = "shape";
    leaf.file_type = source_leaf;
    leaf.table_type = target_leaf;
    ColumnMapping mapping;
    mapping.file_type = type(source_leaf);
    mapping.table_type = type(target_leaf);
    mapping.child_mappings = {leaf};
    if (container == 1) {
        ColumnMapping key;
        key.file_local_id = 0;
        key.file_type = key_type;
        key.table_type = key_type;
        key.is_trivial = true;
        mapping.child_mappings.insert(mapping.child_mappings.begin(), key);
    }
    ColumnPtr input = make_binary_read_container(source_leaf, container, wkb);
    ColumnPtr result;
    Status status;
    if (container == 0)
        status = reader._materialize_array_mapping_column(mapping, input, 3, &result);
    else if (container == 1)
        status = reader._materialize_map_mapping_column(mapping, input, 3, &result);
    else
        status = reader._materialize_struct_mapping_column(mapping, input, 3, &result);
    ASSERT_TRUE(status.ok()) << status;
    input.reset();
    const auto expected = make_binary_read_container(target_leaf, container, wkb);
    for (size_t row = 0; row < 3; ++row) {
        EXPECT_EQ(mapping.table_type->to_string(*result, row),
                  mapping.table_type->to_string(*expected, row));
    }
}

TEST(NativeTableReaderTest, NestedSpatialLeavesPreserveExplicitBinarySchema) {
    const std::string wkb(
            "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@", 21);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({.projected_columns = {},
                             .conjuncts = {},
                             .format = FileFormat::PARQUET,
                             .scan_params = nullptr,
                             .io_ctx = nullptr,
                             .runtime_state = &state,
                             .scanner_profile = nullptr})
                        .ok());
    for (auto primitive : {TYPE_GEOMETRY, TYPE_GEOGRAPHY}) {
        for (int container = 0; container < 3; ++container) {
            expect_nested_spatial_binary_read(reader, primitive, container, wkb);
        }
    }
}

TEST(NativeTableReaderTest, ComplexRematerializeCarriesAncestorMaskThroughRequiredStruct) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_inner_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"value"}));
    const auto table_inner_type =
            std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"value"});
    const auto file_outer_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {file_inner_type}, Strings {"inner"}));
    const auto table_outer_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {table_inner_type}, Strings {"inner"}));

    ColumnMapping value_mapping;
    value_mapping.file_local_id = 0;
    value_mapping.file_column_name = "outer.inner.value";
    value_mapping.table_column_name = "value";
    value_mapping.file_type = nullable_int_type;
    value_mapping.table_type = int_type;
    value_mapping.is_trivial = true;
    ColumnMapping inner_mapping;
    inner_mapping.file_local_id = 0;
    inner_mapping.file_column_name = "outer.inner";
    inner_mapping.table_column_name = "inner";
    inner_mapping.file_type = file_inner_type;
    inner_mapping.table_type = table_inner_type;
    inner_mapping.child_mappings = {value_mapping};
    ColumnMapping outer_mapping;
    outer_mapping.file_type = file_outer_type;
    outer_mapping.table_type = table_outer_type;
    outer_mapping.child_mappings = {inner_mapping};

    auto values = ColumnInt32::create();
    values->get_data().assign({0, 7});
    MutableColumns inner_children;
    auto value_null_map = ColumnUInt8::create();
    value_null_map->get_data().assign({1, 0});
    inner_children.push_back(ColumnNullable::create(std::move(values), std::move(value_null_map)));
    auto inner_null_map = ColumnUInt8::create();
    inner_null_map->get_data().assign({1, 0});
    auto inner = ColumnNullable::create(ColumnStruct::create(std::move(inner_children)),
                                        std::move(inner_null_map));
    MutableColumns outer_children;
    outer_children.push_back(std::move(inner));
    auto outer_null_map = ColumnUInt8::create();
    outer_null_map->get_data().assign({1, 0});
    ColumnPtr file_column = ColumnNullable::create(ColumnStruct::create(std::move(outer_children)),
                                                   std::move(outer_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status = reader._materialize_struct_mapping_column(outer_mapping, file_column, 2,
                                                                  &result_column);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result_outer = assert_cast<const ColumnNullable&>(*result_column);
    const auto& result_outer_struct =
            assert_cast<const ColumnStruct&>(result_outer.get_nested_column());
    const auto& result_inner = assert_cast<const ColumnStruct&>(result_outer_struct.get_column(0));
    EXPECT_EQ(assert_cast<const ColumnInt32&>(result_inner.get_column(0)).get_element(1), 7);
}

TEST(NativeTableReaderTest, ComplexRematerializeValidatesRequiredCollectionRootNulls) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_array_type = make_nullable(std::make_shared<DataTypeArray>(nullable_int_type));
    const auto table_array_type = std::make_shared<DataTypeArray>(nullable_int_type);
    ColumnMapping element_mapping;
    element_mapping.file_local_id = 0;
    element_mapping.file_type = nullable_int_type;
    element_mapping.table_type = int_type;
    element_mapping.is_trivial = true;
    ColumnMapping array_mapping;
    array_mapping.file_type = file_array_type;
    array_mapping.table_type = table_array_type;
    array_mapping.child_mappings = {element_mapping};

    auto nested_values = ColumnInt32::create();
    nested_values->get_data().assign({1, 1});
    auto values = ColumnNullable::create(std::move(nested_values), ColumnUInt8::create(2, 0));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({1, 2});
    auto source_null_map = ColumnUInt8::create();
    source_null_map->get_data().assign({1, 0});
    ColumnPtr file_column = ColumnNullable::create(
            ColumnArray::create(std::move(values), std::move(offsets)), std::move(source_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    EXPECT_FALSE(
            reader._materialize_array_mapping_column(array_mapping, file_column, 2, &result_column)
                    .ok());
    NullMap ancestor_null_map(2, 0);
    ancestor_null_map[0] = 1;
    const auto status = reader._materialize_array_mapping_column(
            array_mapping, file_column, 2, &result_column, &ancestor_null_map);
    EXPECT_TRUE(status.ok()) << status.to_string();
}

TEST(NativeTableReaderTest, ComplexRematerializeMasksArrayEntriesHiddenByNullRow) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_element_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"value"}));
    const auto table_element_type =
            std::make_shared<DataTypeStruct>(DataTypes {bigint_type}, Strings {"value"});
    const auto file_array_type = make_nullable(std::make_shared<DataTypeArray>(file_element_type));
    const auto table_array_type =
            make_nullable(std::make_shared<DataTypeArray>(table_element_type));

    ColumnMapping value_mapping;
    value_mapping.table_column_name = "value";
    value_mapping.file_local_id = 0;
    value_mapping.file_type = nullable_int_type;
    value_mapping.table_type = bigint_type;
    value_mapping.is_trivial = false;
    ColumnMapping element_mapping;
    element_mapping.file_local_id = 0;
    element_mapping.file_type = file_element_type;
    element_mapping.table_type = table_element_type;
    element_mapping.child_mappings = {value_mapping};
    ColumnMapping array_mapping;
    array_mapping.file_type = file_array_type;
    array_mapping.table_type = table_array_type;
    array_mapping.child_mappings = {element_mapping};

    auto values = ColumnInt32::create();
    values->get_data().assign({0, 7});
    auto value_null_map = ColumnUInt8::create();
    value_null_map->get_data().assign({1, 0});
    MutableColumns element_children;
    element_children.push_back(
            ColumnNullable::create(std::move(values), std::move(value_null_map)));
    auto elements = ColumnNullable::create(ColumnStruct::create(std::move(element_children)),
                                           ColumnUInt8::create(2, 0));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({1, 2});
    auto array_null_map = ColumnUInt8::create();
    array_null_map->get_data().assign({1, 0});
    ColumnPtr file_column =
            ColumnNullable::create(ColumnArray::create(std::move(elements), std::move(offsets)),
                                   std::move(array_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status =
            reader._materialize_array_mapping_column(array_mapping, file_column, 2, &result_column);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(assert_cast<const ColumnNullable&>(*result_column).is_null_at(0));
}

TEST(NativeTableReaderTest, ComplexRematerializeMasksMapEntriesHiddenByNullRow) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_value_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"value"}));
    const auto table_value_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {bigint_type}, Strings {"value"}));
    const auto file_map_type =
            make_nullable(std::make_shared<DataTypeMap>(string_type, file_value_type));
    const auto table_map_type =
            make_nullable(std::make_shared<DataTypeMap>(string_type, table_value_type));

    ColumnMapping key_mapping;
    key_mapping.file_local_id = 0;
    key_mapping.file_type = string_type;
    key_mapping.table_type = string_type;
    key_mapping.is_trivial = true;
    ColumnMapping nested_value_mapping;
    nested_value_mapping.table_column_name = "value";
    nested_value_mapping.file_local_id = 0;
    nested_value_mapping.file_type = nullable_int_type;
    nested_value_mapping.table_type = bigint_type;
    nested_value_mapping.is_trivial = false;
    ColumnMapping value_mapping;
    value_mapping.file_local_id = 1;
    value_mapping.file_type = file_value_type;
    value_mapping.table_type = table_value_type;
    value_mapping.child_mappings = {nested_value_mapping};
    ColumnMapping map_mapping;
    map_mapping.file_type = file_map_type;
    map_mapping.table_type = table_map_type;
    map_mapping.child_mappings = {key_mapping, value_mapping};

    auto keys = ColumnString::create();
    keys->insert_data("hidden", 6);
    keys->insert_data("visible", 7);
    auto values = ColumnInt32::create();
    values->get_data().assign({0, 9});
    auto value_null_map = ColumnUInt8::create();
    value_null_map->get_data().assign({1, 0});
    MutableColumns value_children;
    value_children.push_back(ColumnNullable::create(std::move(values), std::move(value_null_map)));
    auto map_values = ColumnNullable::create(ColumnStruct::create(std::move(value_children)),
                                             ColumnUInt8::create(2, 0));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({1, 2});
    auto map_null_map = ColumnUInt8::create();
    map_null_map->get_data().assign({1, 0});
    ColumnPtr file_column = ColumnNullable::create(
            ColumnMap::create(ColumnNullable::create(std::move(keys), ColumnUInt8::create(2, 0)),
                              std::move(map_values), std::move(offsets)),
            std::move(map_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status =
            reader._materialize_map_mapping_column(map_mapping, file_column, 2, &result_column);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(assert_cast<const ColumnNullable&>(*result_column).is_null_at(0));
}

TEST(NativeTableReaderTest, ComplexRematerializeMasksRetainedMapKeyForValueOnlyProjection) {
    const auto string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto file_map_type =
            make_nullable(std::make_shared<DataTypeMap>(nullable_string_type, nullable_int_type));
    const auto table_map_type =
            make_nullable(std::make_shared<DataTypeMap>(string_type, nullable_int_type));

    ColumnMapping value_mapping;
    value_mapping.file_local_id = 1;
    value_mapping.file_type = nullable_int_type;
    value_mapping.table_type = nullable_int_type;
    value_mapping.is_trivial = true;
    ColumnMapping map_mapping;
    map_mapping.file_type = file_map_type;
    map_mapping.table_type = table_map_type;
    map_mapping.child_mappings = {value_mapping};

    auto keys = ColumnString::create();
    keys->insert_default();
    keys->insert_data("visible", 7);
    auto key_null_map = ColumnUInt8::create();
    key_null_map->get_data().assign({1, 0});
    auto values = ColumnInt32::create();
    values->get_data().assign({0, 9});
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({1, 2});
    auto map_null_map = ColumnUInt8::create();
    map_null_map->get_data().assign({1, 0});
    ColumnPtr file_column = ColumnNullable::create(
            ColumnMap::create(ColumnNullable::create(std::move(keys), std::move(key_null_map)),
                              ColumnNullable::create(std::move(values), ColumnUInt8::create(2, 0)),
                              std::move(offsets)),
            std::move(map_null_map));

    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TableReaderCastTestHelper reader;
    ASSERT_TRUE(reader.init({
                                    .projected_columns = {},
                                    .conjuncts = {},
                                    .format = FileFormat::PARQUET,
                                    .scan_params = nullptr,
                                    .io_ctx = nullptr,
                                    .runtime_state = &state,
                                    .scanner_profile = nullptr,
                            })
                        .ok());

    ColumnPtr result_column;
    const auto status = reader._materialize_present_child_mapping_column(map_mapping, file_column,
                                                                         2, &result_column);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(assert_cast<const ColumnNullable&>(*result_column).is_null_at(0));
}

TEST(NativeTableReaderTest, CollectionParentMaskFastPathSkipsEntryScratchForClearMasks) {
    NullMap container_null_map(2, 0);
    NullMap ancestor_null_map(2, 0);
    ColumnArray::Offsets64 offsets {500000, 1000000};
    NullMap projected_null_map;

    const auto* result =
            TableReaderCastTestHelper::_project_collection_parent_null_map_for_hidden_entries(
                    &container_null_map, &ancestor_null_map, 2, offsets, offsets.back(),
                    &projected_null_map);

    EXPECT_EQ(nullptr, result);
    EXPECT_TRUE(projected_null_map.empty());
}

TEST(NativeTableReaderTest, CollectionParentMaskSkipsLargeArrayWhenOnlyEmptyRowIsHidden) {
    constexpr size_t entries = 500000;
    auto values = ColumnInt32::create(entries, 0);
    auto value_null_map = ColumnUInt8::create(entries, 0);
    value_null_map->get_data().back() = 1;
    ColumnPtr nullable_values =
            ColumnNullable::create(std::move(values), std::move(value_null_map));
    NullMap parent_null_map {1, 0};
    ColumnArray::Offsets64 offsets {0, entries};
    NullMap projected_null_map;

    EXPECT_FALSE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            &parent_null_map, nullable_values, std::make_shared<DataTypeInt32>(), 2, offsets));
    const auto* result =
            TableReaderCastTestHelper::_project_collection_parent_null_map_for_hidden_entries(
                    nullptr, &parent_null_map, 2, offsets, entries, &projected_null_map);

    EXPECT_EQ(nullptr, result);
    EXPECT_TRUE(projected_null_map.empty());
}

TEST(NativeTableReaderTest, CollectionParentMaskSkipsLargeMapWhenOnlyEmptyRowIsHidden) {
    constexpr size_t entries = 500000;
    auto values = ColumnInt32::create(entries, 0);
    auto value_null_map = ColumnUInt8::create(entries, 0);
    value_null_map->get_data().back() = 1;
    ColumnPtr nullable_values =
            ColumnNullable::create(std::move(values), std::move(value_null_map));
    NullMap parent_null_map {1, 0};
    ColumnArray::Offsets64 offsets {0, entries};
    NullMap projected_null_map;

    EXPECT_FALSE(TableReaderCastTestHelper::_requires_collection_parent_null_map(
            &parent_null_map, nullable_values, std::make_shared<DataTypeInt32>(), 2, offsets));
    const auto* result =
            TableReaderCastTestHelper::_project_collection_parent_null_map_for_hidden_entries(
                    nullptr, &parent_null_map, 2, offsets, entries, &projected_null_map);

    EXPECT_EQ(nullptr, result);
    EXPECT_TRUE(projected_null_map.empty());
}

TEST(NativeTableReaderTest, ArrayElementMaterializationPreservesNullMap) {
    const auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type, string_type},
                                                              Strings {"i_info", "s_info"});
    const auto nullable_struct_type = make_nullable(struct_type);
    const auto array_type = make_nullable(std::make_shared<DataTypeArray>(nullable_struct_type));

    auto table_column = make_table_column(0, "ss_info", array_type);
    auto table_element = make_table_column(0, "element", struct_type);
    table_element.type = struct_type;
    table_column.children = {table_element};

    auto file_column = make_file_column(0, "ss_info", array_type);
    auto file_element = make_file_column(0, "element", nullable_struct_type);
    file_element.children = {
            make_file_column(0, "i_info", int_type),
            make_file_column(1, "s_info", string_type),
    };
    file_column.children = {file_element};

    TableColumnMapper mapper({.mode = TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping({table_column}, {}, {file_column}).ok());
    ASSERT_EQ(mapper.mappings().size(), 1);
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 1);

    auto int_values = ColumnInt32::create();
    int_values->get_data().assign({0, 0, 5});
    auto string_values = ColumnString::create();
    string_values->insert_default();
    string_values->insert_default();
    string_values->insert_data("doris-nereids-5", 15);
    MutableColumns struct_children;
    struct_children.push_back(
            ColumnNullable::create(std::move(int_values), ColumnUInt8::create(3, 0)));
    struct_children.push_back(
            ColumnNullable::create(std::move(string_values), ColumnUInt8::create(3, 0)));
    auto element_null_map = ColumnUInt8::create();
    element_null_map->get_data().assign({1, 1, 0});
    auto elements = ColumnNullable::create(ColumnStruct::create(std::move(struct_children)),
                                           std::move(element_null_map));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(3);
    auto root_null_map = ColumnUInt8::create(1, 0);
    ColumnPtr file_data = ColumnNullable::create(
            ColumnArray::create(std::move(elements), std::move(offsets)), std::move(root_null_map));

    TableReaderCastTestHelper reader;
    ColumnPtr result;
    ASSERT_TRUE(
            reader._materialize_array_mapping_column(mapper.mappings()[0], file_data, 1, &result)
                    .ok());
    const auto& result_array = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*result).get_nested_column());
    const auto& result_elements = assert_cast<const ColumnNullable&>(result_array.get_data());
    EXPECT_TRUE(result_elements.is_null_at(0));
    EXPECT_TRUE(result_elements.is_null_at(1));
    EXPECT_FALSE(result_elements.is_null_at(2));
    const auto& result_struct =
            assert_cast<const ColumnStruct&>(result_elements.get_nested_column());
    const auto& result_ints = assert_cast<const ColumnInt32&>(
            assert_cast<const ColumnNullable&>(result_struct.get_column(0)).get_nested_column());
    EXPECT_EQ(result_ints.get_element(2), 5);
    const auto& result_strings = assert_cast<const ColumnString&>(
            assert_cast<const ColumnNullable&>(result_struct.get_column(1)).get_nested_column());
    EXPECT_EQ(result_strings.get_data_at(2).to_string(), "doris-nereids-5");
}
} // namespace doris::format
