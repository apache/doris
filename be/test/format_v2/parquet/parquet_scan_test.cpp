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

#include "format_v2/parquet/parquet_scan.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <gtest/gtest.h>
#include <parquet/api/reader.h>
#include <parquet/api/writer.h>
#include <parquet/arrow/writer.h>
#include <parquet/encoding.h>
#include <unistd.h>

#include <atomic>
#include <bit>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <queue>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/metrics/doris_metrics.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "exprs/bloom_filter_func.h"
#include "exprs/create_predicate_function.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vbloom_predicate.h"
#include "exprs/vcompound_pred.h"
#include "exprs/vdirect_in_predicate.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vin_predicate.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "exprs/vtopn_pred.h"
#include "format_v2/column_mapper.h"
#include "format_v2/expr/cast.h"
#include "format_v2/expr/delete_predicate.h"
#include "format_v2/file_reader.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/parquet/parquet_column_schema.h"
#include "format_v2/parquet/parquet_reader.h"
#include "format_v2/parquet/reader/native/block_split_bloom_filter.h"
#include "format_v2/parquet/reader/native_column_reader.h"
#include "format_v2/predicate_snapshot.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/Types_types.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/cache/cached_remote_file_reader.h"
#include "io/cache/fs_file_cache_storage.h"
#include "io/fs/local_file_system.h"
#include "io/fs/tracing_file_reader.h"
#include "io/io_common.h"
#include "runtime/runtime_state.h"
#include "storage/index/zone_map/zonemap_eval_context.h"
#include "storage/index/zone_map/zonemap_filter_result.h"
#include "storage/segment/condition_cache.h"
#include "storage/utils.h"
#include "testutil/benchmark_control.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/scoped_condition_cache.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/threadpool.h"
#include "util/thrift_util.h"

namespace doris {
namespace {

format::LocalColumnIndex field_projection(int32_t column_id) {
    return format::LocalColumnIndex {.index = column_id};
}

const ColumnInt32& int32_data_column(const IColumn& column) {
    if (const auto* nullable_column = check_and_get_column<ColumnNullable>(&column)) {
        return assert_cast<const ColumnInt32&>(nullable_column->get_nested_column());
    }
    return assert_cast<const ColumnInt32&>(column);
}

const ColumnInt64& int64_data_column(const IColumn& column) {
    if (const auto* nullable_column = check_and_get_column<ColumnNullable>(&column)) {
        return assert_cast<const ColumnInt64&>(nullable_column->get_nested_column());
    }
    return assert_cast<const ColumnInt64&>(column);
}

const ColumnString& string_data_column(const IColumn& column) {
    if (const auto* nullable_column = check_and_get_column<ColumnNullable>(&column)) {
        return assert_cast<const ColumnString&>(nullable_column->get_nested_column());
    }
    return assert_cast<const ColumnString&>(column);
}

TEST(ParquetScanMetadataSafetyTest, CheckedChunkRangesDrivePrefetchAndSplitAssignment) {
    tparquet::FileMetaData metadata;
    tparquet::SchemaElement root;
    root.__set_name("schema");
    root.__set_num_children(1);
    tparquet::SchemaElement leaf;
    leaf.__set_name("value");
    leaf.__set_type(tparquet::Type::INT32);
    leaf.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    metadata.__set_schema({root, leaf});

    tparquet::ColumnMetaData column;
    column.__set_type(tparquet::Type::INT32);
    column.__set_data_page_offset(100);
    column.__set_dictionary_page_offset(-1);
    column.__set_total_compressed_size(20);
    tparquet::ColumnChunk chunk;
    chunk.__set_meta_data(column);
    tparquet::RowGroup row_group;
    row_group.__set_num_rows(1);
    row_group.__set_columns({chunk});
    metadata.__set_row_groups({row_group});

    auto schema = std::make_unique<format::parquet::ParquetColumnSchema>();
    schema->local_id = 0;
    schema->leaf_column_id = 0;
    schema->type = std::make_shared<DataTypeInt32>();
    std::vector<std::unique_ptr<format::parquet::ParquetColumnSchema>> file_schema;
    file_schema.push_back(std::move(schema));
    std::vector<format::parquet::ParquetPageCacheRange> ranges;
    ASSERT_TRUE(format::parquet::detail::build_native_prefetch_ranges(
                        metadata, file_schema, {field_projection(0)}, 0, 200, false, &ranges)
                        .ok());
    ASSERT_EQ(ranges.size(), 1);
    EXPECT_EQ(ranges[0].offset, 100);
    EXPECT_EQ(ranges[0].size, 20);

    std::vector<int64_t> first_rows;
    std::vector<int> selected;
    format::parquet::ParquetScanRange first_split {
            .start_offset = 0, .size = 100, .file_size = 200};
    ASSERT_TRUE(format::parquet::detail::select_native_row_groups_by_scan_range(
                        metadata, first_split, &first_rows, &selected)
                        .ok());
    EXPECT_TRUE(selected.empty());
    format::parquet::ParquetScanRange second_split {
            .start_offset = 100, .size = 100, .file_size = 200};
    ASSERT_TRUE(format::parquet::detail::select_native_row_groups_by_scan_range(
                        metadata, second_split, &first_rows, &selected)
                        .ok());
    EXPECT_EQ(selected, std::vector<int>({0}));

    metadata.row_groups[0].columns[0].meta_data.__set_data_page_offset(190);
    EXPECT_FALSE(format::parquet::detail::build_native_prefetch_ranges(
                         metadata, file_schema, {field_projection(0)}, 0, 200, false, &ranges)
                         .ok());
}

TEST(ParquetScanMetadataSafetyTest, RootOnlyRowGroupsBelongToFirstNonemptyRange) {
    tparquet::FileMetaData metadata;
    tparquet::SchemaElement root;
    root.__set_name("schema");
    root.__set_num_children(0);
    metadata.__set_schema({root});
    tparquet::RowGroup row_group;
    row_group.__set_num_rows(2);
    metadata.__set_row_groups({row_group, row_group});

    struct TestCase {
        int64_t start;
        int64_t size;
        std::vector<int> expected;
    };
    const std::vector<int64_t> first_rows {0, 2};
    for (const auto& test_case :
         std::vector<TestCase> {{0, 50, {0, 1}}, {50, 50, {}}, {0, 0, {}}, {0, 100, {0, 1}}}) {
        const format::parquet::ParquetScanRange range {
                .start_offset = test_case.start, .size = test_case.size, .file_size = 100};
        std::vector<int> selected;
        const auto status = format::parquet::detail::select_native_row_groups_by_scan_range(
                metadata, range, first_rows, &selected);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(selected, test_case.expected);
    }

    // A schema with a physical field still requires column chunks in a partial range.
    metadata.schema[0].__set_num_children(1);
    tparquet::SchemaElement leaf;
    leaf.__set_name("value");
    leaf.__set_type(tparquet::Type::INT32);
    metadata.schema.push_back(leaf);
    const format::parquet::ParquetScanRange range {.start_offset = 0, .size = 50, .file_size = 100};
    std::vector<int> selected;
    const auto status = format::parquet::detail::select_native_row_groups_by_scan_range(
            metadata, range, first_rows, &selected);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("has no column chunks"), std::string::npos);
}

TEST(ParquetScanMetadataSafetyTest, ExactRowGroupUsesPrecomputedFirstRows) {
    tparquet::FileMetaData metadata;
    tparquet::RowGroup unrelated_before;
    unrelated_before.__set_num_rows(-1);
    tparquet::RowGroup selected_group;
    selected_group.__set_num_rows(7);
    tparquet::RowGroup unrelated_after;
    unrelated_after.__set_num_rows(-1);
    metadata.__set_row_groups({unrelated_before, selected_group, unrelated_after});

    const std::vector<int64_t> first_rows {0, 10, 17};
    const format::parquet::ParquetScanRange exact_group {
            .start_offset = 0, .size = -1, .file_size = 1, .row_group_id = 1};
    std::vector<int> selected;
    ASSERT_TRUE(format::parquet::detail::select_native_row_groups_by_scan_range(
                        metadata, exact_group, first_rows, &selected)
                        .ok());
    EXPECT_EQ(selected, std::vector<int>({1}));
}

TEST(ParquetScanMetadataSafetyTest, CoalescedSplitSelectsExactRowGroups) {
    tparquet::FileMetaData metadata;
    tparquet::RowGroup row_group;
    row_group.__set_num_rows(1);
    metadata.__set_row_groups({row_group, row_group, row_group, row_group});

    const std::vector<int64_t> first_rows {0, 1, 2, 3};
    const format::parquet::ParquetScanRange coalesced {.start_offset = 0,
                                                       .size = -1,
                                                       .file_size = 1,
                                                       .row_group_id = 1,
                                                       .row_group_id_end = 3};
    std::vector<int> selected;
    ASSERT_TRUE(format::parquet::detail::select_native_row_groups_by_scan_range(
                        metadata, coalesced, first_rows, &selected)
                        .ok());
    EXPECT_EQ(selected, std::vector<int>({1, 2, 3}));

    auto invalid = coalesced;
    invalid.row_group_id_end = 0;
    EXPECT_FALSE(format::parquet::detail::select_native_row_groups_by_scan_range(
                         metadata, invalid, first_rows, &selected)
                         .ok());
    invalid.row_group_id_end = 4;
    EXPECT_FALSE(format::parquet::detail::select_native_row_groups_by_scan_range(
                         metadata, invalid, first_rows, &selected)
                         .ok());
}

class Int32ZoneMapExpr final : public VExpr {
public:
    enum class Op { GE, GT, LT };

    Int32ZoneMapExpr(int column_id, Op op, int32_t value)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED),
              _column_id(column_id),
              _op(op),
              _value(value) {
        _fn.name.function_name = op == Op::GE ? "ge" : op == Op::GT ? "gt" : "lt";
        const auto int_type = std::make_shared<DataTypeInt32>();
        // Keep the test double structurally equivalent to a scalar comparison because Page Index
        // admission resolves the physical probe from expression children.
        add_child(VSlotRef::create_shared(column_id, column_id, -1, int_type, "c0"));
        add_child(VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(value)));
    }

    const std::string& expr_name() const override { return _expr_name; }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        DORIS_CHECK(block != nullptr);
        DORIS_CHECK(selector == nullptr);
        DORIS_CHECK(_column_id >= 0 && _column_id < static_cast<int>(block->columns()));
        const auto& data_column = int32_data_column(*block->get_by_position(_column_id).column);
        DORIS_CHECK(data_column.size() >= count);

        auto result = ColumnUInt8::create(count, 0);
        auto& result_data = result->get_data();
        for (size_t row = 0; row < count; ++row) {
            const auto value = data_column.get_element(row);
            if (_op == Op::GE) {
                result_data[row] = value >= _value;
            } else if (_op == Op::GT) {
                result_data[row] = value > _value;
            } else {
                result_data[row] = value < _value;
            }
        }
        result_column = std::move(result);
        return Status::OK();
    }

    bool can_evaluate_zonemap_filter() const override { return true; }

    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        column_ids.insert(_column_id);
    }

    ZoneMapFilterResult evaluate_zonemap_filter(const ZoneMapEvalContext& ctx) const override {
        auto zone_map = ctx.zone_map(_column_id);
        if (zone_map == nullptr) {
            return unsupported_zonemap_filter(ctx);
        }
        if (!zone_map->has_not_null) {
            return ZoneMapFilterResult::kNoMatch;
        }
        const auto literal = Field::create_field<TYPE_INT>(_value);
        if (_op == Op::GE) {
            return zone_map->max_value < literal ? ZoneMapFilterResult::kNoMatch
                                                 : ZoneMapFilterResult::kMayMatch;
        }
        if (_op == Op::GT) {
            return zone_map->max_value <= literal ? ZoneMapFilterResult::kNoMatch
                                                  : ZoneMapFilterResult::kMayMatch;
        }
        return zone_map->min_value >= literal ? ZoneMapFilterResult::kNoMatch
                                              : ZoneMapFilterResult::kMayMatch;
    }

private:
    int _column_id;
    Op _op;
    int32_t _value;
    const std::string _expr_name = "Int32ZoneMapExpr";
};

class Int32PairSumExpr final : public VExpr {
public:
    Int32PairSumExpr(int left_column_id, int right_column_id, int32_t upper_bound)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _left_column_id(left_column_id),
              _right_column_id(right_column_id),
              _upper_bound(upper_bound) {}

    const std::string& expr_name() const override { return _expr_name; }

    bool is_constant() const override { return false; }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        DORIS_CHECK(block != nullptr);
        DORIS_CHECK(selector == nullptr);
        DORIS_CHECK(_left_column_id >= 0 && _left_column_id < static_cast<int>(block->columns()));
        DORIS_CHECK(_right_column_id >= 0 && _right_column_id < static_cast<int>(block->columns()));
        const auto& left_column =
                int32_data_column(*block->get_by_position(_left_column_id).column);
        const auto& right_column =
                int32_data_column(*block->get_by_position(_right_column_id).column);
        DORIS_CHECK(left_column.size() >= count);
        DORIS_CHECK(right_column.size() >= count);

        auto result = ColumnUInt8::create(count, 0);
        auto& result_data = result->get_data();
        for (size_t row = 0; row < count; ++row) {
            result_data[row] =
                    left_column.get_element(row) + right_column.get_element(row) < _upper_bound;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        column_ids.insert(_left_column_id);
        column_ids.insert(_right_column_id);
    }

private:
    int _left_column_id;
    int _right_column_id;
    int32_t _upper_bound;
    const std::string _expr_name = "Int32PairSumExpr";
};

class Int32DirectGreaterExpr final : public VExpr {
public:
    Int32DirectGreaterExpr(int column_id, int32_t lower_bound)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _column_id(column_id),
              _lower_bound(lower_bound) {}

    const std::string& expr_name() const override { return _expr_name; }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        DORIS_CHECK(block != nullptr);
        const auto& input = int32_data_column(*block->get_by_position(_column_id).column);
        auto result = ColumnUInt8::create(count, 0);
        for (size_t row = 0; row < count; ++row) {
            result->get_data()[row] = input.get_element(row) > _lower_bound;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    bool can_execute_on_raw_fixed_values(const DataTypePtr& data_type,
                                         int column_id) const override {
        return column_id == _column_id &&
               remove_nullable(data_type)->get_primitive_type() == TYPE_INT;
    }

    Status execute_on_raw_fixed_values(const uint8_t* values, size_t num_values, size_t value_width,
                                       const DataTypePtr&, int, uint8_t* matches) const override {
        DORIS_CHECK_EQ(value_width, sizeof(int32_t));
        for (size_t row = 0; row < num_values; ++row) {
            matches[row] &= unaligned_load<int32_t>(values + row * sizeof(int32_t)) > _lower_bound;
        }
        return Status::OK();
    }

    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        column_ids.insert(_column_id);
    }

private:
    int _column_id;
    int32_t _lower_bound;
    const std::string _expr_name = "Int32DirectGreaterExpr";
};

class Int64DirectGreaterExpr final : public VExpr {
public:
    Int64DirectGreaterExpr(int column_id, int64_t lower_bound)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _column_id(column_id),
              _lower_bound(lower_bound) {}

    const std::string& expr_name() const override { return _expr_name; }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        DORIS_CHECK(block != nullptr);
        const auto& input = int64_data_column(*block->get_by_position(_column_id).column);
        auto result = ColumnUInt8::create(count, 0);
        for (size_t row = 0; row < count; ++row) {
            result->get_data()[row] = input.get_element(row) > _lower_bound;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    bool can_execute_on_raw_fixed_values(const DataTypePtr& data_type,
                                         int column_id) const override {
        return column_id == _column_id &&
               remove_nullable(data_type)->get_primitive_type() == TYPE_BIGINT;
    }

    Status execute_on_raw_fixed_values(const uint8_t* values, size_t num_values, size_t value_width,
                                       const DataTypePtr&, int, uint8_t* matches) const override {
        if (value_width != sizeof(int64_t)) {
            return Status::Corruption("BIGINT raw predicate received {}-byte values", value_width);
        }
        for (size_t row = 0; row < num_values; ++row) {
            matches[row] &= unaligned_load<int64_t>(values + row * sizeof(int64_t)) > _lower_bound;
        }
        return Status::OK();
    }

    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        column_ids.insert(_column_id);
    }

private:
    int _column_id;
    int64_t _lower_bound;
    const std::string _expr_name = "Int64DirectGreaterExpr";
};

class AlwaysTrueSingleColumnExpr final : public VExpr {
public:
    explicit AlwaysTrueSingleColumnExpr(int column_id)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _column_id(column_id) {}

    const std::string& expr_name() const override { return _expr_name; }

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        result_column = ColumnUInt8::create(count, 1);
        return Status::OK();
    }

    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        column_ids.insert(_column_id);
    }

private:
    int _column_id;
    const std::string _expr_name = "AlwaysTrueSingleColumnExpr";
};

class ReaderValuesStringGreaterExpr final : public VExpr {
public:
    ReaderValuesStringGreaterExpr(int column_id, std::string lower_bound)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::PREDICATE),
              _column_id(column_id),
              _lower_bound(std::move(lower_bound)) {}

    const std::string& expr_name() const override { return _expr_name; }

    Status execute_column_impl(VExprContext*, const Block* block, const Selector*, size_t count,
                               ColumnPtr& result_column) const override {
        DORIS_CHECK(block != nullptr);
        const auto& input = string_data_column(*block->get_by_position(_column_id).column);
        auto result = ColumnUInt8::create(count, 0);
        for (size_t row = 0; row < count; ++row) {
            result->get_data()[row] = input.get_data_at(row).to_string_view() > _lower_bound;
        }
        result_column = std::move(result);
        return Status::OK();
    }

    void collect_slot_column_ids(std::set<int>& column_ids) const override {
        column_ids.insert(_column_id);
    }

private:
    int _column_id;
    std::string _lower_bound;
    const std::string _expr_name = "ReaderValuesStringGreaterExpr";
};

VExprContextSPtr create_int32_zonemap_conjunct(int column_id, Int32ZoneMapExpr::Op op,
                                               int32_t value) {
    return VExprContext::create_shared(std::make_shared<Int32ZoneMapExpr>(column_id, op, value));
}

VExprSPtr create_binary_predicate(const std::string& function_name, TExprOpcode::type opcode,
                                  VExprSPtr left, VExprSPtr right);

VExprContextSPtr create_int32_function_conjunct(int column_id, const std::string& function_name,
                                                TExprOpcode::type opcode, int32_t value,
                                                bool mark_prepared = true) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto result_type = make_nullable(std::make_shared<DataTypeUInt8>());
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({nullable_int_type->to_thrift(), int_type->to_thrift()});
    fn.__set_ret_type(result_type->to_thrift());
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(result_type->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(true);
    auto root = VectorizedFnCall::create_shared(node);
    root->add_child(
            VSlotRef::create_shared(column_id, column_id, -1, nullable_int_type, "plain_id"));
    root->add_child(VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(value)));
    auto context = VExprContext::create_shared(std::move(root));
    // Direct evaluation does not execute the expression, but a fallback must still fail this test
    // instead of silently using an unprepared test-only context.
    if (mark_prepared) {
        context->_prepared = true;
        context->_opened = true;
    }
    return context;
}

VExprContextSPtr create_int64_function_conjunct(int column_id, const std::string& function_name,
                                                TExprOpcode::type opcode, int64_t value) {
    const auto bigint_type = std::make_shared<DataTypeInt64>();
    const auto nullable_bigint_type = make_nullable(bigint_type);
    const auto result_type = make_nullable(std::make_shared<DataTypeUInt8>());
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({nullable_bigint_type->to_thrift(), bigint_type->to_thrift()});
    fn.__set_ret_type(result_type->to_thrift());
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(result_type->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(true);
    auto root = VectorizedFnCall::create_shared(node);
    root->add_child(
            VSlotRef::create_shared(column_id, column_id, -1, nullable_bigint_type, "dict_bigint"));
    root->add_child(VLiteral::create_shared(bigint_type, Field::create_field<TYPE_BIGINT>(value)));
    return VExprContext::create_shared(std::move(root));
}

VExprContextSPtr create_tinyint_function_conjunct(int column_id, const std::string& function_name,
                                                  TExprOpcode::type opcode, int8_t value) {
    const auto value_type = std::make_shared<DataTypeInt8>();
    const auto nullable_value_type = make_nullable(value_type);
    auto root = create_binary_predicate(
            function_name, opcode,
            VSlotRef::create_shared(column_id, column_id, -1, nullable_value_type, "tiny_key"),
            VLiteral::create_shared(value_type, Field::create_field<TYPE_TINYINT>(value)));
    auto context = VExprContext::create_shared(std::move(root));
    context->_prepared = true;
    context->_opened = true;
    return context;
}

VExprContextSPtr create_string_function_conjunct(int column_id, const std::string& function_name,
                                                 TExprOpcode::type opcode, const std::string& value,
                                                 bool literal_on_left = false) {
    const DataTypePtr string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    const auto result_type = make_nullable(std::make_shared<DataTypeUInt8>());
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({nullable_string_type->to_thrift(), string_type->to_thrift()});
    fn.__set_ret_type(result_type->to_thrift());
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(result_type->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(true);
    auto root = VectorizedFnCall::create_shared(node);
    auto slot =
            VSlotRef::create_shared(column_id, column_id, -1, nullable_string_type, "dict_text");
    auto literal = VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(value));
    if (literal_on_left) {
        root->add_child(std::move(literal));
        root->add_child(std::move(slot));
    } else {
        root->add_child(std::move(slot));
        root->add_child(std::move(literal));
    }
    return VExprContext::create_shared(std::move(root));
}

// split_by_string(slot, delimiter)[index] = literal built from the real builtin functions: the
// expensive string expression a cheap comparison should run ahead of.
VExprContextSPtr create_string_split_part_equals_conjunct(int column_id,
                                                          const std::string& delimiter,
                                                          int32_t index, const std::string& value) {
    const DataTypePtr string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_bool_type = make_nullable(std::make_shared<DataTypeUInt8>());
    // The FE types split_by_string over a nullable column as a nullable array, and the BE
    // function's default null handling produces exactly that column type.
    const auto array_type = make_nullable(std::make_shared<DataTypeArray>(nullable_string_type));
    auto function_node = [](const std::string& name, TExprNodeType::type node_type,
                            TExprOpcode::type opcode, const DataTypePtr& return_type,
                            const std::vector<DataTypePtr>& argument_types) {
        TFunctionName function_name;
        function_name.__set_function_name(name);
        TFunction function;
        function.__set_name(function_name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        std::vector<TTypeDesc> thrift_argument_types;
        for (const auto& argument_type : argument_types) {
            thrift_argument_types.push_back(argument_type->to_thrift());
        }
        function.__set_arg_types(thrift_argument_types);
        function.__set_ret_type(return_type->to_thrift());
        function.__set_has_var_args(false);
        TExprNode node;
        node.__set_node_type(node_type);
        node.__set_opcode(opcode);
        node.__set_type(return_type->to_thrift());
        node.__set_fn(function);
        node.__set_num_children(static_cast<int16_t>(argument_types.size()));
        node.__set_is_nullable(return_type->is_nullable());
        return node;
    };

    auto split = VectorizedFnCall::create_shared(function_node(
            "split_by_string", TExprNodeType::FUNCTION_CALL, TExprOpcode::INVALID_OPCODE,
            array_type, {nullable_string_type, string_type}));
    split->add_child(
            VSlotRef::create_shared(column_id, column_id, -1, nullable_string_type, "text"));
    split->add_child(
            VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(delimiter)));
    auto element = VectorizedFnCall::create_shared(
            function_node("element_at", TExprNodeType::FUNCTION_CALL, TExprOpcode::INVALID_OPCODE,
                          nullable_string_type, {array_type, int_type}));
    element->add_child(std::move(split));
    element->add_child(VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(index)));
    auto root = VectorizedFnCall::create_shared(function_node("eq", TExprNodeType::BINARY_PRED,
                                                              TExprOpcode::EQ, nullable_bool_type,
                                                              {nullable_string_type, string_type}));
    root->add_child(std::move(element));
    root->add_child(VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(value)));
    return VExprContext::create_shared(std::move(root));
}

VExprContextSPtr create_string_in_conjunct(int column_id, const std::vector<std::string>& values,
                                           bool is_not_in) {
    const DataTypePtr string_type = std::make_shared<DataTypeString>();
    const auto nullable_string_type = make_nullable(string_type);
    const auto result_type = make_nullable(std::make_shared<DataTypeUInt8>());
    TExprNode node;
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.__set_type(result_type->to_thrift());
    node.__set_num_children(static_cast<int16_t>(values.size() + 1));
    node.__set_is_nullable(true);
    TInPredicate in_predicate;
    in_predicate.__set_is_not_in(is_not_in);
    node.__set_in_predicate(in_predicate);
    auto root = VInPredicate::create_shared(node);
    root->add_child(
            VSlotRef::create_shared(column_id, column_id, -1, nullable_string_type, "plain_text"));
    for (const auto& value : values) {
        root->add_child(
                VLiteral::create_shared(string_type, Field::create_field<TYPE_STRING>(value)));
    }
    return VExprContext::create_shared(std::move(root));
}

DataTypePtr floating_data_type(PrimitiveType type) {
    if (type == TYPE_FLOAT) {
        return std::make_shared<DataTypeFloat32>();
    }
    DORIS_CHECK(type == TYPE_DOUBLE);
    return std::make_shared<DataTypeFloat64>();
}

VExprContextSPtr create_floating_function_conjunct(int column_id, PrimitiveType type,
                                                   const std::string& function_name,
                                                   TExprOpcode::type opcode, const Field& value) {
    const auto data_type = floating_data_type(type);
    auto root = create_binary_predicate(
            function_name, opcode,
            VSlotRef::create_shared(column_id, column_id, -1, make_nullable(data_type),
                                    "floating_key"),
            VLiteral::create_shared(data_type, value));
    return VExprContext::create_shared(std::move(root));
}

VExprContextSPtr create_floating_in_conjunct(int column_id, PrimitiveType type,
                                             const std::vector<Field>& values, bool is_not_in) {
    const auto data_type = floating_data_type(type);
    const auto result_type = make_nullable(std::make_shared<DataTypeUInt8>());
    TExprNode node;
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.__set_type(result_type->to_thrift());
    node.__set_num_children(static_cast<int16_t>(values.size() + 1));
    node.__set_is_nullable(true);
    TInPredicate in_predicate;
    in_predicate.__set_is_not_in(is_not_in);
    node.__set_in_predicate(in_predicate);
    auto root = VInPredicate::create_shared(node);
    root->add_child(VSlotRef::create_shared(column_id, column_id, -1, make_nullable(data_type),
                                            "floating_key"));
    for (const auto& value : values) {
        root->add_child(VLiteral::create_shared(data_type, value));
    }
    return VExprContext::create_shared(std::move(root));
}

VExprContextSPtr create_null_conjunct(int column_id, const DataTypePtr& data_type, bool is_null) {
    const auto nullable_type = make_nullable(remove_nullable(data_type));
    const auto result_type = std::make_shared<DataTypeUInt8>();
    const std::string function_name = is_null ? "is_null_pred" : "is_not_null_pred";
    TFunctionName fn_name;
    fn_name.__set_function_name(function_name);
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({nullable_type->to_thrift()});
    fn.__set_ret_type(result_type->to_thrift());
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::FUNCTION_CALL);
    node.__set_type(result_type->to_thrift());
    node.__set_fn(fn);
    node.__set_num_children(1);
    node.__set_is_nullable(false);
    auto root = VectorizedFnCall::create_shared(node);
    root->add_child(VSlotRef::create_shared(column_id, column_id, -1, nullable_type, "null_slot"));
    return VExprContext::create_shared(std::move(root));
}

VExprContextSPtr create_string_null_conjunct(int column_id, bool is_null) {
    return create_null_conjunct(column_id, std::make_shared<DataTypeString>(), is_null);
}

VExprContextSPtr create_int32_mod_greater_than_conjunct(int column_id) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto nullable_bool_type = make_nullable(std::make_shared<DataTypeUInt8>());
    auto function_node = [](const std::string& name, TExprNodeType::type node_type,
                            TExprOpcode::type opcode, const DataTypePtr& return_type,
                            const std::vector<DataTypePtr>& argument_types) {
        TFunctionName function_name;
        function_name.__set_function_name(name);
        TFunction function;
        function.__set_name(function_name);
        function.__set_binary_type(TFunctionBinaryType::BUILTIN);
        std::vector<TTypeDesc> thrift_argument_types;
        for (const auto& argument_type : argument_types) {
            thrift_argument_types.push_back(argument_type->to_thrift());
        }
        function.__set_arg_types(thrift_argument_types);
        function.__set_ret_type(return_type->to_thrift());
        function.__set_has_var_args(false);
        TExprNode node;
        node.__set_node_type(node_type);
        node.__set_opcode(opcode);
        node.__set_type(return_type->to_thrift());
        node.__set_fn(function);
        node.__set_num_children(static_cast<int16_t>(argument_types.size()));
        node.__set_is_nullable(return_type->is_nullable());
        return node;
    };

    auto modulo = VectorizedFnCall::create_shared(
            function_node("mod", TExprNodeType::ARITHMETIC_EXPR, TExprOpcode::MOD,
                          nullable_int_type, {nullable_int_type, int_type}));
    modulo->add_child(
            VSlotRef::create_shared(column_id, column_id, -1, nullable_int_type, "plain_id"));
    modulo->add_child(VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(-1)));

    auto greater_than = VectorizedFnCall::create_shared(
            function_node("gt", TExprNodeType::BINARY_PRED, TExprOpcode::GT, nullable_bool_type,
                          {nullable_int_type, int_type}));
    greater_than->add_child(std::move(modulo));
    greater_than->add_child(VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(0)));
    return VExprContext::create_shared(std::move(greater_than));
}

VExprContextSPtr create_int32_pair_sum_conjunct(int left_column_id, int right_column_id,
                                                int32_t upper_bound) {
    return VExprContext::create_shared(
            std::make_shared<Int32PairSumExpr>(left_column_id, right_column_id, upper_bound));
}

VExprContextSPtr create_compound_conjunct(TExprOpcode::type opcode, VExprSPtr left,
                                          VExprSPtr right) {
    const auto result_type = left->data_type()->is_nullable() || right->data_type()->is_nullable()
                                     ? make_nullable(std::make_shared<DataTypeUInt8>())
                                     : std::make_shared<DataTypeUInt8>();
    TExprNode node;
    node.__set_node_type(TExprNodeType::COMPOUND_PRED);
    node.__set_opcode(opcode);
    node.__set_type(result_type->to_thrift());
    node.__set_num_children(2);
    node.__set_is_nullable(result_type->is_nullable());
    auto compound = VCompoundPred::create_shared(node);
    compound->add_child(std::move(left));
    compound->add_child(std::move(right));
    return VExprContext::create_shared(std::move(compound));
}

VExprContextSPtr create_and_conjunct(VExprSPtr left, VExprSPtr right) {
    return create_compound_conjunct(TExprOpcode::COMPOUND_AND, std::move(left), std::move(right));
}

VExprSPtr create_binary_predicate(const std::string& function_name, TExprOpcode::type opcode,
                                  VExprSPtr left, VExprSPtr right) {
    const auto result_type = left->data_type()->is_nullable() || right->data_type()->is_nullable()
                                     ? make_nullable(std::make_shared<DataTypeUInt8>())
                                     : std::make_shared<DataTypeUInt8>();
    TFunctionName name;
    name.__set_function_name(function_name);
    TFunction function;
    function.__set_name(name);
    function.__set_binary_type(TFunctionBinaryType::BUILTIN);
    function.__set_arg_types({left->data_type()->to_thrift(), right->data_type()->to_thrift()});
    function.__set_ret_type(result_type->to_thrift());
    function.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(opcode);
    node.__set_type(result_type->to_thrift());
    node.__set_fn(function);
    node.__set_num_children(2);
    node.__set_is_nullable(result_type->is_nullable());
    auto predicate = VectorizedFnCall::create_shared(node);
    predicate->add_child(std::move(left));
    predicate->add_child(std::move(right));
    return predicate;
}

VExprSPtr create_int32_slot_comparison(const std::string& function_name, TExprOpcode::type opcode,
                                       int left_column_id, int right_column_id,
                                       const DataTypePtr& type) {
    return create_binary_predicate(
            function_name, opcode,
            VSlotRef::create_shared(left_column_id, left_column_id, -1, type,
                                    "c" + std::to_string(left_column_id)),
            VSlotRef::create_shared(right_column_id, right_column_id, -1, type,
                                    "c" + std::to_string(right_column_id)));
}

VExprContextSPtr create_int32_direct_greater_conjunct(int column_id, int32_t lower_bound) {
    return VExprContext::create_shared(
            std::make_shared<Int32DirectGreaterExpr>(column_id, lower_bound));
}

TExprNode make_runtime_in_node() {
    TExprNode node;
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.in_predicate.__set_is_not_in(false);
    node.__set_opcode(TExprOpcode::FILTER_IN);
    node.__set_is_nullable(false);
    return node;
}

VExprContextSPtr wrap_runtime_filter(VExprSPtr impl, const TExprNode& node, int filter_id) {
    auto context = VExprContext::create_shared(
            RuntimeFilterExpr::create_shared(node, std::move(impl), 0.0, false, filter_id));
    context->_prepared = true;
    context->_opened = true;
    return context;
}

VExprContextSPtr create_int32_runtime_in_conjunct(int column_id, const std::vector<int32_t>& values,
                                                  int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(PrimitiveType::TYPE_INT, false));
    for (const auto value : values) {
        filter->insert(&value);
    }
    auto node = make_runtime_in_node();
    auto impl = VDirectInPredicate::create_shared(node, std::move(filter), true);
    impl->add_child(VSlotRef::create_shared(column_id, column_id, -1,
                                            make_nullable(std::make_shared<DataTypeInt32>()),
                                            "runtime_in_key"));
    return wrap_runtime_filter(std::move(impl), node, filter_id);
}

VExprContextSPtr create_tinyint_runtime_in_conjunct(int column_id,
                                                    const std::vector<int8_t>& values,
                                                    int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(PrimitiveType::TYPE_TINYINT, false));
    for (const auto value : values) {
        filter->insert(&value);
    }
    auto node = make_runtime_in_node();
    auto impl = VDirectInPredicate::create_shared(node, std::move(filter), true);
    impl->add_child(VSlotRef::create_shared(column_id, column_id, -1,
                                            make_nullable(std::make_shared<DataTypeInt8>()),
                                            "runtime_tinyint_key"));
    return wrap_runtime_filter(std::move(impl), node, filter_id);
}

VExprContextSPtr create_decimal64_runtime_in_conjunct(int column_id,
                                                      const std::vector<int64_t>& scaled_values,
                                                      int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(PrimitiveType::TYPE_DECIMAL64, false));
    for (const auto scaled_value : scaled_values) {
        const Decimal64 value {scaled_value};
        filter->insert(&value);
    }
    auto node = make_runtime_in_node();
    auto impl = VDirectInPredicate::create_shared(node, std::move(filter), true);
    impl->add_child(VSlotRef::create_shared(
            column_id, column_id, -1, make_nullable(std::make_shared<DataTypeDecimal64>(10, 2)),
            "runtime_decimal_key"));
    return wrap_runtime_filter(std::move(impl), node, filter_id);
}

VExprContextSPtr create_decimal64_function_conjunct(int column_id, const std::string& function_name,
                                                    TExprOpcode::type opcode,
                                                    int64_t scaled_value) {
    const auto value_type = std::make_shared<DataTypeDecimal64>(10, 2);
    auto root = create_binary_predicate(
            function_name, opcode,
            VSlotRef::create_shared(column_id, column_id, -1, make_nullable(value_type),
                                    "decimal_key"),
            VLiteral::create_shared(value_type,
                                    Field::create_field<TYPE_DECIMAL64>(Decimal64 {scaled_value})));
    auto context = VExprContext::create_shared(std::move(root));
    context->_prepared = true;
    context->_opened = true;
    return context;
}

VExprContextSPtr create_int32_runtime_bloom_conjunct(int column_id,
                                                     const std::vector<int32_t>& values,
                                                     int filter_id) {
    std::shared_ptr<BloomFilterFuncBase> filter(create_bloom_filter(TYPE_INT, false));
    RuntimeFilterParams params;
    params.filter_type = RuntimeFilterType::BLOOM_FILTER;
    params.column_return_type = TYPE_INT;
    params.bloom_filter_size = 1024;
    filter->init_params(&params);
    EXPECT_TRUE(filter->init_with_fixed_length(1024).ok());
    auto build_values = ColumnInt32::create();
    for (const auto value : values) {
        build_values->insert_value(value);
    }
    filter->insert_fixed_len(std::move(build_values), 0);

    auto node = make_runtime_in_node();
    node.__set_node_type(TExprNodeType::BLOOM_PRED);
    node.__set_opcode(TExprOpcode::RT_FILTER);
    auto impl = VBloomPredicate::create_shared(node);
    impl->set_filter(std::move(filter));
    impl->add_child(VSlotRef::create_shared(column_id, column_id, -1,
                                            make_nullable(std::make_shared<DataTypeInt32>()),
                                            "runtime_bloom_key"));
    return wrap_runtime_filter(std::move(impl), node, filter_id);
}

VExprContextSPtr create_string_runtime_bloom_conjunct(int column_id,
                                                      const std::vector<std::string>& values,
                                                      int filter_id) {
    std::shared_ptr<BloomFilterFuncBase> filter(create_bloom_filter(TYPE_STRING, false));
    RuntimeFilterParams params;
    params.filter_type = RuntimeFilterType::BLOOM_FILTER;
    params.column_return_type = TYPE_STRING;
    params.bloom_filter_size = 1024;
    filter->init_params(&params);
    EXPECT_TRUE(filter->init_with_fixed_length(1024).ok());
    auto build_values = ColumnString::create();
    for (const auto& value : values) {
        build_values->insert_data(value.data(), value.size());
    }
    filter->insert_fixed_len(std::move(build_values), 0);

    auto node = make_runtime_in_node();
    node.__set_node_type(TExprNodeType::BLOOM_PRED);
    node.__set_opcode(TExprOpcode::RT_FILTER);
    auto impl = VBloomPredicate::create_shared(node);
    impl->set_filter(std::move(filter));
    impl->add_child(VSlotRef::create_shared(column_id, column_id, -1,
                                            make_nullable(std::make_shared<DataTypeString>()),
                                            "runtime_bloom_key"));
    return wrap_runtime_filter(std::move(impl), node, filter_id);
}

VExprContextSPtr create_string_runtime_in_conjunct(int column_id,
                                                   const std::vector<std::string>& values,
                                                   int filter_id) {
    std::shared_ptr<HybridSetBase> filter(create_set(PrimitiveType::TYPE_STRING, false));
    for (const auto& value : values) {
        StringRef value_ref(value.data(), value.size());
        filter->insert(&value_ref);
    }
    auto node = make_runtime_in_node();
    auto impl = VDirectInPredicate::create_shared(node, std::move(filter), true);
    impl->add_child(VSlotRef::create_shared(column_id, column_id, -1,
                                            make_nullable(std::make_shared<DataTypeString>()),
                                            "runtime_in_key"));
    return wrap_runtime_filter(std::move(impl), node, filter_id);
}

VExprContextSPtr create_int32_runtime_comparison_conjunct(int column_id,
                                                          const std::string& function_name,
                                                          TExprOpcode::type opcode, int32_t value,
                                                          int filter_id) {
    auto impl_context =
            create_int32_function_conjunct(column_id, function_name, opcode, value, true);
    TExprNode node;
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_is_nullable(false);
    return wrap_runtime_filter(impl_context->root(), node, filter_id);
}

VExprContextSPtr create_string_runtime_comparison_conjunct(int column_id,
                                                           const std::string& function_name,
                                                           TExprOpcode::type opcode,
                                                           const std::string& value,
                                                           int filter_id) {
    auto impl_context = create_string_function_conjunct(column_id, function_name, opcode, value);
    TExprNode node;
    node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    node.__set_is_nullable(false);
    return wrap_runtime_filter(impl_context->root(), node, filter_id);
}

VExprContextSPtr create_reader_values_string_runtime_conjunct(int column_id,
                                                              const std::string& lower_bound,
                                                              int filter_id) {
    auto impl = std::make_shared<ReaderValuesStringGreaterExpr>(column_id, lower_bound);
    impl->add_child(VSlotRef::create_shared(column_id, column_id, -1,
                                            make_nullable(std::make_shared<DataTypeString>()),
                                            "runtime_reader_value_key"));
    return wrap_runtime_filter(std::move(impl), make_runtime_in_node(), filter_id);
}

struct PreparedTopNConjunct {
    std::shared_ptr<MockQueryContext> query_context;
    VExprContextSPtr conjunct;
};

PreparedTopNConjunct create_topn_conjunct(RuntimeState* state, int column_id,
                                          const DataTypePtr& data_type, const Field& bound,
                                          bool publish_bound = true, bool is_asc = true,
                                          bool nulls_first = false) {
    DORIS_CHECK(state != nullptr);
    DORIS_CHECK(data_type != nullptr);
    TExpr target_expr;
    TExprNode slot_node;
    slot_node.__set_node_type(TExprNodeType::SLOT_REF);
    slot_node.__set_type(data_type->to_thrift());
    slot_node.__set_num_children(0);
    TSlotRef slot_ref;
    slot_ref.__set_slot_id(column_id);
    slot_ref.__set_tuple_id(0);
    slot_node.__set_slot_ref(slot_ref);
    target_expr.nodes.push_back(std::move(slot_node));

    TTopnFilterDesc desc;
    desc.__set_source_node_id(10);
    desc.__set_is_asc(is_asc);
    desc.__set_null_first(nulls_first);
    desc.__set_target_node_id_to_target_expr({{20, std::move(target_expr)}});
    auto query_context = MockQueryContext::create();
    state->_query_ctx = query_context.get();
    query_context->init_runtime_predicates({desc});
    auto& predicate = query_context->get_runtime_predicate(10);
    predicate.set_detected_source();
    DORIS_CHECK(predicate.init_target(20, {}, -1).ok());
    if (publish_bound) {
        DORIS_CHECK(predicate.update(bound).ok());
    }

    TExprNode topn_node;
    topn_node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
    topn_node.__set_is_nullable(data_type->is_nullable());
    auto topn = VTopNPred::create_shared(topn_node, 10, nullptr);
    topn->add_child(VSlotRef::create_shared(column_id, column_id, -1, data_type, "topn_column"));
    auto conjunct = VExprContext::create_shared(std::move(topn));
    DORIS_CHECK(conjunct->prepare(state, RowDescriptor()).ok());
    DORIS_CHECK(conjunct->open(state).ok());
    return {.query_context = std::move(query_context), .conjunct = std::move(conjunct)};
}

TEST(ParquetRuntimeFilterDirectReaderTest, TopNResultTypeMatchesInputNullability) {
    const std::vector<std::pair<DataTypePtr, Field>> inputs {
            {std::make_shared<DataTypeInt32>(), Field::create_field<TYPE_INT>(3)},
            {std::make_shared<DataTypeString>(),
             Field::create_field<TYPE_STRING>(std::string("charlie"))}};
    for (const auto& [nested_type, bound] : inputs) {
        for (bool nullable : {false, true}) {
            const auto type = nullable ? make_nullable(nested_type) : nested_type;
            SCOPED_TRACE(type->get_name());
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            auto prepared = create_topn_conjunct(&state, 0, type, bound, false);
            auto column = type->create_column();
            column->insert(nullable ? Field() : bound);
            column->insert(bound);
            Block block;
            block.insert({std::move(column), type, "topn_column"});
            for (bool publish_bound : {false, true}) {
                if (publish_bound) {
                    ASSERT_TRUE(
                            prepared.query_context->get_runtime_predicate(10).update(bound).ok());
                }
                ColumnPtr result;
                const auto status = prepared.conjunct->root()->execute_column(
                        prepared.conjunct.get(), &block, nullptr, 2, result);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(result->size(), 2);
                const auto result_type = prepared.conjunct->root()->data_type();
                const auto type_status = result_type->check_column(*result);
                EXPECT_TRUE(type_status.ok()) << type_status;
                EXPECT_EQ(result_type->is_nullable(), nullable);
                // NULLS LAST rejects nulls after publication but preserves the nullable wrapper.
                EXPECT_FALSE(result->is_null_at(0));
                EXPECT_EQ(result->get_bool(0), !(nullable && publish_bound));
                EXPECT_EQ(result->get_bool(1), 1);
            }
            prepared.conjunct->close();
        }
    }
}

template <PrimitiveType T>
void expect_fixed_comparison_raw_eligible(const DataTypePtr& type) {
    const auto predicate = create_binary_predicate(
            "gt", TExprOpcode::GT,
            VSlotRef::create_shared(0, 0, -1, make_nullable(type), "raw_comparison_key"),
            VLiteral::create_shared(
                    type, Field::create_field<T>(typename PrimitiveTypeTraits<T>::CppType {})));
    EXPECT_TRUE(predicate->can_execute_on_raw_fixed_values(type, 0)) << type->get_name();
}

TEST(ParquetRuntimeFilterDirectReaderTest, EveryFixedScalarComparisonIsRawEligible) {
    expect_fixed_comparison_raw_eligible<TYPE_BOOLEAN>(std::make_shared<DataTypeUInt8>());
    expect_fixed_comparison_raw_eligible<TYPE_TINYINT>(std::make_shared<DataTypeInt8>());
    expect_fixed_comparison_raw_eligible<TYPE_SMALLINT>(std::make_shared<DataTypeInt16>());
    expect_fixed_comparison_raw_eligible<TYPE_INT>(std::make_shared<DataTypeInt32>());
    expect_fixed_comparison_raw_eligible<TYPE_BIGINT>(std::make_shared<DataTypeInt64>());
    expect_fixed_comparison_raw_eligible<TYPE_LARGEINT>(std::make_shared<DataTypeInt128>());
    expect_fixed_comparison_raw_eligible<TYPE_FLOAT>(std::make_shared<DataTypeFloat32>());
    expect_fixed_comparison_raw_eligible<TYPE_DOUBLE>(std::make_shared<DataTypeFloat64>());
    expect_fixed_comparison_raw_eligible<TYPE_DATE>(
            DataTypeFactory::instance().create_data_type(TYPE_DATE, false));
    expect_fixed_comparison_raw_eligible<TYPE_DATETIME>(
            DataTypeFactory::instance().create_data_type(TYPE_DATETIME, false));
    expect_fixed_comparison_raw_eligible<TYPE_DATEV2>(
            DataTypeFactory::instance().create_data_type(TYPE_DATEV2, false));
    expect_fixed_comparison_raw_eligible<TYPE_DATETIMEV2>(
            DataTypeFactory::instance().create_data_type(TYPE_DATETIMEV2, false, 0, 6));
    expect_fixed_comparison_raw_eligible<TYPE_TIMESTAMPTZ>(
            DataTypeFactory::instance().create_data_type(TYPE_TIMESTAMPTZ, false, 0, 6));
    expect_fixed_comparison_raw_eligible<TYPE_TIMEV2>(
            DataTypeFactory::instance().create_data_type(TYPE_TIMEV2, false, 0, 6));
    expect_fixed_comparison_raw_eligible<TYPE_DECIMALV2>(
            DataTypeFactory::instance().create_data_type(TYPE_DECIMALV2, false, 27, 9));
    expect_fixed_comparison_raw_eligible<TYPE_DECIMAL32>(
            DataTypeFactory::instance().create_data_type(TYPE_DECIMAL32, false, 9, 2));
    expect_fixed_comparison_raw_eligible<TYPE_DECIMAL64>(
            DataTypeFactory::instance().create_data_type(TYPE_DECIMAL64, false, 18, 4));
    expect_fixed_comparison_raw_eligible<TYPE_DECIMAL128I>(
            DataTypeFactory::instance().create_data_type(TYPE_DECIMAL128I, false, 38, 8));
    expect_fixed_comparison_raw_eligible<TYPE_DECIMAL256>(
            DataTypeFactory::instance().create_data_type(TYPE_DECIMAL256, false, 76, 8));
    expect_fixed_comparison_raw_eligible<TYPE_IPV4>(
            DataTypeFactory::instance().create_data_type(TYPE_IPV4, false));
    expect_fixed_comparison_raw_eligible<TYPE_IPV6>(
            DataTypeFactory::instance().create_data_type(TYPE_IPV6, false));
}

TEST(ParquetRuntimeFilterDirectReaderTest, CompoundPredicatesPreserveRawSelectionMask) {
    const auto lower = create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 1);
    const auto upper = create_int32_function_conjunct(0, "lt", TExprOpcode::LT, 5);
    const auto compound = create_and_conjunct(lower->root(), upper->root());
    const auto type = std::make_shared<DataTypeInt32>();
    ASSERT_TRUE(compound->root()->can_execute_on_raw_fixed_values(type, 0));

    const std::array<int32_t, 4> values {0, 2, 4, 6};
    IColumn::Filter matches {0, 1, 1, 1};
    ASSERT_TRUE(compound->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {0, 1, 1, 0}));

    const auto below_one = create_int32_function_conjunct(0, "lt", TExprOpcode::LT, 1);
    const auto above_five = create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 5);
    const auto disjunction = create_compound_conjunct(TExprOpcode::COMPOUND_OR, below_one->root(),
                                                      above_five->root());
    ASSERT_TRUE(disjunction->root()->can_execute_on_raw_fixed_values(type, 0));
    matches = {0, 1, 1, 1};
    ASSERT_TRUE(disjunction->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {0, 0, 0, 1}));
}

TEST(ParquetRuntimeFilterDirectReaderTest, NullableCompoundNotUsesSemanticFallback) {
    const auto child = create_int32_function_conjunct(0, "eq", TExprOpcode::EQ, 5);
    TExprNode node;
    node.__set_node_type(TExprNodeType::COMPOUND_PRED);
    node.__set_opcode(TExprOpcode::COMPOUND_NOT);
    node.__set_type(make_nullable(std::make_shared<DataTypeUInt8>())->to_thrift());
    node.__set_num_children(1);
    node.__set_is_nullable(true);
    auto predicate = VCompoundPred::create_shared(node);
    predicate->add_child(child->root());

    // Physical NULL rows never reach the raw child kernel, so negating its false placeholder would
    // not be equivalent to the nullable expression's three-valued result.
    EXPECT_FALSE(predicate->can_execute_on_raw_fixed_values(
            make_nullable(std::make_shared<DataTypeInt32>()), 0));
}

TEST(ParquetRuntimeFilterDirectReaderTest, EveryRuntimeFilterScalarTypeIsEligible) {
    struct TypeSpec {
        PrimitiveType primitive_type;
        int precision = 0;
        int scale = 0;
        int length = -1;
    };
    const std::vector<TypeSpec> supported_types {
            {TYPE_BOOLEAN},
            {TYPE_TINYINT},
            {TYPE_SMALLINT},
            {TYPE_INT},
            {TYPE_BIGINT},
            {TYPE_LARGEINT},
            {TYPE_FLOAT},
            {TYPE_DOUBLE},
            {TYPE_DATE},
            {TYPE_DATETIME},
            {TYPE_DATEV2},
            {TYPE_DATETIMEV2, 0, 6},
            {TYPE_TIMESTAMPTZ, 0, 6},
            {TYPE_TIMEV2, 0, 6},
            {TYPE_CHAR, 0, 0, 16},
            {TYPE_VARCHAR, 0, 0, 16},
            {TYPE_STRING},
            {TYPE_DECIMALV2, 27, 9},
            {TYPE_DECIMAL32, 9, 2},
            {TYPE_DECIMAL64, 18, 4},
            {TYPE_DECIMAL128I, 38, 8},
            {TYPE_DECIMAL256, 76, 8},
            {TYPE_IPV4},
            {TYPE_IPV6},
    };

    int filter_id = 1000;
    for (const auto& spec : supported_types) {
        const auto type = DataTypeFactory::instance().create_data_type(
                spec.primitive_type, false, spec.precision, spec.scale, spec.length);
        std::shared_ptr<HybridSetBase> filter(create_set(spec.primitive_type, false));
        auto node = make_runtime_in_node();
        auto impl = VDirectInPredicate::create_shared(node, std::move(filter), true);
        impl->add_child(
                VSlotRef::create_shared(0, 0, -1, make_nullable(type), "runtime_filter_key"));
        const auto conjunct = wrap_runtime_filter(std::move(impl), node, filter_id++);
        EXPECT_TRUE(conjunct->root()->can_execute_on_reader_values(type, 0)) << type->get_name();
        EXPECT_FALSE(conjunct->root()->can_execute_on_reader_values(type, 1)) << type->get_name();
        if (is_string_type(spec.primitive_type)) {
            EXPECT_TRUE(conjunct->root()->can_execute_on_raw_binary_values(type, 0))
                    << type->get_name();
        } else {
            EXPECT_TRUE(conjunct->root()->can_execute_on_raw_fixed_values(type, 0))
                    << type->get_name();
        }

        const auto default_column = type->create_column_const_with_default_value(1);
        for (const auto& [function_name, opcode] :
             {std::pair {"ge", TExprOpcode::GE}, std::pair {"le", TExprOpcode::LE}}) {
            auto comparison = create_binary_predicate(
                    function_name, opcode,
                    VSlotRef::create_shared(0, 0, -1, make_nullable(type), "runtime_minmax_key"),
                    VLiteral::create_shared(type, (*default_column)[0]));
            TExprNode comparison_node;
            comparison_node.__set_type(std::make_shared<DataTypeUInt8>()->to_thrift());
            comparison_node.__set_is_nullable(false);
            const auto comparison_conjunct =
                    wrap_runtime_filter(std::move(comparison), comparison_node, filter_id++);
            if (is_string_type(spec.primitive_type)) {
                EXPECT_TRUE(comparison_conjunct->root()->can_execute_on_raw_binary_values(type, 0))
                        << type->get_name() << " " << function_name;
            } else {
                EXPECT_TRUE(comparison_conjunct->root()->can_execute_on_raw_fixed_values(type, 0))
                        << type->get_name() << " " << function_name;
            }
        }

        std::shared_ptr<BloomFilterFuncBase> bloom_filter(
                create_bloom_filter(spec.primitive_type, false));
        RuntimeFilterParams params;
        params.filter_type = RuntimeFilterType::BLOOM_FILTER;
        params.column_return_type = spec.primitive_type;
        params.bloom_filter_size = 1024;
        bloom_filter->init_params(&params);
        ASSERT_TRUE(bloom_filter->init_with_fixed_length(1024).ok()) << type->get_name();
        auto bloom_node = make_runtime_in_node();
        bloom_node.__set_node_type(TExprNodeType::BLOOM_PRED);
        bloom_node.__set_opcode(TExprOpcode::RT_FILTER);
        auto bloom_impl = VBloomPredicate::create_shared(bloom_node);
        bloom_impl->set_filter(std::move(bloom_filter));
        bloom_impl->add_child(
                VSlotRef::create_shared(0, 0, -1, make_nullable(type), "runtime_bloom_key"));
        const auto bloom_conjunct =
                wrap_runtime_filter(std::move(bloom_impl), bloom_node, filter_id++);
        if (is_string_type(spec.primitive_type)) {
            EXPECT_TRUE(bloom_conjunct->root()->can_execute_on_raw_binary_values(type, 0))
                    << type->get_name();
        } else {
            EXPECT_TRUE(bloom_conjunct->root()->can_execute_on_raw_fixed_values(type, 0))
                    << type->get_name();
        }
    }
}

VExprContextSPtr create_int64_direct_greater_conjunct(int column_id, int64_t lower_bound) {
    return VExprContext::create_shared(
            std::make_shared<Int64DirectGreaterExpr>(column_id, lower_bound));
}

VExprContextSPtr create_always_true_single_column_conjunct(int column_id) {
    return VExprContext::create_shared(std::make_shared<AlwaysTrueSingleColumnExpr>(column_id));
}

int64_t counter_value(RuntimeProfile& profile, const std::string& name) {
    auto* counter = profile.get_counter(name);
    DORIS_CHECK(counter != nullptr);
    return counter->value();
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

std::shared_ptr<arrow::Array> build_int64_array(const std::vector<int64_t>& values) {
    arrow::Int64Builder builder;
    for (const auto value : values) {
        EXPECT_TRUE(builder.Append(value).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_float_array(const std::vector<float>& values) {
    arrow::FloatBuilder builder;
    for (const auto value : values) {
        EXPECT_TRUE(builder.Append(value).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_double_array(const std::vector<double>& values) {
    arrow::DoubleBuilder builder;
    for (const auto value : values) {
        EXPECT_TRUE(builder.Append(value).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_int8_array(const std::vector<int8_t>& values) {
    arrow::Int8Builder builder;
    for (const auto value : values) {
        EXPECT_TRUE(builder.Append(value).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_decimal128_array(const std::vector<int64_t>& scaled_values,
                                                     int precision, int scale) {
    arrow::Decimal128Builder builder(arrow::decimal128(precision, scale),
                                     arrow::default_memory_pool());
    for (const auto scaled_value : scaled_values) {
        EXPECT_TRUE(builder.Append(arrow::Decimal128(scaled_value)).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_uint32_array(const std::vector<uint32_t>& values) {
    arrow::UInt32Builder builder;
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

std::shared_ptr<arrow::Array> build_nullable_string_array(
        const std::vector<std::optional<std::string>>& values) {
    arrow::StringBuilder builder;
    for (const auto& value : values) {
        if (value.has_value()) {
            EXPECT_TRUE(builder.Append(*value).ok());
        } else {
            EXPECT_TRUE(builder.AppendNull().ok());
        }
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_fixed_binary_array(const std::vector<std::string>& values,
                                                       int byte_width) {
    auto type = arrow::fixed_size_binary(byte_width);
    arrow::FixedSizeBinaryBuilder builder(type, arrow::default_memory_pool());
    for (const auto& value : values) {
        EXPECT_EQ(value.size(), byte_width);
        EXPECT_TRUE(builder.Append(reinterpret_cast<const uint8_t*>(value.data())).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_struct_array(const std::vector<int32_t>& ids,
                                                 const std::vector<std::string>& names) {
    auto struct_type = arrow::struct_({arrow::field("id", arrow::int32(), false),
                                       arrow::field("name", arrow::utf8(), false)});
    std::vector<std::shared_ptr<arrow::ArrayBuilder>> field_builders;
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(
            std::make_unique<arrow::Int32Builder>().release()));
    field_builders.push_back(std::shared_ptr<arrow::ArrayBuilder>(
            std::make_unique<arrow::StringBuilder>().release()));
    arrow::StructBuilder builder(struct_type, arrow::default_memory_pool(),
                                 std::move(field_builders));
    auto* id_builder = assert_cast<arrow::Int32Builder*>(builder.field_builder(0));
    auto* name_builder = assert_cast<arrow::StringBuilder*>(builder.field_builder(1));
    for (size_t row = 0; row < ids.size(); ++row) {
        EXPECT_TRUE(builder.Append().ok());
        EXPECT_TRUE(id_builder->Append(ids[row]).ok());
        EXPECT_TRUE(name_builder->Append(names[row]).ok());
    }
    return finish_array(&builder);
}

std::shared_ptr<arrow::Array> build_list_array() {
    auto value_builder = std::make_unique<arrow::Int32Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), std::move(value_builder));
    auto* int_builder = assert_cast<arrow::Int32Builder*>(builder.value_builder());
    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(int_builder->Append(1).ok());
    EXPECT_TRUE(int_builder->Append(2).ok());
    EXPECT_TRUE(builder.Append().ok());
    EXPECT_TRUE(int_builder->Append(3).ok());
    EXPECT_TRUE(builder.Append().ok());
    return finish_array(&builder);
}

void write_table(
        const std::string& file_path, const std::shared_ptr<arrow::Table>& table,
        int64_t row_group_size, bool enable_dictionary = false, bool enable_page_index = false,
        bool enable_statistics = true,
        std::optional<::parquet::Encoding::type> encoding = std::nullopt,
        ::parquet::ParquetDataPageVersion page_version = ::parquet::ParquetDataPageVersion::V2) {
    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    ::parquet::WriterProperties::Builder builder;
    builder.version(::parquet::ParquetVersion::PARQUET_2_6);
    builder.data_page_version(page_version);
    builder.compression(::parquet::Compression::UNCOMPRESSED);
    if (enable_dictionary) {
        builder.enable_dictionary();
    } else {
        builder.disable_dictionary();
    }
    if (encoding.has_value()) {
        builder.encoding(*encoding);
    }
    if (enable_page_index) {
        builder.enable_write_page_index();
        builder.write_batch_size(8);
        builder.data_pagesize(10);
    }
    if (!enable_statistics) {
        builder.disable_statistics();
    }
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out,
                                                      row_group_size, builder.build()));
}

void write_footer_nan_counts(const std::string& file_path,
                             const std::vector<std::optional<int64_t>>& counts) {
    std::ifstream input(file_path, std::ios::binary | std::ios::ate);
    DORIS_CHECK(input.good());
    const auto size = static_cast<std::streamoff>(input.tellg());
    std::vector<uint8_t> bytes(cast_set<size_t>(size));
    input.seekg(0);
    input.read(reinterpret_cast<char*>(bytes.data()), size);
    DORIS_CHECK(input.good());
    uint32_t footer_size = decode_fixed32_le(bytes.data() + bytes.size() - 8);
    const size_t footer_offset = bytes.size() - 8 - footer_size;
    tparquet::FileMetaData metadata;
    DORIS_CHECK(deserialize_thrift_msg(bytes.data() + footer_offset, &footer_size, true, &metadata)
                        .ok());
    size_t index = 0;
    for (auto& row_group : metadata.row_groups) {
        for (auto& chunk : row_group.columns) {
            DORIS_CHECK(index < counts.size());
            if (counts[index].has_value()) {
                chunk.meta_data.statistics.__set_nan_count(*counts[index]);
            }
            ++index;
        }
    }
    DORIS_CHECK(index == counts.size());
    std::vector<uint8_t> footer;
    ThriftSerializer serializer(/*compact=*/true, 1024);
    DORIS_CHECK(serializer.serialize(&metadata, &footer).ok());
    bytes.resize(footer_offset);
    bytes.insert(bytes.end(), footer.begin(), footer.end());
    std::array<uint8_t, 4> encoded_size {};
    encode_fixed32_le(encoded_size.data(), cast_set<uint32_t>(footer.size()));
    bytes.insert(bytes.end(), encoded_size.begin(), encoded_size.end());
    bytes.insert(bytes.end(), {'P', 'A', 'R', '1'});
    std::ofstream output(file_path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    output.close();
    DORIS_CHECK(output.good());
}

template <typename T>
std::vector<uint8_t> build_parquet_bloom_filter(const T* values, size_t count) {
    format::parquet::native::BlockSplitBloomFilter bloom_filter;
    DORIS_CHECK(bloom_filter
                        .init(segment_v2::BloomFilter::MINIMUM_BYTES,
                              segment_v2::HashStrategyPB::XX_HASH_64)
                        .ok());
    for (size_t index = 0; index < count; ++index) {
        bloom_filter.add_bytes(reinterpret_cast<const char*>(&values[index]), sizeof(T));
    }

    tparquet::BloomFilterAlgorithm algorithm;
    algorithm.__set_BLOCK(tparquet::SplitBlockAlgorithm());
    tparquet::BloomFilterHash hash;
    hash.__set_XXHASH(tparquet::XxHash());
    tparquet::BloomFilterCompression compression;
    compression.__set_UNCOMPRESSED(tparquet::Uncompressed());
    tparquet::BloomFilterHeader header;
    header.__set_numBytes(static_cast<int32_t>(bloom_filter.size()));
    header.__set_algorithm(algorithm);
    header.__set_hash(hash);
    header.__set_compression(compression);

    std::vector<uint8_t> bytes;
    ThriftSerializer serializer(/*compact=*/true, 64);
    DORIS_CHECK(serializer.serialize(&header, &bytes).ok());
    bytes.insert(bytes.end(), bloom_filter.data(), bloom_filter.data() + bloom_filter.size());
    return bytes;
}

void append_floating_bloom_filters(const std::string& file_path,
                                   const std::vector<float>& float_values,
                                   const std::vector<double>& double_values) {
    DORIS_CHECK(float_values.size() == double_values.size());
    std::ifstream input(file_path, std::ios::binary | std::ios::ate);
    DORIS_CHECK(input.good());
    const auto input_size = static_cast<std::streamoff>(input.tellg());
    DORIS_CHECK(input_size >= static_cast<std::streamoff>(8));
    std::vector<uint8_t> file_bytes(cast_set<size_t>(input_size));
    input.seekg(0);
    input.read(reinterpret_cast<char*>(file_bytes.data()), cast_set<std::streamsize>(input_size));
    DORIS_CHECK(input.good());
    DORIS_CHECK(memcmp(file_bytes.data() + file_bytes.size() - 4, "PAR1", 4) == 0);

    const uint32_t footer_size = decode_fixed32_le(file_bytes.data() + file_bytes.size() - 8);
    DORIS_CHECK(footer_size <= file_bytes.size() - 8);
    const size_t footer_offset = file_bytes.size() - 8 - footer_size;
    uint32_t thrift_size = footer_size;
    tparquet::FileMetaData metadata;
    DORIS_CHECK(
            deserialize_thrift_msg(file_bytes.data() + footer_offset, &thrift_size, true, &metadata)
                    .ok());

    file_bytes.resize(footer_offset);
    size_t first_row = 0;
    for (auto& row_group : metadata.row_groups) {
        const size_t row_count = cast_set<size_t>(row_group.num_rows);
        DORIS_CHECK(row_group.columns.size() >= 2);
        DORIS_CHECK(first_row + row_count <= float_values.size());
        const auto append_column_bloom = [&]<typename T>(size_t column_id,
                                                         const std::vector<T>& values) {
            auto bytes = build_parquet_bloom_filter(values.data() + first_row, row_count);
            auto& column = row_group.columns[column_id].meta_data;
            column.__set_bloom_filter_offset(cast_set<int64_t>(file_bytes.size()));
            column.__set_bloom_filter_length(cast_set<int32_t>(bytes.size()));
            file_bytes.insert(file_bytes.end(), bytes.begin(), bytes.end());
        };
        append_column_bloom(0, float_values);
        append_column_bloom(1, double_values);
        first_row += row_count;
    }
    DORIS_CHECK(first_row == float_values.size());

    std::vector<uint8_t> footer;
    ThriftSerializer serializer(/*compact=*/true, 1024);
    DORIS_CHECK(serializer.serialize(&metadata, &footer).ok());
    file_bytes.insert(file_bytes.end(), footer.begin(), footer.end());
    std::array<uint8_t, sizeof(uint32_t)> encoded_footer_size {};
    encode_fixed32_le(encoded_footer_size.data(), cast_set<uint32_t>(footer.size()));
    file_bytes.insert(file_bytes.end(), encoded_footer_size.begin(), encoded_footer_size.end());
    file_bytes.insert(file_bytes.end(), {'P', 'A', 'R', '1'});

    std::ofstream output(file_path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(file_bytes.data()), file_bytes.size());
    output.close();
    DORIS_CHECK(output.good());
}

void write_floating_parquet_file_with_bloom_filters(const std::string& file_path) {
    const std::vector<float> float_values {
            -1.0F, -0.0F, 1.0F, 0.5F, std::bit_cast<float>(uint32_t {0x7fc00001U}),
            -2.0F, 2.0F,  4.0F};
    const std::vector<double> double_values {
            -1.0, -0.0, 1.0, 0.5, std::bit_cast<double>(uint64_t {0x7ff8000000000001ULL}),
            -2.0, 2.0,  4.0};
    auto schema = arrow::schema({arrow::field("float_value", arrow::float32(), false),
                                 arrow::field("double_value", arrow::float64(), false),
                                 arrow::field("id", arrow::int32(), false)});
    auto table = arrow::Table::Make(
            schema, {build_float_array(float_values), build_double_array(double_values),
                     build_int32_array({0, 1, 2, 3, 4, 5, 6, 7})});
    write_table(file_path, table, 4);
    append_floating_bloom_filters(file_path, float_values, double_values);
}

void write_required_adjusted_time_parquet_file(const std::string& file_path) {
    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    // Arrow intentionally writes time32 as local time (isAdjustedToUTC=false), so use Parquet's
    // low-level writer to produce the unsupported required logical type needed by this aggregate
    // regression. Required is important: Nereids may push COUNT(col) because NULL filtering cannot
    // change its value, which is precisely the path where an empty aggregate request lost `col`.
    const auto adjusted_time = ::parquet::schema::PrimitiveNode::Make(
            "unsupported_time", ::parquet::Repetition::REQUIRED,
            ::parquet::LogicalType::Time(true, ::parquet::LogicalType::TimeUnit::MILLIS),
            ::parquet::Type::INT32);
    const auto schema_node = ::parquet::schema::GroupNode::Make(
            "schema", ::parquet::Repetition::REQUIRED, {adjusted_time});
    const auto schema = std::static_pointer_cast<::parquet::schema::GroupNode>(schema_node);
    auto writer = ::parquet::ParquetFileWriter::Open(out, schema);
    auto* row_group = writer->AppendRowGroup();
    auto* time_writer = static_cast<::parquet::Int32Writer*>(row_group->NextColumn());
    const int32_t values[] = {1000, 2000};
    EXPECT_EQ(time_writer->WriteBatch(2, nullptr, nullptr, values), 2);
    time_writer->Close();
    row_group->Close();
    writer->Close();
}

void write_required_invalid_date_pair_parquet_file(const std::string& file_path,
                                                   bool enable_dictionary) {
    auto file_result = arrow::io::FileOutputStream::Open(file_path);
    ASSERT_TRUE(file_result.ok()) << file_result.status();
    std::shared_ptr<arrow::io::FileOutputStream> out = *file_result;

    const auto date = ::parquet::schema::PrimitiveNode::Make(
            "event_date", ::parquet::Repetition::REQUIRED, ::parquet::LogicalType::Date(),
            ::parquet::Type::INT32);
    const auto score = ::parquet::schema::PrimitiveNode::Make(
            "score", ::parquet::Repetition::REQUIRED, ::parquet::LogicalType::None(),
            ::parquet::Type::INT32);
    const auto schema_node = ::parquet::schema::GroupNode::Make(
            "schema", ::parquet::Repetition::REQUIRED, {date, score});
    const auto schema = std::static_pointer_cast<::parquet::schema::GroupNode>(schema_node);
    ::parquet::WriterProperties::Builder properties;
    if (enable_dictionary) {
        properties.enable_dictionary();
    } else {
        properties.disable_dictionary();
    }
    properties.compression(::parquet::Compression::UNCOMPRESSED);
    auto writer = ::parquet::ParquetFileWriter::Open(out, schema, properties.build());
    auto* row_group = writer->AppendRowGroup();
    auto* date_writer = static_cast<::parquet::Int32Writer*>(row_group->NextColumn());
    const int32_t dates[] = {0, std::numeric_limits<int32_t>::min(), 1};
    EXPECT_EQ(date_writer->WriteBatch(3, nullptr, nullptr, dates), 3);
    date_writer->Close();
    auto* score_writer = static_cast<::parquet::Int32Writer*>(row_group->NextColumn());
    const int32_t scores[] = {10, 20, 30};
    EXPECT_EQ(score_writer->WriteBatch(3, nullptr, nullptr, scores), 3);
    score_writer->Close();
    row_group->Close();
    writer->Close();
}

void write_int_pair_parquet_file(const std::string& file_path, int64_t row_group_size = 2,
                                 bool enable_statistics = true,
                                 std::optional<::parquet::Encoding::type> encoding = std::nullopt) {
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array({1, 2, 3, 4, 5, 6}),
                                             build_int32_array({10, 20, 30, 40, 50, 60})});
    write_table(file_path, table, row_group_size, false, false, enable_statistics, encoding);
}

void write_tinyint_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({arrow::field("id", arrow::int8(), false),
                                 arrow::field("score", arrow::int32(), false)});
    auto table = arrow::Table::Make(schema, {build_int8_array({1, 2, 3, 4, 5, 6}),
                                             build_int32_array({10, 20, 30, 40, 50, 60})});
    write_table(file_path, table, 6, false, false, false);
}

void write_decimal_pair_parquet_file(const std::string& file_path) {
    const auto decimal_type = arrow::decimal128(10, 2);
    auto schema = arrow::schema({arrow::field("amount", decimal_type, false),
                                 arrow::field("score", arrow::int32(), false)});
    auto table = arrow::Table::Make(schema, {build_decimal128_array({100, 200, 300, 400}, 10, 2),
                                             build_int32_array({10, 20, 30, 40})});
    write_table(file_path, table, 4, false, false, false);
}

void write_dictionary_int_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array({1, 2, 3, 4, 5, 6}),
                                             build_int32_array({10, 20, 30, 40, 50, 60})});
    write_table(file_path, table, 6, true, false, false);
}

void write_dictionary_int_pair_parquet_file(const std::string& file_path,
                                            const std::vector<int32_t>& dictionary_values) {
    std::vector<int32_t> scores(dictionary_values.size());
    for (size_t index = 0; index < scores.size(); ++index) {
        scores[index] = static_cast<int32_t>((index + 1) * 10);
    }
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(
            schema, {build_int32_array(dictionary_values), build_int32_array(scores)});
    write_table(file_path, table, static_cast<int64_t>(dictionary_values.size()), true, false,
                false);
}

void write_dictionary_bigint_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("id", arrow::int64(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(schema, {build_int64_array({1, 2, 3, 4, 5, 6}),
                                             build_int32_array({10, 20, 30, 40, 50, 60})});
    write_table(file_path, table, 6, true, false, false);
}

void write_dictionary_string_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("text", arrow::utf8(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table =
            arrow::Table::Make(schema, {build_string_array({"alpha", "bravo", "charlie", "delta"}),
                                        build_int32_array({10, 20, 30, 40})});
    write_table(file_path, table, 4, true, false, false);
}

void write_string_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("text", arrow::utf8(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table =
            arrow::Table::Make(schema, {build_string_array({"alpha", "bravo", "charlie", "delta"}),
                                        build_int32_array({10, 20, 30, 40})});
    write_table(file_path, table, 4, false, false, false);
}

void write_multi_page_string_pair_parquet_file(const std::string& file_path) {
    std::vector<std::string> values;
    std::vector<int32_t> scores;
    for (int32_t row = 0; row < 64; ++row) {
        values.push_back("value_" + std::string(row < 10 ? "00" : "0") + std::to_string(row) +
                         std::string(64, 'x'));
        scores.push_back(row);
    }
    auto schema = arrow::schema({
            arrow::field("text", arrow::utf8(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table =
            arrow::Table::Make(schema, {build_string_array(values), build_int32_array(scores)});
    write_table(file_path, table, 64, false, true, false);
}

void write_nullable_string_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("text", arrow::utf8(), true),
            arrow::field("score", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(
            schema, {build_nullable_string_array({"alpha", std::nullopt, "charlie", std::nullopt}),
                     build_int32_array({10, 20, 30, 40})});
    write_table(file_path, table, 4, false, false, false);
}

void write_nullable_dictionary_string_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("text", arrow::utf8(), true),
            arrow::field("score", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(
            schema, {build_nullable_string_array({"alpha", std::nullopt, "charlie", std::nullopt}),
                     build_int32_array({10, 20, 30, 40})});
    write_table(file_path, table, 4, true, false, false);
}

// Plain-encoded "region|city" strings over 64 rows (16 rows per value) so a same-column pair
// such as text = 'cn|beijing' AND split_by_string(text, '|')[1] = 'cn' exercises the row-level
// conjunct execution rather than the dictionary path.
void write_region_pair_parquet_file(const std::string& file_path, bool nullable) {
    auto schema = arrow::schema({
            arrow::field("text", arrow::utf8(), nullable),
            arrow::field("score", arrow::int32(), false),
    });
    const std::array<std::string, 4> values {"cn|beijing", "us|new york", "cn|shanghai",
                                             "uk|london"};
    std::vector<std::optional<std::string>> texts;
    std::vector<int32_t> scores;
    for (int32_t row = 0; row < 64; ++row) {
        texts.push_back(nullable && row % 4 == 1 ? std::nullopt
                                                 : std::optional<std::string>(values[row % 4]));
        scores.push_back(row);
    }
    auto table = arrow::Table::Make(
            schema, {build_nullable_string_array(texts), build_int32_array(scores)});
    write_table(file_path, table, 64, false, false, false);
}

void write_int_triple_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("left", arrow::int32(), false),
            arrow::field("middle", arrow::int32(), false),
            arrow::field("right", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array({1, 2, 3, 4, 5, 6}),
                                             build_int32_array({10, 20, 30, 0, 0, 0}),
                                             build_int32_array({100, 200, 300, 400, 500, 600})});
    write_table(file_path, table, 6, false, false, false);
}

void write_int_columns_parquet_file(const std::string& file_path, int column_count,
                                    bool enable_dictionary = false) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> columns;
    fields.reserve(column_count);
    columns.reserve(column_count);
    for (int column = 0; column < column_count; ++column) {
        fields.push_back(arrow::field("c" + std::to_string(column), arrow::int32(), false));
        columns.push_back(build_int32_array({1, 2, 3, 4, 5, 6}));
    }
    write_table(file_path, arrow::Table::Make(arrow::schema(std::move(fields)), std::move(columns)),
                6, enable_dictionary, false, false);
}

void write_int_pair_and_string_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({arrow::field("left", arrow::int32(), false),
                                 arrow::field("right", arrow::int32(), false),
                                 arrow::field("text", arrow::utf8(), false)});
    auto table =
            arrow::Table::Make(schema, {build_int32_array({1, 2, 3}), build_int32_array({0, 3, 4}),
                                        build_string_array({"bad", "2", "3"})});
    write_table(file_path, table, 3, false, false, false);
}

void write_uint32_pair_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({arrow::field("id", arrow::uint32(), false),
                                 arrow::field("score", arrow::int32(), false)});
    auto table = arrow::Table::Make(schema, {build_uint32_array({1, 2147483648U, 4294957294U}),
                                             build_int32_array({10, 20, 30})});
    write_table(file_path, table, 3, false, false, false);
}

std::vector<uint8_t> serialize_test_page(tparquet::PageHeader header,
                                         const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> bytes;
    ThriftSerializer serializer(/*compact=*/true, 128);
    DORIS_CHECK(serializer.serialize(&header, &bytes).ok());
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    return bytes;
}

void write_misdeclared_two_page_parquet_file(const std::string& file_path) {
    const std::array<int32_t, 2> first_values {1, 2};
    std::vector<uint8_t> first_payload(sizeof(first_values));
    memcpy(first_payload.data(), first_values.data(), first_payload.size());
    tparquet::PageHeader first_header;
    first_header.type = tparquet::PageType::DATA_PAGE_V2;
    first_header.__set_compressed_page_size(first_payload.size());
    first_header.__set_uncompressed_page_size(first_payload.size());
    first_header.__isset.data_page_header_v2 = true;
    first_header.data_page_header_v2.__set_num_values(first_values.size());
    first_header.data_page_header_v2.__set_num_nulls(0);
    first_header.data_page_header_v2.__set_num_rows(first_values.size());
    first_header.data_page_header_v2.__set_encoding(tparquet::Encoding::PLAIN);
    first_header.data_page_header_v2.__set_definition_levels_byte_length(0);
    first_header.data_page_header_v2.__set_repetition_levels_byte_length(0);
    first_header.data_page_header_v2.__set_is_compressed(false);
    auto column_bytes = serialize_test_page(first_header, first_payload);

    // Bit width 1 followed by an RLE run of two dictionary ids. The payload is structurally valid
    // so the raw path reaches its late-encoding guard instead of failing while loading the page.
    const std::vector<uint8_t> second_payload {1, 4, 0};
    tparquet::PageHeader second_header = first_header;
    second_header.__set_compressed_page_size(second_payload.size());
    second_header.__set_uncompressed_page_size(second_payload.size());
    second_header.data_page_header_v2.__set_encoding(tparquet::Encoding::RLE_DICTIONARY);
    auto second_page = serialize_test_page(second_header, second_payload);
    column_bytes.insert(column_bytes.end(), second_page.begin(), second_page.end());

    tparquet::SchemaElement root;
    root.__set_name("schema");
    root.__set_num_children(1);
    tparquet::SchemaElement leaf;
    leaf.__set_name("id");
    leaf.__set_type(tparquet::Type::INT32);
    leaf.__set_repetition_type(tparquet::FieldRepetitionType::REQUIRED);
    tparquet::ColumnMetaData column;
    column.__set_type(tparquet::Type::INT32);
    // Deliberately omit the second page's unsupported encoding to emulate untrusted footer
    // metadata. The reader must reject it before attempting a typed fallback after partial cursor
    // progress.
    column.__set_encodings({tparquet::Encoding::PLAIN, tparquet::Encoding::RLE});
    column.__set_path_in_schema({"id"});
    column.__set_codec(tparquet::CompressionCodec::UNCOMPRESSED);
    column.__set_num_values(4);
    column.__set_total_uncompressed_size(column_bytes.size());
    column.__set_total_compressed_size(column_bytes.size());
    column.__set_data_page_offset(4);
    tparquet::ColumnChunk chunk;
    chunk.__set_file_offset(4);
    chunk.__set_meta_data(column);
    tparquet::RowGroup row_group;
    row_group.__set_columns({chunk});
    row_group.__set_total_byte_size(column_bytes.size());
    row_group.__set_num_rows(4);
    tparquet::FileMetaData metadata;
    metadata.__set_version(2);
    metadata.__set_schema({root, leaf});
    metadata.__set_num_rows(4);
    metadata.__set_row_groups({row_group});

    std::vector<uint8_t> footer;
    ThriftSerializer serializer(/*compact=*/true, 1024);
    DORIS_CHECK(serializer.serialize(&metadata, &footer).ok());
    std::ofstream output(file_path, std::ios::binary | std::ios::trunc);
    output.write("PAR1", 4);
    output.write(reinterpret_cast<const char*>(column_bytes.data()), column_bytes.size());
    output.write(reinterpret_cast<const char*>(footer.data()), footer.size());
    std::array<uint8_t, sizeof(uint32_t)> footer_size {};
    encode_fixed32_le(footer_size.data(), cast_set<uint32_t>(footer.size()));
    output.write(reinterpret_cast<const char*>(footer_size.data()), footer_size.size());
    output.write("PAR1", 4);
    output.close();
    DORIS_CHECK(output.good());
}

void shorten_first_offset_index_page(const std::string& file_path) {
    std::ifstream input(file_path, std::ios::binary | std::ios::ate);
    ASSERT_TRUE(input.good());
    const auto input_size = static_cast<std::streamoff>(input.tellg());
    ASSERT_GE(input_size, 8);
    std::vector<uint8_t> bytes(cast_set<size_t>(input_size));
    input.seekg(0);
    input.read(reinterpret_cast<char*>(bytes.data()), bytes.size());
    ASSERT_TRUE(input.good());
    input.close();
    const uint32_t footer_size = decode_fixed32_le(bytes.data() + bytes.size() - 8);
    const size_t footer_offset = bytes.size() - 8 - footer_size;
    uint32_t thrift_size = footer_size;
    tparquet::FileMetaData metadata;
    ASSERT_TRUE(deserialize_thrift_msg(bytes.data() + footer_offset, &thrift_size, true, &metadata)
                        .ok());
    auto& column = metadata.row_groups[0].columns[0];
    ASSERT_TRUE(column.__isset.offset_index_offset);
    tparquet::OffsetIndex index;
    thrift_size = column.offset_index_length;
    ASSERT_TRUE(deserialize_thrift_msg(bytes.data() + column.offset_index_offset, &thrift_size,
                                       true, &index)
                        .ok());
    ASSERT_GE(index.page_locations.size(), 3);
    // Keep the Arrow-written data intact; only the optional index's first page size is stale.
    --index.page_locations[0].compressed_page_size;
    std::vector<uint8_t> serialized_index;
    ThriftSerializer serializer(true, 1024);
    ASSERT_TRUE(serializer.serialize(&index, &serialized_index).ok());
    bytes.resize(footer_offset);
    column.__set_offset_index_offset(bytes.size());
    column.__set_offset_index_length(serialized_index.size());
    bytes.insert(bytes.end(), serialized_index.begin(), serialized_index.end());
    std::vector<uint8_t> footer;
    ASSERT_TRUE(serializer.serialize(&metadata, &footer).ok());
    bytes.insert(bytes.end(), footer.begin(), footer.end());
    std::array<uint8_t, 4> length {};
    encode_fixed32_le(length.data(), cast_set<uint32_t>(footer.size()));
    bytes.insert(bytes.end(), length.begin(), length.end());
    bytes.insert(bytes.end(), {'P', 'A', 'R', '1'});
    std::ofstream output(file_path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    ASSERT_TRUE(output.good());
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Keep paired index mutations together.
void omit_page_from_indexes(const std::string& file_path, int omitted, int32_t* matching_value,
                            bool absorb_omitted_bytes = false, bool omit_encoding_stats = false) {
    std::ifstream input(file_path, std::ios::binary | std::ios::ate);
    ASSERT_TRUE(input.good());
    std::vector<uint8_t> bytes(cast_set<size_t>(static_cast<std::streamoff>(input.tellg())));
    input.seekg(0);
    input.read(reinterpret_cast<char*>(bytes.data()), bytes.size());
    ASSERT_TRUE(input.good());
    input.close();
    ASSERT_GE(bytes.size(), 8);
    const uint32_t footer_size = decode_fixed32_le(bytes.data() + bytes.size() - 8);
    const size_t footer_offset = bytes.size() - 8 - footer_size;
    uint32_t length = footer_size;
    tparquet::FileMetaData metadata;
    ASSERT_TRUE(
            deserialize_thrift_msg(bytes.data() + footer_offset, &length, true, &metadata).ok());
    auto& column = metadata.row_groups[0].columns[0];
    tparquet::OffsetIndex offsets;
    length = column.offset_index_length;
    ASSERT_TRUE(deserialize_thrift_msg(bytes.data() + column.offset_index_offset, &length, true,
                                       &offsets)
                        .ok());
    tparquet::ColumnIndex statistics;
    length = column.column_index_length;
    ASSERT_TRUE(deserialize_thrift_msg(bytes.data() + column.column_index_offset, &length, true,
                                       &statistics)
                        .ok());
    ASSERT_GE(offsets.page_locations.size(), 3);
    const size_t page = omitted < 0 ? offsets.page_locations.size() - 1 : omitted;
    ASSERT_LT(page, offsets.page_locations.size());
    ASSERT_EQ(statistics.min_values[page].size(), sizeof(int32_t));
    *matching_value = cast_set<int32_t>(decode_fixed32_le(
            reinterpret_cast<const uint8_t*>(statistics.min_values[page].data())));
    // Keep the physical page containing the sole predicate match intact, but omit it from both
    // indexes. Equal index cardinalities must not make an incomplete page list safe for pruning.
    // Hide the omitted page inside its predecessor while retaining complete chunk byte coverage.
    if (absorb_omitted_bytes && page > 0) {
        offsets.page_locations[page - 1].compressed_page_size +=
                offsets.page_locations[page].compressed_page_size;
    }
    offsets.page_locations.erase(offsets.page_locations.begin() + page);
    statistics.null_pages.erase(statistics.null_pages.begin() + page);
    statistics.min_values.erase(statistics.min_values.begin() + page);
    statistics.max_values.erase(statistics.max_values.begin() + page);
    if (statistics.__isset.null_counts) {
        statistics.null_counts.erase(statistics.null_counts.begin() + page);
    }
    // Older writers may omit the independent counts needed to trust a pruning map.
    if (omit_encoding_stats) {
        column.meta_data.__isset.encoding_stats = false;
    }
    bytes.resize(footer_offset);
    ThriftSerializer serializer(true, 1024);
    std::vector<uint8_t> serialized;
    ASSERT_TRUE(serializer.serialize(&offsets, &serialized).ok());
    column.__set_offset_index_offset(bytes.size());
    column.__set_offset_index_length(serialized.size());
    bytes.insert(bytes.end(), serialized.begin(), serialized.end());
    ASSERT_TRUE(serializer.serialize(&statistics, &serialized).ok());
    column.__set_column_index_offset(bytes.size());
    column.__set_column_index_length(serialized.size());
    bytes.insert(bytes.end(), serialized.begin(), serialized.end());
    ASSERT_TRUE(serializer.serialize(&metadata, &serialized).ok());
    bytes.insert(bytes.end(), serialized.begin(), serialized.end());
    std::array<uint8_t, 4> footer_length {};
    encode_fixed32_le(footer_length.data(), cast_set<uint32_t>(serialized.size()));
    bytes.insert(bytes.end(), footer_length.begin(), footer_length.end());
    bytes.insert(bytes.end(), {'P', 'A', 'R', '1'});
    std::ofstream output(file_path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    ASSERT_TRUE(output.good());
}

void write_long_prefix_parquet_file(const std::string& file_path, size_t rows) {
    std::vector<int32_t> ids(rows);
    std::vector<int32_t> first(rows);
    std::vector<int32_t> second(rows);
    std::iota(ids.begin(), ids.end(), 0);
    for (size_t row = 0; row < rows; ++row) {
        first[row] = static_cast<int32_t>(row + 10);
        second[row] = static_cast<int32_t>(row + 20);
    }
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), false),
                                 arrow::field("first", arrow::int32(), false),
                                 arrow::field("second", arrow::int32(), false)});
    auto table = arrow::Table::Make(
            schema, {build_int32_array(ids), build_int32_array(first), build_int32_array(second)});
    write_table(file_path, table, rows, false, false, false);
}

void write_binary_minmax_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("text", arrow::utf8(), false),
            arrow::field("fixed", arrow::fixed_size_binary(4), false),
    });
    auto table = arrow::Table::Make(schema, {build_string_array({"alpha", "omega"}),
                                             build_fixed_binary_array({"aaaa", "zzzz"}, 4)});
    write_table(file_path, table, 2);
}

void write_struct_parquet_file(const std::string& file_path) {
    auto struct_type = arrow::struct_({arrow::field("id", arrow::int32(), false),
                                       arrow::field("name", arrow::utf8(), false)});
    auto schema = arrow::schema({
            arrow::field("s", struct_type, false),
    });
    auto table = arrow::Table::Make(
            schema, {build_struct_array({1, 2, 10, 11}, {"one", "two", "ten", "eleven"})});
    write_table(file_path, table, 2);
}

void write_list_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("xs", arrow::list(arrow::int32()), false),
    });
    auto table = arrow::Table::Make(schema, {build_list_array()});
    write_table(file_path, table, 2);
}

void write_int_list_parquet_file(const std::string& file_path) {
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false),
            arrow::field("xs", arrow::list(arrow::int32()), false),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array({1, 2, 3}), build_list_array()});
    write_table(file_path, table, 3);
}

void write_page_index_parquet_file(const std::string& file_path) {
    std::vector<int32_t> ids(128);
    std::iota(ids.begin(), ids.end(), 0);
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array(ids)});
    write_table(file_path, table, ids.size(), false, true);
}

void write_multi_column_page_index_parquet_file(const std::string& file_path) {
    std::vector<int32_t> ascending(128);
    std::iota(ascending.begin(), ascending.end(), 0);
    std::vector<int32_t> descending(ascending.rbegin(), ascending.rend());
    auto schema = arrow::schema({arrow::field("ascending", arrow::int32(), false),
                                 arrow::field("descending", arrow::int32(), false)});
    auto table = arrow::Table::Make(schema,
                                    {build_int32_array(ascending), build_int32_array(descending)});
    write_table(file_path, table, ascending.size(), false, true);
}

void write_multi_row_group_page_index_parquet_file(const std::string& file_path) {
    std::vector<int32_t> ids(384);
    std::iota(ids.begin(), ids.end(), 0);
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), false)});
    auto table = arrow::Table::Make(schema, {build_int32_array(ids)});
    write_table(file_path, table, 128, false, true);
}

int64_t parquet_column_start_offset(const ::parquet::ColumnChunkMetaData& column_metadata) {
    return column_metadata.has_dictionary_page()
                   ? static_cast<int64_t>(column_metadata.dictionary_page_offset())
                   : static_cast<int64_t>(column_metadata.data_page_offset());
}

std::pair<int64_t, int64_t> row_group_mid_range(const std::string& file_path, int row_group_idx) {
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
    return {row_group_mid_offset, 1};
}

Block build_file_block(const std::vector<format::ColumnDefinition>& schema) {
    Block block;
    for (const auto& field : schema) {
        block.insert({field.type->create_column(), field.type, field.name});
    }
    return block;
}

GlobalRowLoacationV2 decode_rowid(const ColumnString& column, size_t row) {
    const auto ref = column.get_data_at(row);
    EXPECT_EQ(ref.size, sizeof(GlobalRowLoacationV2));
    GlobalRowLoacationV2 location(0, 0, 0, 0);
    std::memcpy(&location, ref.data, sizeof(GlobalRowLoacationV2));
    return location;
}

void use_schema_order_positions(format::FileScanRequest* request,
                                const std::vector<format::ColumnDefinition>& schema) {
    DORIS_CHECK(request != nullptr);
    for (size_t idx = 0; idx < schema.size(); ++idx) {
        request->local_positions.emplace(format::LocalColumnId(schema[idx].local_id),
                                         format::LocalIndex(idx));
    }
}

VExprContextSPtr create_string_split_part_equals_conjunct(int column_id,
                                                          const std::string& delimiter,
                                                          int32_t index, const std::string& value);

class ParquetScanTest : public testing::Test {
protected:
    void check_required_date_before_sibling_filter(bool dictionary);

    doris::test::ScopedTempDirectory scoped_temp_dir_ {"parquet_scan_test"};

    void SetUp() override {
        // Paired baseline/candidate benchmarks must not remove the other process's fixtures.
        _test_dir = scoped_temp_dir_.path() / "scan";
        std::filesystem::remove_all(_test_dir);
        std::filesystem::create_directories(_test_dir);
        _file_path = (_test_dir / "scan.parquet").string();
    }

    void TearDown() override { std::filesystem::remove_all(_test_dir); }

    std::unique_ptr<format::parquet::ParquetReader> create_reader(
            int64_t range_start_offset = 0, int64_t range_size = -1,
            RuntimeProfile* profile = nullptr,
            std::optional<format::GlobalRowIdContext> global_rowid_context = std::nullopt,
            std::shared_ptr<io::IOContext> io_ctx = nullptr) const {
        auto system_properties = std::make_shared<io::FileSystemProperties>();
        system_properties->system_type = TFileType::FILE_LOCAL;
        auto file_description = std::make_unique<io::FileDescription>();
        file_description->path = _file_path;
        file_description->file_size = static_cast<int64_t>(std::filesystem::file_size(_file_path));
        file_description->range_start_offset = range_start_offset;
        file_description->range_size = range_size;
        return std::make_unique<format::parquet::ParquetReader>(system_properties, file_description,
                                                                std::move(io_ctx), profile,
                                                                global_rowid_context);
    }

    // Scans the 64-row "region|city" file under two conjuncts pushed in `request_order` and returns
    // {surviving scores, input rows seen by the first conjunct, input rows seen by the second}.
    // `reorder`/`selective` mirror enable_scan_conjunct_reorder / enable_scan_selective_filter.
    std::tuple<std::vector<int32_t>, int64_t, int64_t> scan_region_pair(
            bool nullable_file, std::vector<VExprContextSPtr> request_order, bool reorder,
            bool selective) {
        write_region_pair_parquet_file(_file_path, nullable_file);
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        TQueryOptions options;
        options.__set_enable_scan_conjunct_reorder(reorder);
        options.__set_enable_scan_selective_filter(selective);
        RuntimeState state {options, TQueryGlobals()};
        EXPECT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        EXPECT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder request_builder(request.get());
        EXPECT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
        EXPECT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
        for (auto& conjunct : request_order) {
            EXPECT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
            EXPECT_TRUE(conjunct->open(&state).ok());
            request->conjuncts.push_back(conjunct);
        }
        EXPECT_TRUE(reader->open(request).ok());
        std::vector<int32_t> scores;
        size_t null_rows = 0;
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            EXPECT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            const auto& score_column = int32_data_column(*block.get_by_position(1).column);
            for (size_t row = 0; row < rows; ++row) {
                null_rows += block.get_by_position(0).column->is_null_at(row);
                scores.push_back(score_column.get_element(row));
            }
        }
        EXPECT_EQ(null_rows, 0);
        const auto first_inputs = request_order[0]->filter_runtime_stats().input_rows;
        const auto second_inputs = request_order[1]->filter_runtime_stats().input_rows;
        for (auto& conjunct : request_order) {
            conjunct->close();
        }
        return {scores, first_inputs, second_inputs};
    }

    std::shared_ptr<format::FileScanRequest> open_all_row_groups(
            format::parquet::ParquetReader* reader) {
        auto request = std::make_shared<format::FileScanRequest>();
        EXPECT_TRUE(reader->open(request).ok());
        return request;
    }

    struct FloatingScanResult {
        ColumnInt32::Container ids;
        int64_t raw_rows = 0;
        int64_t filtered_groups = 0;
        int64_t filtered_page_rows = 0;
        int64_t read_bytes = 0;
    };

    void scan_floating(int column_id, const VExprContextSPtr& conjunct, FloatingScanResult* result,
                       int second_column_id = -1) {
        const auto bytes_before = DorisMetrics::instance()->local_bytes_read_total->value();
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        use_schema_order_positions(request.get(), schema);
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(column_id)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(2)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(column_id));
        if (second_column_id >= 0) {
            ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(second_column_id)).ok());
            request->predicate_only_columns.push_back(format::LocalColumnId(second_column_id));
        }
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        Defer close([&] { conjunct->close(); });
        request->conjuncts.push_back(conjunct);
        ASSERT_TRUE(reader->open(request).ok());
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            const auto& ids = int32_data_column(*block.get_by_position(2).column).get_data();
            result->ids.insert(result->ids.end(), ids.begin(), ids.end());
        }
        result->raw_rows = counter_value(profile, "RawRowsRead");
        result->filtered_groups = counter_value(profile, "RowGroupsFilteredByMinMax");
        result->filtered_page_rows = counter_value(profile, "FilteredRowsByPage");
        result->read_bytes =
                DorisMetrics::instance()->local_bytes_read_total->value() - bytes_before;
    }

    std::filesystem::path _test_dir;
    std::string _file_path;
};

TEST_F(ParquetScanTest, ZeroNanCountRestoresFloatingFooterPruning) {
    std::vector<float> floats(64, 1.0F);
    std::vector<double> doubles(64, 1.0);
    std::fill(floats.begin() + 32, floats.end(), 2.0F);
    std::fill(doubles.begin() + 32, doubles.end(), 2.0);
    std::vector<int32_t> ids(64);
    std::iota(ids.begin(), ids.end(), 0);
    auto table = arrow::Table::Make(
            arrow::schema({arrow::field("f", arrow::float32(), false),
                           arrow::field("d", arrow::float64(), false),
                           arrow::field("id", arrow::int32(), false)}),
            {build_float_array(floats), build_double_array(doubles), build_int32_array(ids)});
    ColumnInt32::Container expected;
    for (int id = 32; id < 64; ++id) {
        expected.push_back(id);
    }
    for (const auto version :
         {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
        for (const auto count : std::vector<std::optional<int64_t>> {std::nullopt, 0, 1, -1, 33}) {
            SCOPED_TRACE(count.has_value() ? std::to_string(*count) : "missing");
            write_table(_file_path, table, 32, false, false, true, std::nullopt, version);
            write_footer_nan_counts(_file_path,
                                    {count, count, std::nullopt, count, count, std::nullopt});
            const auto check = [&]<PrimitiveType Type>(int column_id) {
                const auto one = Field::create_field<Type>(1);
                const auto two = Field::create_field<Type>(2);
                std::vector<VExprContextSPtr> predicates {
                        create_floating_function_conjunct(column_id, Type, "gt", TExprOpcode::GT,
                                                          one),
                        create_floating_function_conjunct(column_id, Type, "ge", TExprOpcode::GE,
                                                          two),
                        create_floating_function_conjunct(column_id, Type, "ne", TExprOpcode::NE,
                                                          one),
                        create_floating_in_conjunct(column_id, Type, {one}, true)};
                for (const auto& predicate : predicates) {
                    FloatingScanResult result;
                    scan_floating(column_id, predicate, &result);
                    EXPECT_EQ(result.ids, expected);
                    EXPECT_EQ(result.raw_rows, count == 0 ? 32 : 64);
                    EXPECT_EQ(result.filtered_groups, count == 0 ? 1 : 0);
                }
            };
            check.template operator()<TYPE_FLOAT>(0);
            check.template operator()<TYPE_DOUBLE>(1);
        }
    }
}

TEST_F(ParquetScanTest, ZeroNanCountRestoresFloatingPageIndexPruning) {
    std::vector<float> floats(128, 1.0F);
    std::vector<double> doubles(128, 1.0);
    std::fill(floats.begin() + 64, floats.end(), 2.0F);
    std::fill(doubles.begin() + 64, doubles.end(), 2.0);
    std::vector<int32_t> ids(128);
    std::iota(ids.begin(), ids.end(), 0);
    auto table = arrow::Table::Make(
            arrow::schema({arrow::field("f", arrow::float32(), false),
                           arrow::field("d", arrow::float64(), false),
                           arrow::field("id", arrow::int32(), false)}),
            {build_float_array(floats), build_double_array(doubles), build_int32_array(ids)});
    ColumnInt32::Container expected;
    for (int id = 64; id < 128; ++id) {
        expected.push_back(id);
    }
    for (const auto version :
         {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
        for (const auto count : std::vector<std::optional<int64_t>> {std::nullopt, 0, 1, -1, 129}) {
            write_table(_file_path, table, 128, false, true, true, std::nullopt, version);
            write_footer_nan_counts(_file_path, {count, count, std::nullopt});
            const auto check = [&]<PrimitiveType Type>(int column_id) {
                FloatingScanResult result;
                scan_floating(
                        column_id,
                        create_floating_function_conjunct(column_id, Type, "gt", TExprOpcode::GT,
                                                          Field::create_field<Type>(1)),
                        &result);
                EXPECT_EQ(result.ids, expected);
                EXPECT_EQ(result.filtered_groups, 0);
                EXPECT_EQ(result.raw_rows, count == 0 ? 64 : 128);
                EXPECT_EQ(result.filtered_page_rows, count == 0 ? 64 : 0);
            };
            check.template operator()<TYPE_FLOAT>(0);
            check.template operator()<TYPE_DOUBLE>(1);
        }
    }
}

TEST_F(ParquetScanTest, ZeroNanCountRespectsOrBranchesInPageIndex) {
    std::vector<float> floats(128, 1.0F);
    std::vector<double> doubles(128, 1.0);
    std::fill(floats.begin() + 64, floats.end(), 2.0F);
    std::fill(doubles.begin() + 64, doubles.end(), 2.0);
    std::vector<int32_t> ids(128);
    std::iota(ids.begin(), ids.end(), 0);
    auto table = arrow::Table::Make(
            arrow::schema({arrow::field("f", arrow::float32(), false),
                           arrow::field("d", arrow::float64(), false),
                           arrow::field("id", arrow::int32(), false)}),
            {build_float_array(floats), build_double_array(doubles), build_int32_array(ids)});
    for (const auto double_count : std::vector<std::optional<int64_t>> {0, std::nullopt}) {
        write_table(_file_path, table, 128, false, true);
        write_footer_nan_counts(_file_path, {0, double_count, std::nullopt});
        auto f = create_floating_function_conjunct(0, TYPE_FLOAT, "gt", TExprOpcode::GT,
                                                   Field::create_field<TYPE_FLOAT>(1));
        auto d = create_floating_function_conjunct(1, TYPE_DOUBLE, "gt", TExprOpcode::GT,
                                                   Field::create_field<TYPE_DOUBLE>(1));
        auto disjunction = create_compound_conjunct(TExprOpcode::COMPOUND_OR, f->root(), d->root());
        FloatingScanResult result;
        scan_floating(0, disjunction, &result, 1);
        ColumnInt32::Container expected;
        for (int row = 64; row < 128; ++row) {
            expected.push_back(row);
        }
        EXPECT_EQ(result.ids, expected);
        EXPECT_EQ(result.filtered_groups, 0);
        EXPECT_EQ(result.raw_rows, double_count == 0 ? 64 : 128);
        EXPECT_EQ(result.filtered_page_rows, double_count == 0 ? 64 : 0);
    }
}

TEST_F(ParquetScanTest, NanCountProofIsScopedToItsColumnAndRowGroup) {
    // A zero for the finite FLOAT column or the first row group must not hide a DOUBLE NaN.
    auto table = arrow::Table::Make(
            arrow::schema({arrow::field("f", arrow::float32(), false),
                           arrow::field("d", arrow::float64(), false),
                           arrow::field("id", arrow::int32(), false)}),
            {build_float_array({1, 1, 1, 1}),
             build_double_array({1, 1, 1, std::numeric_limits<double>::quiet_NaN()}),
             build_int32_array({0, 1, 2, 3})});
    for (const auto count : std::vector<std::optional<int64_t>> {std::nullopt, 1, -1, 3}) {
        write_table(_file_path, table, 2);
        write_footer_nan_counts(_file_path, {0, 0, std::nullopt, 0, count, std::nullopt});
        FloatingScanResult result;
        scan_floating(1,
                      create_floating_function_conjunct(1, TYPE_DOUBLE, "gt", TExprOpcode::GT,
                                                        Field::create_field<TYPE_DOUBLE>(1)),
                      &result);
        EXPECT_EQ(result.ids, ColumnInt32::Container({3}));
        EXPECT_EQ(result.raw_rows, 2);
        EXPECT_EQ(result.filtered_groups, 1);
    }
}

TEST_F(ParquetScanTest, NanCountPreservesNullAndNanRowsAcrossEncodings) {
    arrow::FloatBuilder floats;
    arrow::DoubleBuilder doubles;
    for (int row = 0; row < 12; ++row) {
        if (row < 4 || row == 8) {
            ASSERT_TRUE(floats.AppendNull().ok());
            ASSERT_TRUE(doubles.AppendNull().ok());
        } else {
            const double value = row < 8 || row == 10 ? std::numeric_limits<double>::quiet_NaN()
                                                      : (row == 9 ? 1.0 : 2.0);
            ASSERT_TRUE(floats.Append(static_cast<float>(value)).ok());
            ASSERT_TRUE(doubles.Append(value).ok());
        }
    }
    std::vector<int32_t> ids(12);
    std::iota(ids.begin(), ids.end(), 0);
    auto table = arrow::Table::Make(
            arrow::schema({arrow::field("f", arrow::float32()), arrow::field("d", arrow::float64()),
                           arrow::field("id", arrow::int32(), false)}),
            {finish_array(&floats), finish_array(&doubles), build_int32_array(ids)});
    const ColumnInt32::Container expected {4, 5, 6, 7, 10, 11};
    for (const auto version :
         {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
        for (const bool dictionary : {false, true}) {
            for (const bool page_index : {false, true}) {
                for (int mode = 0; mode < 3; ++mode) {
                    // Mode 0 is the statistics-disabled oracle; mode 1 supplies positive counts,
                    // and mode 2 leaves them absent. Neither may lose NaNs hidden by finite bounds.
                    write_table(_file_path, table, 4, dictionary, page_index, mode != 0,
                                std::nullopt, version);
                    if (mode == 1) {
                        write_footer_nan_counts(_file_path, {0, 0, std::nullopt, 4, 4, std::nullopt,
                                                             1, 1, std::nullopt});
                    }
                    const auto check = [&]<PrimitiveType Type>(int column_id) {
                        FloatingScanResult result;
                        scan_floating(column_id,
                                      create_floating_function_conjunct(
                                              column_id, Type, "gt", TExprOpcode::GT,
                                              Field::create_field<Type>(1)),
                                      &result);
                        EXPECT_EQ(result.ids, expected);
                    };
                    check.template operator()<TYPE_FLOAT>(0);
                    check.template operator()<TYPE_DOUBLE>(1);
                }
            }
        }
    }
}

TEST_F(ParquetScanTest, ZeroNanCountReaderMicrobench) {
    if (std::getenv("DORIS_PARQUET_NAN_COUNT_BENCHMARK") == nullptr) {
        GTEST_SKIP() << "Set DORIS_PARQUET_NAN_COUNT_BENCHMARK=1 to run the reader microbenchmark";
    }
    constexpr int GROUPS = 128;
    constexpr int GROUP_ROWS = 4096;
    constexpr int ITERATIONS = 8;
    constexpr int SAMPLES = 7;
    std::vector<float> floats(GROUPS * GROUP_ROWS, 1.0F);
    std::vector<double> doubles(GROUPS * GROUP_ROWS, 1.0);
    std::fill(floats.end() - GROUP_ROWS, floats.end(), 2.0F);
    std::fill(doubles.end() - GROUP_ROWS, doubles.end(), 2.0);
    std::vector<int32_t> ids(GROUPS * GROUP_ROWS);
    std::iota(ids.begin(), ids.end(), 0);
    auto table = arrow::Table::Make(
            arrow::schema({arrow::field("f", arrow::float32(), false),
                           arrow::field("d", arrow::float64(), false),
                           arrow::field("id", arrow::int32(), false)}),
            {build_float_array(floats), build_double_array(doubles), build_int32_array(ids)});
    const auto missing_path = (_test_dir / "missing.parquet").string();
    const auto zero_path = (_test_dir / "zero.parquet").string();
    _file_path = missing_path;
    write_table(_file_path, table, GROUP_ROWS);
    std::filesystem::copy_file(missing_path, zero_path);
    std::vector<std::optional<int64_t>> counts;
    for (int group = 0; group < GROUPS; ++group) {
        counts.insert(counts.end(), {0, 0, std::nullopt});
    }
    write_footer_nan_counts(zero_path, counts);
    // Compare identical data pages with/without the optional proof. Alternate order after warmup.
    for (int sample = -1; sample < SAMPLES; ++sample) {
        for (int turn = 0; turn < 2; ++turn) {
            const bool zero = (turn + sample + 1) % 2 == 0;
            _file_path = zero ? zero_path : missing_path;
            int64_t nanos = 0;
            std::clock_t cpu_ticks = 0;
            int64_t read_bytes = 0;
            for (int iteration = 0; iteration < ITERATIONS; ++iteration) {
                FloatingScanResult result;
                auto predicate = create_floating_function_conjunct(
                        1, TYPE_DOUBLE, "gt", TExprOpcode::GT, Field::create_field<TYPE_DOUBLE>(1));
                const auto cpu_start = std::clock();
                const auto start = std::chrono::steady_clock::now();
                scan_floating(1, predicate, &result);
                nanos += std::chrono::duration_cast<std::chrono::nanoseconds>(
                                 std::chrono::steady_clock::now() - start)
                                 .count();
                cpu_ticks += std::clock() - cpu_start;
                ASSERT_EQ(result.ids.size(), GROUP_ROWS);
                for (int row = 0; row < GROUP_ROWS; ++row) {
                    ASSERT_EQ(result.ids[row], (GROUPS - 1) * GROUP_ROWS + row);
                }
                ASSERT_EQ(result.raw_rows, zero ? GROUP_ROWS : GROUPS * GROUP_ROWS);
                ASSERT_EQ(result.filtered_groups, zero ? GROUPS - 1 : 0);
                read_bytes += result.read_bytes;
            }
            if (sample >= 0) {
                std::cout << "PARQUET_NAN_COUNT_WORK sample=" << sample << " zero=" << zero
                          << " wall_ns=" << nanos / ITERATIONS << " cpu_ns="
                          << static_cast<double>(cpu_ticks) / CLOCKS_PER_SEC * 1e9 / ITERATIONS
                          << " read_bytes=" << read_bytes / ITERATIONS
                          << " raw_rows=" << (zero ? GROUP_ROWS : GROUPS * GROUP_ROWS)
                          << " filtered_groups=" << (zero ? GROUPS - 1 : 0) << '\n';
            }
        }
    }
}

TEST_F(ParquetScanTest, FloatingPredicatesPreserveDorisSemanticsWithRealBloomFilters) {
    write_floating_parquet_file_with_bloom_filters(_file_path);

    const auto expect_ids = [&](int column_id, const VExprContextSPtr& conjunct,
                                const ColumnInt32::Container& expected,
                                bool expect_bloom_pruning = false) {
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        TQueryOptions options;
        options.__set_enable_parquet_filter_by_bloom_filter(true);
        RuntimeState state {options, TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        use_schema_order_positions(request.get(), schema);
        format::FileScanRequestBuilder request_builder(request.get());
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(column_id)).ok());
        ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(2)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(column_id));
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        request->conjuncts.push_back(conjunct);
        ASSERT_TRUE(reader->open(request).ok());

        ColumnInt32::Container actual;
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            const auto& ids = int32_data_column(*block.get_by_position(2).column).get_data();
            actual.insert(actual.end(), ids.begin(), ids.end());
        }
        EXPECT_EQ(actual, expected);
        if (expect_bloom_pruning) {
            EXPECT_EQ(counter_value(profile, "RowGroupsFilteredByBloomFilter"), 1);
        }
        conjunct->close();
    };

    const auto check_type = [&]<PrimitiveType Type>(int column_id) {
        using CppType = typename PrimitiveTypeTraits<Type>::CppType;
        const CppType query_nan = [] {
            if constexpr (Type == TYPE_FLOAT) {
                return std::bit_cast<float>(uint32_t {0x7fc00002U});
            } else {
                return std::bit_cast<double>(uint64_t {0x7ff8000000000002ULL});
            }
        }();
        const auto nan = Field::create_field<Type>(query_nan);
        const auto zero = Field::create_field<Type>(CppType {0});
        const auto one = Field::create_field<Type>(CppType {1});
        const auto absent = Field::create_field<Type>(CppType {10});

        expect_ids(column_id,
                   create_floating_function_conjunct(column_id, Type, "eq", TExprOpcode::EQ, nan),
                   {4});
        expect_ids(column_id, create_floating_in_conjunct(column_id, Type, {absent, nan}, false),
                   {4});
        expect_ids(column_id, create_floating_in_conjunct(column_id, Type, {zero}, true),
                   {0, 2, 3, 4, 5, 6, 7});
        expect_ids(column_id,
                   create_floating_function_conjunct(column_id, Type, "eq", TExprOpcode::EQ, zero),
                   {1}, true);
        expect_ids(column_id,
                   create_floating_function_conjunct(column_id, Type, "gt", TExprOpcode::GT, one),
                   {4, 6, 7});
    };

    // The file stores different NaN payloads and -0.0, so these scans exercise both semantic
    // equivalence classes through the real V2 footer-statistics and Bloom-filter path.
    check_type.template operator()<TYPE_FLOAT>(0);
    check_type.template operator()<TYPE_DOUBLE>(1);
}

TEST(ParquetScanSelectionTest, CompactFilterShrinksCurrentSelection) {
    format::parquet::SelectionVector selection(4);
    selection.set_index(0, 0);
    selection.set_index(1, 2);
    selection.set_index(2, 4);
    selection.set_index(3, 5);

    const IColumn::Filter compact_filter {1, 0, 1, 0};
    const auto selected_rows =
            format::parquet::apply_compact_filter_to_selection(compact_filter, &selection, 4);

    ASSERT_EQ(selected_rows, 2);
    EXPECT_EQ(selection.get_index(0), 0);
    EXPECT_EQ(selection.get_index(1), 4);
    EXPECT_TRUE(selection.verify(selected_rows, 6).ok());
}

TEST(ParquetScanAdaptivePredicateTest, OrdersByObservedCostPerRejectedRow) {
    using format::parquet::detail::AdaptivePredicateStats;
    std::unordered_map<size_t, AdaptivePredicateStats> stats;
    stats.emplace(0, AdaptivePredicateStats {
                             .cost_per_input_row_ns = 10, .survival_ratio = 0.8, .samples = 3});
    stats.emplace(1, AdaptivePredicateStats {
                             .cost_per_input_row_ns = 20, .survival_ratio = 0.1, .samples = 3});
    stats.emplace(2, AdaptivePredicateStats {
                             .cost_per_input_row_ns = 50, .survival_ratio = 0.5, .samples = 3});

    const auto order = format::parquet::detail::order_adaptive_predicates({0, 1, 2}, stats);
    EXPECT_EQ(order, std::vector<size_t>({1, 0, 2}));
    const auto prefetched = format::parquet::detail::adaptive_prefetch_prefix(order, stats, 0.25);
    EXPECT_EQ(prefetched, std::vector<size_t>({1}));
}

TEST(ParquetScanAdaptivePredicateTest, SamplesWarmupThenAtLowFrequency) {
    using format::parquet::detail::should_sample_adaptive_predicate;
    for (size_t samples = 0; samples < 8; ++samples) {
        EXPECT_TRUE(should_sample_adaptive_predicate(samples, samples));
    }
    EXPECT_FALSE(should_sample_adaptive_predicate(8, 9));
    EXPECT_TRUE(should_sample_adaptive_predicate(8, 16));
    EXPECT_FALSE(should_sample_adaptive_predicate(9, 17));
    EXPECT_TRUE(should_sample_adaptive_predicate(9, 32));
}

TEST(ParquetScanDeleteConjunctTest, RejectsInputColumnAsEphemeralResult) {
    EXPECT_TRUE(format::parquet::detail::validate_ephemeral_expr_result_column(2, 0, 2)
                        .is<ErrorCode::INTERNAL_ERROR>());
    EXPECT_TRUE(format::parquet::detail::validate_ephemeral_expr_result_column(2, 2, 3).ok());
    EXPECT_TRUE(format::parquet::detail::validate_ephemeral_expr_result_column(2, 3, 3)
                        .is<ErrorCode::INTERNAL_ERROR>());
}

TEST(ParquetScanAdaptivePredicateTest, ThrowingNestedFunctionDisablesSelectedRowReordering) {
    using format::parquet::detail::AdaptivePredicateStats;
    std::unordered_map<size_t, AdaptivePredicateStats> first_batch_stats;
    first_batch_stats.emplace(
            0, AdaptivePredicateStats {
                       .cost_per_input_row_ns = 20, .survival_ratio = 0.99, .samples = 1});
    first_batch_stats.emplace(
            1, AdaptivePredicateStats {
                       .cost_per_input_row_ns = 1, .survival_ratio = 0.1, .samples = 1});
    EXPECT_EQ(format::parquet::detail::order_adaptive_predicates({0, 1}, first_batch_stats),
              (std::vector<size_t> {1, 0}));

    const auto total_comparison = create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 0);
    const auto throwing_comparison = create_int32_mod_greater_than_conjunct(0);
    EXPECT_TRUE(total_comparison->root()->is_safe_to_execute_on_selected_rows());
    // The second-batch order above can reject MIN_INT before mod(MIN_INT, -1) runs. The nested
    // partial function must therefore keep the request on full-batch, error-preserving execution.
    EXPECT_FALSE(throwing_comparison->root()->is_safe_to_execute_on_selected_rows());
}

TEST(ParquetScanAdaptivePredicateTest, TotalNestedAccessorsAndNullSafeEqualityAreSafe) {
    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto nullable_int_type = make_nullable(int_type);
    const auto struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int_type}, Strings {"value"}));
    const auto array_type = std::make_shared<DataTypeArray>(struct_type);

    const auto function_call = [](const std::string& name, const DataTypePtr& result_type,
                                  VExprSPtrs children) {
        TFunctionName function_name;
        function_name.__set_function_name(name);
        TFunction function;
        function.__set_name(function_name);
        TExprNode node;
        node.__set_node_type(TExprNodeType::FUNCTION_CALL);
        node.__set_type(result_type->to_thrift());
        node.__set_fn(function);
        node.__set_num_children(cast_set<int16_t>(children.size()));
        node.__set_is_nullable(result_type->is_nullable());
        auto expr = VectorizedFnCall::create_shared(node);
        expr->set_children(std::move(children));
        return expr;
    };

    auto array_element =
            function_call("element_at", struct_type,
                          {VSlotRef::create_shared(0, 0, -1, array_type, "items"),
                           VLiteral::create_shared(int_type, Field::create_field<TYPE_INT>(1))});
    auto struct_element = function_call(
            "struct_element", nullable_int_type,
            {array_element, VLiteral::create_shared(std::make_shared<DataTypeString>(),
                                                    Field::create_field<TYPE_STRING>("value"))});
    auto null_safe_eq = function_call(
            "eq_for_null", std::make_shared<DataTypeUInt8>(),
            {struct_element,
             VLiteral::create_shared(nullable_int_type, Field::create_field<TYPE_INT>(7))});

    EXPECT_TRUE(array_element->is_safe_to_execute_on_selected_rows());
    EXPECT_TRUE(struct_element->is_safe_to_execute_on_selected_rows());
    EXPECT_TRUE(null_safe_eq->is_safe_to_execute_on_selected_rows());
}

TEST(ParquetScanSmallFileTest, StagesOnlyBoundedHttpObjects) {
    using format::parquet::detail::should_stage_small_http_file;
    EXPECT_TRUE(should_stage_small_http_file("http://host/tiny.parquet", 512, 1024));
    EXPECT_TRUE(should_stage_small_http_file("https://host/tiny.parquet", 1024, 1024));
    EXPECT_FALSE(should_stage_small_http_file("https://host/large.parquet", 1025, 1024));
    EXPECT_FALSE(should_stage_small_http_file("/tmp/tiny.parquet", 512, 1024));
    EXPECT_FALSE(should_stage_small_http_file("s3://bucket/tiny.parquet", 512, 1024));
}

TEST(ParquetScanSelectionTest, NativeLazySkipBitmapIsBounded) {
    using format::parquet::detail::MAX_NATIVE_LAZY_SKIP_ROWS;
    using format::parquet::detail::bounded_native_lazy_skip_rows;
    EXPECT_EQ(bounded_native_lazy_skip_rows(1), 1);
    EXPECT_EQ(bounded_native_lazy_skip_rows(MAX_NATIVE_LAZY_SKIP_ROWS + 1),
              MAX_NATIVE_LAZY_SKIP_ROWS);
}

TEST(ParquetScanConditionCacheTest, HitKeepsCachedBaseWhenCurrentPlanStartsLater) {
    format::parquet::RowGroupScanPlan plan;
    plan.row_groups.push_back(
            {.row_group_id = 1,
             .first_file_row = ConditionCacheContext::GRANULE_SIZE,
             .row_group_rows = ConditionCacheContext::GRANULE_SIZE,
             .selected_ranges = {{.start = 0, .length = ConditionCacheContext::GRANULE_SIZE}},
             .page_skip_plans = {},
             .offset_indexes = {},
             .prunable_variant_projection_ordinals = {},
             .full_variant_projection_ordinals = {},
             .variant_leaf_projection_columns = 0,
             .variant_residual_projection_columns = 0,
             .variant_full_projection_columns = 0,
             .expensive_pruning_pending = false});

    format::parquet::ParquetScanScheduler scheduler;
    scheduler.set_plan(std::make_shared<format::parquet::RowGroupScanPlan>(std::move(plan)));
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->base_granule = 0;
    ctx->filter_result = std::make_shared<std::vector<bool>>(std::vector<bool> {false});
    scheduler.set_condition_cache_context(ctx);

    EXPECT_FALSE(scheduler.empty());
    EXPECT_EQ(scheduler.condition_cache_filtered_rows(), 0);
    EXPECT_EQ(ctx->base_granule, 0);
}

TEST_F(ParquetScanTest, AggregateCountAndMinMaxUseAllSelectedRowGroups) {
    write_int_pair_parquet_file(_file_path);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    open_all_row_groups(reader.get());

    format::FileAggregateResult count_result;
    format::FileAggregateRequest count_request;
    count_request.agg_type = TPushAggOp::COUNT;
    format::FileAggregateResult metadata_count_result;
    ASSERT_TRUE(reader->get_metadata_aggregate_result(count_request, &metadata_count_result).ok());
    EXPECT_EQ(metadata_count_result.count, 6);
    ASSERT_TRUE(reader->get_aggregate_result(count_request, &count_result).ok());
    EXPECT_EQ(count_result.count, 6);
    EXPECT_TRUE(count_result.columns.empty());

    format::FileAggregateResult required_count_result;
    format::FileAggregateRequest required_count_request;
    required_count_request.agg_type = TPushAggOp::COUNT;
    required_count_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult metadata_required_count_result;
    ASSERT_TRUE(reader->get_metadata_aggregate_result(required_count_request,
                                                      &metadata_required_count_result)
                        .ok());
    EXPECT_EQ(metadata_required_count_result.count, 6);
    ASSERT_TRUE(reader->get_aggregate_result(required_count_request, &required_count_result).ok());
    // The required scalar projection is retained for logical-type validation, but after that
    // validation COUNT(id) can reuse the same selected-row-group footer count as COUNT(*).
    EXPECT_EQ(required_count_result.count, 6);

    format::FileAggregateResult minmax_result;
    format::FileAggregateRequest minmax_request;
    minmax_request.agg_type = TPushAggOp::MINMAX;
    minmax_request.columns.push_back({.projection = field_projection(0)});
    minmax_request.columns.push_back({.projection = field_projection(1)});
    format::FileAggregateResult metadata_minmax_result;
    ASSERT_TRUE(
            reader->get_metadata_aggregate_result(minmax_request, &metadata_minmax_result).ok());
    ASSERT_EQ(metadata_minmax_result.columns.size(), 2);
    ASSERT_TRUE(reader->get_aggregate_result(minmax_request, &minmax_result).ok());
    EXPECT_EQ(minmax_result.count, 6);
    ASSERT_EQ(minmax_result.columns.size(), 2);
    EXPECT_TRUE(minmax_result.columns[0].has_min);
    EXPECT_TRUE(minmax_result.columns[0].has_max);
    EXPECT_EQ(minmax_result.columns[0].min_value.get<TYPE_INT>(), 1);
    EXPECT_EQ(minmax_result.columns[0].max_value.get<TYPE_INT>(), 6);
    EXPECT_EQ(minmax_result.columns[1].min_value.get<TYPE_INT>(), 10);
    EXPECT_EQ(minmax_result.columns[1].max_value.get<TYPE_INT>(), 60);
}

TEST_F(ParquetScanTest, AggregateCountRejectsRequiredUnsupportedScalarProjection) {
    write_required_adjusted_time_parquet_file(_file_path);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    open_all_row_groups(reader.get());

    format::FileAggregateRequest request;
    request.agg_type = TPushAggOp::COUNT;
    request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult result;
    const auto status = reader->get_aggregate_result(request, &result);
    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("Parquet TIME with isAdjustedToUTC=true is not supported"),
              std::string::npos);
}

TEST_F(ParquetScanTest, CountStarIgnoresUnsupportedPlannerPlaceholder) {
    write_required_adjusted_time_parquet_file(_file_path);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};

    // A normal projection still requests the TIME_MILLIS value and must fail at open, before
    // row-group pruning or physical INT32 statistics can hide the unsupported logical type.
    auto projected_reader = create_reader();
    ASSERT_TRUE(projected_reader->init(&state).ok());
    auto projected_request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder projected_builder(projected_request.get());
    ASSERT_TRUE(projected_builder.add_non_predicate_column(format::LocalColumnId(0)).ok());
    const auto projected_status = projected_reader->open(projected_request);
    EXPECT_TRUE(projected_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << projected_status;

    // Metadata COUNT(*) carries the same retained scan slot, but its aggregate request has no
    // semantic column. The placeholder must not make open fail before footer row counts are used.
    auto metadata_count_reader = create_reader();
    ASSERT_TRUE(metadata_count_reader->init(&state).ok());
    auto metadata_count_request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder metadata_count_builder(metadata_count_request.get());
    ASSERT_TRUE(metadata_count_builder.add_non_predicate_column(format::LocalColumnId(0)).ok());
    metadata_count_request->count_star_placeholder_columns.push_back(format::LocalColumnId(0));
    ASSERT_TRUE(metadata_count_reader->open(metadata_count_request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::COUNT;
    format::FileAggregateResult aggregate_result;
    ASSERT_TRUE(
            metadata_count_reader->get_aggregate_result(aggregate_request, &aggregate_result).ok());
    EXPECT_EQ(aggregate_result.count, 2);

    // The marker is independent of aggregate eligibility. Simulate a position delete,
    // which disables metadata COUNT and requires the reader to produce surviving rows. Parquet
    // reads only the virtual row position, filters row 1, and fills a default placeholder for row 0
    // without validating or decoding either unsupported TIME_MILLIS value.
    auto count_star_reader = create_reader();
    ASSERT_TRUE(count_star_reader->init(&state).ok());
    auto count_star_request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder count_star_builder(count_star_request.get());
    ASSERT_TRUE(count_star_builder.add_non_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(count_star_builder
                        .add_predicate_column(format::LocalColumnId(format::ROW_POSITION_COLUMN_ID))
                        .ok());
    count_star_request->count_star_placeholder_columns.push_back(format::LocalColumnId(0));

    const std::vector<int64_t> deleted_rows {1};
    auto delete_predicate = std::make_shared<format::DeletePredicate>(deleted_rows);
    const auto row_position = count_star_request->local_positions.at(
            format::LocalColumnId(format::ROW_POSITION_COLUMN_ID));
    delete_predicate->add_child(VSlotRef::create_shared(
            cast_set<int>(row_position.value()), cast_set<int>(row_position.value()), -1,
            std::make_shared<DataTypeInt64>(), format::ROW_POSITION_COLUMN_NAME));
    auto delete_context = VExprContext::create_shared(std::move(delete_predicate));
    ASSERT_TRUE(delete_context->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(delete_context->open(&state).ok());
    count_star_request->delete_conjuncts.push_back(std::move(delete_context));
    ASSERT_TRUE(count_star_reader->open(count_star_request).ok());

    std::vector<format::ColumnDefinition> file_schema;
    ASSERT_TRUE(count_star_reader->get_schema(&file_schema).ok());
    file_schema.push_back(format::row_position_column_definition());
    auto block = build_file_block(file_schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(count_star_reader->get_block(&block, &rows, &eof).ok());
    EXPECT_EQ(rows, 1);
    EXPECT_EQ(block.get_by_position(0).column->size(), 1);
    const auto& positions =
            assert_cast<const ColumnInt64&>(*block.get_by_position(row_position.value()).column);
    ASSERT_EQ(positions.size(), 1);
    EXPECT_EQ(positions.get_element(0), 0);
}

TEST_F(ParquetScanTest, AggregateMinMaxRejectsInexactBinaryStatistics) {
    write_binary_minmax_parquet_file(_file_path);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    open_all_row_groups(reader.get());

    for (int32_t column_id = 0; column_id < 2; ++column_id) {
        format::FileAggregateRequest request;
        request.agg_type = TPushAggOp::MINMAX;
        request.columns.push_back({.projection = field_projection(column_id)});
        format::FileAggregateResult result;
        const auto status = reader->get_aggregate_result(request, &result);
        EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
    }
}

TEST_F(ParquetScanTest, AggregateRespectsStatisticsPrunedRowGroups) {
    write_int_pair_parquet_file(_file_path);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GE, 5));
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::MINMAX;
    aggregate_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult result;
    ASSERT_TRUE(reader->get_aggregate_result(aggregate_request, &result).ok());
    EXPECT_EQ(result.count, 2);
    ASSERT_EQ(result.columns.size(), 1);
    EXPECT_EQ(result.columns[0].min_value.get<TYPE_INT>(), 5);
    EXPECT_EQ(result.columns[0].max_value.get<TYPE_INT>(), 6);
}

TEST_F(ParquetScanTest, AggregateCountKeepsRowGroupRowsAfterPageIndexPruning) {
    write_page_index_parquet_file(_file_path);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 63));
    ASSERT_TRUE(reader->open(request).ok());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::COUNT;
    format::FileAggregateResult result;
    ASSERT_TRUE(reader->get_aggregate_result(aggregate_request, &result).ok());
    EXPECT_EQ(result.count, 128);
}

TEST_F(ParquetScanTest, AggregateMinMaxSupportsNestedSingleLeafProjection) {
    write_struct_parquet_file(_file_path);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    open_all_row_groups(reader.get());

    format::LocalColumnIndex nested_id = format::LocalColumnIndex::partial_local(0);
    nested_id.children.push_back(field_projection(0));
    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::MINMAX;
    aggregate_request.columns.push_back({.projection = nested_id});
    format::FileAggregateResult result;
    ASSERT_TRUE(reader->get_aggregate_result(aggregate_request, &result).ok());
    EXPECT_EQ(result.count, 4);
    ASSERT_EQ(result.columns.size(), 1);
    EXPECT_EQ(result.columns[0].min_value.get<TYPE_INT>(), 1);
    EXPECT_EQ(result.columns[0].max_value.get<TYPE_INT>(), 11);
}

TEST_F(ParquetScanTest, AggregateCountOnStructRecordsSelectedRowsRead) {
    write_struct_parquet_file(_file_path);
    io::FileReaderStats file_reader_stats;
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->file_reader_stats = &file_reader_stats;
    auto reader = create_reader(0, -1, nullptr, std::nullopt, io_ctx);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    open_all_row_groups(reader.get());

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::COUNT;
    aggregate_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult metadata_result;
    const auto metadata_status =
            reader->get_metadata_aggregate_result(aggregate_request, &metadata_result);
    EXPECT_TRUE(metadata_status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << metadata_status;
    EXPECT_EQ(file_reader_stats.read_rows, 0);
    format::FileAggregateResult result;
    ASSERT_TRUE(reader->get_aggregate_result(aggregate_request, &result).ok());
    EXPECT_EQ(result.count, 4);
    EXPECT_EQ(file_reader_stats.read_rows, 4);
}

TEST_F(ParquetScanTest, AggregateCountOnStructReturnsEndOfFileWhenStopped) {
    write_struct_parquet_file(_file_path);
    io::FileReaderStats file_reader_stats;
    auto io_ctx = std::make_shared<io::IOContext>();
    io_ctx->file_reader_stats = &file_reader_stats;
    auto reader = create_reader(0, -1, nullptr, std::nullopt, io_ctx);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    open_all_row_groups(reader.get());
    io_ctx->should_stop = true;

    format::FileAggregateRequest aggregate_request;
    aggregate_request.agg_type = TPushAggOp::COUNT;
    aggregate_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult result;
    const auto status = reader->get_aggregate_result(aggregate_request, &result);
    EXPECT_TRUE(status.is<ErrorCode::END_OF_FILE>()) << status;
    EXPECT_EQ(file_reader_stats.read_rows, 0);
}

TEST_F(ParquetScanTest, AggregateRejectsRepeatedMissingStatisticsAndInvalidRequests) {
    write_list_parquet_file(_file_path);
    auto repeated_reader = create_reader();
    RuntimeState repeated_state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(repeated_reader->init(&repeated_state).ok());
    open_all_row_groups(repeated_reader.get());

    format::FileAggregateRequest repeated_request;
    repeated_request.agg_type = TPushAggOp::MINMAX;
    repeated_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult repeated_result;
    EXPECT_FALSE(repeated_reader->get_aggregate_result(repeated_request, &repeated_result).ok());

    write_int_pair_parquet_file(_file_path, 2, false);
    auto no_stats_reader = create_reader();
    RuntimeState no_stats_state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(no_stats_reader->init(&no_stats_state).ok());
    open_all_row_groups(no_stats_reader.get());
    format::FileAggregateRequest no_stats_request;
    no_stats_request.agg_type = TPushAggOp::MINMAX;
    no_stats_request.columns.push_back({.projection = field_projection(0)});
    format::FileAggregateResult no_stats_result;
    EXPECT_FALSE(no_stats_reader->get_aggregate_result(no_stats_request, &no_stats_result).ok());

    format::FileAggregateRequest invalid_type_request;
    invalid_type_request.agg_type = TPushAggOp::MIX;
    format::FileAggregateResult invalid_type_result;
    EXPECT_FALSE(
            no_stats_reader->get_aggregate_result(invalid_type_request, &invalid_type_result).ok());

    format::FileAggregateRequest invalid_column_request;
    invalid_column_request.agg_type = TPushAggOp::MINMAX;
    invalid_column_request.columns.push_back({.projection = field_projection(100)});
    format::FileAggregateResult invalid_column_result;
    EXPECT_FALSE(
            no_stats_reader->get_aggregate_result(invalid_column_request, &invalid_column_result)
                    .ok());
}

TEST_F(ParquetScanTest, GlobalRowIdUsesFileLocalPositionForScanRange) {
    write_int_pair_parquet_file(_file_path, 2);
    auto parquet_file_reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
    ASSERT_EQ(parquet_file_reader->metadata()->num_row_groups(), 3);
    const auto [range_start_offset, range_size] = row_group_mid_range(_file_path, 1);
    format::GlobalRowIdContext context {.version = 7, .backend_id = 123456789, .file_id = 42};
    auto reader = create_reader(range_start_offset, range_size, nullptr, context);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 3);
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0),
                                      field_projection(format::GLOBAL_ROWID_COLUMN_ID)};
    use_schema_order_positions(request.get(), schema);
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> ids;
    std::vector<uint32_t> row_ids;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& id_column = int32_data_column(*block.get_by_position(0).column);
        const auto& rowid_column = string_data_column(*block.get_by_position(2).column);
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
            const auto location = decode_rowid(rowid_column, row);
            EXPECT_EQ(location.version, context.version);
            EXPECT_EQ(location.backend_id, context.backend_id);
            EXPECT_EQ(location.file_local.file_id, context.file_id);
            row_ids.push_back(location.file_local.row_id);
        }
    }

    EXPECT_EQ(ids, std::vector<int32_t>({3, 4}));
    EXPECT_EQ(row_ids, std::vector<uint32_t>({2, 3}));
}

TEST_F(ParquetScanTest, ReadsOnlyRequestedAbsoluteFileRowsAcrossRowGroups) {
    write_int_pair_parquet_file(_file_path, 2);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    request->row_ids = {0, 3, 5};
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> ids;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block({schema[0]});
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& id_column = int32_data_column(*block.get_by_position(0).column);
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
        }
    }

    EXPECT_EQ(ids, std::vector<int32_t>({1, 4, 6}));
}

class CountingParquetRemoteReader final : public io::FileReader {
public:
    explicit CountingParquetRemoteReader(io::FileReaderSPtr reader) : _reader(std::move(reader)) {}
    Status close() override { return _reader->close(); }
    const io::Path& path() const override { return _reader->path(); }
    size_t size() const override { return _reader->size(); }
    bool closed() const override { return _reader->closed(); }
    int64_t mtime() const override { return _reader->mtime(); }
    std::atomic<size_t> remote_bytes {0};
    std::atomic<size_t> dryrun_bytes {0};

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        RETURN_IF_ERROR(_reader->read_at(offset, result, bytes_read, io_ctx));
        remote_bytes += *bytes_read;
        if (io_ctx != nullptr && io_ctx->is_dryrun) {
            dryrun_bytes += *bytes_read;
        }
        return Status::OK();
    }

private:
    io::FileReaderSPtr _reader;
};

TEST_F(ParquetScanTest, LocalRangesReadDirectlyAndKeepTracing) {
    write_int_pair_parquet_file(_file_path, 2);
    io::FileReaderSPtr local;
    ASSERT_TRUE(io::global_local_filesystem()->open_file(_file_path, &local).ok());
    for (const bool traced : {false, true}) {
        io::FileReaderStats stats;
        format::parquet::ParquetFileContext context;
        context.native_file =
                traced ? std::make_shared<io::TracingFileReader>(local, &stats) : local;
        EXPECT_FALSE(context.set_native_random_access_ranges({{0, 8}}, 4, nullptr, 64 << 10));
        ASSERT_EQ(context.native_data_file(), context.native_file);
        std::array<char, 4> magic;
        size_t bytes = 0;
        ASSERT_TRUE(context.native_data_file()
                            ->read_at(0, Slice(magic.data(), magic.size()), &bytes)
                            .ok());
        ASSERT_EQ(bytes, magic.size());
        EXPECT_EQ(std::string(magic.data(), bytes), "PAR1");
        EXPECT_EQ(stats.read_calls, traced ? 1 : 0);
        EXPECT_EQ(stats.read_bytes, traced ? 4 : 0);
        context.reset_random_access_ranges();
        EXPECT_EQ(context.native_data_file(), context.native_file);
        EXPECT_FALSE(local->closed());
    }
}

TEST_F(ParquetScanTest, AdjacentLocalRangesShareOnePhysicalRead) {
    write_int_pair_parquet_file(_file_path, 2);
    io::FileReaderSPtr local;
    ASSERT_TRUE(io::global_local_filesystem()->open_file(_file_path, &local).ok());
    io::FileReaderStats stats;
    RuntimeProfile profile("local_range_read");
    format::parquet::ParquetFileContext context;
    context.native_file = std::make_shared<io::TracingFileReader>(local, &stats);
    ASSERT_TRUE(context.set_native_random_access_ranges({{0, 4}, {4, 4}}, 4, &profile, 64 << 10));

    std::array<char, 4> values;
    for (const size_t offset : {0, 4}) {
        size_t bytes = 0;
        ASSERT_TRUE(context.native_data_file()
                            ->read_at(offset, Slice(values.data(), values.size()), &bytes)
                            .ok());
        EXPECT_EQ(bytes, values.size());
    }
    EXPECT_EQ(stats.read_calls, 1);
    EXPECT_EQ(stats.read_bytes, 8);
}

TEST_F(ParquetScanTest, SmallNonlocalRangesStillMergeWithAndWithoutTracing) {
    write_int_pair_parquet_file(_file_path, 2);
    io::FileReaderSPtr local;
    ASSERT_TRUE(io::global_local_filesystem()->open_file(_file_path, &local).ok());
    io::FileReaderSPtr remote = std::make_shared<CountingParquetRemoteReader>(local);
    for (const bool traced : {false, true}) {
        io::FileReaderStats stats;
        RuntimeProfile profile("range_read");
        format::parquet::ParquetFileContext context;
        context.native_file =
                traced ? std::make_shared<io::TracingFileReader>(remote, &stats) : remote;
        EXPECT_TRUE(
                context.set_native_random_access_ranges({{0, 4}, {4, 4}}, 4, &profile, 64 << 10));
        EXPECT_NE(context.native_data_file(), context.native_file);
        context.reset_random_access_ranges();
        EXPECT_EQ(context.native_data_file(), context.native_file);
    }
}

TEST_F(ParquetScanTest, SparseRowIdsAvoidCachedRemoteChunkPrefetch) {
    using namespace format::parquet;
    // Use multiple cache blocks so an eager chunk read cannot hide inside one demand read.
    std::vector<int32_t> ids(1024 * 1024);
    std::iota(ids.begin(), ids.end(), 0);
    auto table = arrow::Table::Make(arrow::schema({arrow::field("id", arrow::int32(), false)}),
                                    {build_int32_array(ids)});
    write_table(_file_path, table, ids.size());

    auto* env = ExecEnv::GetInstance();
    auto* old_factory = env->file_cache_factory();
    auto factory = std::make_unique<io::FileCacheFactory>();
    const auto cache_path = (_test_dir / "cache").string();
    io::FileCacheSettings settings;
    settings.storage = "disk";
    settings.capacity = 16 * 1024 * 1024;
    settings.query_queue_size = settings.capacity;
    settings.query_queue_elements = 1024;
    settings.max_file_block_size = 64 * 1024;
    test::set_config(config::parquet_column_max_buffer_mb, 1);
    test::set_config(config::file_cache_each_block_size, settings.max_file_block_size);
    auto old_fd_cache = std::move(env->_file_cache_open_fd_cache);
    auto old_pool = std::move(env->_segment_prefetch_thread_pool);
    Defer restore([&] {
        env->_segment_prefetch_thread_pool.reset();
        factory.reset();
        env->set_file_cache_factory(old_factory);
        env->_file_cache_open_fd_cache = std::move(old_fd_cache);
        env->_segment_prefetch_thread_pool = std::move(old_pool);
    });
    env->set_file_cache_factory(factory.get());
    env->_file_cache_open_fd_cache = std::make_unique<io::FDCache>();
    ASSERT_TRUE(factory->create_file_cache(cache_path, settings).ok());
    auto* cache = factory->get_by_path(cache_path);
    ASSERT_NE(cache, nullptr);
    for (int attempt = 0; attempt < 200 && !cache->get_async_open_success(); ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ASSERT_TRUE(cache->get_async_open_success());
    ASSERT_TRUE(ThreadPoolBuilder("parquet_test_prefetch")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&ExecEnv::GetInstance()->_segment_prefetch_thread_pool)
                        .ok());
    io::FileReaderSPtr local;
    ASSERT_TRUE(io::global_local_filesystem()->open_file(_file_path, &local).ok());
    auto remote = std::make_shared<CountingParquetRemoteReader>(local);
    io::FileReaderOptions options;
    options.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    options.cache_base_path = cache_path;
    options.cache_write_mode = io::CacheWriteMode::SYNC_WRITE;
    auto cached = std::make_shared<io::CachedRemoteFileReader>(remote, options);
    io::FileCacheStatistics cache_stats;
    io::IOContext io_ctx;
    io_ctx.file_cache_stats = &cache_stats;
    io::FileDescription description;
    description.path = _file_path;
    description.file_size = local->size();
    ParquetFileContext context;
    ASSERT_TRUE(context.open(cached, &io_ctx, false, description).ok());
    std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
    ASSERT_TRUE(build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->non_predicate_columns = {field_projection(0)};
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->row_ids = {0};
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    RowGroupScanPlan plan;
    ASSERT_TRUE(plan_parquet_row_groups(*context.native_metadata, schema, *request, {}, false,
                                        &plan, &state.timezone_obj(), &state, &context)
                        .ok());
    ParquetScanScheduler scheduler;
    scheduler.set_plan(std::make_shared<RowGroupScanPlan>(std::move(plan)));
    scheduler.set_scan_request(request);
    scheduler.set_runtime_state(&state);
    scheduler.set_timezone(&state.timezone_obj());
    Block block;
    block.insert({schema[0]->type->create_column(), schema[0]->type, "id"});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(scheduler.read_next_batch(context, schema, &block, &rows, &eof).ok());
    ExecEnv::GetInstance()->segment_prefetch_thread_pool()->wait();
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_element(0), 0);
    EXPECT_FALSE(scheduler._current_merge_range_active);
    EXPECT_FALSE(scheduler._current_non_predicate_prefetched);
    EXPECT_LT(remote->remote_bytes.load(), local->size() / 2);
    EXPECT_EQ(remote->dryrun_bytes.load(), 0);
    // Source counters measure copied bytes; downloads can include cache-block alignment padding.
    EXPECT_GT(cache_stats.bytes_read_from_remote, 0);
    EXPECT_LE(cache_stats.bytes_read_from_remote, remote->remote_bytes.load());
}

TEST_F(ParquetScanTest, PredicateOnlyGlobalRowIdKeepsSignedFileLocalId) {
    write_int_pair_parquet_file(_file_path, 6, false);
    format::GlobalRowIdContext context {.version = 7, .backend_id = 123456789, .file_id = 42};
    auto reader = create_reader(0, -1, nullptr, context);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    const auto global_rowid = format::LocalColumnId(format::GLOBAL_ROWID_COLUMN_ID);
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(global_rowid).ok());
    request->predicate_only_columns.push_back(global_rowid);
    const auto global_rowid_position = request->local_positions.at(global_rowid);
    request->conjuncts.push_back(create_always_true_single_column_conjunct(
            cast_set<int>(global_rowid_position.value())));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_EQ(rows, 6);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {1, 2, 3, 4, 5, 6}));
}

TEST_F(ParquetScanTest, EmptyScanPlanReturnsEofWithoutReadingColumns) {
    write_int_pair_parquet_file(_file_path, 2);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    request->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GE, 100));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(rows, 0);
    EXPECT_TRUE(eof);
}

TEST_F(ParquetScanTest, NoRequestedColumnsReturnsRowsOnlyAcrossRowGroups) {
    write_int_pair_parquet_file(_file_path, 2);
    auto reader = create_reader();
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    ASSERT_TRUE(reader->open(request).ok());

    size_t total_rows = 0;
    bool eof = false;
    while (!eof) {
        Block block;
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        EXPECT_EQ(block.columns(), 0);
        total_rows += rows;
    }
    EXPECT_EQ(total_rows, 6);
}

TEST_F(ParquetScanTest, LateRequestReplansUnopenedRowGroupsWithFooterStatistics) {
    write_int_pair_parquet_file(_file_path, 2);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(2);

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto initial = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder initial_builder(initial.get());
    ASSERT_TRUE(initial_builder.add_non_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(initial_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    ASSERT_TRUE(reader->open(initial).ok());

    Block first_block = build_file_block(schema);
    size_t first_rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&first_block, &first_rows, &eof).ok());
    ASSERT_EQ(first_rows, 2);
    EXPECT_EQ(int32_data_column(*first_block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {1, 2}));

    auto refreshed = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder refreshed_builder(refreshed.get());
    ASSERT_TRUE(refreshed_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(refreshed_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    refreshed->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 4));
    auto update_filters = reader->runtime_filter_updater();
    ASSERT_TRUE(update_filters);
    ASSERT_TRUE(update_filters(refreshed).ok());

    Block refreshed_block = build_file_block(schema);
    size_t refreshed_rows = 0;
    ASSERT_TRUE(reader->get_block(&refreshed_block, &refreshed_rows, &eof).ok());
    ASSERT_EQ(refreshed_rows, 2);
    EXPECT_EQ(int32_data_column(*refreshed_block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {5, 6}));
    // The middle row group is rejected from footer statistics before any data page is decoded.
    EXPECT_EQ(counter_value(profile, "RawRowsRead"), 4);
    EXPECT_EQ(counter_value(profile, "RowGroupsFilteredByMinMax"), 1);
    EXPECT_NE(profile.get_counter("RefreshScanRequestTime"), nullptr);
}

TEST_F(ParquetScanTest, PredicateColumnsFilterRoundByRound) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 2));
    request->conjuncts.push_back(create_int32_zonemap_conjunct(1, Int32ZoneMapExpr::Op::LT, 50));
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> ids;
    std::vector<int32_t> scores;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        const auto status = reader->get_block(&block, &rows, &eof);
        ASSERT_TRUE(status.ok()) << status;
        if (rows == 0) {
            continue;
        }
        const auto& id_column = int32_data_column(*block.get_by_position(0).column);
        const auto& score_column = int32_data_column(*block.get_by_position(1).column);
        ASSERT_EQ(id_column.size(), rows);
        ASSERT_EQ(score_column.size(), rows);
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
            scores.push_back(score_column.get_element(row));
        }
    }

    EXPECT_EQ(ids, std::vector<int32_t>({3, 4}));
    EXPECT_EQ(scores, std::vector<int32_t>({30, 40}));
    EXPECT_EQ(counter_value(profile, "RawRowsRead"), 6);
    EXPECT_EQ(counter_value(profile, "SelectedRows"), 2);
    EXPECT_EQ(counter_value(profile, "RowsFilteredByConjunct"), 4);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 1);
    EXPECT_GT(counter_value(profile, "PredicateCompactionBytes"), 0);
    ASSERT_NE(profile.get_counter("PredicateCompactionTime"), nullptr);
    EXPECT_EQ(counter_value(profile, "ReaderReadRows"), 10);
    EXPECT_EQ(counter_value(profile, "ReaderSelectRows"), 4);
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 2);
}

TEST_F(ParquetScanTest, PredicateColumnsSkipUnreadColumnsWhenFirstPredicateFiltersAll) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 100));
    request->conjuncts.push_back(create_int32_zonemap_conjunct(1, Int32ZoneMapExpr::Op::LT, 50));
    ASSERT_TRUE(reader->open(request).ok());

    size_t total_rows = 0;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        total_rows += rows;
    }

    EXPECT_EQ(total_rows, 0);
    EXPECT_EQ(counter_value(profile, "RawRowsRead"), 6);
    EXPECT_EQ(counter_value(profile, "SelectedRows"), 0);
    EXPECT_EQ(counter_value(profile, "RowsFilteredByConjunct"), 6);
    EXPECT_EQ(counter_value(profile, "EmptySelectionBatches"), 1);
    EXPECT_EQ(counter_value(profile, "ReaderReadRows"), 6);
    EXPECT_EQ(counter_value(profile, "ReaderSelectRows"), 0);
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 6);
}

TEST_F(ParquetScanTest, ComplexResidualSkipsColumnsAfterEarlierAndChildFiltersAll) {
    write_int_triple_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(2)).ok());
    auto context = create_and_conjunct(
            create_int32_slot_comparison("eq", TExprOpcode::EQ, 0, 1, schema[0].type),
            create_int32_slot_comparison("lt", TExprOpcode::LT, 1, 2, schema[1].type));
    ASSERT_TRUE(context->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(context->open(&state).ok());
    request->conjuncts.push_back(context);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(counter_value(profile, "ReaderReadRows"), 12);
    EXPECT_EQ(counter_value(profile, "ReaderSelectRows"), 0);
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 6);
    context->close();
}

TEST_F(ParquetScanTest, ComplexResidualSelectsLaterColumnsForSurvivingRows) {
    write_int_triple_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(2)).ok());
    auto context = create_and_conjunct(
            create_int32_slot_comparison("gt", TExprOpcode::GT, 1, 0, schema[1].type),
            create_int32_slot_comparison("lt", TExprOpcode::LT, 1, 2, schema[1].type));
    ASSERT_TRUE(context->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(context->open(&state).ok());
    request->conjuncts.push_back(context);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {1, 2, 3}));
    EXPECT_EQ(int32_data_column(*block.get_by_position(2).column).get_data(),
              (ColumnInt32::Container {100, 200, 300}));
    EXPECT_EQ(counter_value(profile, "ReaderReadRows"), 15);
    EXPECT_EQ(counter_value(profile, "ReaderSelectRows"), 3);
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 3);
    context->close();
}

TEST_F(ParquetScanTest, AllPassResidualChainAlignsEachColumnOnce) {
    write_int_columns_parquet_file(_file_path, 6);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    for (int column = 0; column < 6; ++column) {
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(column)).ok());
    }
    for (int column = 0; column < 6; column += 2) {
        auto context = VExprContext::create_shared(create_int32_slot_comparison(
                "eq", TExprOpcode::EQ, column, column + 1, schema[column].type));
        ASSERT_TRUE(context->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(context->open(&state).ok());
        request->conjuncts.push_back(std::move(context));
    }
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows, 6);
    auto* alignment_columns = profile.get_counter("PredicateAlignmentColumns");
    ASSERT_NE(alignment_columns, nullptr);
    EXPECT_EQ(alignment_columns->value(), 6);
}

TEST_F(ParquetScanTest, LocalizedStrictCastPreservesRejectedRowError) {
    write_int_pair_and_string_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    TQueryOptions query_options;
    query_options.__set_enable_strict_cast(true);
    RuntimeState state {query_options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    for (int column = 0; column < 3; ++column) {
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(column)).ok());
    }

    auto cast = format::Cast::create_shared(make_nullable(std::make_shared<DataTypeInt32>()));
    cast->add_child(VSlotRef::create_shared(2, 2, -1, schema[2].type, "text"));
    auto first = create_int32_slot_comparison("lt", TExprOpcode::LT, 0, 1, schema[0].type);
    auto second =
            create_binary_predicate("eq", TExprOpcode::EQ, std::move(cast),
                                    VLiteral::create_shared(std::make_shared<DataTypeInt32>(),
                                                            Field::create_field<TYPE_INT>(2)));
    auto context = create_and_conjunct(std::move(first), std::move(second));
    EXPECT_FALSE(context->root()->is_safe_to_execute_on_selected_rows());
    ASSERT_TRUE(context->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(context->open(&state).ok());
    request->conjuncts.push_back(context);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    EXPECT_FALSE(status.ok());
    context->close();
}

VExprContextSPtr text_equals_conjunct(const std::string& value) {
    return create_string_function_conjunct(0, "eq", TExprOpcode::EQ, value);
}

VExprContextSPtr split_part_equals_cn_conjunct() {
    return create_string_split_part_equals_conjunct(0, "|", 1, "cn");
}

// 16 rows carry 'cn|beijing'; both conjuncts are true for exactly those rows.
const std::vector<int32_t> kCnBeijingRows = {0,  4,  8,  12, 16, 20, 24, 28,
                                             32, 36, 40, 44, 48, 52, 56, 60};

TEST_F(ParquetScanTest, SameColumnConjunctsRunCheapPredicateFirstAndGatherSurvivors) {
    // Request order puts the expensive expression first; the cheap-first order still runs the
    // comparison over all 64 rows and the split expression over its 16 survivors only.
    const auto [scores, first_inputs, second_inputs] = scan_region_pair(
            false, {split_part_equals_cn_conjunct(), text_equals_conjunct("cn|beijing")}, true,
            true);
    EXPECT_EQ(scores, kCnBeijingRows);
    EXPECT_EQ(second_inputs, 64);
    EXPECT_EQ(first_inputs, 16);
}

TEST_F(ParquetScanTest, SameColumnConjunctsSelectiveKeepsRequestOrderWithoutReorder) {
    // Reorder off: the expensive expression runs first over all rows and the comparison runs on
    // the 32 'cn' rows it lets through. Same result set either way.
    const auto [scores, first_inputs, second_inputs] = scan_region_pair(
            false, {split_part_equals_cn_conjunct(), text_equals_conjunct("cn|beijing")}, false,
            true);
    EXPECT_EQ(scores, kCnBeijingRows);
    EXPECT_EQ(first_inputs, 64);
    EXPECT_EQ(second_inputs, 32);
}

TEST_F(ParquetScanTest, SameColumnConjunctsDefaultPathIgnoresBothSwitches) {
    // Switches off: request-order full-width evaluation, nothing tracked.
    const auto [scores, first_inputs, second_inputs] = scan_region_pair(
            false, {split_part_equals_cn_conjunct(), text_equals_conjunct("cn|beijing")}, false,
            false);
    EXPECT_EQ(scores, kCnBeijingRows);
    EXPECT_EQ(first_inputs, 0);
    EXPECT_EQ(second_inputs, 0);
}

TEST_F(ParquetScanTest, SameColumnConjunctsSelectiveDropsNullRows) {
    // NULL text (every 'us' row) fails both conjuncts; the gather path must not resurrect or
    // duplicate it, so the same 16 rows survive and the row counts are unchanged.
    const auto [scores, first_inputs, second_inputs] = scan_region_pair(
            true, {split_part_equals_cn_conjunct(), text_equals_conjunct("cn|beijing")}, true,
            true);
    EXPECT_EQ(scores, kCnBeijingRows);
    EXPECT_EQ(second_inputs, 64);
    EXPECT_EQ(first_inputs, 16);
}

TEST_F(ParquetScanTest, CheapSelectiveColumnPredicatePrecedesExpensiveStringExpression) {
    // Different columns keep the round-by-round schedule: score = 10 is read first, and the text
    // column is selected down to that single row before the split expression runs on it.
    write_region_pair_parquet_file(_file_path, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    // Slot ids are block positions: score was added first, so it sits at position 0.
    auto score_equals = create_int32_function_conjunct(0, "eq", TExprOpcode::EQ, 10, false);
    auto expensive = create_string_split_part_equals_conjunct(1, "|", 1, "cn");
    for (auto& conjunct : {&score_equals, &expensive}) {
        ASSERT_TRUE((*conjunct)->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE((*conjunct)->open(&state).ok());
        request->conjuncts.push_back(*conjunct);
    }
    ASSERT_TRUE(reader->open(request).ok());
    // The block follows the request layout (score, text), not the file schema order.
    Block block;
    block.insert({schema[1].type->create_column(), schema[1].type, schema[1].name});
    block.insert({schema[0].type->create_column(), schema[0].type, schema[0].name});
    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    if (!status.ok()) {
        FAIL() << status;
    }
    // Row 10 carries 'cn|shanghai', so the expensive expression accepts it.
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {10}));
    EXPECT_EQ(assert_cast<const ColumnString&>(
                      assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                              .get_nested_column())
                      .get_data_at(0)
                      .to_string(),
              "cn|shanghai");
    EXPECT_EQ(counter_value(profile, "RawRowsRead"), 64);
    EXPECT_EQ(counter_value(profile, "ReaderSelectRows"), 1);
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 63);
    score_equals->close();
    expensive->close();
}

TEST_F(ParquetScanTest, ScanConjunctSwitchesPreserveUnsafeConjunctError) {
    // An unsafe conjunct still disables selected-row execution for the whole batch, so the strict
    // cast error it raises on a row the other conjunct rejects is not hidden.
    write_int_pair_and_string_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    TQueryOptions query_options;
    query_options.__set_enable_strict_cast(true);
    query_options.__set_enable_scan_conjunct_reorder(true);
    query_options.__set_enable_scan_selective_filter(true);
    query_options.__set_enable_scan_adaptive_reorder(true);
    RuntimeState state {query_options, TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    for (int column = 0; column < 3; ++column) {
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(column)).ok());
    }
    auto cast = format::Cast::create_shared(make_nullable(std::make_shared<DataTypeInt32>()));
    cast->add_child(VSlotRef::create_shared(2, 2, -1, schema[2].type, "text"));
    auto cheap = VExprContext::create_shared(
            create_int32_slot_comparison("lt", TExprOpcode::LT, 0, 1, schema[0].type));
    auto unsafe = VExprContext::create_shared(
            create_binary_predicate("eq", TExprOpcode::EQ, std::move(cast),
                                    VLiteral::create_shared(std::make_shared<DataTypeInt32>(),
                                                            Field::create_field<TYPE_INT>(2))));
    EXPECT_FALSE(unsafe->root()->is_safe_to_execute_on_selected_rows());
    for (auto& conjunct : {&cheap, &unsafe}) {
        ASSERT_TRUE((*conjunct)->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE((*conjunct)->open(&state).ok());
        request->conjuncts.push_back(*conjunct);
    }
    ASSERT_TRUE(reader->open(request).ok());
    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    EXPECT_FALSE(reader->get_block(&block, &rows, &eof).ok());
    cheap->close();
    unsafe->close();
}

TEST_F(ParquetScanTest, PredicateOnlyColumnDropsPayloadAfterFiltering) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 2));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    EXPECT_EQ(block.get_by_position(0).column->size(), rows);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionBytes"), 0);
}

TEST_F(ParquetScanTest, PredicateOnlyPlainComparisonUsesPhysicalDirectPath) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 2));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    EXPECT_EQ(block.get_by_position(0).column->size(), rows);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectRows"), 6);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionBytes"), 0);
}

TEST_F(ParquetScanTest, PredicateOnlyPlainRuntimeFiltersUsePhysicalDirectPath) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(
            create_int32_runtime_comparison_conjunct(0, "gt", TExprOpcode::GT, 2, 7));
    request->conjuncts.push_back(create_int32_runtime_in_conjunct(0, {3, 5, 6}, 8));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 50, 60}));
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectRows"), 6);
}

TEST_F(ParquetScanTest, FineCacheSkipsEmptyCompressedPages) {
    constexpr int rows = 2048;
    for (bool dictionary : {false, true}) {
        // Each page contains 512 rows. The dictionary page is a separate decode.
        std::vector<int32_t> ids(rows, 1);
        ids[13] = 13;
        ids[1041] = 1041;
        ids[2047] = 2047;
        auto table = arrow::Table::Make(arrow::schema({arrow::field("id", arrow::int32(), false)}),
                                        {build_int32_array(ids)});
        auto output = arrow::io::FileOutputStream::Open(_file_path);
        ASSERT_TRUE(output.ok());
        ::parquet::WriterProperties::Builder props;
        if (dictionary)
            props.enable_dictionary();
        else
            props.disable_dictionary();
        props.disable_statistics();
        props.disable_write_page_index();
        props.compression(::parquet::Compression::SNAPPY);
        props.data_page_version(::parquet::ParquetDataPageVersion::V1);
        props.write_batch_size(512);
        props.data_pagesize(1);
        PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(),
                                                          *output, rows, props.build()));
        ASSERT_TRUE((*output)->Close().ok());
        // Four compressed pages in one coarse granule. A match on page three also
        // checks that skipping an empty page leaves the next selected row aligned.
        for (const auto& matches :
             std::vector<std::vector<int32_t>> {{13}, {13, 1041}, {1041}, {2047}}) {
            auto keys = matches;
            keys.push_back(17);
            auto bits = std::make_shared<std::vector<bool>>(1, false);
            auto tracker =
                    MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-pages");
            auto fine = FineFilter::create(0, 1, tracker);
            ASSERT_TRUE(fine);
            for (bool hit : {false, true}) {
                RuntimeProfile profile("scan");
                RuntimeState state {TQueryOptions(), TQueryGlobals()};
                auto reader = create_reader(0, -1, &profile);
                ASSERT_TRUE(reader->init(&state).ok());
                const bool small_probe = hit && matches.front() == 2047;
                reader->set_batch_size(small_probe ? 32 : 512);
                std::vector<format::ColumnDefinition> columns;
                ASSERT_TRUE(reader->get_schema(&columns).ok());
                columns.push_back(format::row_position_column_definition());
                auto request = std::make_shared<format::FileScanRequest>();
                format::FileScanRequestBuilder builder(request.get());
                ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
                ASSERT_TRUE(builder.add_non_predicate_column(
                                           format::LocalColumnId(format::ROW_POSITION_COLUMN_ID))
                                    .ok());
                request->predicate_only_columns.push_back(format::LocalColumnId(0));
                auto conjunct = create_int32_runtime_in_conjunct(0, keys, 8);
                conjunct->_prepared = false;
                conjunct->_opened = false;
                ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
                ASSERT_TRUE(conjunct->open(&state).ok());
                Defer close([&] { conjunct->close(); });
                request->conjuncts.push_back(conjunct);
                ASSERT_TRUE(reader->open(request).ok());
                auto ctx = std::make_shared<ConditionCacheContext>();
                ctx->filter_result = bits;
                ctx->fine = fine;
                ctx->is_hit = hit;
                reader->set_condition_cache_context(ctx);
                size_t total = 0;
                bool eof = false;
                while (!eof) {
                    auto block = build_file_block(columns);
                    size_t n = 0;
                    auto st = reader->get_block(&block, &n, &eof);
                    ASSERT_TRUE(st.ok()) << st.to_string();
                    if (!n) continue;
                    const auto& positions = int64_data_column(*block.get_by_position(1).column);
                    for (size_t i = 0; i < n; ++i) {
                        ASSERT_LT(total, matches.size());
                        EXPECT_EQ(positions.get_element(i), matches[total++]);
                    }
                }
                if (dictionary) {
                    EXPECT_EQ(counter_value(profile, "DictFilterColumns"), 1);
                }
                const int expected = static_cast<int>(matches.size());
                EXPECT_EQ(total, expected);
                EXPECT_EQ(counter_value(profile, "RawRowsRead"), rows);
                EXPECT_EQ(counter_value(profile, "ConditionCacheFineFilteredRows"),
                          hit ? rows - expected : 0);
                EXPECT_EQ(counter_value(profile, dictionary ? "DictionaryPredicateDirectRows"
                                                            : "FixedWidthPredicateDirectRows"),
                          hit ? expected : rows);
                if (small_probe) {
                    EXPECT_EQ(counter_value(profile, "DecompressCount"), 1 + dictionary);
                    EXPECT_GT(counter_value(profile, "EmptySelectionBatches"), 0);
                } else {
                    EXPECT_EQ(counter_value(profile, "DecompressCount"),
                              (hit ? expected : 4) + dictionary);
                }
            }
        }
    }
}

TEST_F(ParquetScanTest, FineCacheBoundsSparseReadsBeforeDenseTail) {
    using namespace format::parquet;
    constexpr int batch = 4096;
    constexpr int sparse_rows = batch * 9;
    constexpr int count = sparse_rows + 128;
    std::vector<int32_t> ids(count, 1);
    for (int i = 0; i < sparse_rows; i += 2048) ids[i] = 13;
    std::fill(ids.begin() + sparse_rows, ids.end(), 13);
    auto values = build_int32_array(ids);
    auto type = arrow::schema({arrow::field("a", arrow::int32(), false),
                               arrow::field("b", arrow::int32(), false),
                               arrow::field("out", arrow::int32(), false)});
    write_table(_file_path, arrow::Table::Make(type, {values, values, values}), count, false, false,
                false);
    io::FileReaderSPtr local;
    ASSERT_TRUE(io::global_local_filesystem()->open_file(_file_path, &local).ok());
    io::IOContext io_ctx;
    io::FileDescription description;
    description.path = _file_path;
    description.file_size = local->size();
    ParquetFileContext context;
    ASSERT_TRUE(context.open(local, &io_ctx, false, description).ok());
    std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
    ASSERT_TRUE(build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder builder(request.get());
    for (int col : {0, 1}) {
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(col)).ok());
        request->conjuncts.push_back(create_int32_runtime_in_conjunct(col, {13, 17}, 8 + col));
    }
    ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(2)).ok());
    auto plan = std::make_shared<RowGroupScanPlan>();
    ASSERT_TRUE(plan_parquet_row_groups(*context.native_metadata, schema, *request, {}, false,
                                        plan.get(), &state.timezone_obj(), &state, &context)
                        .ok());
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->filter_result = std::make_shared<std::vector<bool>>(19, true);
    ctx->fine = FineFilter::create(
            0, 19, MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "tail"));
    ASSERT_TRUE(ctx->fine);
    memset(ctx->fine->keep.get(), 0, sparse_rows / 8);
    for (int i = 0; i < sparse_rows; i += 2048) ctx->fine->keep[i / 8] = 1;
    ParquetScanScheduler scheduler;
    scheduler.set_plan(plan);
    scheduler.set_batch_size(batch);
    auto adaptive = std::make_shared<ParquetAdaptiveContext>();
    // Supply a stable snapshot key for the pre-existing adaptive state, without
    // relying on runtime-filter payload digest generation in this scheduler test.
    request->predicate_snapshot = std::make_shared<format::PredicateSnapshot>(VExprContextSPtrs {});
    const auto digest = request->predicate_snapshot->digest();
    ASSERT_TRUE(digest.has_value());
    format::parquet::detail::ParquetAdaptiveSnapshot previous;
    previous.predicate_batch_sequence = 8;
    adaptive->publish(*digest, previous);
    scheduler.set_scan_request(request, adaptive);
    scheduler.set_runtime_state(&state);
    scheduler.set_timezone(&state.timezone_obj());
    scheduler.set_condition_cache_context(ctx);
    // Eight sparse batches, one sparse batch, then the fully dense partial batch.
    for (int expected : {16, 2, 128}) {
        Block block;
        for (const auto& col : schema) {
            block.insert({col->type->create_column(), col->type, col->name});
        }
        size_t rows = 0;
        bool eof = false;
        auto status = scheduler.read_next_batch(context, schema, &block, &rows, &eof);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows, expected);
        EXPECT_EQ(int32_data_column(*block.get_by_position(2).column).get_element(rows - 1), 13);
        if (expected == 16) {
            EXPECT_EQ(scheduler.raw_rows_read(), batch * 8);
        }
        // The two sparse probes were prefiltered by the joint mask. Only the
        // genuinely unmasked tail may contribute adaptive predicate samples.
        const auto snapshot = adaptive->restore(*digest);
        for (size_t position : {0, 1}) {
            auto stats = snapshot.predicate_runtime_stats.find(position);
            const auto samples =
                    stats == snapshot.predicate_runtime_stats.end() ? 0 : stats->second.samples;
            EXPECT_EQ(samples, expected == 128 ? 1 : 0);
        }
        const auto prefix =
                scheduler.adaptive_predicate_prefetch_columns(*request, request->predicate_columns);
        EXPECT_EQ(prefix.size(), expected == 128 ? 2 : 1);
    }
    EXPECT_EQ(adaptive->restore(*digest).predicate_batch_sequence, 11);
}

TEST_F(ParquetScanTest, FineCachePrefetchAndSamplingFollowActualMask) {
    using namespace format::parquet;
    constexpr int batch = 128;
    constexpr int group = 16 * batch;
    // The first group is dense. Only the first probe of each later group is sparse.
    std::vector<int32_t> ids(3 * group, 13);
    for (int start : {group, 2 * group}) {
        std::fill_n(ids.begin() + start + 1, batch - 1, 1);
    }
    auto values = build_int32_array(ids);
    auto type = arrow::schema({arrow::field("a", arrow::int32(), false),
                               arrow::field("b", arrow::int32(), false),
                               arrow::field("out", arrow::int32(), false)});
    write_table(_file_path, arrow::Table::Make(type, {values, values, values}), group, false, false,
                false);
    io::FileReaderSPtr local;
    ASSERT_TRUE(io::global_local_filesystem()->open_file(_file_path, &local).ok());
    io::IOContext io_ctx;
    io::FileDescription file;
    file.path = _file_path;
    file.file_size = local->size();
    ParquetFileContext context;
    ASSERT_TRUE(context.open(local, &io_ctx, false, file).ok());
    std::vector<std::unique_ptr<ParquetColumnSchema>> schema;
    ASSERT_TRUE(build_parquet_column_schema(context.native_metadata->schema(), &schema).ok());
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder builder(request.get());
    for (int col : {0, 1}) {
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(col)).ok());
        request->conjuncts.push_back(create_int32_runtime_in_conjunct(col, {13, 17}, 8 + col));
    }
    ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(2)).ok());
    auto plan = std::make_shared<RowGroupScanPlan>();
    ASSERT_TRUE(plan_parquet_row_groups(*context.native_metadata, schema, *request, {}, false,
                                        plan.get(), &state.timezone_obj(), &state, &context)
                        .ok());
    ASSERT_EQ(plan->row_groups.size(), 3);
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->filter_result = std::make_shared<std::vector<bool>>(3, true);
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "mask");
    ctx->fine = FineFilter::create(0, 3, tracker);
    ASSERT_TRUE(ctx->fine);
    for (int start : {group, 2 * group}) {
        memset(ctx->fine->keep.get() + start / 8, 0, batch / 8);
        ctx->fine->keep[start / 8] = 1;
    }
    ParquetScanScheduler scheduler;
    scheduler.set_plan(plan);
    scheduler.set_batch_size(batch);
    scheduler.set_scan_request(request);
    scheduler.set_runtime_state(&state);
    scheduler.set_timezone(&state.timezone_obj());
    scheduler.set_condition_cache_context(ctx);
    scheduler.set_merge_read_options(nullptr, 1);
    scheduler._predicate_survival_ratio = 1;
    bool opened = false;
    ASSERT_TRUE(scheduler.open_next_row_group(context, schema, *request, &opened).ok());
    ASSERT_TRUE(opened);
    ASSERT_FALSE(scheduler._current_merge_range_active);
    EXPECT_TRUE(scheduler._current_non_predicate_prefetched);
    EXPECT_EQ(scheduler.adaptive_predicate_prefetch_columns(*request, request->predicate_columns)
                      .size(),
              2);
    for (int probe = 0; probe < 48; ++probe) {
        Block block;
        for (const auto& col : schema) {
            block.insert({col->type->create_column(), col->type, col->name});
        }
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(scheduler.read_next_batch(context, schema, &block, &rows, &eof).ok());
        const bool masked = probe == 16 || probe == 32;
        ASSERT_EQ(rows, masked ? 1 : batch);
        // Probes 16 and 32 must not train the predicates or consume a due sample.
        for (size_t position : {0, 1}) {
            auto samples = scheduler._predicate_runtime_stats.at(position).samples;
            if (probe == 16) EXPECT_EQ(samples, 8);
            if (probe == 17 || probe == 32) EXPECT_EQ(samples, 9);
            if (probe == 47) EXPECT_EQ(samples, 10);
        }
    }
}

TEST_F(ParquetScanTest, FineCacheLimitsJoinedProbeForWideAndNestedProjection) {
    constexpr int batch = 4096;
    constexpr int count = batch * 2;
    std::vector<int32_t> ids(count, 1);
    for (int i = 0; i < count; i += 2048) ids[i] = 13;
    const auto values = build_int32_array(ids);
    for (bool nested : {false, true}) {
        SCOPED_TRACE(nested ? "nested" : "wide");
        std::vector<std::shared_ptr<arrow::Field>> fields {
                arrow::field("id", arrow::int32(), false)};
        std::vector<std::shared_ptr<arrow::Array>> arrays {values};
        if (nested) {
            auto entry_builder = std::make_unique<arrow::Int32Builder>();
            arrow::ListBuilder list(arrow::default_memory_pool(), std::move(entry_builder));
            auto* entries = assert_cast<arrow::Int32Builder*>(list.value_builder());
            for (int i = 0; i < count; ++i) {
                ASSERT_TRUE(list.Append().ok());
                ASSERT_TRUE(entries->Append(i).ok());
            }
            fields.push_back(arrow::field("xs", arrow::list(arrow::int32()), false));
            arrays.push_back(finish_array(&list));
        } else {
            for (int i = 1; i < 256; ++i) {
                fields.push_back(arrow::field("c" + std::to_string(i), arrow::int32(), false));
                arrays.push_back(values);
            }
        }
        write_table(_file_path, arrow::Table::Make(arrow::schema(fields), arrays), count, false,
                    false, false);
        RuntimeProfile profile("scan");
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        auto reader = create_reader(0, -1, &profile);
        ASSERT_TRUE(reader->init(&state).ok());
        reader->set_batch_size(batch);
        std::vector<format::ColumnDefinition> columns;
        ASSERT_TRUE(reader->get_schema(&columns).ok());
        const auto physical_columns = columns.size();
        columns.push_back(format::row_position_column_definition());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        for (size_t i = 1; i < physical_columns; ++i) {
            ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(i)).ok());
        }
        ASSERT_TRUE(builder.add_non_predicate_column(
                                   format::LocalColumnId(format::ROW_POSITION_COLUMN_ID))
                            .ok());
        request->conjuncts.push_back(create_int32_runtime_in_conjunct(0, {13, 17}, 8));
        ASSERT_TRUE(reader->open(request).ok());
        auto ctx = std::make_shared<ConditionCacheContext>();
        ctx->is_hit = true;
        ctx->filter_result = std::make_shared<std::vector<bool>>(count / 2048, true);
        ctx->fine = FineFilter::create(
                0, count / 2048,
                MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "wide-nested"));
        ASSERT_TRUE(ctx->fine);
        memset(ctx->fine->keep.get(), 0, ctx->fine->bytes);
        for (int i = 0; i < count; i += 2048) ctx->fine->keep[i / 8] = 1;
        reader->set_condition_cache_context(ctx);
        size_t seen = 0;
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(columns);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            if (rows == 0) continue;
            if (seen == 0) {
                EXPECT_EQ(counter_value(profile, "RawRowsRead"), batch);
                EXPECT_EQ(rows, 2);
            }
            const auto& positions =
                    int64_data_column(*block.get_by_position(physical_columns).column);
            for (size_t row = 0; row < rows; ++row) {
                const auto position = static_cast<int64_t>(seen++ * 2048);
                EXPECT_EQ(positions.get_element(row), position);
                if (nested) {
                    const IColumn* column = block.get_by_position(1).column.get();
                    if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
                        column = &nullable->get_nested_column();
                    }
                    const auto& lists = assert_cast<const ColumnArray&>(*column);
                    ASSERT_EQ(lists.size_at(row), 1);
                    EXPECT_EQ(int32_data_column(lists.get_data()).get_element(lists.offset_at(row)),
                              position);
                } else {
                    for (size_t col = 1; col < physical_columns; ++col) {
                        EXPECT_EQ(int32_data_column(*block.get_by_position(col).column)
                                          .get_element(row),
                                  13);
                    }
                }
            }
        }
        EXPECT_EQ(seen, 4);
    }
}

TEST_F(ParquetScanTest, FineCachePreservesAdaptiveGrowthInUnmaskedGroup) {
    constexpr int first_group = 1984;
    constexpr int count = 4096;
    std::vector<int32_t> ids(count, 1);
    ids[first_group] = 13;
    ids[count - 1] = 13;
    // The first group owns no complete granule. The shared granule stays all
    // ones, while the next complete granule can be refined by the second group.
    auto output = arrow::io::FileOutputStream::Open(_file_path);
    ASSERT_TRUE(output.ok());
    const auto id_node = ::parquet::schema::PrimitiveNode::Make(
            "id", ::parquet::Repetition::REQUIRED, ::parquet::Type::INT32);
    const auto schema = std::static_pointer_cast<::parquet::schema::GroupNode>(
            ::parquet::schema::GroupNode::Make("schema", ::parquet::Repetition::REQUIRED,
                                               {id_node}));
    ::parquet::WriterProperties::Builder props;
    props.disable_dictionary();
    props.disable_statistics();
    auto writer = ::parquet::ParquetFileWriter::Open(*output, schema, props.build());
    for (const auto [start, length] :
         {std::pair {0, first_group}, std::pair {first_group, count - first_group}}) {
        auto* group = writer->AppendRowGroup();
        auto* column = static_cast<::parquet::Int32Writer*>(group->NextColumn());
        ASSERT_EQ(column->WriteBatch(length, nullptr, nullptr, ids.data() + start), length);
        column->Close();
        group->Close();
    }
    writer->Close();
    ASSERT_TRUE((*output)->Close().ok());
    RuntimeProfile profile("adaptive");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto reader = create_reader(0, -1, &profile);
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(32);
    std::vector<format::ColumnDefinition> columns;
    ASSERT_TRUE(reader->get_schema(&columns).ok());
    columns.push_back(format::row_position_column_definition());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(
            builder.add_non_predicate_column(format::LocalColumnId(format::ROW_POSITION_COLUMN_ID))
                    .ok());
    request->conjuncts.push_back(create_int32_runtime_in_conjunct(0, {13, 17}, 8));
    ASSERT_TRUE(reader->open(request).ok());
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->filter_result = std::make_shared<std::vector<bool>>(2, true);
    ctx->fine = FineFilter::create(
            0, 2, MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "unmasked"));
    ASSERT_TRUE(ctx->fine);
    memset(ctx->fine->keep.get() + 256, 0, 256);
    ctx->fine->keep[511] = 0x80; // File row 4095 is the only match in granule 1.
    reader->set_condition_cache_context(ctx);
    std::vector<int64_t> seen;
    bool eof = false;
    while (!eof) {
        auto block = build_file_block(columns);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) continue;
        const auto& positions = int64_data_column(*block.get_by_position(1).column);
        for (size_t row = 0; row < rows; ++row) {
            seen.push_back(positions.get_element(row));
        }
    }
    EXPECT_EQ(seen, (std::vector<int64_t> {first_group, count - 1}));
    EXPECT_LT(counter_value(profile, "EmptySelectionBatches"), 12);
}

TEST_F(ParquetScanTest, FineCacheDoesNotTrainRuntimeFilterOnJointSurvivors) {
    constexpr int batch = 4096;
    constexpr int sparse_rows = 23 * batch * 8;
    constexpr int count = sparse_rows + batch;
    arrow::StringBuilder values;
    for (int i = 0; i < count; ++i) {
        const bool match = i < sparse_rows ? i % 128 < 7 : i == sparse_rows;
        ASSERT_TRUE(values.Append(match ? "z" : "a").ok());
    }
    auto schema = arrow::schema({arrow::field("key", arrow::utf8(), false)});
    write_table(_file_path, arrow::Table::Make(schema, {finish_array(&values)}), sparse_rows, false,
                false, false);
    RuntimeProfile profile("rf");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto reader = create_reader(0, -1, &profile);
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(batch);
    std::vector<format::ColumnDefinition> columns;
    ASSERT_TRUE(reader->get_schema(&columns).ok());
    columns.push_back(format::row_position_column_definition());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(
            builder.add_non_predicate_column(format::LocalColumnId(format::ROW_POSITION_COLUMN_ID))
                    .ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    auto impl = std::make_shared<ReaderValuesStringGreaterExpr>(0, "m");
    impl->add_child(VSlotRef::create_shared(0, 0, -1,
                                            make_nullable(std::make_shared<DataTypeString>()),
                                            "runtime_reader_value_key"));
    auto rf = RuntimeFilterExpr::create_shared(make_runtime_in_node(), std::move(impl), 0.1, false,
                                               16, 32);
    auto conjunct = VExprContext::create_shared(rf);
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    Defer close([&] { conjunct->close(); });
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());
    auto ctx = std::make_shared<ConditionCacheContext>();
    ctx->is_hit = true;
    ctx->filter_result = std::make_shared<std::vector<bool>>(count / 2048, true);
    ctx->fine = FineFilter::create(0, count / 2048,
                                   MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                                    "fine-rf-selectivity"));
    ASSERT_TRUE(ctx->fine);
    memset(ctx->fine->keep.get(), 0, sparse_rows / 8);
    for (int i = 0; i < sparse_rows; ++i) {
        if (i % 128 < 7) ctx->fine->keep[i / 8] |= 1u << (i % 8);
    }
    reader->set_condition_cache_context(ctx);
    constexpr size_t sparse_matches = sparse_rows / 128 * 7;
    size_t seen = 0;
    bool eof = false;
    while (!eof) {
        auto block = build_file_block(columns);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) continue;
        const auto& positions = int64_data_column(*block.get_by_position(1).column);
        if (seen == sparse_matches) {
            ASSERT_EQ(rows, 1);
            EXPECT_EQ(positions.get_element(0), sparse_rows);
        } else {
            for (size_t row = 0; row < rows; ++row) {
                EXPECT_EQ(positions.get_element(row), (seen / 7) * 128 + seen % 7);
                ++seen;
            }
            if (seen == sparse_matches) {
                EXPECT_EQ(rf->predicate_input_rows_counter()->value(), sparse_matches);
                EXPECT_FALSE(
                        conjunct->get_runtime_filter_selectivity().maybe_always_true_can_ignore());
            }
            continue;
        }
        ++seen;
    }
    EXPECT_EQ(seen, sparse_matches + 1);
    EXPECT_GT(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 0);
    EXPECT_EQ(rf->predicate_always_true_rows_counter()->value(), 0);
}

TEST_F(ParquetScanTest, FineCacheFallsBackToGroupedHintWhenExactDoesNotFit) {
    constexpr int granules = 257;
    constexpr int count = granules * 2048;
    std::vector<int32_t> ids(count, 1);
    for (int i = 0; i < count; i += 512) ids[i] = 13;
    const auto values = build_int32_array(ids);
    write_table(_file_path,
                arrow::Table::Make(arrow::schema({arrow::field("id", arrow::int32(), false)}),
                                   {values}),
                count, false, false, false);
    segment_v2::ScopedConditionCache cache;
    segment_v2::ConditionCache::ExternalCacheKey key("grouped", 1, 1, 0, 0, 1, 1);
    auto fine = cache.get()->try_build_fine(
            0, granules,
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "grouped"),
            key.encode().size());
    ASSERT_TRUE(fine);
    EXPECT_EQ(fine->bytes, granules * 16);
    auto coarse = std::make_shared<std::vector<bool>>(granules, false);
    for (bool hit : {false, true}) {
        RuntimeProfile profile("grouped");
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        auto reader = create_reader(0, -1, &profile);
        ASSERT_TRUE(reader->init(&state).ok());
        reader->set_batch_size(4096);
        std::vector<format::ColumnDefinition> columns;
        ASSERT_TRUE(reader->get_schema(&columns).ok());
        columns.push_back(format::row_position_column_definition());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(
                                   format::LocalColumnId(format::ROW_POSITION_COLUMN_ID))
                            .ok());
        request->conjuncts.push_back(create_int32_runtime_in_conjunct(0, {13, 17}, 8));
        ASSERT_TRUE(reader->open(request).ok());
        auto ctx = std::make_shared<ConditionCacheContext>();
        ctx->is_hit = hit;
        ctx->filter_result = coarse;
        ctx->fine = fine;
        reader->set_condition_cache_context(ctx);
        size_t seen = 0;
        bool eof = false;
        while (!eof) {
            auto block = build_file_block(columns);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            const auto& positions = int64_data_column(*block.get_by_position(1).column);
            for (size_t row = 0; row < rows; ++row) {
                EXPECT_EQ(positions.get_element(row), seen++ * 512);
            }
        }
        EXPECT_EQ(seen, count / 512);
        EXPECT_EQ(counter_value(profile, "ConditionCacheFineFilteredRows"),
                  hit ? count - count / 512 * 16 : 0);
    }
    EXPECT_TRUE(fine->adds_pruning(*coarse, 0));
}

TEST_F(ParquetScanTest, FineCacheKeepsDensePrefixSeparateFromEmptyLazyTail) {
    constexpr int rows = 2048;
    std::vector<int32_t> ids(rows, 1), output_values(rows);
    std::fill_n(ids.begin(), 1024, 13);
    std::iota(output_values.begin(), output_values.end(), 100);
    auto table = arrow::Table::Make(arrow::schema({arrow::field("id", arrow::int32(), false),
                                                   arrow::field("value", arrow::int32(), false)}),
                                    {build_int32_array(ids), build_int32_array(output_values)});
    auto output = arrow::io::FileOutputStream::Open(_file_path);
    ASSERT_TRUE(output.ok());
    ::parquet::WriterProperties::Builder props;
    props.disable_dictionary();
    props.disable_statistics();
    props.disable_write_page_index();
    props.compression(::parquet::Compression::SNAPPY);
    props.data_page_version(::parquet::ParquetDataPageVersion::V1);
    props.write_batch_size(1024);
    props.data_pagesize(1);
    PARQUET_THROW_NOT_OK(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output,
                                                      rows, props.build()));
    ASSERT_TRUE((*output)->Close().ok());
    auto bits = std::make_shared<std::vector<bool>>(1, false);
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-lazy");
    auto fine = FineFilter::create(0, 1, tracker);
    ASSERT_TRUE(fine);
    for (bool hit : {false, true}) {
        RuntimeProfile profile("scan");
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        auto reader = create_reader(0, -1, &profile);
        ASSERT_TRUE(reader->init(&state).ok());
        reader->set_batch_size(1024);
        std::vector<format::ColumnDefinition> columns;
        ASSERT_TRUE(reader->get_schema(&columns).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(0));
        request->conjuncts.push_back(create_int32_runtime_in_conjunct(0, {13, 17}, 8));
        ASSERT_TRUE(reader->open(request).ok());
        auto ctx = std::make_shared<ConditionCacheContext>();
        ctx->filter_result = bits;
        ctx->fine = fine;
        ctx->is_hit = hit;
        reader->set_condition_cache_context(ctx);
        size_t seen = 0;
        bool eof = false;
        while (!eof) {
            auto block = build_file_block(columns);
            size_t n = 0;
            auto st = reader->get_block(&block, &n, &eof);
            ASSERT_TRUE(st.ok()) << st;
            if (!n) continue;
            const auto& values = int32_data_column(*block.get_by_position(1).column);
            for (size_t k = 0; k < n; ++k) EXPECT_EQ(values.get_element(k), 100 + seen++);
        }
        EXPECT_EQ(seen, 1024);
        EXPECT_EQ(counter_value(profile, "ConditionCacheFineFilteredRows"), hit ? 1024 : 0);
        // Two predicate pages on miss, one on hit. Only one lazy page on both.
        EXPECT_EQ(counter_value(profile, "DecompressCount"), hit ? 2 : 3);
    }
}

TEST_F(ParquetScanTest, FineCacheKeepsRuntimeFilterAndLazyPositionsAcrossRowGroups) {
    // A capped first batch, a short non-aligned tail and a granule shared by two groups.
    constexpr int group_rows = 81920 + 5;
    constexpr int total_rows = group_rows + 2053;
    std::vector<int32_t> ids(total_rows);
    std::iota(ids.begin(), ids.end(), 0);
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), false),
                                 arrow::field("score", arrow::int32(), true)});
    arrow::Int32Builder scores;
    for (auto id : ids) {
        ASSERT_TRUE(
                (id == 65533 || id == 65534 ? scores.AppendNull() : scores.Append(id + 100)).ok());
    }
    write_table(_file_path,
                arrow::Table::Make(schema, {build_int32_array(ids), finish_array(&scores)}),
                group_rows, false, false, false);

    // Keep each coarse granule so only the fine filter can narrow this span.
    std::vector<int32_t> matches;
    for (int id = 13; id < 81920; id += 2048) matches.push_back(id);
    matches.insert(matches.end(), {65534, 65535, 81921, 81926, 83975});
    std::sort(matches.begin(), matches.end());
    auto bits = std::make_shared<std::vector<bool>>(42, false);
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "fine-rf");
    auto fine = FineFilter::create(0, bits->size(), tracker);
    ASSERT_TRUE(fine);
    for (int pass : {0, 1, 2}) {
        const bool hit = pass != 0;
        if (pass == 2) {
            // A conservative extra bit must still be rejected by the native IN predicate.
            fine->keep[1] |= 1u << 6; // File row 14.
        }
        RuntimeProfile profile("scan");
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        auto reader = create_reader(0, -1, &profile);
        ASSERT_TRUE(reader->init(&state).ok());
        reader->set_batch_size(8192);
        std::vector<format::ColumnDefinition> columns;
        ASSERT_TRUE(reader->get_schema(&columns).ok());
        columns.push_back(format::row_position_column_definition());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(
                                   format::LocalColumnId(format::ROW_POSITION_COLUMN_ID))
                            .ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(0));
        request->conjuncts.push_back(create_int32_runtime_in_conjunct(0, matches, 8));
        ASSERT_TRUE(reader->open(request).ok());
        auto ctx = std::make_shared<ConditionCacheContext>();
        ctx->filter_result = bits;
        ctx->fine = fine;
        ctx->is_hit = hit;
        reader->set_condition_cache_context(ctx);
        size_t next = 0;
        bool eof = false;
        while (!eof) {
            auto block = build_file_block(columns);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            ASSERT_LE(rows, 8192);
            if (hit && next == 0) {
                EXPECT_EQ(counter_value(profile, "RawRowsRead"), 65535);
                EXPECT_EQ(rows, 33);
            }
            if (!rows) continue;
            const auto& scores = int32_data_column(*block.get_by_position(1).column);
            const auto& positions = int64_data_column(*block.get_by_position(2).column);
            for (size_t i = 0; i < rows; ++i) {
                ASSERT_LT(next, matches.size());
                EXPECT_EQ(positions.get_element(i), matches[next]);
                const bool is_null = matches[next] == 65534;
                EXPECT_EQ(block.get_by_position(1).column->is_null_at(i), is_null);
                if (!is_null) EXPECT_EQ(scores.get_element(i), matches[next] + 100);
                ++next;
            }
        }
        EXPECT_EQ(next, matches.size());
        if (!hit) EXPECT_EQ(fine->keep[1], 1u << 5); // File row 13.
        EXPECT_EQ(fine->keep[81920 / FineFilter::BYTE_ROWS], 0xff);
        const auto skipped = counter_value(profile, "ConditionCacheFineFilteredRows");
        // The six-row dense tail and the next row group each need a separate batch.
        if (hit) EXPECT_EQ(counter_value(profile, "TotalBatches"), 4);
        EXPECT_EQ(skipped, hit ? 81920 - 42 - (pass == 2) : 0);
        EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectRows"), total_rows - skipped);
    }
}

TEST_F(ParquetScanTest, PredicateOnlyPlainTopNUsesPhysicalDirectPath) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto prepared =
            create_topn_conjunct(&state, 0, schema[0].type, Field::create_field<TYPE_INT>(3));
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(prepared.conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {10, 20, 30}));
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 0);
    prepared.conjunct->close();
}

TEST_F(ParquetScanTest, PredicateOnlyTinyIntConversionUsesDecoderDirectPath) {
    write_tinyint_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_TINYINT);
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_tinyint_function_conjunct(0, "gt", TExprOpcode::GT, 2));
    request->conjuncts.push_back(create_tinyint_runtime_in_conjunct(0, {3, 5, 6}, 19));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 50, 60}));
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
}

TEST_F(ParquetScanTest, PredicateOnlyBinaryDecimalConversionUsesDecoderDirectPath) {
    write_decimal_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_DECIMAL64);
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_decimal64_function_conjunct(0, "gt", TExprOpcode::GT, 150));
    request->conjuncts.push_back(create_decimal64_runtime_in_conjunct(0, {200, 400}, 20));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {20, 40}));
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
}

TEST_F(ParquetScanTest, PredicateOnlyPlainBloomRuntimeFilterUsesPhysicalDirectPath) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_int32_runtime_bloom_conjunct(0, {3, 5, 6}, 9));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 50, 60}));
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectRows"), 6);
}

TEST_F(ParquetScanTest, PredicateOnlyPlainStringBloomRuntimeFilterUsesDirectReader) {
    write_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    auto conjunct = create_string_runtime_bloom_conjunct(0, {"bravo", "delta"}, 15);
    conjunct->_prepared = false;
    conjunct->_opened = false;
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {20, 40}));
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectRows"), 4);
    EXPECT_EQ(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    conjunct->close();
}

TEST_F(ParquetScanTest, ProjectedTypedRuntimeFilterPreservesNullableOutputColumn) {
    write_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_TRUE(schema[0].type->is_nullable());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    auto conjunct = create_reader_values_string_runtime_conjunct(0, "bravo", 16);
    conjunct->_prepared = false;
    conjunct->_opened = false;
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    // Doris exposes the required Parquet field through a nullable scan slot, matching schema
    // evolution readers that allow older files to omit the field.
    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    ASSERT_TRUE(is_column_nullable(*block.get_by_position(0).column));
    const auto& text = string_data_column(*block.get_by_position(0).column);
    ASSERT_EQ(text.size(), 2);
    EXPECT_EQ(text.get_data_at(0).to_string_view(), "charlie");
    EXPECT_EQ(text.get_data_at(1).to_string_view(), "delta");
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40}));
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 0);
    EXPECT_EQ(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 1);
    conjunct->close();
}

TEST_F(ParquetScanTest, PredicateOnlyPlainStringAllRuntimeFilterKindsUseDirectReader) {
    write_string_pair_parquet_file(_file_path);
    enum class FilterKind { IN, BLOOM, MIN, MAX, MINMAX };
    struct TestCase {
        FilterKind kind;
        std::vector<int32_t> expected_scores;
    };
    const std::vector<TestCase> cases {
            {FilterKind::IN, {20, 40}},      {FilterKind::BLOOM, {20, 40}},
            {FilterKind::MIN, {20, 30, 40}}, {FilterKind::MAX, {10, 20, 30}},
            {FilterKind::MINMAX, {20, 30}},
    };

    int filter_id = 100;
    for (const auto& test_case : cases) {
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder request_builder(request.get());
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(0));

        VExprContextSPtrs conjuncts;
        switch (test_case.kind) {
        case FilterKind::IN:
            conjuncts.push_back(
                    create_string_runtime_in_conjunct(0, {"bravo", "delta"}, filter_id++));
            break;
        case FilterKind::BLOOM:
            conjuncts.push_back(
                    create_string_runtime_bloom_conjunct(0, {"bravo", "delta"}, filter_id++));
            break;
        case FilterKind::MIN:
            conjuncts.push_back(create_string_runtime_comparison_conjunct(0, "gt", TExprOpcode::GT,
                                                                          "alpha", filter_id++));
            break;
        case FilterKind::MAX:
            conjuncts.push_back(create_string_runtime_comparison_conjunct(0, "lt", TExprOpcode::LT,
                                                                          "delta", filter_id++));
            break;
        case FilterKind::MINMAX:
            conjuncts.push_back(create_string_runtime_comparison_conjunct(0, "gt", TExprOpcode::GT,
                                                                          "alpha", filter_id++));
            conjuncts.push_back(create_string_runtime_comparison_conjunct(0, "lt", TExprOpcode::LT,
                                                                          "delta", filter_id++));
            break;
        }
        for (const auto& conjunct : conjuncts) {
            conjunct->_prepared = false;
            conjunct->_opened = false;
            ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
            ASSERT_TRUE(conjunct->open(&state).ok());
            request->conjuncts.push_back(conjunct);
        }
        ASSERT_TRUE(reader->open(request).ok());

        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, test_case.expected_scores.size());
        const auto& actual_scores = int32_data_column(*block.get_by_position(1).column).get_data();
        ASSERT_EQ(actual_scores.size(), test_case.expected_scores.size());
        for (size_t row = 0; row < actual_scores.size(); ++row) {
            EXPECT_EQ(actual_scores[row], test_case.expected_scores[row]);
        }
        EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
        EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectRows"), 4);
        EXPECT_EQ(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 0);
        EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
        for (const auto& conjunct : conjuncts) {
            conjunct->close();
        }
    }
}

TEST_F(ParquetScanTest, PredicateOnlyPlainStringComparisonUsesRawValueDirectPath) {
    write_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(
            create_string_function_conjunct(0, "gt", TExprOpcode::GT, "alpha"));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {20, 30, 40}));
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectRows"), 4);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
}

TEST_F(ParquetScanTest, ProjectedMultiPageStringComparisonUsesRawValueDirectPath) {
    write_multi_page_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_string_function_conjunct(
            0, "gt", TExprOpcode::GT, "value_031" + std::string(64, 'x')));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 32);
    const auto& strings = string_data_column(*block.get_by_position(0).column);
    ASSERT_EQ(strings.size(), 32);
    EXPECT_EQ(strings.get_data_at(0).to_string(), "value_032" + std::string(64, 'x'));
    EXPECT_EQ(strings.get_data_at(31).to_string(), "value_063" + std::string(64, 'x'));
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data().front(), 32);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data().back(), 63);
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectRows"), 64);
}

TEST_F(ParquetScanTest, FragmentedMultiPageStringOrReusesRawMasks) {
    write_multi_page_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto below = create_string_function_conjunct(0, "lt", TExprOpcode::LT,
                                                 "value_005" + std::string(64, 'x'));
    auto above = create_string_function_conjunct(0, "gt", TExprOpcode::GT,
                                                 "value_060" + std::string(64, 'x'));
    auto disjunction =
            create_compound_conjunct(TExprOpcode::COMPOUND_OR, below->root(), above->root());
    ASSERT_TRUE(disjunction->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(disjunction->open(&state).ok());

    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(disjunction);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 8);
    const auto& scores = int32_data_column(*block.get_by_position(1).column).get_data();
    EXPECT_EQ(scores.front(), 0);
    EXPECT_EQ(scores.back(), 63);
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectRows"), 64);
    disjunction->close();
}

TEST_F(ParquetScanTest, PredicateOnlyPlainStringInAndNotInUseRawValueDirectPath) {
    for (const bool is_not_in : {false, true}) {
        write_string_pair_parquet_file(_file_path);
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder request_builder(request.get());
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(0));
        auto conjunct = create_string_in_conjunct(0, {"bravo", "delta"}, is_not_in);
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        request->conjuncts.push_back(conjunct);
        ASSERT_TRUE(reader->open(request).ok());

        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 2);
        const auto expected =
                is_not_in ? ColumnInt32::Container {10, 30} : ColumnInt32::Container {20, 40};
        EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(), expected);
        EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
        EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectRows"), 4);
        EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
        conjunct->close();
    }
}

TEST_F(ParquetScanTest, PredicateOnlyPlainStringNullPredicatesUseDefinitionLevelDirectPath) {
    for (const bool is_null : {true, false}) {
        write_nullable_string_pair_parquet_file(_file_path);
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder request_builder(request.get());
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(0));
        auto conjunct = create_string_null_conjunct(0, is_null);
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        request->conjuncts.push_back(conjunct);
        ASSERT_TRUE(reader->open(request).ok());

        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 2);
        const auto expected =
                is_null ? ColumnInt32::Container {20, 40} : ColumnInt32::Container {10, 30};
        EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(), expected);
        EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 0);
        EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectRows"), 0);
        EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 0);
        EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
        conjunct->close();
    }
}

TEST_F(ParquetScanTest, PyArrow3DictionaryNullCountFixturePreservesIsNullRows) {
    const char* source_root = std::getenv("ROOT");
    ASSERT_NE(source_root, nullptr);
    const auto fixture_path =
            std::filesystem::path(source_root) /
            "be/test/format_v2/parquet/test_data/pyarrow-3.0.0-dictionary-null-count.parquet";
    ASSERT_TRUE(std::filesystem::copy_file(fixture_path, _file_path));

    const auto fixture_reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
    const auto fixture_metadata = fixture_reader->metadata();
    ASSERT_EQ(fixture_metadata->created_by(), "parquet-cpp version 1.5.1-SNAPSHOT");
    const auto fixture_statistics = fixture_metadata->RowGroup(0)->ColumnChunk(0)->statistics();
    ASSERT_NE(fixture_statistics, nullptr);
    ASSERT_EQ(fixture_statistics->null_count(), 0);

    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    auto conjunct = create_string_null_conjunct(0, true);
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    ColumnInt32::Container actual;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        const auto& ids = int32_data_column(*block.get_by_position(1).column).get_data();
        actual.insert(actual.end(), ids.begin(), ids.end());
    }
    EXPECT_EQ(actual, (ColumnInt32::Container {0, 3, 6, 9, 12}));
    conjunct->close();
}

TEST_F(ParquetScanTest, PredicateOnlyDictionaryIntNullPredicatesUseDefinitionLevels) {
    for (const bool is_null : {true, false}) {
        write_dictionary_int_pair_parquet_file(_file_path);
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder request_builder(request.get());
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(0));
        auto conjunct = create_null_conjunct(0, schema[0].type, is_null);
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        request->conjuncts.push_back(conjunct);
        ASSERT_TRUE(reader->open(request).ok());

        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        const auto status = reader->get_block(&block, &rows, &eof);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows, is_null ? 0 : 6);
        if (!is_null) {
            EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
                      (ColumnInt32::Container {10, 20, 30, 40, 50, 60}));
        }
        conjunct->close();
    }
}

TEST_F(ParquetScanTest, DefinitionOnlyDatePredicatePreservesConversionSemantics) {
    for (const bool dictionary : {false, true}) {
        write_required_invalid_date_pair_parquet_file(_file_path, dictionary);
        for (const bool strict : {false, true}) {
            SCOPED_TRACE(testing::Message()
                         << "dictionary=" << dictionary << ", strict=" << strict);
            RuntimeProfile profile("profile");
            auto reader = create_reader(0, -1, &profile);
            TQueryOptions options;
            options.__set_enable_strict_cast(strict);
            RuntimeState state {options, TQueryGlobals()};
            ASSERT_TRUE(reader->init(&state).ok());

            std::vector<format::ColumnDefinition> schema;
            ASSERT_TRUE(reader->get_schema(&schema).ok());
            auto request = std::make_shared<format::FileScanRequest>();
            format::FileScanRequestBuilder request_builder(request.get());
            ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
            ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
            request->predicate_only_columns.push_back(format::LocalColumnId(0));
            auto conjunct = create_null_conjunct(0, schema[0].type, true);
            ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
            ASSERT_TRUE(conjunct->open(&state).ok());
            request->conjuncts.push_back(conjunct);
            ASSERT_TRUE(reader->open(request).ok());

            Block block = build_file_block(schema);
            size_t rows = 0;
            bool eof = false;
            const auto status = reader->get_block(&block, &rows, &eof);
            if (strict) {
                EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
            } else {
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(rows, 1);
                EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
                          (ColumnInt32::Container {20}));
                EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 0);
                EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 0);
            }
            conjunct->close();
        }
    }
}

void ParquetScanTest::check_required_date_before_sibling_filter(bool dictionary) {
    write_required_invalid_date_pair_parquet_file(_file_path, dictionary);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> file;
    ASSERT_TRUE(reader->get_schema(&file).ok());
    auto table = file;
    for (auto& column : table) {
        column.type = remove_nullable(column.type);
    }
    format::TableColumnMapper mapper({.mode = format::TableColumnMappingMode::BY_NAME});
    ASSERT_TRUE(mapper.create_mapping(table, {}, file).ok());
    format::TableFilter filter {
            .conjunct = create_int32_function_conjunct(1, "eq", TExprOpcode::EQ, 10, false),
            .global_indices = {format::GlobalIndex(1)}};
    auto request = std::make_shared<format::FileScanRequest>();
    ASSERT_TRUE(mapper.create_scan_request({filter}, table, request.get(), &state).ok());
    ASSERT_TRUE(request->conjuncts.empty());
    ASSERT_TRUE(reader->open(request).ok());
    Block block = build_file_block(file);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    ColumnPtr date = block.get_by_position(0).column;
    const auto status = format::TableReaderRuntime::_align_column_nullability(&date, table[0].type);
    EXPECT_NE(status.to_string().find("NULL for non-nullable table column"), std::string::npos)
            << status;
}

TEST_F(ParquetScanTest, RequiredTableDateValidatesDecodeNullBeforeSiblingFilter) {
    ASSERT_NO_FATAL_FAILURE(check_required_date_before_sibling_filter(false));
    ASSERT_NO_FATAL_FAILURE(check_required_date_before_sibling_filter(true));
}

TEST_F(ParquetScanTest, PredicateOnlyDictionaryRangeSkipsTypedValueMaterialization) {
    write_dictionary_int_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    auto conjunct = create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 2, false);
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    EXPECT_EQ(block.get_by_position(0).column->size(), rows);
    EXPECT_EQ(counter_value(profile, "DictFilterCandidateColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictFilterColumns"), 1);
    EXPECT_EQ(counter_value(profile, "RowsFilteredByDictFilter"), 2);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectRows"), 6);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateProjectedRows"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    conjunct->close();
}

TEST_F(ParquetScanTest, DictionaryFiltersAreBuiltFromEachReaderSnapshot) {
    struct ScanResult {
        std::vector<int32_t> scores;
        int64_t typed_compare_columns = 0;
    };

    auto scan = [&](int32_t lower_bound) {
        RuntimeProfile profile("profile");
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        auto reader = create_reader(0, -1, &profile);
        EXPECT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        EXPECT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder request_builder(request.get());
        EXPECT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
        EXPECT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        request->predicate_only_columns.push_back(format::LocalColumnId(0));
        auto conjunct =
                create_int32_function_conjunct(0, "gt", TExprOpcode::GT, lower_bound, false);
        EXPECT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        EXPECT_TRUE(conjunct->open(&state).ok());
        request->conjuncts.push_back(conjunct);
        EXPECT_TRUE(reader->open(request).ok());

        ScanResult result;
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            EXPECT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            const auto& score_column = int32_data_column(*block.get_by_position(1).column);
            for (size_t row = 0; row < rows; ++row) {
                result.scores.push_back(score_column.get_element(row));
            }
        }
        result.typed_compare_columns = counter_value(profile, "DictFilterTypedCompareColumns");
        conjunct->close();
        EXPECT_TRUE(reader->close().ok());
        return result;
    };

    write_dictionary_int_pair_parquet_file(_file_path);
    const auto first = scan(2);
    EXPECT_EQ(first.scores, std::vector<int32_t>({30, 40, 50, 60}));
    EXPECT_EQ(first.typed_compare_columns, 1);

    const auto repeated = scan(2);
    EXPECT_EQ(repeated.scores, first.scores);
    EXPECT_EQ(repeated.typed_compare_columns, 1);

    const auto changed_predicate = scan(3);
    EXPECT_EQ(changed_predicate.scores, std::vector<int32_t>({40, 50, 60}));
    EXPECT_EQ(changed_predicate.typed_compare_columns, 1);

    write_dictionary_int_pair_parquet_file(_file_path, {7, 1, 8, 2, 9, 3});
    const auto changed_dictionary = scan(2);
    EXPECT_EQ(changed_dictionary.scores, std::vector<int32_t>({10, 30, 50, 60}));
    EXPECT_EQ(changed_dictionary.typed_compare_columns, 1);
}

TEST_F(ParquetScanTest, PredicateOnlyDictionaryTopNUsesDictionaryIds) {
    write_dictionary_int_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto prepared =
            create_topn_conjunct(&state, 0, make_nullable(std::make_shared<DataTypeInt32>()),
                                 Field::create_field<TYPE_INT>(3));
    ASSERT_NE(state.get_query_ctx(), nullptr);
    auto reader = create_reader(0, -1, &profile);
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_TRUE(schema[0].type->equals(*prepared.conjunct->root()->children()[0]->data_type()));
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(prepared.conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const auto read_status = reader->get_block(&block, &rows, &eof);
    ASSERT_TRUE(read_status.ok()) << read_status;
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {10, 20, 30}));
    EXPECT_EQ(counter_value(profile, "DictFilterCandidateColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictFilterColumns"), 1);
    EXPECT_EQ(counter_value(profile, "RowsFilteredByDictFilter"), 3);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectBatches"), 1);
    prepared.conjunct->close();
}

TEST_F(ParquetScanTest, WideRuntimeFilterSlotUsesSparseDictionaryPlaceholders) {
    constexpr int COLUMN_COUNT = 128;
    constexpr int FILTER_COLUMN = COLUMN_COUNT - 1;
    write_int_columns_parquet_file(_file_path, COLUMN_COUNT, true);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    for (int column = 0; column < FILTER_COLUMN; ++column) {
        ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(column)).ok());
    }
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(FILTER_COLUMN)).ok());
    auto conjunct = create_int32_runtime_in_conjunct(FILTER_COLUMN, {3, 5, 6}, 127);
    conjunct->_prepared = false;
    conjunct->_opened = false;
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {3, 5, 6}));
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectBatches"), 1);
    conjunct->close();
}

TEST_F(ParquetScanTest, DictionaryTopNPreservesNullBeforeLateBound) {
    write_nullable_dictionary_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    reader->set_batch_size(2);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto prepared =
            create_topn_conjunct(&state, 0, schema[0].type,
                                 Field::create_field<TYPE_STRING>(std::string("charlie")), false);
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(prepared.conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block first = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&first, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*first.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {10, 20}));

    auto& predicate = prepared.query_context->get_runtime_predicate(10);
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_STRING>(std::string("charlie"))).ok());
    Block second = build_file_block(schema);
    const auto read_status = reader->get_block(&second, &rows, &eof);
    ASSERT_TRUE(read_status.ok()) << read_status;
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(int32_data_column(*second.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30}));
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectBatches"), 1);
    prepared.conjunct->close();
}

TEST_F(ParquetScanTest, PredicateOnlyDictionaryBloomRuntimeFilterUsesTypedValues) {
    write_dictionary_int_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_int32_runtime_bloom_conjunct(0, {3, 5, 6}, 10));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 3);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 50, 60}));
    EXPECT_EQ(counter_value(profile, "DictFilterColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictFilterTypedCompareColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectRows"), 6);
}

TEST_F(ParquetScanTest, PredicateOnlyStringDictionaryBloomRuntimeFilterUsesVectorizedValues) {
    write_dictionary_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    auto conjunct = create_string_runtime_bloom_conjunct(0, {"bravo", "delta"}, 11);
    conjunct->_prepared = false;
    conjunct->_opened = false;
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {20, 40}));
    EXPECT_EQ(counter_value(profile, "DictFilterCandidateColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictFilterColumns"), 1);
    auto* vectorized_filter_columns =
            profile.get_counter("DictFilterVectorizedRuntimeFilterColumns");
    ASSERT_NE(vectorized_filter_columns, nullptr);
    EXPECT_EQ(vectorized_filter_columns->value(), 1);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectRows"), 4);
    conjunct->close();
}

TEST_F(ParquetScanTest, PredicateOnlyStringDictionaryInRuntimeFilterUsesVectorizedValues) {
    write_dictionary_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    auto conjunct = create_string_runtime_in_conjunct(0, {"bravo", "delta"}, 12);
    conjunct->_prepared = false;
    conjunct->_opened = false;
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {20, 40}));
    EXPECT_EQ(counter_value(profile, "DictFilterVectorizedRuntimeFilterColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectRows"), 4);
    conjunct->close();
}

TEST_F(ParquetScanTest, PredicateOnlyStringDictionaryMinMaxRuntimeFilterUsesVectorizedValues) {
    write_dictionary_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    auto min_conjunct =
            create_string_runtime_comparison_conjunct(0, "gt", TExprOpcode::GT, "alpha", 13);
    auto max_conjunct =
            create_string_runtime_comparison_conjunct(0, "lt", TExprOpcode::LT, "delta", 14);
    for (const auto& conjunct : {min_conjunct, max_conjunct}) {
        conjunct->_prepared = false;
        conjunct->_opened = false;
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        request->conjuncts.push_back(conjunct);
    }
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {20, 30}));
    EXPECT_EQ(counter_value(profile, "DictFilterVectorizedRuntimeFilterColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectRows"), 4);
    min_conjunct->close();
    max_conjunct->close();
}

TEST_F(ParquetScanTest, ProjectedDictionaryRangeGathersOnlySurvivors) {
    write_dictionary_int_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    auto conjunct = create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 2, false);
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {3, 4, 5, 6}));
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    EXPECT_EQ(counter_value(profile, "DictFilterColumns"), 1);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateDirectRows"), 6);
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateProjectedRows"), 4);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    conjunct->close();
}

TEST_F(ParquetScanTest, ProjectedBigIntDictionaryRangeUsesFusedGather) {
    write_dictionary_bigint_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    auto conjunct = create_int64_function_conjunct(0, "gt", TExprOpcode::GT, 2);
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int64_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt64::Container {3, 4, 5, 6}));
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    auto* fused_rows = profile.get_counter("DictionaryPredicateFusedProjectedRows");
    ASSERT_NE(fused_rows, nullptr);
    EXPECT_EQ(fused_rows->value(), 4);
    auto* typed_filter_columns = profile.get_counter("DictFilterTypedCompareColumns");
    ASSERT_NE(typed_filter_columns, nullptr);
    EXPECT_EQ(typed_filter_columns->value(), 1);
    conjunct->close();
}

TEST_F(ParquetScanTest, ProjectedStringDictionaryRangeGathersOnlySurvivors) {
    write_dictionary_string_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    auto conjunct = create_string_function_conjunct(0, "gt", TExprOpcode::GT, "bravo");
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    const auto& text = string_data_column(*block.get_by_position(0).column);
    EXPECT_EQ(text.get_data_at(0).to_string(), "charlie");
    EXPECT_EQ(text.get_data_at(1).to_string(), "delta");
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40}));
    EXPECT_EQ(counter_value(profile, "DictionaryPredicateProjectedRows"), 2);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    auto* string_filter_columns = profile.get_counter("DictFilterStringCompareColumns");
    ASSERT_NE(string_filter_columns, nullptr);
    EXPECT_EQ(string_filter_columns->value(), 1);
    conjunct->close();
}

TEST_F(ParquetScanTest, StringDictionaryRangeNormalizesLiteralOnLeft) {
    write_dictionary_string_pair_parquet_file(_file_path);
    for (const auto opcode : {TExprOpcode::LT, TExprOpcode::INVALID_OPCODE}) {
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());

        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder request_builder(request.get());
        ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        auto conjunct = create_string_function_conjunct(0, "lt", opcode, "bravo", true);
        EXPECT_EQ(conjunct->root()->can_execute_on_raw_binary_values(schema[0].type, 0),
                  opcode == TExprOpcode::LT);
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        request->conjuncts.push_back(conjunct);
        ASSERT_TRUE(reader->open(request).ok());

        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 2);
        const auto& text = string_data_column(*block.get_by_position(0).column);
        EXPECT_EQ(text.get_data_at(0).to_string_view(), "charlie");
        EXPECT_EQ(text.get_data_at(1).to_string_view(), "delta");
        EXPECT_EQ(counter_value(profile, "DictFilterStringCompareColumns"),
                  opcode == TExprOpcode::LT ? 1 : 0);
        conjunct->close();
    }
}

TEST_F(ParquetScanTest, ProjectedPlainComparisonUsesPhysicalFilterAndProjectPath) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_direct_greater_conjunct(0, 2));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {3, 4, 5, 6}));
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectRows"), 6);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionBytes"), 0);
}

TEST_F(ParquetScanTest, ProjectedPlainIntegerFiltersKeepLazyPayloadAligned) {
    for (const bool with_null : {false, true}) {
        SCOPED_TRACE(with_null);
        arrow::Int64Builder second;
        ASSERT_TRUE(second.Append(10).ok());
        ASSERT_TRUE(second.Append(90).ok());
        ASSERT_TRUE(second.Append(60).ok());
        ASSERT_TRUE((with_null ? second.AppendNull() : second.Append(80)).ok());
        ASSERT_TRUE(second.Append(30).ok());
        ASSERT_TRUE(second.Append(70).ok());
        auto table =
                arrow::Table::Make(arrow::schema({arrow::field("filter32", arrow::int32(), false),
                                                  arrow::field("filter64", arrow::int64(), true),
                                                  arrow::field("payload", arrow::int32(), false)}),
                                   {build_int32_array({-1, 1, -2, 2, 3, 4}), finish_array(&second),
                                    build_int32_array({100, 200, 300, 400, 500, 600})});
        write_table(_file_path, table, 6, false);
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(1)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(2)).ok());
        request->conjuncts.push_back(create_int32_direct_greater_conjunct(0, 0));
        request->conjuncts.push_back(create_int64_direct_greater_conjunct(1, 50));
        ASSERT_TRUE(reader->open(request).ok());

        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        const auto status = reader->get_block(&block, &rows, &eof);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows, with_null ? 2 : 3);
        EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
                  with_null ? (ColumnInt32::Container {1, 4}) : (ColumnInt32::Container {1, 2, 4}));
        const auto& second_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        EXPECT_EQ(second_column.get_null_map_data(), IColumn::Filter(rows, 0));
        EXPECT_EQ(assert_cast<const ColumnInt64&>(second_column.get_nested_column()).get_data(),
                  with_null ? (ColumnInt64::Container {90, 70})
                            : (ColumnInt64::Container {90, 80, 70}));
        EXPECT_EQ(int32_data_column(*block.get_by_position(2).column).get_data(),
                  with_null ? (ColumnInt32::Container {200, 600})
                            : (ColumnInt32::Container {200, 400, 600}));
        EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 2);
    }
}

TEST_F(ParquetScanTest, ProjectedPlainBooleanAndFloatingFiltersPreserveRows) {
    auto verify = [&]<PrimitiveType Type, typename Builder>(Builder& values, const Field& bound) {
        using ColumnType = typename PrimitiveTypeTraits<Type>::ColumnType;
        auto array = finish_array(&values);
        auto table =
                arrow::Table::Make(arrow::schema({arrow::field("value", array->type(), true),
                                                  arrow::field("payload", arrow::int32(), false)}),
                                   {array, build_int32_array({10, 20, 30, 40, 50, 60})});
        write_table(_file_path, table, 6, false, false, false, std::nullopt,
                    ::parquet::ParquetDataPageVersion::V1);
        RuntimeProfile profile("profile");
        auto reader = create_reader(0, -1, &profile);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
        constexpr bool IS_BOOLEAN = Type == TYPE_BOOLEAN;
        auto conjunct = VExprContext::create_shared(create_binary_predicate(
                IS_BOOLEAN ? "eq" : "gt", IS_BOOLEAN ? TExprOpcode::EQ : TExprOpcode::GT,
                VSlotRef::create_shared(0, 0, -1, schema[0].type, "value"),
                VLiteral::create_shared(remove_nullable(schema[0].type), bound)));
        ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(conjunct->open(&state).ok());
        DEFER({ conjunct->close(); });
        request->conjuncts.push_back(conjunct);
        ASSERT_TRUE(reader->open(request).ok());

        Block block = build_file_block(schema);
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 2);
        const auto& nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        EXPECT_EQ(nullable.get_null_map_data(), (IColumn::Filter {0, 0}));
        EXPECT_EQ(assert_cast<const ColumnType&>(nullable.get_nested_column()).get_data(),
                  (typename ColumnType::Container {1, IS_BOOLEAN ? 1 : 2}));
        EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
                  (ColumnInt32::Container {20, 50}));
        EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    };

    arrow::BooleanBuilder flag;
    ASSERT_TRUE(flag.AppendValues(std::vector<uint8_t> {0, 1, 0, 0, 1, 0},
                                  std::vector<bool> {true, true, false, true, true, true})
                        .ok());
    verify.template operator()<TYPE_BOOLEAN>(flag, Field::create_field<TYPE_BOOLEAN>(1));

    arrow::FloatBuilder f32;
    ASSERT_TRUE(f32.AppendValues(std::vector<float> {-1, 1, 0, -2, 2, 0},
                                 std::vector<bool> {true, true, false, true, true, true})
                        .ok());
    verify.template operator()<TYPE_FLOAT>(f32, Field::create_field<TYPE_FLOAT>(0));

    arrow::DoubleBuilder f64;
    ASSERT_TRUE(f64.AppendValues(std::vector<double> {-1, 1, 0, -2, 2, 0},
                                 std::vector<bool> {true, true, false, true, true, true})
                        .ok());
    verify.template operator()<TYPE_DOUBLE>(f64, Field::create_field<TYPE_DOUBLE>(0));
}

TEST_F(ParquetScanTest, ProjectedByteStreamSplitUsesFixedWidthFilterAndProjectPath) {
    write_int_pair_parquet_file(_file_path, 6, false, ::parquet::Encoding::BYTE_STREAM_SPLIT);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_direct_greater_conjunct(0, 2));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {3, 4, 5, 6}));
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectRows"), 6);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionBytes"), 0);
}

TEST_F(ParquetScanTest, ProjectedDeltaBinaryPackedUsesFixedWidthFilterAndProjectPath) {
    write_int_pair_parquet_file(_file_path, 6, false, ::parquet::Encoding::DELTA_BINARY_PACKED);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_direct_greater_conjunct(0, 2));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 4);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {3, 4, 5, 6}));
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30, 40, 50, 60}));
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectRows"), 6);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionBytes"), 0);
}

TEST_F(ParquetScanTest, PlainPredicateDirectPathCrossesScratchProbeCadence) {
    constexpr int64_t ROWS = 32;
    std::vector<int32_t> ids(ROWS);
    std::vector<int32_t> scores(ROWS);
    std::iota(ids.begin(), ids.end(), 1);
    std::iota(scores.begin(), scores.end(), 10);
    auto schema = arrow::schema({
            arrow::field("id", arrow::int32(), false),
            arrow::field("score", arrow::int32(), false),
    });
    auto table = arrow::Table::Make(schema, {build_int32_array(ids), build_int32_array(scores)});
    write_table(_file_path, table, ROWS, false, false, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    reader->set_batch_size(1);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> file_schema;
    ASSERT_TRUE(reader->get_schema(&file_schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 0));
    ASSERT_TRUE(reader->open(request).ok());

    size_t total_rows = 0;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(file_schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        total_rows += rows;
    }
    EXPECT_EQ(total_rows, ROWS);
    // Direct predicate evaluation must survive multiple 16-batch scratch probes; otherwise this
    // path can retain a previous outlier for the whole row group without ever aging its capacity.
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), ROWS);
}

TEST_F(ParquetScanTest, PredicateOnlyUint32UsesConvertedDecoderDirectPath) {
    write_uint32_pair_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    ASSERT_EQ(schema.size(), 2);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_BIGINT);
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(
            create_int64_direct_greater_conjunct(0, std::numeric_limits<int32_t>::max()));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {20, 30}));
    // The predicate must see widened unsigned BIGINT values, not the signed INT32 carrier, while
    // still avoiding an intermediate logical column.
    EXPECT_EQ(counter_value(profile, "RawValuePredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 1);
    EXPECT_EQ(counter_value(profile, "TypedRuntimeFilterDirectBatches"), 0);
    EXPECT_EQ(counter_value(profile, "PredicateCompactionCount"), 0);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Check all modes against one row oracle.
TEST_F(ParquetScanTest, IncompletePageIndexesRetainTheOnlyPredicateMatch) {
    const bool original = config::enable_parquet_page_index;
    DEFER({ config::enable_parquet_page_index = original; });
    for (const bool dictionary : {false, true}) {
        for (const int omitted : {0, 1, -1}) {
            std::vector<int32_t> ids(128);
            std::iota(ids.begin(), ids.end(), 0);
            auto table = arrow::Table::Make(
                    arrow::schema({arrow::field("value", arrow::int32(), false)}),
                    {build_int32_array(ids)});
            write_table(_file_path, table, ids.size(), dictionary, true);
            int32_t expected = -1;
            omit_page_from_indexes(_file_path, omitted, &expected);
            for (const bool enabled : {false, true}) {
                SCOPED_TRACE(testing::Message() << "dictionary=" << dictionary << ", omitted="
                                                << omitted << ", index=" << enabled);
                config::enable_parquet_page_index = enabled;
                RuntimeProfile profile("incomplete_index");
                auto reader = create_reader(0, -1, &profile);
                reader->set_batch_size(1);
                RuntimeState state {TQueryOptions(), TQueryGlobals()};
                ASSERT_TRUE(reader->init(&state).ok());
                std::vector<format::ColumnDefinition> schema;
                ASSERT_TRUE(reader->get_schema(&schema).ok());
                auto request = std::make_shared<format::FileScanRequest>();
                format::FileScanRequestBuilder builder(request.get());
                ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
                auto conjunct =
                        create_int32_function_conjunct(0, "eq", TExprOpcode::EQ, expected, false);
                ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
                ASSERT_TRUE(conjunct->open(&state).ok());
                DEFER({ conjunct->close(); });
                request->conjuncts.push_back(conjunct);
                ASSERT_TRUE(reader->open(request).ok());
                std::vector<int32_t> actual;
                bool eof = false;
                while (!eof) {
                    Block block = build_file_block(schema);
                    size_t rows = 0;
                    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                    for (size_t row = 0; row < rows; ++row) {
                        actual.push_back(int32_data_column(*block.get_by_position(0).column)
                                                 .get_element(row));
                    }
                }
                EXPECT_EQ(actual, std::vector<int32_t> {expected});
                EXPECT_EQ(counter_value(profile, "FilteredRowsByPage"), 0);
                EXPECT_EQ(counter_value(profile, "PageIndexReadCalls"), 0);
            }
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Share the projection oracle across modes.
TEST_F(ParquetScanTest, OffsetIndexFallbackPreservesFilteredRowsAcrossPages) {
    std::vector<int32_t> values(24);
    std::iota(values.begin(), values.end(), 0);
    std::vector<int32_t> payloads(24);
    std::iota(payloads.begin(), payloads.end(), 100);
    auto arrow_schema = arrow::schema({arrow::field("value", arrow::int32(), false),
                                       arrow::field("payload", arrow::int32(), false)});
    auto table = arrow::Table::Make(arrow_schema,
                                    {build_int32_array(values), build_int32_array(payloads)});
    const bool original_page_index = config::enable_parquet_page_index;
    DEFER({ config::enable_parquet_page_index = original_page_index; });
    for (const bool dictionary : {false, true}) {
        write_table(_file_path, table, 24, dictionary, true);
        shorten_first_offset_index_page(_file_path);
        for (const bool enable_index : {false, true}) {
            for (const int batch_size : {5, 64}) {
                SCOPED_TRACE(testing::Message() << "dictionary=" << dictionary << ", index="
                                                << enable_index << ", batch=" << batch_size);
                config::enable_parquet_page_index = enable_index;
                RuntimeProfile profile("index_fallback");
                auto reader = create_reader(0, -1, &profile);
                reader->set_batch_size(batch_size);
                RuntimeState state {TQueryOptions(), TQueryGlobals()};
                ASSERT_TRUE(reader->init(&state).ok());
                std::vector<format::ColumnDefinition> schema;
                ASSERT_TRUE(reader->get_schema(&schema).ok());
                auto request = std::make_shared<format::FileScanRequest>();
                format::FileScanRequestBuilder builder(request.get());
                ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
                ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
                auto conjunct = create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 0, false);
                ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
                ASSERT_TRUE(conjunct->open(&state).ok());
                DEFER({ conjunct->close(); });
                ASSERT_TRUE(conjunct->root()->can_evaluate_zonemap_filter());
                request->conjuncts.push_back(conjunct);
                ASSERT_TRUE(reader->open(request).ok());
                std::vector<int32_t> actual_values;
                std::vector<int32_t> actual_payloads;
                bool eof = false;
                while (!eof) {
                    Block block = build_file_block(schema);
                    size_t rows = 0;
                    const auto status = reader->get_block(&block, &rows, &eof);
                    ASSERT_TRUE(status.ok()) << status;
                    for (size_t row = 0; row < rows; ++row) {
                        actual_values.push_back(int32_data_column(*block.get_by_position(0).column)
                                                        .get_element(row));
                        actual_payloads.push_back(
                                int32_data_column(*block.get_by_position(1).column)
                                        .get_element(row));
                    }
                }
                EXPECT_EQ(actual_values, (std::vector<int32_t>(values.begin() + 1, values.end())));
                EXPECT_EQ(actual_payloads,
                          (std::vector<int32_t>(payloads.begin() + 1, payloads.end())));
                EXPECT_GT(counter_value(profile, dictionary ? "DictionaryPredicateDirectBatches"
                                                            : "FixedWidthPredicateDirectBatches"),
                          0);
                EXPECT_EQ(counter_value(profile, "PageIndexReadCalls") > 0, enable_index);
            }
        }
    }
}

TEST_F(ParquetScanTest, FixedWidthPredicateReportsUnsupportedEncodingAfterProgress) {
    write_misdeclared_two_page_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_int32_function_conjunct(0, "gt", TExprOpcode::GT, 0));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    const auto status = reader->get_block(&block, &rows, &eof);
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
    EXPECT_NE(status.to_string().find("encoding"), std::string::npos) << status;
}

TEST_F(ParquetScanTest, PlainDirectPathKeepsPayloadForMultiColumnResidual) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    request->predicate_only_columns.push_back(format::LocalColumnId(0));
    request->conjuncts.push_back(create_int32_direct_greater_conjunct(0, 2));
    request->conjuncts.push_back(create_int32_pair_sum_conjunct(0, 1, 42));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_data(),
              (ColumnInt32::Container {30}));
    EXPECT_EQ(block.get_by_position(0).column->size(), rows);
    // A residual expression still consumes id, so raw filtering must leave its payload available.
    EXPECT_EQ(counter_value(profile, "FixedWidthPredicateDirectBatches"), 0);
}

// Scenario: every physical batch in every row group is rejected. Predicate readers reach each row
// group boundary, while the lazy score reader remains at row 0. The boundary reset must discard that
// reader and its pending lag instead of issuing SkipRecords for values that can never be observed.
TEST_F(ParquetScanTest, FullyFilteredRowGroupsDropPendingLazyReaders) {
    write_int_pair_parquet_file(_file_path, 2, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    reader->set_batch_size(1);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 100));
    ASSERT_TRUE(reader->open(request).ok());

    size_t total_rows = 0;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        total_rows += rows;
    }

    EXPECT_EQ(total_rows, 0);
    // The first one-row probe grows after rejection and remains grown across consecutive empty
    // row groups, so later two-row groups are consumed in one predicate batch each.
    EXPECT_EQ(counter_value(profile, "EmptySelectionBatches"), 4);
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 0);
    ASSERT_NE(profile.get_counter("LevelOnlySkipTime"), nullptr);
    EXPECT_EQ(profile.get_counter("LevelOnlySkipTime")->value(), 0);
}

// Scenario: row group 0 is fully filtered and leaves two pending lazy rows. Reset must discard that
// lag before row group 1 creates fresh readers at its own row 0; otherwise score 30 would be skipped
// as if it belonged to the rejected prefix from the previous row group.
TEST_F(ParquetScanTest, PendingLazySkipDoesNotCrossRowGroupReset) {
    write_int_pair_parquet_file(_file_path, 2, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    reader->set_batch_size(1);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 2));
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> scores;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& score_column = int32_data_column(*block.get_by_position(1).column);
        for (size_t row = 0; row < rows; ++row) {
            scores.push_back(score_column.get_element(row));
        }
    }

    EXPECT_EQ(scores, std::vector<int32_t>({30, 40, 50, 60}));
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 0);
}

TEST_F(ParquetScanTest, LongFilteredPrefixSkipsMultipleLazyColumnsInBoundedChunks) {
    constexpr size_t ROWS = 70000;
    write_long_prefix_parquet_file(_file_path, ROWS);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    reader->set_batch_size(32);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(2)).ok());
    request->conjuncts.push_back(
            create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GE, ROWS - 1));
    ASSERT_TRUE(reader->open(request).ok());

    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_element(0), ROWS - 1);
    EXPECT_EQ(int32_data_column(*block.get_by_position(1).column).get_element(0), ROWS + 9);
    EXPECT_EQ(int32_data_column(*block.get_by_position(2).column).get_element(0), ROWS + 19);
    EXPECT_LT(counter_value(profile, "TotalBatches"), 32);
}

TEST_F(ParquetScanTest, EmptyPrefixNeverWidensReturnedBatchPastCallerCap) {
    constexpr size_t ROWS = 300;
    write_long_prefix_parquet_file(_file_path, ROWS);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    reader->set_batch_size(32);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(2)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GE, 32));
    ASSERT_TRUE(reader->open(request).ok());

    bool eof = false;
    int32_t expected_id = 32;
    size_t total_rows = 0;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        // The first 32-row probe is empty. Its feedback may accelerate later predicate work, but
        // each pending-output slice must preserve the caller's memory-derived row cap.
        ASSERT_LE(rows, 32);
        const auto& ids = int32_data_column(*block.get_by_position(0).column);
        const auto& first_lazy = int32_data_column(*block.get_by_position(1).column);
        const auto& second_lazy = int32_data_column(*block.get_by_position(2).column);
        ASSERT_EQ(first_lazy.size(), rows);
        ASSERT_EQ(second_lazy.size(), rows);
        for (size_t row = 0; row < rows; ++row, ++expected_id) {
            EXPECT_EQ(ids.get_element(row), expected_id);
            EXPECT_EQ(first_lazy.get_element(row), expected_id + 10);
            EXPECT_EQ(second_lazy.get_element(row), expected_id + 20);
        }
        total_rows += rows;
    }
    EXPECT_EQ(total_rows, ROWS - 32);
    EXPECT_EQ(expected_id, ROWS);
}

// Scenario: a nested lazy column stays behind while id=1 is rejected. Flushing skip(1) must consume
// the complete repetition/definition-level span for the first list, then materialize the remaining
// two parent rows without corrupting their child boundaries.
TEST_F(ParquetScanTest, PendingLazySkipPreservesNestedRowBoundaries) {
    write_int_list_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    reader->set_batch_size(1);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 1));
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<size_t> list_lengths;
    std::vector<int32_t> list_values;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        const IColumn* list_column = block.get_by_position(1).column.get();
        if (const auto* nullable = check_and_get_column<ColumnNullable>(list_column)) {
            list_column = &nullable->get_nested_column();
        }
        const auto& array_column = assert_cast<const ColumnArray&>(*list_column);
        const auto& value_column = int32_data_column(array_column.get_data());
        for (size_t row = 0; row < rows; ++row) {
            const size_t list_start = array_column.offset_at(row);
            const size_t list_length = array_column.size_at(row);
            list_lengths.push_back(list_length);
            for (size_t element = 0; element < list_length; ++element) {
                list_values.push_back(value_column.get_element(list_start + element));
            }
        }
    }

    EXPECT_EQ(list_lengths, std::vector<size_t>({1, 0}));
    EXPECT_EQ(list_values, std::vector<int32_t>({3}));
    EXPECT_EQ(counter_value(profile, "ReaderSkipRows"), 1);
}

TEST_F(ParquetScanTest, MultiColumnPredicateWaitsForAllPredicateColumns) {
    write_int_pair_parquet_file(_file_path, 6, false);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(create_int32_pair_sum_conjunct(0, 1, 45));
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> ids;
    std::vector<int32_t> scores;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        if (rows == 0) {
            continue;
        }
        const auto& id_column = int32_data_column(*block.get_by_position(0).column);
        const auto& score_column = int32_data_column(*block.get_by_position(1).column);
        ASSERT_EQ(id_column.size(), rows);
        ASSERT_EQ(score_column.size(), rows);
        for (size_t row = 0; row < rows; ++row) {
            ids.push_back(id_column.get_element(row));
            scores.push_back(score_column.get_element(row));
        }
    }

    EXPECT_EQ(ids, std::vector<int32_t>({1, 2, 3, 4}));
    EXPECT_EQ(scores, std::vector<int32_t>({10, 20, 30, 40}));
    EXPECT_EQ(counter_value(profile, "RawRowsRead"), 6);
    EXPECT_EQ(counter_value(profile, "SelectedRows"), 4);
    EXPECT_EQ(counter_value(profile, "RowsFilteredByConjunct"), 2);
    EXPECT_EQ(counter_value(profile, "ReaderReadRows"), 12);
    EXPECT_EQ(counter_value(profile, "ReaderSelectRows"), 0);
}

TEST_F(ParquetScanTest, ProfileCountersReflectPageIndexAndRangeGapPruning) {
    write_page_index_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, 63));
    ASSERT_TRUE(reader->open(request).ok());

    size_t total_rows = 0;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        total_rows += rows;
    }

    EXPECT_EQ(total_rows, 64);
    ASSERT_NE(profile.get_counter("RowGroupsTotalNum"), nullptr);
    ASSERT_NE(profile.get_counter("RowGroupsReadNum"), nullptr);
    ASSERT_NE(profile.get_counter("FilteredRowsByPage"), nullptr);
    ASSERT_NE(profile.get_counter("SelectedRowRanges"), nullptr);
    ASSERT_NE(profile.get_counter("PageIndexReadCalls"), nullptr);
    ASSERT_NE(profile.get_counter("RawRowsRead"), nullptr);
    ASSERT_NE(profile.get_counter("RangeGapSkippedRows"), nullptr);
    EXPECT_EQ(profile.get_counter("RowGroupsTotalNum")->value(), 1);
    EXPECT_EQ(profile.get_counter("RowGroupsReadNum")->value(), 1);
    EXPECT_GT(profile.get_counter("FilteredRowsByPage")->value(), 0);
    EXPECT_GT(profile.get_counter("SelectedRowRanges")->value(), 0);
    EXPECT_GT(profile.get_counter("PageIndexReadCalls")->value(), 0);
    EXPECT_EQ(profile.get_counter("RawRowsRead")->value(), 64);
    EXPECT_GT(profile.get_counter("RangeGapSkippedRows")->value(), 0);
}

TEST_F(ParquetScanTest, MultiColumnOrUsesPageIndexAndResidualExpression) {
    write_multi_column_page_index_parquet_file(_file_path);
    RuntimeProfile profile("profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(1)).ok());
    const auto low_ascending = create_int32_function_conjunct(0, "lt", TExprOpcode::LT, 13);
    const auto low_descending = create_int32_function_conjunct(1, "lt", TExprOpcode::LT, 13);
    auto disjunction = create_compound_conjunct(TExprOpcode::COMPOUND_OR, low_ascending->root(),
                                                low_descending->root());
    ASSERT_TRUE(disjunction->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(disjunction->open(&state).ok());
    request->conjuncts.push_back(disjunction);
    ASSERT_TRUE(reader->open(request).ok());

    std::vector<int32_t> selected;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        const auto& values = int32_data_column(*block.get_by_position(0).column);
        for (size_t row = 0; row < rows; ++row) {
            selected.push_back(values.get_element(row));
        }
    }

    std::vector<int32_t> expected(13);
    std::iota(expected.begin(), expected.end(), 0);
    for (int32_t value = 115; value < 128; ++value) {
        expected.push_back(value);
    }
    EXPECT_EQ(selected, expected);
    EXPECT_GT(counter_value(profile, "FilteredRowsByPage"), 0);
    EXPECT_LT(counter_value(profile, "RawRowsRead"), 128);
    EXPECT_GT(counter_value(profile, "RowsFilteredByConjunct"), 0);
    disjunction->close();
}

TEST_F(ParquetScanTest, OpenDefersPageIndexProbeToCurrentRowGroup) {
    write_multi_row_group_page_index_parquet_file(_file_path);
    RuntimeProfile profile("lazy_page_index_profile");
    auto reader = create_reader(0, -1, &profile);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());

    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder request_builder(request.get());
    ASSERT_TRUE(request_builder.add_predicate_column(format::LocalColumnId(0)).ok());
    request->conjuncts.push_back(create_int32_zonemap_conjunct(0, Int32ZoneMapExpr::Op::GT, -1));
    ASSERT_TRUE(reader->open(request).ok());

    // LIMIT can stop after the first block, so open must not pay remote index I/O for later groups.
    EXPECT_EQ(counter_value(profile, "PageIndexReadCalls"), 0);
    Block block = build_file_block(schema);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_EQ(rows, 128);
    EXPECT_EQ(counter_value(profile, "PageIndexReadCalls"), 1);
}

TEST_F(ParquetScanTest, TopNReadsBestRowGroupBeforePublishingBound) {
    constexpr int GROUP_ROWS = 128;
    constexpr int GROUPS = 4;
    constexpr int K = 3;
    for (const bool ascending : {true, false}) {
        _file_path = (_test_dir / (ascending ? "asc.parquet" : "desc.parquet")).string();
        std::vector<int32_t> values;
        for (int group = 0; group < GROUPS; ++group) {
            const int base = (ascending ? GROUPS - group - 1 : group) * GROUP_ROWS;
            for (int row = 0; row < GROUP_ROWS; ++row) {
                values.push_back(base + row);
            }
        }
        auto table = arrow::Table::Make(arrow::schema({arrow::field("k", arrow::int32(), false)}),
                                        {build_int32_array(values)});
        // PLAIN, no dictionary or PageIndex: only Footer pruning can avoid reading later groups.
        write_table(_file_path, table, GROUP_ROWS, false, false, true);
        RuntimeProfile profile("topn_row_group_order");
        const format::GlobalRowIdContext rowid_context {
                .version = 1, .backend_id = 2, .file_id = 3};
        auto reader = create_reader(0, -1, &profile, rowid_context);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        ASSERT_TRUE(reader->init(&state).ok());
        reader->set_batch_size(GROUP_ROWS);
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto prepared = create_topn_conjunct(&state, 0, schema[0].type, Field {}, false, ascending);
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        ASSERT_TRUE(builder.add_non_predicate_column(
                                   format::LocalColumnId(format::GLOBAL_ROWID_COLUMN_ID))
                            .ok());
        request->conjuncts.push_back(prepared.conjunct);
        ASSERT_TRUE(reader->open(request).ok());
        std::vector<int32_t> top;
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            const auto& column = int32_data_column(*block.get_by_position(0).column);
            for (size_t row = 0; row < rows; ++row) {
                const int32_t value = column.get_element(row);
                top.push_back(value);
                const auto location =
                        decode_rowid(string_data_column(*block.get_by_position(1).column), row);
                const int expected_position =
                        ascending ? (GROUPS - 1 - value / GROUP_ROWS) * GROUP_ROWS +
                                            value % GROUP_ROWS
                                  : value;
                EXPECT_EQ(location.file_local.row_id, expected_position);
                EXPECT_EQ(location.file_local.file_id, rowid_context.file_id);
            }
            std::ranges::sort(
                    top, [ascending](int32_t a, int32_t b) { return ascending ? a < b : a > b; });
            if (top.size() >= K) {
                top.resize(K);
                // Model the SortSink feedback after each block without replacing the scan request.
                ASSERT_TRUE(prepared.query_context->get_runtime_predicate(10)
                                    .update(Field::create_field<TYPE_INT>(top.back()))
                                    .ok());
            }
        }
        const std::vector<int32_t> expected =
                ascending ? std::vector<int32_t> {0, 1, 2} : std::vector<int32_t> {511, 510, 509};
        EXPECT_EQ(top, expected);
        EXPECT_EQ(counter_value(profile, "RawRowsRead"), GROUP_ROWS);
        EXPECT_EQ(counter_value(profile, "RowGroupsFilteredByMinMax"), GROUPS - 1);
        prepared.conjunct->close();
    }
}

TEST_F(ParquetScanTest, TopNOrderUsesLocalizedSlotInsteadOfPhysicalColumnOrdinal) {
    auto table = arrow::Table::Make(
            arrow::schema({arrow::field("padding", arrow::int32(), false),
                           arrow::field("k", arrow::int32(), false)}),
            {build_int32_array({-1, -1, -1, -1, -1, -1}), build_int32_array({8, 9, 4, 5, 0, 1})});
    write_table(_file_path, table, 2, false, false, true);
    RuntimeProfile profile("localized_topn");
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    auto reader = create_reader(0, -1, &profile);
    ASSERT_TRUE(reader->init(&state).ok());
    reader->set_batch_size(2);
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    // The physical key is column 1, but the mapper binds it to slot 0 in the file-local block.
    auto prepared = create_topn_conjunct(&state, 0, schema[1].type, Field {}, false);
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(1)).ok());
    request->conjuncts.push_back(prepared.conjunct);
    ASSERT_TRUE(reader->open(request).ok());
    Block block = build_file_block({schema[1]});
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 2);
    EXPECT_EQ(int32_data_column(*block.get_by_position(0).column).get_data(),
              (ColumnInt32::Container {0, 1}));
    ASSERT_TRUE(prepared.query_context->get_runtime_predicate(10)
                        .update(Field::create_field<TYPE_INT>(1))
                        .ok());
    block.clear_column_data();
    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
    EXPECT_TRUE(eof);
    EXPECT_EQ(rows, 0);
    EXPECT_EQ(counter_value(profile, "RawRowsRead"), 2);
    EXPECT_EQ(counter_value(profile, "RowGroupsFilteredByMinMax"), 2);
    prepared.conjunct->close();
}

TEST_F(ParquetScanTest, TopNMissingStatisticsAndPruningFenceKeepPhysicalOrder) {
    for (const int scenario : {0, 1, 2}) {
        auto table = arrow::Table::Make(arrow::schema({arrow::field("k", arrow::int32(), false)}),
                                        {build_int32_array({8, 9, 4, 5, 0, 1})});
        write_table(_file_path, table, 2, false, false, scenario != 0);
        RuntimeState state {TQueryOptions(), TQueryGlobals()};
        auto reader = create_reader();
        ASSERT_TRUE(reader->init(&state).ok());
        reader->set_batch_size(2);
        std::vector<format::ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        auto prepared = create_topn_conjunct(&state, 0, schema[0].type, Field {}, false);
        auto request = std::make_shared<format::FileScanRequest>();
        format::FileScanRequestBuilder builder(request.get());
        ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
        request->conjuncts.push_back(prepared.conjunct);
        if (scenario == 1) {
            // A preceding evaluation-sensitive conjunct prevents metadata pruning and reordering.
            request->metadata_pruning_safe_conjunct_count = 0;
        } else if (scenario == 2) {
            request->row_ids = std::vector<int64_t> {0, 3, 4};
        }
        ASSERT_TRUE(reader->open(request).ok());
        std::vector<int32_t> actual;
        bool eof = false;
        while (!eof) {
            Block block = build_file_block(schema);
            size_t rows = 0;
            ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
            const auto& column = int32_data_column(*block.get_by_position(0).column);
            for (size_t row = 0; row < rows; ++row) {
                actual.push_back(column.get_element(row));
            }
        }
        EXPECT_EQ(actual, scenario == 2 ? (std::vector<int32_t> {8, 5, 0})
                                        : (std::vector<int32_t> {8, 9, 4, 5, 0, 1}));
        prepared.conjunct->close();
    }
}

TEST_F(ParquetScanTest, TopNZoneMapObservesLateBoundsAndNullOrdering) {
    for (const bool ascending : {true, false}) {
        for (const bool nulls_first : {true, false}) {
            RuntimeState state {TQueryOptions(), TQueryGlobals()};
            auto type = make_nullable(std::make_shared<DataTypeInt32>());
            auto prepared =
                    create_topn_conjunct(&state, 0, type, Field {}, false, ascending, nulls_first);
            auto zone = std::make_shared<segment_v2::ZoneMap>();
            zone->has_not_null = true;
            zone->min_value = Field::create_field<TYPE_INT>(10);
            zone->max_value = Field::create_field<TYPE_INT>(20);
            ZoneMapEvalContext ctx;
            ctx.slots[0].data_type = type;
            ctx.slots[0].zone_map = zone;
            const auto& expression = prepared.conjunct->root();
            EXPECT_TRUE(expression->can_evaluate_zonemap_filter());
            EXPECT_NE(expression->evaluate_zonemap_filter(ctx), ZoneMapFilterResult::kNoMatch);
            ASSERT_TRUE(prepared.query_context->get_runtime_predicate(10)
                                .update(Field::create_field<TYPE_INT>(ascending ? 9 : 21))
                                .ok());
            EXPECT_EQ(expression->evaluate_zonemap_filter(ctx), ZoneMapFilterResult::kNoMatch);
            // Equal leading keys may still win on a later ORDER BY key and must remain candidates.
            if (ascending) {
                zone->min_value = Field::create_field<TYPE_INT>(9);
            } else {
                zone->max_value = Field::create_field<TYPE_INT>(21);
            }
            EXPECT_EQ(expression->evaluate_zonemap_filter(ctx), ZoneMapFilterResult::kMayMatch);
            zone->min_value = Field::create_field<TYPE_INT>(10);
            zone->max_value = Field::create_field<TYPE_INT>(20);
            zone->has_null = true;
            EXPECT_EQ(expression->evaluate_zonemap_filter(ctx),
                      nulls_first ? ZoneMapFilterResult::kMayMatch : ZoneMapFilterResult::kNoMatch);
            zone->has_not_null = false;
            EXPECT_EQ(expression->evaluate_zonemap_filter(ctx),
                      nulls_first ? ZoneMapFilterResult::kMayMatch : ZoneMapFilterResult::kNoMatch);
            ctx.slots.clear();
            EXPECT_EQ(expression->evaluate_zonemap_filter(ctx), ZoneMapFilterResult::kUnsupported);
            prepared.conjunct->close();
        }
    }
}

TEST_F(ParquetScanTest, TopNRowGroupOrderMicrobench) {
    if (std::getenv("DORIS_TOPN_ROW_GROUP_BENCHMARK") == nullptr) {
        GTEST_SKIP() << "Set DORIS_TOPN_ROW_GROUP_BENCHMARK=1 to run the reader microbenchmark";
    }
    constexpr int GROUPS = 128;
    constexpr int GROUP_ROWS = 4096;
    constexpr int K = 10;
    constexpr int SAMPLES = 9;
    constexpr int ITERATIONS = 32;
    for (const bool ascending : {true, false}) {
        _file_path = (_test_dir / (ascending ? "asc.parquet" : "desc.parquet")).string();
        std::vector<int32_t> values;
        values.reserve(GROUPS * GROUP_ROWS);
        for (int group = 0; group < GROUPS; ++group) {
            const int base = (ascending ? GROUPS - group - 1 : group) * GROUP_ROWS;
            for (int row = 0; row < GROUP_ROWS; ++row) {
                values.push_back(base + row);
            }
        }
        auto table = arrow::Table::Make(arrow::schema({arrow::field("k", arrow::int32(), false)}),
                                        {build_int32_array(values)});
        // Fixture generation and the warmup are outside the reported reader-plus-TopK samples.
        write_table(_file_path, table, GROUP_ROWS, false, false, true);
        for (int sample = -1; sample < SAMPLES; ++sample) {
            const std::string label = ascending ? "parquet_topn_asc" : "parquet_topn_desc";
            if (sample >= 0) {
                benchmark::wait_for_turn(label, sample);
            }
            uint64_t total_elapsed = 0;
            int64_t total_checksum = 0;
            int64_t total_rows = 0;
            int64_t total_filtered = 0;
            int64_t total_bytes = 0;
            for (int iteration = 0; iteration < ITERATIONS; ++iteration) {
                const auto bytes_before = DorisMetrics::instance()->local_bytes_read_total->value();
                const auto start = std::chrono::steady_clock::now();
                RuntimeProfile profile("topn_microbench");
                RuntimeState state {TQueryOptions(), TQueryGlobals()};
                auto reader = create_reader(0, -1, &profile);
                ASSERT_TRUE(reader->init(&state).ok());
                reader->set_batch_size(GROUP_ROWS);
                std::vector<format::ColumnDefinition> schema;
                ASSERT_TRUE(reader->get_schema(&schema).ok());
                auto prepared =
                        create_topn_conjunct(&state, 0, schema[0].type, Field {}, false, ascending);
                auto request = std::make_shared<format::FileScanRequest>();
                format::FileScanRequestBuilder builder(request.get());
                ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
                request->conjuncts.push_back(prepared.conjunct);
                ASSERT_TRUE(reader->open(request).ok());
                auto compare = [ascending](int32_t a, int32_t b) {
                    return ascending ? a < b : a > b;
                };
                std::priority_queue<int32_t, std::vector<int32_t>, decltype(compare)> top(compare);
                bool eof = false;
                while (!eof) {
                    Block block = build_file_block(schema);
                    size_t rows = 0;
                    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                    const auto& column = int32_data_column(*block.get_by_position(0).column);
                    for (size_t row = 0; row < rows; ++row) {
                        top.push(column.get_element(row));
                        if (top.size() > K) {
                            top.pop();
                        }
                    }
                    if (top.size() == K) {
                        ASSERT_TRUE(prepared.query_context->get_runtime_predicate(10)
                                            .update(Field::create_field<TYPE_INT>(top.top()))
                                            .ok());
                    }
                }
                ASSERT_TRUE(reader->close().ok());
                const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                             std::chrono::steady_clock::now() - start)
                                             .count();
                ASSERT_EQ(top.size(), K);
                int64_t checksum = 0;
                for (int rank = K - 1; rank >= 0; --rank) {
                    EXPECT_EQ(top.top(), ascending ? rank : GROUPS * GROUP_ROWS - 1 - rank);
                    checksum += top.top();
                    top.pop();
                }
                total_elapsed += elapsed;
                total_checksum += checksum;
                total_rows += counter_value(profile, "RawRowsRead");
                total_filtered += counter_value(profile, "RowGroupsFilteredByMinMax");
                total_bytes +=
                        DorisMetrics::instance()->local_bytes_read_total->value() - bytes_before;
                prepared.conjunct->close();
            }
            if (sample >= 0) {
                benchmark::report_sample(label, sample, ITERATIONS, total_elapsed, total_checksum,
                                         true);
                std::cout << "PARQUET_TOPN_WORK," << label << ',' << sample << ','
                          << total_rows / ITERATIONS << ',' << total_filtered / ITERATIONS << ','
                          << total_bytes / ITERATIONS << std::endl;
            }
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Check metadata variants with one row oracle.
TEST_F(ParquetScanTest, ByteCompletePageIndexesRetainTheOnlyPredicateMatch) {
    const bool original = config::enable_parquet_page_index;
    DEFER({ config::enable_parquet_page_index = original; });
    for (const bool dictionary : {false, true}) {
        for (const bool omit_encoding_stats : {false, true}) {
            const int omitted = 1;
            std::vector<int32_t> ids(128);
            std::iota(ids.begin(), ids.end(), 0);
            auto table = arrow::Table::Make(
                    arrow::schema({arrow::field("value", arrow::int32(), false)}),
                    {build_int32_array(ids)});
            write_table(_file_path, table, ids.size(), dictionary, true);
            int32_t expected = -1;
            omit_page_from_indexes(_file_path, omitted, &expected, true, omit_encoding_stats);
            for (const bool enabled : {false, true}) {
                SCOPED_TRACE(testing::Message()
                             << "dictionary=" << dictionary << ", omitted=" << omitted
                             << ", counts=" << !omit_encoding_stats << ", index=" << enabled);
                config::enable_parquet_page_index = enabled;
                RuntimeProfile profile("incomplete_index");
                auto reader = create_reader(0, -1, &profile);
                reader->set_batch_size(1);
                RuntimeState state {TQueryOptions(), TQueryGlobals()};
                ASSERT_TRUE(reader->init(&state).ok());
                std::vector<format::ColumnDefinition> schema;
                ASSERT_TRUE(reader->get_schema(&schema).ok());
                auto request = std::make_shared<format::FileScanRequest>();
                format::FileScanRequestBuilder builder(request.get());
                ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
                auto conjunct =
                        create_int32_function_conjunct(0, "eq", TExprOpcode::EQ, expected, false);
                ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
                ASSERT_TRUE(conjunct->open(&state).ok());
                DEFER({ conjunct->close(); });
                request->conjuncts.push_back(conjunct);
                ASSERT_TRUE(reader->open(request).ok());
                std::vector<int32_t> actual;
                bool eof = false;
                while (!eof) {
                    Block block = build_file_block(schema);
                    size_t rows = 0;
                    ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
                    for (size_t row = 0; row < rows; ++row) {
                        actual.push_back(int32_data_column(*block.get_by_position(0).column)
                                                 .get_element(row));
                    }
                }
                EXPECT_EQ(actual, std::vector<int32_t> {expected});
                EXPECT_EQ(counter_value(profile, "FilteredRowsByPage"), 0);
                // The offset map remains available even though its ColumnIndex cannot prune.
                EXPECT_EQ(counter_value(profile, "PageIndexReadCalls"), enabled ? 1 : 0);
            }
        }
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): Keep the whole-file row and IO oracles together.
TEST_F(ParquetScanTest, UncountedPageIndexesPreserveLazyOutputSkips) {
    const auto* source_root = std::getenv("ROOT");
    ASSERT_NE(source_root, nullptr);
    const auto fixture = std::filesystem::path(source_root) /
                         "be/test/format_v2/parquet/test_data/"
                         "parquet_index_runtime_filter_no_counts.parquet";
    ASSERT_TRUE(std::filesystem::copy_file(fixture, _file_path));
    const bool original = config::enable_parquet_page_index;
    DEFER({ config::enable_parquet_page_index = original; });
    config::enable_parquet_page_index = true;
    RuntimeProfile profile("uncounted_index");
    auto reader = create_reader(0, -1, &profile);
    // Keep all six rows in one filter so empty-probe widening cannot change its selectivity.
    reader->set_batch_size(6);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    ASSERT_TRUE(reader->init(&state).ok());
    std::vector<format::ColumnDefinition> schema;
    ASSERT_TRUE(reader->get_schema(&schema).ok());
    auto request = std::make_shared<format::FileScanRequest>();
    format::FileScanRequestBuilder builder(request.get());
    ASSERT_TRUE(builder.add_predicate_column(format::LocalColumnId(0)).ok());
    ASSERT_TRUE(builder.add_non_predicate_column(format::LocalColumnId(1)).ok());
    auto conjunct = create_int32_function_conjunct(0, "eq", TExprOpcode::EQ, 42, false);
    ASSERT_TRUE(conjunct->prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(conjunct->open(&state).ok());
    DEFER({ conjunct->close(); });
    request->conjuncts.push_back(conjunct);
    ASSERT_TRUE(reader->open(request).ok());
    std::vector<int32_t> actual;
    bool eof = false;
    while (!eof) {
        Block block = build_file_block(schema);
        size_t rows = 0;
        ASSERT_TRUE(reader->get_block(&block, &rows, &eof).ok());
        for (size_t row = 0; row < rows; ++row) {
            actual.push_back(int32_data_column(*block.get_by_position(1).column).get_element(row));
        }
    }
    EXPECT_EQ(actual, (std::vector<int32_t> {104, 105}));
    EXPECT_EQ(counter_value(profile, "FilteredRowsByPage"), 0);
    // Count absence disables ColumnIndex pruning, not the lazy output's OffsetIndex navigation.
    EXPECT_EQ(counter_value(profile, "ParsePageHeaderNum"), 5);
    EXPECT_GE(counter_value(profile, "SkipPageHeaderNum"), 1);
}

} // namespace
} // namespace doris
