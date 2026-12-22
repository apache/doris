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

#include <gen_cpp/DataSinks_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>
#include <gmock/gmock-actions.h>
#include <gmock/gmock-function-mocker.h>
#include <gmock/gmock-spec-builders.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <cassert>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "exec/common/join_utils.h"
#include "exec/operator/hash_join_test_helper.h"
#include "exec/operator/hashjoin_build_sink.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/shared_state.h"
#include "exec/sort/sort_block.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_operators.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

class HashJoinProbeOperatorTest : public testing::Test {
public:
    void SetUp() override { _helper.SetUp(); }
    void TearDown() override { _helper.TearDown(); }

    template <typename T>
    void check_column_value(const IColumn& column, const size_t index, const T& value) {
        StringRef data;
        if (column.is_nullable()) {
            const auto& nullable_column = assert_cast<const ColumnNullable&>(column);
            EXPECT_FALSE(nullable_column.is_null_at(index));
            auto nested_column = nullable_column.get_nested_column_ptr();
            data = nested_column->get_data_at(index);
        } else {
            data = column.get_data_at(index);
        }

        if constexpr (std::is_same_v<std::string, T>) {
            EXPECT_EQ(data.to_string(), value);
        } else if constexpr (std::is_same_v<StringRef, T>) {
            EXPECT_EQ(data.to_string(), value.to_string());
        } else {
            EXPECT_EQ(sizeof(T), data.size);
            EXPECT_EQ(memcmp(data.data, &value, sizeof(T)), 0);
        }
    }

    void check_column_values(const IColumn& column, const std::vector<Field>& values,
                             std::source_location loc = std::source_location::current()) {
        for (size_t i = 0; i != values.size(); ++i) {
            Field value;
            column.get(i, value);
            ASSERT_EQ(value.get_type(), values[i].get_type())
                    << "row: " << i << " type not match at: " << loc.file_name() << ":"
                    << loc.line() << " " << type_to_string(value.get_type()) << " vs "
                    << type_to_string(values[i].get_type());
            ASSERT_TRUE(value == values[i])
                    << "row: " << i << " value not match at: " << loc.file_name() << ":"
                    << loc.line();
        }
    }

    Block sort_block_by_columns(Block& block, const std::vector<size_t>& sort_columns = {}) {
        SortDescription sort_description;
        for (auto column : sort_columns) {
            sort_description.emplace_back(column, 1, 1);
        }

        if (sort_description.empty()) {
            for (size_t i = 0; i != block.columns(); ++i) {
                sort_description.emplace_back(i, 1, 1);
            }
        }

        auto sorted_block = block.clone_empty();
        HybridSorter hybrid_sorter;
        sort_block(block, sorted_block, sort_description, hybrid_sorter);
        return sorted_block;
    }

    struct JoinParams {
        TJoinOp::type join_op_type {TJoinOp::INNER_JOIN};
        bool is_mark_join {false};
        size_t mark_join_conjuncts_size {0};
        bool is_broadcast_join {false};
        bool null_safe_equal {false};
        bool has_other_join_conjuncts {false};
        std::optional<uint32_t> expected_direct_mapping_range = std::nullopt;
        bool expect_packed_string32 {false};
        bool expect_short_circuit {false};
        std::optional<uint32_t> expected_eos_buckets = std::nullopt;
        bool last_block_at_eos {false};
    };

    // NOLINTNEXTLINE(readability-function-*)
    void run_test(const JoinParams& join_params, const std::vector<TPrimitiveType::type>& key_types,
                  const std::vector<bool>& left_keys_nullable,
                  const std::vector<bool>& right_keys_nullable, std::vector<Block>& build_blocks,
                  std::vector<Block>& probe_blocks, Block& output_block) {
        auto tnode = _helper.create_test_plan_node(
                join_params.join_op_type, key_types, left_keys_nullable, right_keys_nullable,
                join_params.is_mark_join, join_params.mark_join_conjuncts_size,
                join_params.null_safe_equal, join_params.has_other_join_conjuncts);

        bool should_build_hash_table = true;
        if (join_params.is_broadcast_join) {
            tnode.hash_join_node.__isset.is_broadcast_join = true;
            tnode.hash_join_node.is_broadcast_join = true;
            should_build_hash_table = true;
        }

        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto st = probe_operator->init(tnode, _helper.runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = probe_operator->prepare(_helper.runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        st = sink_operator->init(tnode, _helper.runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(_helper.runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        auto shared_runtime_state = std::make_shared<MockRuntimeState>();

        auto shared_state = sink_operator->create_shared_state();
        if (join_params.is_broadcast_join) {
            shared_state = HashJoinSharedState::create_shared(8);
            shared_state->create_source_dependencies(8, sink_operator->operator_id(),
                                                     sink_operator->node_id(), "HASH_JOIN_PROBE");
            shared_runtime_state->_query_ctx = _helper.runtime_state->_query_ctx;
            shared_runtime_state->_query_id = _helper.runtime_state->_query_id;
            shared_runtime_state->resize_op_id_to_local_state(-100);
            shared_runtime_state->set_max_operator_id(-100);

            LocalSinkStateInfo sink_local_state_info {
                    .task_idx = 1,
                    .parent_profile = _helper.runtime_profile.get(),
                    .sender_id = 0,
                    .shared_state = shared_state.get(),
                    .shared_state_map = {},
                    .tsink = TDataSink(),
            };
            st = sink_operator->setup_local_state(shared_runtime_state.get(),
                                                  sink_local_state_info);
            ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

            auto* sink_local_state = assert_cast<HashJoinBuildSinkLocalState*>(
                    shared_runtime_state->get_sink_local_state());
            ASSERT_TRUE(sink_local_state);

            st = sink_local_state->open(shared_runtime_state.get());
            ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();
        }

        ASSERT_EQ(probe_operator->is_broadcast_join(), join_params.is_broadcast_join);
        ASSERT_TRUE(shared_state);
        LocalSinkStateInfo sink_local_state_info {
                .task_idx = 0,
                .parent_profile = _helper.runtime_profile.get(),
                .sender_id = 0,
                .shared_state = shared_state.get(),
                .shared_state_map = {},
                .tsink = TDataSink(),
        };

        st = sink_operator->setup_local_state(_helper.runtime_state.get(), sink_local_state_info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        ASSERT_EQ(sink_operator->should_dry_run(_helper.runtime_state.get()),
                  join_params.is_broadcast_join && !should_build_hash_table);

        ASSERT_EQ(sink_operator->is_colocated_operator(), false);
        ASSERT_EQ(probe_operator->is_colocated_operator(), false);
        ASSERT_FALSE(sink_operator->is_shuffled_operator());
        ASSERT_FALSE(probe_operator->is_shuffled_operator());
        std::cout << "sink distribution: "
                  << get_exchange_type_name(
                             sink_operator->required_data_distribution(_helper.runtime_state.get())
                                     .distribution_type)
                  << std::endl;
        std::cout << "probe distribution: "
                  << get_exchange_type_name(
                             probe_operator->required_data_distribution(_helper.runtime_state.get())
                                     .distribution_type)
                  << std::endl;

        LocalStateInfo info {.parent_profile = _helper.runtime_profile.get(),
                             .scan_ranges = {},
                             .shared_state = shared_state.get(),
                             .shared_state_map = {},
                             .task_idx = 0};
        st = probe_operator->setup_local_state(_helper.runtime_state.get(), info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        auto* sink_local_state = assert_cast<HashJoinBuildSinkLocalState*>(
                _helper.runtime_state->get_sink_local_state());
        ASSERT_TRUE(sink_local_state);

        st = sink_local_state->open(_helper.runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        auto* probe_local_state =
                _helper.runtime_state->get_local_state(probe_operator->operator_id());
        ASSERT_TRUE(probe_local_state);

        st = probe_local_state->open(_helper.runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        std::cout << "probe debug string: " << probe_operator->debug_string(0) << std::endl;

        Block final_block;
        if (join_params.last_block_at_eos) {
            final_block = std::move(build_blocks.back());
            build_blocks.pop_back();
        }
        for (auto& build_block : build_blocks) {
            st = sink_operator->sink(_helper.runtime_state.get(), &build_block, false);
            ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();
        }
        ASSERT_EQ(sink_local_state->build_unique(),
                  tnode.hash_join_node.other_join_conjuncts.empty() &&
                          (tnode.hash_join_node.join_op == TJoinOp::LEFT_ANTI_JOIN ||
                           tnode.hash_join_node.join_op == TJoinOp::LEFT_SEMI_JOIN ||
                           tnode.hash_join_node.join_op == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN));

        Block empty_block;

        if (join_params.is_broadcast_join) {
            st = sink_operator->sink(shared_runtime_state.get(), &empty_block, false);
            ASSERT_FALSE(st.ok());
        }

        if (join_params.expected_eos_buckets || join_params.expect_short_circuit) {
            auto* state = _helper.runtime_state.get();
            DataSinkOperatorXBase& sink = *sink_operator;
            const auto rows =
                    std::max<size_t>(1, sink_local_state->_build_side_mutable_block.rows()) +
                    final_block.rows();
            auto expected = sink.get_reserve_mem_size(state, false, &final_block);
            if (join_params.join_op_type == TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN &&
                !join_params.is_mark_join) {
                expected += rows * sizeof(UInt8); // Build NULL map, even on short circuit.
            }
            if (join_params.expected_eos_buckets) {
                expected += (*join_params.expected_eos_buckets + 2) * sizeof(uint32_t);
                expected += rows * 2 * sizeof(uint32_t); // next and bucket_nums
                if (key_types.front() == TPrimitiveType::STRING) {
                    expected += rows * sizeof(UInt128);
                }
            }
            EXPECT_EQ(sink.get_reserve_mem_size(state, true, &final_block), expected);
            // The same EOS block is retried if admission pauses the task.
            EXPECT_EQ(sink.get_reserve_mem_size(state, true, &final_block), expected);
        }
        st = sink_operator->sink(_helper.runtime_state.get(), &final_block, true);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        auto& method =
                sink_local_state->_shared_state->hash_table_variant_vector.front()->method_variant;
        if (join_params.expect_packed_string32) {
            EXPECT_TRUE(std::holds_alternative<PackedStringJoinContext<UInt32>>(method));
        }
        if (join_params.expect_short_circuit) {
            EXPECT_TRUE(sink_local_state->_shared_state->short_circuit_for_probe);
            if (key_types.front() == TPrimitiveType::STRING) {
                EXPECT_TRUE(std::holds_alternative<MethodOneString>(method));
            } else {
                ASSERT_EQ(key_types.front(), TPrimitiveType::INT);
                EXPECT_TRUE(std::holds_alternative<PrimaryTypeHashTableContext<UInt32>>(method));
            }
        }
        if (join_params.expected_direct_mapping_range) {
            std::visit(
                    [&](auto& ctx) {
                        if constexpr (std::is_same_v<std::decay_t<decltype(ctx)>, std::monostate>) {
                            FAIL() << "Expected a built hash table";
                        } else {
                            const auto range = *join_params.expected_direct_mapping_range;
                            EXPECT_EQ(ctx.direct_mapping_range(), range);
                            const auto& table = *ctx.hash_table;
                            const auto buckets =
                                    range == 0 ? hash_join_table_calc_bucket_size(table.size())
                                               : range;
                            EXPECT_EQ(table.get_first().size(), buckets + 2);
                        }
                    },
                    method);
        }

        st = sink_operator->close(_helper.runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        if (join_params.is_broadcast_join) {
            st = sink_operator->sink(shared_runtime_state.get(), &empty_block, true);
            ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

            st = sink_operator->close(shared_runtime_state.get(), st);
            ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();
        }

        auto source_operator =
                std::dynamic_pointer_cast<MockSourceOperator>(probe_operator->child());
        ASSERT_TRUE(source_operator);

        bool eos = false;
        Block tmp_output_block;
        MutableBlock output_block_mutable;
        for (auto& probe_block : probe_blocks) {
            source_operator->set_block(std::move(probe_block));
            st = probe_operator->get_block_after_projects(_helper.runtime_state.get(),
                                                          &tmp_output_block, &eos);
            ASSERT_TRUE(st.ok()) << "get_block failed: " << st.to_string();

            if (tmp_output_block.empty()) {
                continue;
            }

            st = output_block_mutable.merge(std::move(tmp_output_block));
            tmp_output_block.clear();
            ASSERT_TRUE(st.ok()) << "merge failed: " << st.to_string();
        }

        if (eos) {
            return;
        }

        source_operator->set_eos();

        st = probe_operator->get_block(_helper.runtime_state.get(), &tmp_output_block, &eos);
        ASSERT_TRUE(st.ok()) << "get_block failed: " << st.to_string();
        ASSERT_TRUE(eos);

        if (!tmp_output_block.empty()) {
            st = output_block_mutable.merge(std::move(tmp_output_block));
            ASSERT_TRUE(st.ok()) << "merge failed: " << st.to_string();
        }

        output_block = output_block_mutable.to_block();
    }

protected:
    HashJoinTestHelper _helper;
};

TEST_F(HashJoinProbeOperatorTest, InnerJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::INNER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false},
             {false, true}, build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 2);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4)});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d")});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4)});
    check_column_values(
            *sorted_block.get_by_position(3).column,
            {Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d")});
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingIgnoresHiddenBuildKey) {
    // Counting the zero under NULL would force a fallback to an ordinary hash table.
    std::vector<Block> build = {ColumnHelper::create_nullable_block<DataTypeInt32>(
            {100000000, 0, 100000005}, {0, 1, 0})};
    std::vector<Block> probe = {ColumnHelper::create_nullable_block<DataTypeInt32>(
            {100000005, 0, 100000000}, {0, 0, 1})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_direct_mapping_range = 7}, {TPrimitiveType::INT},
                                     {true}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(0).column, 0, 100000005);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingKeepsNullSafeMatch) {
    // The hidden zero would enlarge the range from 3 to 8,000,003. NULL still matches NULL.
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({8000000, 8000001, 0}, {0, 0, 1})};
    std::vector<Block> probe = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({0, 8000001}, {0, 1})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.null_safe_equal = true, .expected_direct_mapping_range = 3},
                                     {TPrimitiveType::INT}, {true}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_values(*output.get_by_position(1).column, {Field()});
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingRejectsSparseRange) {
    // Ignoring the hidden zero puts the span below the absolute cap, but only two keys are real.
    std::vector<Block> build = {ColumnHelper::create_nullable_block<DataTypeInt32>(
            {100000000, 108000000, 0}, {0, 0, 1})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({108000000, 0})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_direct_mapping_range = 0}, {TPrimitiveType::INT},
                                     {false}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, 108000000);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingKeepsAllNullBuildCompact) {
    // NULL must match once in a semi join; neither real zero nor the masked value can match.
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({0, 42, 0, 0}, {1, 1, 1, 1})};
    std::vector<Block> probe = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({42, 0, 0}, {0, 0, 1})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.join_op_type = TJoinOp::LEFT_SEMI_JOIN,
                                      .null_safe_equal = true,
                                      .expected_direct_mapping_range = 2},
                                     {TPrimitiveType::INT}, {true}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_values(*output.get_by_position(0).column, {Field()});
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingIncludesRealZero) {
    // Two build rows get eight ordinary buckets. A direct range of exactly eight still fits.
    std::vector<Block> build = {ColumnHelper::create_nullable_block<DataTypeInt32>({0, 6}, {0, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({0, 1})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_direct_mapping_range = 8}, {TPrimitiveType::INT},
                                     {false}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, 0);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingBudgetLimits) {
    EXPECT_EQ(hash_join_direct_bucket_limit(8), 8);
    EXPECT_EQ(hash_join_direct_bucket_limit(16), 18);
    EXPECT_EQ(hash_join_direct_bucket_limit(1U << 20), (1U << 20) * 5 / 4 - 2);
    EXPECT_EQ(hash_join_direct_bucket_limit(1U << 21), (1U << 21) + (1U << 18));
    EXPECT_EQ(hash_join_direct_bucket_limit(1U << 23), 1U << 23);
    EXPECT_EQ(hash_join_direct_bucket_limit(1U << 31), 1U << 23);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingCountsBothSentinelsForSmallTables) {
    std::vector<Block> build = {ColumnHelper::create_block<DataTypeInt32>({0, 7})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({7, 1})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_direct_mapping_range = 0}, {TPrimitiveType::INT},
                                     {false}, {false}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, 7);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingKeepsRepeatedRightSemiProbes) {
    // A 2,049-slot direct range used to miss the 2,048-bucket budget by one.
    std::vector<int32_t> keys(1000, 10);
    keys.back() = 2057;
    std::vector<Block> build = {ColumnHelper::create_block<DataTypeInt32>(keys)};
    std::vector<Block> probe = {
            ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t>(1000, 10))};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test(
            {.join_op_type = TJoinOp::RIGHT_SEMI_JOIN, .expected_direct_mapping_range = 2049},
            {TPrimitiveType::INT}, {false}, {false}, build, probe, output));
    ASSERT_EQ(output.rows(), 999);
    check_column_value<Int32>(*output.get_by_position(0).column, 998, 10);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingKeepsOutOfRangeLeftOuterProbes) {
    // 3073 hashes to the same ordinary bucket as 10, but is outside [10, 2057].
    std::vector<int32_t> keys(1000, 10);
    keys.back() = 2057;
    std::vector<Block> build = {ColumnHelper::create_block<DataTypeInt32>(keys)};
    std::vector<Block> probe = {
            ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t>(1000, 3073))};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test(
            {.join_op_type = TJoinOp::LEFT_OUTER_JOIN, .expected_direct_mapping_range = 2049},
            {TPrimitiveType::INT}, {false}, {false}, build, probe, output));
    ASSERT_EQ(output.rows(), 1000);
    EXPECT_TRUE(output.get_by_position(1).column->is_null_at(999));
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingReservesCompactBroadcastDirectory) {
    // 7,168 rows including the mock row are on an ordinary bucket-growth boundary.
    std::vector<Block> build = {
            ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t>(7167, 10))};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({12})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.is_broadcast_join = true,
                                      .expected_direct_mapping_range = 2,
                                      .expected_eos_buckets = 2},
                                     {TPrimitiveType::INT}, {false}, {false}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingFirstBlockAtEos) {
    // The incoming block has no mock row. Keep its first value and skip the hidden zero.
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({100, 0, 103}, {0, 1, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({100})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_direct_mapping_range = 5,
                                      .expected_eos_buckets = 5,
                                      .last_block_at_eos = true},
                                     {TPrimitiveType::INT}, {false}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, 100);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingIncludesFinalBlockAtMargin) {
    // H=16: the direct range plus the two sentinel heads can use 20 entries.
    std::vector<Block> build = {ColumnHelper::create_block<DataTypeInt32>({10, 10, 10, 10, 10, 10}),
                                ColumnHelper::create_block<DataTypeInt32>({26})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({26})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_direct_mapping_range = 18,
                                      .expected_eos_buckets = 18,
                                      .last_block_at_eos = true},
                                     {TPrimitiveType::INT}, {false}, {false}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, 26);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingRejectsFinalBlockAboveMargin) {
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({10, 10, 10, 10, 10},
                                                               {0, 0, 0, 0, 0}),
            ColumnHelper::create_nullable_block<DataTypeInt32>({0, 27}, {1, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({27})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_direct_mapping_range = 0,
                                      .expected_eos_buckets = 16,
                                      .last_block_at_eos = true},
                                     {TPrimitiveType::INT}, {false}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, 27);
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingAllowsOneMiBExtra) {
    // H = 2^21. The absolute limit binds before the 25% margin.
    constexpr uint32_t range = (1U << 21) + (1U << 18);
    std::vector<int32_t> keys(1U << 20, 0);
    keys.back() = range - 2;
    std::vector<Block> build = {ColumnHelper::create_block<DataTypeInt32>(keys)};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({keys.back()})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(
            run_test({.expected_direct_mapping_range = range, .expected_eos_buckets = range},
                     {TPrimitiveType::INT}, {false}, {false}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, keys.back());
}

TEST_F(HashJoinProbeOperatorTest, DirectMappingRejectsOneHeadBeyondOneMiB) {
    std::vector<int32_t> keys(1U << 20, 0);
    keys.back() = (1U << 21) + (1U << 18) - 1;
    std::vector<Block> build = {ColumnHelper::create_block<DataTypeInt32>(keys)};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({keys.back()})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(
            run_test({.expected_direct_mapping_range = 0, .expected_eos_buckets = 1U << 21},
                     {TPrimitiveType::INT}, {false}, {false}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int32>(*output.get_by_position(1).column, 0, keys.back());
}

TEST_F(HashJoinProbeOperatorTest, PackedStringReservesKeysOnFirstBlockAtEos) {
    const std::string key = "0123456789abcdef";
    std::vector<Block> build = {
            ColumnHelper::create_block<DataTypeString>(std::vector<std::string>(128, key))};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeString>({key})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expected_eos_buckets = 256, .last_block_at_eos = true},
                                     {TPrimitiveType::STRING}, {false}, {false}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 128);
    check_column_value(*output.get_by_position(1).column, 0, key);
}

TEST_F(HashJoinProbeOperatorTest, PackedStringIgnoresHiddenLongKeys) {
    // The hidden keys would widen the packed key to UInt64 or disable packing altogether.
    std::vector<Block> build = {ColumnHelper::create_nullable_block<DataTypeString>(
            {"CN", "12345678", "abcdefghijklmnopq", "US"}, {0, 1, 1, 0})};
    std::vector<Block> probe = {ColumnHelper::create_nullable_block<DataTypeString>(
            {"US", "12345678", "CN"}, {0, 0, 1})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.expect_packed_string32 = true}, {TPrimitiveType::STRING},
                                     {true}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 1);
    check_column_values(*output.get_by_position(1).column,
                        {Field::create_field<TYPE_STRING>("US")});
}

TEST_F(HashJoinProbeOperatorTest, PackedStringIgnoresHiddenTrailingZero) {
    // A real trailing zero precludes packing. A masked one must not affect empty-string or NULL matches.
    const std::string trailing_zero("a\0", 2);
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeString>({"", trailing_zero}, {0, 1})};
    std::vector<Block> probe = {ColumnHelper::create_nullable_block<DataTypeString>(
            {"", trailing_zero, ""}, {0, 0, 1})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.null_safe_equal = true, .expect_packed_string32 = true},
                                     {TPrimitiveType::STRING}, {true}, {true}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 2);
    check_column_values(*output.get_by_position(1).column,
                        {Field::create_field<TYPE_STRING>(""), Field()});
}

TEST_F(HashJoinProbeOperatorTest, InnerJoinEmptyBuildSide) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>({}, {}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::INNER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false},
             {false, true}, build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, InnerJoinEmptyProbeSide) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));
    auto probe_block = ColumnHelper::create_nullable_block<DataTypeInt32>({}, {});
    probe_block.insert(ColumnHelper::create_column_with_name<DataTypeString>({}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::INNER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false},
             {false, true}, build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, InnerJoinOtherConjuncts) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {0, 0, 0, 0, 1}));
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {51, 52, 59, 52, 200}, {0, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 0, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));
    probe_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {101, 100, 102, 99, 200}, {0, 0, 0, 0, 1}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({.join_op_type = TJoinOp::INNER_JOIN, .has_other_join_conjuncts = true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 2);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(3)});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("c")});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field::create_field<TYPE_INT>(101), Field::create_field<TYPE_INT>(102)});
    check_column_values(*sorted_block.get_by_position(3).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(3)});
    check_column_values(
            *sorted_block.get_by_position(4).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("c")});
    check_column_values(*sorted_block.get_by_position(5).column,
                        {Field::create_field<TYPE_INT>(51), Field::create_field<TYPE_INT>(59)});
}

TEST_F(HashJoinProbeOperatorTest, InnerJoinNullSafeEqual) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 0});
    probe_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {0, 0, 0, 0, 1}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({.join_op_type = TJoinOp::INNER_JOIN, .null_safe_equal = true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, true}, {false, true},
             build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 3);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4),
                         Field::create_field<TYPE_INT>(5)});
    check_column_values(*sorted_block.get_by_position(1).column,
                        {Field::create_field<TYPE_STRING>("c"),
                         Field::create_field<TYPE_STRING>("d"), Field()});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4),
                         Field::create_field<TYPE_INT>(5)});
    check_column_values(*sorted_block.get_by_position(3).column,
                        {Field::create_field<TYPE_STRING>("c"),
                         Field::create_field<TYPE_STRING>("d"), Field()});
}

TEST_F(HashJoinProbeOperatorTest, CheckSlot) {
    auto tnode = _helper.create_test_plan_node(TJoinOp::INNER_JOIN,
                                               {TPrimitiveType::INT, TPrimitiveType::STRING},
                                               {true, false}, {false, true}, false);

    auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
    ASSERT_TRUE(probe_operator);
    ASSERT_TRUE(sink_operator);

    auto desc_tbl = _helper.runtime_state->desc_tbl();
    if (desc_tbl._slot_desc_map[4]->type()->is_nullable()) {
        desc_tbl._slot_desc_map[4]->_type = remove_nullable(desc_tbl._slot_desc_map[4]->_type);
    } else {
        desc_tbl._slot_desc_map[4]->_type = make_nullable(desc_tbl._slot_desc_map[4]->_type);
    }
    _helper.runtime_state->set_desc_tbl(&desc_tbl);

    auto st = probe_operator->init(tnode, _helper.runtime_state.get());
    ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

    st = probe_operator->prepare(_helper.runtime_state.get());
    ASSERT_FALSE(st.ok());
}

TEST_F(HashJoinProbeOperatorTest, InnerJoinBroadcast) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({.join_op_type = TJoinOp::INNER_JOIN, .is_broadcast_join = true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 2);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4)});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d")});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4)});
    check_column_values(
            *sorted_block.get_by_position(3).column,
            {Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d")});
}

TEST_F(HashJoinProbeOperatorTest, FullOuterJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::FULL_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(output_block.rows(), 8);

    check_column_values(
            *sorted_block.get_by_position(0).column,
            {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(3),
             Field::create_field<TYPE_INT>(4), Field(), Field(), Field(), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("d"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e"), Field(), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(2).column,
            {Field(), Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4), Field(),
             Field(), Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2),
             Field::create_field<TYPE_INT>(5)});
    check_column_values(
            *sorted_block.get_by_position(3).column,
            {Field(), Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d"),
             Field(), Field(), Field(), Field::create_field<TYPE_STRING>("b"), Field()});
}

TEST_F(HashJoinProbeOperatorTest, FullOuterJoinEmptyBuildSide) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>({}, {}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::FULL_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(output_block.rows(), 5);
}

TEST_F(HashJoinProbeOperatorTest, FullOuterJoinEmptyProbeSide) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block = ColumnHelper::create_nullable_block<DataTypeInt32>({}, {});
    probe_block.insert(ColumnHelper::create_column_with_name<DataTypeString>({}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::FULL_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(output_block.rows(), 5);
}

TEST_F(HashJoinProbeOperatorTest, LeftOuterJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 5);
}

TEST_F(HashJoinProbeOperatorTest, LeftOuterJoin2) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block = ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5, 2, 3},
                                                                          {0, 1, 0, 0, 1, 0, 0});
    probe_block.insert(ColumnHelper::create_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e", "b", "c"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 7);

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2),
                         Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(3),
                         Field::create_field<TYPE_INT>(4), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("d"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e")});
    check_column_values(
            *sorted_block.get_by_position(2).column,
            {Field(), Field::create_field<TYPE_INT>(2), Field::create_field<TYPE_INT>(3),
             Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(3).column,
            {Field(), Field::create_field<TYPE_STRING>("b"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d"), Field(),
             Field()});
}

TEST_F(HashJoinProbeOperatorTest, RightOuterJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::RIGHT_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 5);

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4),
                         Field(), Field(), Field()});
    check_column_values(*sorted_block.get_by_position(1).column,
                        {Field::create_field<TYPE_STRING>("c"),
                         Field::create_field<TYPE_STRING>("d"), Field(), Field(), Field()});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4),
                         Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2),
                         Field::create_field<TYPE_INT>(5)});
    check_column_values(
            *sorted_block.get_by_position(3).column,
            {Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d"), Field(),
             Field::create_field<TYPE_STRING>("b"), Field()});
}

TEST_F(HashJoinProbeOperatorTest, RightOuterJoinEmptyBuildSide) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>({}, {}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::RIGHT_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, RightOuterJoin2) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block = ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5, 2, 3},
                                                                          {0, 1, 0, 0, 1, 0, 0});
    probe_block.insert(ColumnHelper::create_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e", "b", "c"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::RIGHT_OUTER_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 6);

    check_column_values(
            *sorted_block.get_by_position(0).column,
            {Field::create_field<TYPE_INT>(2), Field::create_field<TYPE_INT>(3),
             Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("b"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d"), Field(),
             Field()});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field::create_field<TYPE_INT>(2), Field::create_field<TYPE_INT>(3),
                         Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4),
                         Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(5)});
    check_column_values(
            *sorted_block.get_by_position(3).column,
            {Field::create_field<TYPE_STRING>("b"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d"), Field(),
             Field()});
}

TEST_F(HashJoinProbeOperatorTest, LeftAntiJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_ANTI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 3);

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e")});
}

TEST_F(HashJoinProbeOperatorTest, LeftSemiJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_SEMI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 2);
    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4)});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d")});
}

TEST_F(HashJoinProbeOperatorTest, LeftSemiJoinEmptyBuildSide) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>({}, {}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_SEMI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, RightAntiJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::RIGHT_ANTI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 3);

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2),
                         Field::create_field<TYPE_INT>(5)});
    check_column_values(*sorted_block.get_by_position(1).column,
                        {Field(), Field::create_field<TYPE_STRING>("b"), Field()});
}

TEST_F(HashJoinProbeOperatorTest, RightSemiJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::RIGHT_SEMI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 2);

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4)});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d")});
}

TEST_F(HashJoinProbeOperatorTest, RightSemiJoinMarkJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({.join_op_type = TJoinOp::RIGHT_SEMI_JOIN,
              .is_mark_join = true,
              .mark_join_conjuncts_size = 1},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 5);

    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2),
                         Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4),
                         Field::create_field<TYPE_INT>(5)});
    check_column_values(
            *sorted_block.get_by_position(3).column,
            {Field(), Field::create_field<TYPE_STRING>("b"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("d"), Field()});
    check_column_values(
            *sorted_block.get_by_position(4).column,
            {Field::create_field<TYPE_BOOLEAN>(0), Field(), Field::create_field<TYPE_BOOLEAN>(1),
             Field::create_field<TYPE_BOOLEAN>(1), Field::create_field<TYPE_BOOLEAN>(0)});
}

TEST_F(HashJoinProbeOperatorTest, NotInSkipsPackedStringSelection) {
    // The first real row is NULL, even though its nested value is too long to pack.
    std::vector<Block> build = {ColumnHelper::create_nullable_block<DataTypeString>(
            {"abcdefghijklmnopq", "CN", "US"}, {1, 0, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeString>({"CN", "UK"})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN,
                                      .is_broadcast_join = true,
                                      .expect_short_circuit = true},
                                     {TPrimitiveType::STRING}, {false}, {true}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, NotInSkipsDirectMappingSelection) {
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({0, 10, 11}, {1, 0, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({10, 12})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test(
            {.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN, .expect_short_circuit = true},
            {TPrimitiveType::INT}, {false}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, NotInReservesCompactNullableBroadcastDirectory) {
    // Only the mock row is NULL. The real TINYINT keys need four heads, not 20,480.
    std::vector<Block> build = {ColumnHelper::create_nullable_block<DataTypeInt8>(
            std::vector<Int8>(7167, 10), std::vector<UInt8>(7167, 0))};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt8>({10, 20})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN,
                                      .is_broadcast_join = true,
                                      .expected_direct_mapping_range = 2,
                                      .expected_eos_buckets = 2},
                                     {TPrimitiveType::TINYINT}, {false}, {true}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 1);
    check_column_value<Int8>(*output.get_by_position(0).column, 0, 20);
}

TEST_F(HashJoinProbeOperatorTest, NotInSkipsReservationForNullAtStartOfEosBlock) {
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeInt32>({10}, {0}),
            ColumnHelper::create_nullable_block<DataTypeInt32>({0, 11}, {1, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeInt32>({12})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN,
                                      .expect_short_circuit = true,
                                      .last_block_at_eos = true},
                                     {TPrimitiveType::INT}, {false}, {true}, build, probe, output));
    ASSERT_EQ(output.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, NotInMarkKeepsPackedStrings) {
    std::vector<Block> build = {ColumnHelper::create_nullable_block<DataTypeString>(
            {"abcdefghijklmnopq", "CN", "US"}, {1, 0, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeString>({"CN", "UK"})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN,
                                      .is_mark_join = true,
                                      .expect_packed_string32 = true,
                                      .expected_eos_buckets = 8},
                                     {TPrimitiveType::STRING}, {false}, {true}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 2);
    auto sorted = sort_block_by_columns(output, {0});
    check_column_values(*sorted.get_by_position(1).column,
                        {Field::create_field<TYPE_BOOLEAN>(0), Field()});
}

TEST_F(HashJoinProbeOperatorTest, NotInWithoutNullKeepsPackedStrings) {
    std::vector<Block> build = {
            ColumnHelper::create_nullable_block<DataTypeString>({"CN", "US"}, {0, 0})};
    std::vector<Block> probe = {ColumnHelper::create_block<DataTypeString>({"CN", "UK"})};
    Block output;
    ASSERT_NO_FATAL_FAILURE(run_test({.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN,
                                      .expect_packed_string32 = true,
                                      .expected_eos_buckets = 8},
                                     {TPrimitiveType::STRING}, {false}, {true}, build, probe,
                                     output));
    ASSERT_EQ(output.rows(), 1);
    check_column_values(*output.get_by_position(0).column,
                        {Field::create_field<TYPE_STRING>("UK")});
}

TEST_F(HashJoinProbeOperatorTest, NullAwareLeftAntiJoin) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"f", "g", "h", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, NullAwareLeftAntiJoinEmptyBuildSide) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>({}, {}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 5);
}

TEST_F(HashJoinProbeOperatorTest, NullAwareLeftAntiJoinOtherConjuncts) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {51, 52, 59, 52, 200}, {0, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));
    probe_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {101, 100, 102, 99, 200}, {0, 0, 0, 0, 1}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN, .has_other_join_conjuncts = true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, NullAwareLeftAntiJoin2) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {0, 0, 0, 0, 0}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({2, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 1);
    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(2)});
    check_column_values(*sorted_block.get_by_position(1).column,
                        {Field::create_field<TYPE_STRING>("a")});
}

TEST_F(HashJoinProbeOperatorTest, NullAwareLeftAntiJoinOtherConjuncts2) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {0, 0, 0, 0, 1}));
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {51, 52, 59, 52, 200}, {0, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({2, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));
    probe_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {101, 100, 102, 99, 200}, {0, 0, 0, 0, 1}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({.join_op_type = TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN, .has_other_join_conjuncts = true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 0);
}

TEST_F(HashJoinProbeOperatorTest, LeftAntiJoin2) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {0, 0, 0, 0, 0}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({2, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_ANTI_JOIN}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    auto sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    ASSERT_EQ(sorted_block.rows(), 3);
    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(2), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e")});
}

TEST_F(HashJoinProbeOperatorTest, NullAwareLeftAntiJoinMark) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN, true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 5);

    Block sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;
    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(3),
                         Field::create_field<TYPE_INT>(4), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("d"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e")});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field(), Field::create_field<TYPE_BOOLEAN>(0),
                         Field::create_field<TYPE_BOOLEAN>(0), Field(), Field()});
}

TEST_F(HashJoinProbeOperatorTest, NullAwareLeftSemiJoinMark) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::NULL_AWARE_LEFT_SEMI_JOIN, true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 5);

    Block sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data() << std::endl;

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(3),
                         Field::create_field<TYPE_INT>(4), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("d"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e")});
    check_column_values(*sorted_block.get_by_position(2).column,
                        {Field(), Field::create_field<TYPE_BOOLEAN>(1),
                         Field::create_field<TYPE_BOOLEAN>(1), Field(), Field()});
}

TEST_F(HashJoinProbeOperatorTest, LeftSemiJoinMark) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_SEMI_JOIN, true, 1}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 5);

    Block sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data(0, 100, true) << std::endl;

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(3),
                         Field::create_field<TYPE_INT>(4), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("d"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e")});
    check_column_values(
            *sorted_block.get_by_position(2).column,
            {Field::create_field<TYPE_BOOLEAN>(0), Field::create_field<TYPE_BOOLEAN>(1),
             Field::create_field<TYPE_BOOLEAN>(1), Field(), Field::create_field<TYPE_BOOLEAN>(0)});
}

TEST_F(HashJoinProbeOperatorTest, LeftAntiJoinMark) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {1, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 1, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({TJoinOp::LEFT_ANTI_JOIN, true, 1}, {TPrimitiveType::INT, TPrimitiveType::STRING},
             {true, false}, {false, true}, build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 5);

    Block sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data(0, 100, true) << std::endl;

    check_column_values(*sorted_block.get_by_position(0).column,
                        {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(3),
                         Field::create_field<TYPE_INT>(4), Field(), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("c"),
             Field::create_field<TYPE_STRING>("d"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("e")});
    check_column_values(
            *sorted_block.get_by_position(2).column,
            {Field::create_field<TYPE_BOOLEAN>(1), Field::create_field<TYPE_BOOLEAN>(0),
             Field::create_field<TYPE_BOOLEAN>(0), Field(), Field::create_field<TYPE_BOOLEAN>(1)});
}

TEST_F(HashJoinProbeOperatorTest, LeftAntiJoinMarkOtherConjuncts) {
    auto sink_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeString>(
            {"a", "b", "c", "d", "e"}, {0, 0, 0, 0, 1}));
    sink_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {51, 52, 59, 52, 200}, {0, 0, 0, 0, 1}));

    auto probe_block =
            ColumnHelper::create_nullable_block<DataTypeInt32>({1, 2, 3, 4, 5}, {0, 0, 0, 0, 1});
    probe_block.insert(
            ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c", "d", "e"}));
    probe_block.insert(ColumnHelper::create_nullable_column_with_name<DataTypeInt32>(
            {101, 100, 102, 99, 200}, {0, 0, 0, 0, 1}));

    Block output_block;
    std::vector<Block> build_blocks = {sink_block};
    std::vector<Block> probe_blocks = {probe_block};
    run_test({.join_op_type = TJoinOp::LEFT_ANTI_JOIN,
              .is_mark_join = true,
              .mark_join_conjuncts_size = 1,
              .has_other_join_conjuncts = true},
             {TPrimitiveType::INT, TPrimitiveType::STRING}, {true, false}, {false, true},
             build_blocks, probe_blocks, output_block);

    ASSERT_EQ(output_block.rows(), 5);

    Block sorted_block = sort_block_by_columns(output_block);
    std::cout << "Output block: " << sorted_block.dump_data(0, 100, true) << std::endl;

    check_column_values(
            *sorted_block.get_by_position(0).column,
            {Field::create_field<TYPE_INT>(1), Field::create_field<TYPE_INT>(2),
             Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4), Field()});
    check_column_values(
            *sorted_block.get_by_position(1).column,
            {Field::create_field<TYPE_STRING>("a"), Field::create_field<TYPE_STRING>("b"),
             Field::create_field<TYPE_STRING>("c"), Field::create_field<TYPE_STRING>("d"),
             Field::create_field<TYPE_STRING>("e")});
    check_column_values(
            *sorted_block.get_by_position(2).column,
            {Field::create_field<TYPE_INT>(101), Field::create_field<TYPE_INT>(100),
             Field::create_field<TYPE_INT>(102), Field::create_field<TYPE_INT>(99), Field()});
    check_column_values(*sorted_block.get_by_position(3).column,
                        {Field::create_field<TYPE_BOOLEAN>(0), Field::create_field<TYPE_BOOLEAN>(1),
                         Field::create_field<TYPE_BOOLEAN>(0), Field::create_field<TYPE_BOOLEAN>(1),
                         Field::create_field<TYPE_BOOLEAN>(1)});
}

} // namespace doris
