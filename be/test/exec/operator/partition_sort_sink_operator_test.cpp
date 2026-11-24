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

#include "exec/operator/partition_sort_sink_operator.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <thread>

#include "core/block/block.h"
#include "exec/operator/operator_helper.h"
#include "exec/operator/partition_sort_source_operator.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"
namespace doris {

class PartitionSortOperatorMockOperator : public OperatorXBase {
public:
    Status get_block_after_projects(RuntimeState* state, Block* block, bool* eos) override {
        return Status::OK();
    }

    Status get_block_impl(RuntimeState* state, Block* block, bool* eos) override {
        return Status::OK();
    }
    Status setup_local_state(RuntimeState* state, LocalStateInfo& info) override {
        return Status::OK();
    }

    void set_mock_row_desc(std::unique_ptr<MockRowDescriptor> row_desc) {
        _mock_row_desc = std::move(row_desc);
        _row_descriptor = *_mock_row_desc;
    }

private:
    std::unique_ptr<MockRowDescriptor> _mock_row_desc;
};

struct PartitionSortOperatorTest : public ::testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        state->_batch_size = 10;
        _child_op = std::make_unique<PartitionSortOperatorMockOperator>();
    }

    RuntimeProfile profile {"test"};
    std::unique_ptr<PartitionSortSinkOperatorX> sink;
    std::unique_ptr<PartitionSortSourceOperatorX> source;

    std::unique_ptr<PartitionSortSinkLocalState> sink_local_state_uptr;

    PartitionSortSinkLocalState* sink_local_state;

    std::unique_ptr<PartitionSortSourceLocalState> source_local_state_uptr;
    PartitionSortSourceLocalState* source_local_state;

    std::shared_ptr<MockRuntimeState> state;

    std::shared_ptr<PartitionSortOperatorMockOperator> _child_op;

    ObjectPool pool;

    std::shared_ptr<BasicSharedState> shared_state;

    bool is_ready(const std::vector<Dependency*>& deps) {
        for (auto* dep : deps) {
            if (!dep->ready()) {
                return false;
            }
        }
        return true;
    }

    void test_for_sink_and_source(int partition_exprs_num = 1, bool has_global_limit = false,
                                  int partition_inner_limit = 0) {
        SetUp();
        sink = std::make_unique<PartitionSortSinkOperatorX>(
                &pool, -1, partition_exprs_num, has_global_limit, partition_inner_limit);
        sink->_is_asc_order = {true};
        sink->_nulls_first = {false};

        sink->_ordering_expr_ctxs =
                MockSlotRef::create_mock_contexts(std::make_shared<DataTypeInt64>());

        if (partition_exprs_num > 0) {
            sink->_partition_expr_ctxs =
                    MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
        }
        _child_op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt64>()}, &pool));

        EXPECT_TRUE(sink->set_child(_child_op));

        source = std::make_unique<PartitionSortSourceOperatorX>();

        shared_state = sink->create_shared_state();
        {
            sink_local_state_uptr =
                    PartitionSortSinkLocalState ::create_unique(sink.get(), state.get());
            sink_local_state = sink_local_state_uptr.get();
            LocalSinkStateInfo info {.task_idx = 0,
                                     .parent_profile = &profile,
                                     .sender_id = 0,
                                     .shared_state = shared_state.get(),
                                     .shared_state_map = {},
                                     .tsink = TDataSink {}};
            EXPECT_TRUE(sink_local_state_uptr->init(state.get(), info).ok());
            state->emplace_sink_local_state(0, std::move(sink_local_state_uptr));
        }

        {
            source_local_state_uptr =
                    PartitionSortSourceLocalState::create_unique(state.get(), source.get());
            source_local_state = source_local_state_uptr.get();
            LocalStateInfo info {.parent_profile = &profile,
                                 .scan_ranges = {},
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = {},
                                 .task_idx = 0};

            EXPECT_TRUE(source_local_state_uptr->init(state.get(), info).ok());
            state->resize_op_id_to_local_state(-100);
            state->emplace_local_state(source->operator_id(), std::move(source_local_state_uptr));
        }

        { EXPECT_TRUE(sink_local_state->open(state.get()).ok()); }
        { EXPECT_TRUE(source_local_state->open(state.get()).ok()); }
    }

    void test_partition_sort(int partition_exprs_num, int topn_num) {
        std::vector<int64_t> data_val1;
        for (int j = 0; j < 5; j++) {
            for (int i = 0; i < 5; i++) {
                data_val1.push_back(i + 666);
            }
        }

        std::vector<int64_t> data_val2;
        for (int i = 0; i < 6; i++) {
            data_val2.push_back(i + 666);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>(data_val1);
        EXPECT_TRUE(sink->sink(state.get(), &block, false));
        Block block2 = ColumnHelper::create_block<DataTypeInt64>(data_val2);
        EXPECT_TRUE(sink->sink(state.get(), &block2, true));
        bool eos = false;
        Block output_block;
        EXPECT_TRUE(source->get_block(state.get(), &output_block, &eos).ok());

        if (partition_exprs_num == 0) {
            std::vector<int64_t> expect_vals;
            for (int i = 0; i < topn_num; i++) {
                expect_vals.push_back(data_val1[0]);
            }
            Block result_block = ColumnHelper::create_block<DataTypeInt64>(expect_vals);
            EXPECT_TRUE(ColumnHelper::block_equal(result_block, output_block));
            EXPECT_EQ(output_block.rows(), topn_num);
        } else {
            EXPECT_EQ(output_block.rows(), topn_num);
        }
        std::cout << "source get block: \n" << output_block.dump_data() << std::endl;
    }

    void test_thread_mutex() {
        const std::vector<int64_t> input {1, 2, 3, 4};
        const auto dependencies = source_local_state->dependencies();
        CountDownLatch source_waiting(1);
        std::atomic<bool> sink_finished {false};
        std::jthread source_thread([&] {
            EXPECT_FALSE(is_ready(dependencies));
            source_waiting.count_down();
            std::vector<int64_t> rows;
            bool eos = false;
            // Each partition can return a data block and an empty block marking its end.
            for (size_t i = 0; i < 2 * input.size() && !eos; ++i) {
                while (!is_ready(dependencies) && !sink_finished.load()) {
                    std::this_thread::yield();
                }
                ASSERT_TRUE(is_ready(dependencies)) << "source still blocked after the sink ended";
                Block block;
                auto status = source->get_block(state.get(), &block, &eos);
                ASSERT_TRUE(status.ok()) << status;
                for (size_t row = 0; row < block.rows(); ++row) {
                    rows.push_back(block.get_by_position(0).column->get_int(row));
                }
            }
            EXPECT_TRUE(eos);
            std::ranges::sort(rows);
            EXPECT_EQ(input, rows);
        });

        // Allow the source to observe each dependency transition during sink(), including
        // readiness before the last partition is prepared. Wake it on any sink exit.
        auto status = [&] {
            Defer mark_finished {[&] { sink_finished.store(true); }};
            source_waiting.wait();
            Block block = ColumnHelper::create_block<DataTypeInt64>(input);
            return sink->sink(state.get(), &block, true);
        }();
        source_thread.join();
        ASSERT_TRUE(status.ok()) << status;
    }
};

TEST_F(PartitionSortOperatorTest, test) {
    for (int i = 0; i < 100; i++) {
        // One result per partition lets the reader check the data published at readiness.
        test_for_sink_and_source(1, false, 1);
        ASSERT_NO_FATAL_FAILURE(test_thread_mutex());
    }
}

TEST_F(PartitionSortOperatorTest, test_no_partition) {
    int partition_exprs_num = 0;
    int topn_num = 3;
    test_for_sink_and_source(partition_exprs_num, true, 3);
    test_partition_sort(partition_exprs_num, topn_num);
}

TEST_F(PartitionSortOperatorTest, test_one_partition) {
    int partition_exprs_num = 1;
    int topn_num = 3;
    test_for_sink_and_source(partition_exprs_num, true, 3);
    test_partition_sort(partition_exprs_num, topn_num);
}

TEST_F(PartitionSortOperatorTest, TestWithoutKey) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>()};
    std::unique_ptr<PartitionedHashMapVariants> _variants =
            std::make_unique<PartitionedHashMapVariants>();
    _variants->init(types, HashKeyType::without_key);
    ASSERT_TRUE(std::holds_alternative<std::monostate>(_variants->method_variant));
}

TEST_F(PartitionSortOperatorTest, TestSerializedKey) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeString>()};
    std::unique_ptr<PartitionedHashMapVariants> _variants =
            std::make_unique<PartitionedHashMapVariants>();
    _variants->init(types, HashKeyType::serialized);
    ASSERT_TRUE(std::holds_alternative<MethodSerialized<PartitionDataWithStringKey>>(
            _variants->method_variant));
}

TEST_F(PartitionSortOperatorTest, TestNumericKeys) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>()};
    std::unique_ptr<PartitionedHashMapVariants> _variants =
            std::make_unique<PartitionedHashMapVariants>();
    // Test int8 key
    _variants->init(types, HashKeyType::int8_key);
    auto value = std::holds_alternative<MethodOneNumber<UInt8, PartitionData<UInt8>>>(
            _variants->method_variant);
    ASSERT_TRUE(value);

    // Test int16 key
    _variants->init(types, HashKeyType::int16_key);
    value = std::holds_alternative<MethodOneNumber<UInt16, PartitionData<UInt16>>>(
            _variants->method_variant);
    ASSERT_TRUE(value);

    // Test int32 key
    _variants->init(types, HashKeyType::int32_key);
    value = std::holds_alternative<MethodOneNumber<UInt32, PartitionData<UInt32>>>(
            _variants->method_variant);
    ASSERT_TRUE(value);

    // Test int64 key
    _variants->init(types, HashKeyType::int64_key);
    value = std::holds_alternative<MethodOneNumber<UInt64, PartitionData<UInt64>>>(
            _variants->method_variant);
    ASSERT_TRUE(value);

    // Test int128 key
    _variants->init(types, HashKeyType::int128_key);
    value = std::holds_alternative<MethodOneNumber<UInt128, PartitionData<UInt128>>>(
            _variants->method_variant);
    ASSERT_TRUE(value);

    // Test int256 key
    _variants->init(types, HashKeyType::int256_key);
    value = std::holds_alternative<MethodOneNumber<UInt256, PartitionData<UInt256>>>(
            _variants->method_variant);
    ASSERT_TRUE(value);
}

TEST_F(PartitionSortOperatorTest, TestNullableKeys) {
    auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    std::vector<DataTypePtr> types {nullable_type};
    std::unique_ptr<PartitionedHashMapVariants> _variants =
            std::make_unique<PartitionedHashMapVariants>();
    // Test nullable int32
    _variants->init(types, HashKeyType::int32_key);
    auto value = std::holds_alternative<MethodSingleNullableColumn<
            MethodOneNumber<UInt32, DataWithNullKey<PartitionData<UInt32>>>>>(
            _variants->method_variant);
    ASSERT_TRUE(value);

    // Test nullable string
    _variants->init(types, HashKeyType::string_key);
    auto value2 = std::holds_alternative<MethodSingleNullableColumn<
            MethodStringNoCache<DataWithNullKey<PartitionDataWithShortStringKey>>>>(
            _variants->method_variant);
    ASSERT_TRUE(value2);

    // Test not nullable string
    auto string_type = std::make_shared<DataTypeString>();
    std::vector<DataTypePtr> types2 {string_type};
    _variants->init(types2, HashKeyType::string_key);
    auto value3 = std::holds_alternative<MethodStringNoCache<PartitionDataWithShortStringKey>>(
            _variants->method_variant);
    ASSERT_TRUE(value3);
}

TEST_F(PartitionSortOperatorTest, TestFixedKeys) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>(),
                                    std::make_shared<DataTypeInt32>()};
    std::unique_ptr<PartitionedHashMapVariants> _variants =
            std::make_unique<PartitionedHashMapVariants>();
    // Test fixed64
    _variants->init(types, HashKeyType::fixed64);
    ASSERT_TRUE(std::holds_alternative<MethodKeysFixed<PartitionData<UInt64>>>(
            _variants->method_variant));

    // Test fixed128
    _variants->init(types, HashKeyType::fixed128);
    ASSERT_TRUE(std::holds_alternative<MethodKeysFixed<PartitionData<UInt128>>>(
            _variants->method_variant));

    // Test fixed136
    _variants->init(types, HashKeyType::fixed136);
    ASSERT_TRUE(std::holds_alternative<MethodKeysFixed<PartitionData<UInt136>>>(
            _variants->method_variant));

    // Test fixed256
    _variants->init(types, HashKeyType::fixed256);
    ASSERT_TRUE(std::holds_alternative<MethodKeysFixed<PartitionData<UInt256>>>(
            _variants->method_variant));
}

TEST_F(PartitionSortOperatorTest, TestInvalidKeyType) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>()};
    std::unique_ptr<PartitionedHashMapVariants> _variants =
            std::make_unique<PartitionedHashMapVariants>();
    ASSERT_THROW(_variants->init(types, static_cast<HashKeyType>(-1)), Exception);
}

TEST_F(PartitionSortOperatorTest, PartitionEstimateExceedsInt32) {
    // Only two partitions are needed. No sort buffers or rows need to be allocated.
    state->_query_options.__set_partition_topn_max_partitions(1);
    state->_query_options.__set_partition_topn_pre_partition_rows(1 << 30);
    PartitionSortSinkLocalState local(nullptr, state.get());
    local._topn_phase = TPartTopNPhase::ONE_PHASE_GLOBAL;
    local._num_partition = 2;
    local._sorted_partition_input_rows = 2;
    EXPECT_TRUE(local.check_whether_need_passthrough());
}

} // namespace doris
