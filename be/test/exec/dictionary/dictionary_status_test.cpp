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

#include <memory>
#include <string>

#include "common/config.h"
#include "core/block/columns_with_type_and_name.h"
#include "core/column/column_complex.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_string.h"
#include "core/value/quantile_state.h"
#include "exec/operator/dict_sink_operator.h"
#include "exprs/function/complex_hash_map_dictionary.h"
#include "exprs/function/dictionary.h"
#include "exprs/function/dictionary_factory.h"
#include "runtime/thread_context.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

DORIS_TEST_CONFIG(DictSinkQuantileStateTest, CancelDropsBufferedQuantiles) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(DictSinkQuantileStateTest, CancelDropsBufferedQuantiles) {
    DictionaryFactory factory;
    auto* env = ExecEnv::GetInstance();
    auto* previous = env->dict_factory();
    env->_dict_factory = &factory;
    Defer restore {[&] { env->_dict_factory = previous; }};
    auto tracker = factory.mem_tracker();
    const auto baseline = tracker->consumption();
    auto producer = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "dict-input");
    ObjectPool pool;
    auto type = std::make_shared<DataTypeQuantileState>();
    MockRowDescriptor desc({type}, &pool);
    RuntimeProfile profile("dict-sink");
    const std::vector<TExpr> expressions;
    DictSinkOperatorX sink(0, desc, expressions, TDictionarySink {});
    auto shared = sink.create_shared_state();
    MockRuntimeState state;
    LocalSinkStateInfo info {.task_idx = 0,
                             .parent_profile = &profile,
                             .sender_id = 0,
                             .shared_state = shared.get(),
                             .shared_state_map = {},
                             .tsink = TDataSink {}};
    ASSERT_TRUE(sink.setup_local_state(&state, info).ok());
    auto& local = sink.get_local_state(&state);
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(producer);
        auto column = ColumnQuantileState::create();
        auto& rows = column->get_data();
        rows.resize(2);
        for (int i = 0; i < 4096; ++i) {
            rows[0].add_value(i);
        }
        rows[1] = rows[0];
        auto original = rows[0]._tdigest_ptr;
        Block block;
        block.insert({std::move(column), type, "q"});
        ASSERT_TRUE(sink.sink_impl(&state, &block, false).ok());
        const auto& saved = assert_cast<const ColumnQuantileState&>(
                *local._dict_input_block.get_column_by_position(0));
        ASSERT_EQ(2, saved.size());
        EXPECT_NE(original, saved.get_element(0)._tdigest_ptr);
        EXPECT_EQ(saved.get_element(0)._tdigest_ptr, saved.get_element(1)._tdigest_ptr);
    }
    EXPECT_EQ(0, producer->consumption());
    EXPECT_GT(tracker->consumption(), baseline);
    ASSERT_TRUE(local.close(&state, Status::Cancelled("cancel dictionary refresh")).ok());
    EXPECT_EQ(0, local._dict_input_block.columns());
    EXPECT_EQ(baseline, tracker->consumption());
}

DORIS_TEST_CONFIG(DictSinkTest, CancelDropsBufferedInputUnderDictTracker) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(DictSinkTest, CancelDropsBufferedInputUnderDictTracker) {
    DictionaryFactory factory;
    auto* env = ExecEnv::GetInstance();
    auto* previous = env->dict_factory();
    env->_dict_factory = &factory;
    Defer restore {[&] { env->_dict_factory = previous; }};
    auto tracker = factory.mem_tracker();
    const auto baseline = tracker->consumption();
    auto producer = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "dict-input");
    ObjectPool pool;
    auto type = std::make_shared<DataTypeString>();
    MockRowDescriptor desc({type}, &pool);
    RuntimeProfile profile("dict-sink");
    const std::vector<TExpr> expressions;
    DictSinkOperatorX sink(0, desc, expressions, TDictionarySink {});
    auto shared = sink.create_shared_state();
    MockRuntimeState state;
    LocalSinkStateInfo info {.task_idx = 0,
                             .parent_profile = &profile,
                             .sender_id = 0,
                             .shared_state = shared.get(),
                             .shared_state_map = {},
                             .tsink = TDataSink {}};
    ASSERT_TRUE(sink.setup_local_state(&state, info).ok());
    auto& local = sink.get_local_state(&state);
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(producer);
        auto column = ColumnString::create();
        const std::string payload(65536, 'a');
        column->insert_data(payload.data(), payload.size());
        column->insert_data(payload.data(), payload.size());
        Block block;
        block.insert({std::move(column), type, "s"});
        ASSERT_TRUE(sink.sink_impl(&state, &block, false).ok());
        ASSERT_EQ(2, local._dict_input_block.rows());
    }
    EXPECT_EQ(0, producer->consumption());
    EXPECT_GT(tracker->consumption(), baseline);
    ASSERT_TRUE(local.close(&state, Status::Cancelled("cancel dictionary refresh")).ok());
    EXPECT_EQ(0, local._dict_input_block.columns());
    EXPECT_EQ(baseline, tracker->consumption());
}

TEST(DictionaryStatusTest, test) {
    auto dict_factory = std::make_shared<DictionaryFactory>();

    {
        auto dict = create_complex_hash_map_dict_from_column(
                "dict1",
                ColumnsWithTypeAndName {{DataTypeInt32::ColumnType::create(),
                                         std::make_shared<DataTypeInt32>(), ""}},
                ColumnsWithTypeAndName {
                        ColumnWithTypeAndName {DataTypeInt32::ColumnType::create(),
                                               std::make_shared<DataTypeInt32>(), ""},
                });
        EXPECT_TRUE(dict_factory->refresh_dict(1, 2, dict));
        EXPECT_TRUE(dict_factory->commit_refresh_dict(1, 2));
    }

    {
        auto dict = create_complex_hash_map_dict_from_column(
                "dict2",
                ColumnsWithTypeAndName {{DataTypeInt32::ColumnType::create(),
                                         std::make_shared<DataTypeInt32>(), ""}},
                ColumnsWithTypeAndName {
                        ColumnWithTypeAndName {DataTypeInt32::ColumnType::create(),
                                               std::make_shared<DataTypeInt32>(), ""},
                });

        EXPECT_TRUE(dict_factory->refresh_dict(2, 2, dict));
        EXPECT_TRUE(dict_factory->commit_refresh_dict(2, 2));
    }

    {
        std::vector<TDictionaryStatus> result;
        std::vector<int64_t> dict_ids {};

        dict_factory->get_dictionary_status(result, dict_ids);
        EXPECT_EQ(result.size(), 2);
        for (auto& status : result) {
            std::cout << status.dictionary_memory_size << "\t" << status.dictionary_id << "\t"
                      << status.version_id << std::endl;
        }
    }

    {
        std::vector<TDictionaryStatus> result;
        std::vector<int64_t> dict_ids {1};

        dict_factory->get_dictionary_status(result, dict_ids);
        EXPECT_EQ(result.size(), 1);
        for (auto& status : result) {
            std::cout << status.dictionary_memory_size << "\t" << status.dictionary_id << "\t"
                      << status.version_id << std::endl;
        }
    }

    {
        std::vector<TDictionaryStatus> result;
        std::vector<int64_t> dict_ids {1, 2};

        dict_factory->get_dictionary_status(result, dict_ids);
        EXPECT_EQ(result.size(), 2);
        for (auto& status : result) {
            std::cout << status.dictionary_memory_size << "\t" << status.dictionary_id << "\t"
                      << status.version_id << std::endl;
        }
    }

    {
        std::vector<TDictionaryStatus> result;
        std::vector<int64_t> dict_ids {1, 2, 3};

        dict_factory->get_dictionary_status(result, dict_ids);
        EXPECT_EQ(result.size(), 2);
        for (auto& status : result) {
            std::cout << status.dictionary_memory_size << "\t" << status.dictionary_id << "\t"
                      << status.version_id << std::endl;
        }
    }
}

} // namespace doris
