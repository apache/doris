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
#include "core/column/column_vector.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_hll.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_string.h"
#include "exec/operator/dict_sink_operator.h"
#include "exprs/function/complex_hash_map_dictionary.h"
#include "exprs/function/dictionary.h"
#include "exprs/function/dictionary_factory.h"
#include "runtime/thread_context.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_operators.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

static Status prepare_dictionary_sink(const DataTypes& types, size_t key_count,
                                      TDictLayoutType::type layout = TDictLayoutType::HASH_MAP,
                                      Block* first_batch = nullptr) {
    MockRuntimeState state;
    ObjectPool pool;
    MockRowDescriptor desc(types, &pool);
    std::vector<TExpr> expressions(types.size());
    for (size_t i = 0; i < types.size(); ++i) {
        desc.tuple_descriptors()[0]->slots()[i]->_id = i;
        state._mock_desc_tbl->add_slot_descriptor(i, i);
        auto& node = expressions[i].nodes.emplace_back();
        node.__set_node_type(TExprNodeType::SLOT_REF);
        node.__set_type(types[i]->to_thrift());
        node.__set_is_nullable(types[i]->is_nullable());
        node.slot_ref.__set_slot_id(i);
    }

    TDictionarySink dict;
    dict.dictionary_name = "refresh";
    dict.layout_type = layout;
    for (size_t i = 0; i < types.size(); ++i) {
        if (i < key_count) {
            dict.key_output_expr_slots.push_back(i);
        } else {
            dict.value_output_expr_slots.push_back(i);
            dict.value_names.emplace_back(i + 1 == types.size() ? "value" : "count");
        }
    }
    DictSinkOperatorX sink(0, desc, expressions, dict);
    auto child = std::make_shared<MockChildOperator>();
    child->set_parallel_tasks(1);
    RETURN_IF_ERROR(sink.set_child(child));
    RETURN_IF_ERROR(sink.prepare(&state));
    if (first_batch == nullptr) {
        return Status::OK();
    }
    RuntimeProfile profile("dict-key");
    auto shared = sink.create_shared_state();
    LocalSinkStateInfo info {.task_idx = 0,
                             .parent_profile = &profile,
                             .sender_id = 0,
                             .shared_state = shared.get(),
                             .shared_state_map = {},
                             .tsink = TDataSink {}};
    RETURN_IF_ERROR(sink.setup_local_state(&state, info));
    RETURN_IF_ERROR(sink.sink_impl(&state, first_batch, false));
    first_batch->clear_column_data();
    auto& local = sink.get_local_state(&state);
    EXPECT_EQ(1, local._dict_input_block.rows());
    return local.close(&state, Status::Cancelled("stop after first dictionary batch"));
}

TEST(DictSinkTest, RejectsUnsupportedValuesBeforeStaging) {
    auto prepare = [](const DataTypePtr& last_type) {
        return prepare_dictionary_sink(
                {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(), last_type},
                1);
    };
    EXPECT_TRUE(prepare(make_nullable(std::make_shared<DataTypeString>())).ok());
    DataTypePtr quantile = std::make_shared<DataTypeQuantileState>();
    for (const auto& type : {quantile, make_nullable(quantile)}) {
        auto st = prepare(type);
        EXPECT_TRUE(st.is<ErrorCode::INVALID_ARGUMENT>()) << st;
        EXPECT_NE(std::string::npos, st.to_string().find("value")) << st;
        EXPECT_NE(std::string::npos, st.to_string().find(type->get_name())) << st;
    }
}

TEST(DictSinkTest, ChecksKeyTypesForEachLayout) {
    auto number = std::make_shared<DataTypeInt32>();
    auto str = std::make_shared<DataTypeString>();
    EXPECT_TRUE(prepare_dictionary_sink({make_nullable(str), number}, 1).ok());
    EXPECT_TRUE(prepare_dictionary_sink({number, str, number}, 2).ok());
    EXPECT_FALSE(
            prepare_dictionary_sink({number, std::make_shared<DataTypeBitMap>(), number}, 2).ok());
    EXPECT_FALSE(prepare_dictionary_sink({std::make_shared<DataTypeHLL>(), number}, 1).ok());
    EXPECT_TRUE(prepare_dictionary_sink({str, number}, 1, TDictLayoutType::IP_TRIE).ok());
    EXPECT_FALSE(prepare_dictionary_sink({number, str}, 1, TDictLayoutType::IP_TRIE).ok());
}

static void check_rejected_digest_key(const DataTypePtr& type, bool composite) {
    auto number = std::make_shared<DataTypeInt32>();
    Block input;
    if (composite) {
        input.insert({ColumnInt32::create(1, 1), number, "key"});
    }
    auto column = ColumnQuantileState::create();
    QuantileState value;
    for (int i = 0; i < 4096; ++i) {
        value.add_value(i);
    }
    column->insert_value(std::move(value));
    ColumnPtr key = std::move(column);
    if (type->is_nullable()) {
        key = make_nullable(key);
    }
    input.insert({std::move(key), type, "q"});
    input.insert({ColumnInt32::create(1, 7), number, "count"});
    auto st = prepare_dictionary_sink(input.get_data_types(), input.columns() - 1,
                                      TDictLayoutType::HASH_MAP, &input);
    EXPECT_EQ(1, input.rows());
    EXPECT_TRUE(st.is<ErrorCode::INVALID_ARGUMENT>()) << st;
    EXPECT_NE(std::string::npos, st.to_string().find("key")) << st;
    EXPECT_NE(std::string::npos, st.to_string().find(type->get_name())) << st;
}

DORIS_TEST_CONFIG(DictSinkTest, RejectsDigestKeysBeforeStaging) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(DictSinkTest, RejectsDigestKeysBeforeStaging) {
    auto number = std::make_shared<DataTypeInt32>();
    DictionaryFactory factory;
    auto* env = ExecEnv::GetInstance();
    auto* previous = env->dict_factory();
    env->_dict_factory = &factory;
    Defer restore {[&] { env->_dict_factory = previous; }};
    const auto dict_bytes = factory.mem_tracker()->consumption();
    auto load = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, "dict-key");
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);
        // A supported key reaches non-EOS staging and cancellation. An unsupported
        // key must leave the same input with its producer, before that handoff.
        Block valid;
        valid.insert({ColumnInt32::create(1, 1), number, "key"});
        valid.insert({ColumnInt32::create(1, 7), number, "count"});
        auto status =
                prepare_dictionary_sink({number, number}, 1, TDictLayoutType::HASH_MAP, &valid);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(0, valid.rows());
    }
    DataTypePtr digest = std::make_shared<DataTypeQuantileState>();
    for (const auto& type : {digest, make_nullable(digest)}) {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);
        ASSERT_NO_FATAL_FAILURE(check_rejected_digest_key(type, false));
        ASSERT_NO_FATAL_FAILURE(check_rejected_digest_key(type, true));
    }
    EXPECT_EQ(0, load->consumption());
    EXPECT_EQ(dict_bytes, factory.mem_tracker()->consumption());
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
