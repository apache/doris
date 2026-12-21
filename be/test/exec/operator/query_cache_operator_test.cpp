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

#include <algorithm>
#include <chrono>
#include <initializer_list>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_complex.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/value/quantile_state.h"
#include "cpp/sync_point.h"
#include "exec/operator/cache_sink_operator.h"
#include "exec/operator/cache_source_operator.h"
#include "exec/operator/repeat_operator.h"
#include "gen_cpp/data.pb.h"
#include "runtime/exec_env.h"
#include "runtime/memory/global_memory_arbitrator.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"
#include "util/mem_info.h"
#include "util/tdigest.h"
namespace doris {

class QueryCacheMockChildOperator : public OperatorXBase {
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

struct QueryCacheOperatorTest : public ::testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        state->_batch_size = 10;
        child_op = std::make_unique<QueryCacheMockChildOperator>();
        query_cache_uptr.reset(QueryCache::create_global_cache(1024 * 1024 * 1024));
        query_cache = query_cache_uptr.get();
        scan_ranges.clear();
        TScanRangeParams scan_range;
        TPaloScanRange palp_scan_range;
        palp_scan_range.__set_tablet_id(42);
        palp_scan_range.__set_version("114514");
        scan_range.scan_range.__set_palo_scan_range(palp_scan_range);
        scan_ranges.push_back(scan_range);
    }
    void TearDown() override {
        // Must release every QueryCacheHandle holder before query_cache_uptr is
        // destroyed. C++ destroys members in reverse declaration order, so
        // `state` (local states) and `source`/`sink` (whose QueryCacheRuntime
        // owns the decisions that pin cache entries) would otherwise outlive
        // the cache and release their handles into a destroyed QueryCache.
        // Local states built manually and never moved into `state` are
        // released here too, for the same reason.
        source_local_state_uptr.reset();
        sink_local_state_uptr.reset();
        state.reset();
        source.reset();
        sink.reset();
    }
    void create_local_state() {
        shared_state = sink->create_shared_state();
        {
            sink_local_state_uptr = CacheSinkLocalState ::create_unique(sink.get(), state.get());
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
                    CacheSourceLocalState::create_unique(state.get(), source.get());
            source_local_state = source_local_state_uptr.get();
            source_local_state->_global_cache = query_cache;
            LocalStateInfo info {.parent_profile = &profile,
                                 .scan_ranges = scan_ranges,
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

    void init_pending_hit(std::initializer_list<size_t> block_rows, size_t groups = 1);
    void init_quantile_hit(std::initializer_list<size_t> block_rows,
                           const std::vector<QuantileState>& pending);

    RuntimeProfile profile {"test"};
    std::unique_ptr<CacheSinkOperatorX> sink;
    std::unique_ptr<CacheSourceOperatorX> source;

    std::unique_ptr<CacheSinkLocalState> sink_local_state_uptr;

    CacheSinkLocalState* sink_local_state;

    std::unique_ptr<CacheSourceLocalState> source_local_state_uptr;
    CacheSourceLocalState* source_local_state;

    std::shared_ptr<MockRuntimeState> state;

    std::shared_ptr<QueryCacheMockChildOperator> child_op;

    ObjectPool pool;

    std::shared_ptr<BasicSharedState> shared_state;

    std::unique_ptr<QueryCache> query_cache_uptr;
    QueryCache* query_cache;

    std::vector<TScanRangeParams> scan_ranges;
};

TEST_F(QueryCacheOperatorTest, test_no_hit_cache1) {
    sink = std::make_unique<CacheSinkOperatorX>();
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    // Exercise the production constructor once; the other tests use the
    // BE_TEST default constructor and assign the members directly.
    source = std::make_unique<CacheSourceOperatorX>(
            &pool, /*plan_node_id=*/0, /*operator_id=*/0, cache_param,
            std::make_shared<QueryCacheRuntime>(cache_param, query_cache));
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    create_local_state();

    std::cout << query_cache->get_element_count() << std::endl;

    {
        auto block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        std::cout << block.dump_data() << std::endl;
        std::cout << query_cache->get_element_count() << std::endl;
        EXPECT_EQ(block.rows(), 5);
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5})));
        EXPECT_EQ(query_cache->get_element_count(), 1);
    }
    // A successful commit latches the flag off (the insert is exactly-once);
    // that the query cached at all is asserted by the element count above,
    // in contrast to test_no_hit_cache2 where the over-limit entry is
    // dropped and the count stays 0.
    EXPECT_FALSE(source_local_state->_need_insert_cache);
}

TEST_F(QueryCacheOperatorTest, FilePayloadMissCommitAndRepeatedHit) {
    const auto file_type = make_nullable(std::make_shared<DataTypeFile>());
    const auto array_type = make_nullable(std::make_shared<DataTypeArray>(file_type));
    const auto payload_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {array_type}, Strings {"files"}));
    const auto id_type = std::make_shared<DataTypeInt64>();
    const std::vector<std::string> inline_bytes {
            std::string("\0\xff\x80", 3) + std::string(4096, 'a'),
            std::string("\xff\0z", 3) + std::string(4096, 'b')};

    auto make_block = [&](size_t batch) {
        File file {Field::create_field<TYPE_STRING>("urn:query-cache:nested"),
                   Field::create_field<TYPE_BIGINT>(7),
                   Field::create_field<TYPE_BIGINT>(4099),
                   Field::create_field<TYPE_STRING>("application/octet-stream"),
                   Field::create_field<TYPE_STRING>("ETAG:nested-cache"),
                   Field::create_field<TYPE_VARBINARY>(StringView(inline_bytes[batch]))};
        Array files {Field::create_field<TYPE_FILE>(file), Field()};
        file[5] = Field::create_field<TYPE_VARBINARY>(StringView());
        files.push_back(Field::create_field<TYPE_FILE>(file));
        file[5] = Field();
        files.push_back(Field::create_field<TYPE_FILE>(file));
        auto payload = payload_type->create_column();
        payload->insert_default(); // NULL struct ancestor.
        payload->insert(Field::create_field<TYPE_STRUCT>(Struct {Field()})); // NULL array ancestor.
        payload->insert(Field::create_field<TYPE_STRUCT>(
                Struct {Field::create_field<TYPE_ARRAY>(Array {})}));
        payload->insert(Field::create_field<TYPE_STRUCT>(
                Struct {Field::create_field<TYPE_ARRAY>(std::move(files))}));
        auto ids = id_type->create_column();
        for (int64_t row = 0; row < 4; ++row) {
            ids->insert(Field::create_field<TYPE_BIGINT>(static_cast<int64_t>(batch) * 10 + row));
        }
        Block block;
        block.insert({std::move(ids), id_type, "id"});
        block.insert({std::move(payload), payload_type, "payload"});
        return block;
    };
    auto expect_block = [&](const Block& block, size_t batch, bool reordered) {
        ASSERT_EQ(block.rows(), 4);
        ASSERT_EQ(block.columns(), 2);
        const auto& ids = block.get_by_position(reordered ? 1 : 0);
        const auto& payload = block.get_by_position(reordered ? 0 : 1);
        ASSERT_TRUE(ids.type->equals(*id_type));
        ASSERT_TRUE(payload.type->equals(*payload_type));
        for (int64_t row = 0; row < 4; ++row) {
            EXPECT_EQ((*ids.column)[row].get<TYPE_BIGINT>(),
                      static_cast<int64_t>(batch) * 10 + row);
        }
        ASSERT_TRUE(payload.column->is_null_at(0));
        for (size_t row = 1; row < 4; ++row) {
            ASSERT_FALSE(payload.column->is_null_at(row));
        }
        const auto null_array = (*payload.column)[1];
        EXPECT_TRUE(null_array.get<TYPE_STRUCT>()[0].is_null());
        const auto empty_array = (*payload.column)[2];
        EXPECT_TRUE(empty_array.get<TYPE_STRUCT>()[0].get<TYPE_ARRAY>().empty());
        const auto populated = (*payload.column)[3];
        const auto& files = populated.get<TYPE_STRUCT>()[0].get<TYPE_ARRAY>();
        ASSERT_EQ(files.size(), 4);
        EXPECT_TRUE(files[1].is_null());
        for (size_t item : {0, 2, 3}) {
            ASSERT_EQ(files[item].get_type(), TYPE_FILE);
            const auto& fields = files[item].get<TYPE_FILE>();
            ASSERT_EQ(fields.size(), 6);
            EXPECT_EQ(fields[0].get<TYPE_STRING>(), "urn:query-cache:nested");
            EXPECT_EQ(fields[1].get<TYPE_BIGINT>(), 7);
            EXPECT_EQ(fields[2].get<TYPE_BIGINT>(), 4099);
            EXPECT_EQ(fields[3].get<TYPE_STRING>(), "application/octet-stream");
            EXPECT_EQ(fields[4].get<TYPE_STRING>(), "ETAG:nested-cache");
            if (item == 3) {
                EXPECT_TRUE(fields[5].is_null());
            } else {
                ASSERT_FALSE(fields[5].is_null());
                EXPECT_EQ(fields[5].get<TYPE_VARBINARY>().to_string_ref().to_string(),
                          item == 0 ? inline_bytes[batch] : std::string());
            }
        }
    };

    auto start_query = [&](bool reordered) {
        // Release the old query's handles/local state; keep only the global cache.
        state.reset();
        source.reset();
        sink.reset();
        state = std::make_shared<MockRuntimeState>();
        state->_batch_size = 10;
        sink = std::make_unique<CacheSinkOperatorX>();
        auto row_desc = std::make_unique<MockRowDescriptor>(
                reordered ? DataTypes {payload_type, id_type} : DataTypes {id_type, payload_type},
                &pool);
        auto& slots = static_cast<MockTupleDescriptor*>(row_desc->tuple_desc_map.front())->Slots;
        slots[0]->_id = 100;
        slots[1]->_id = 101;
        TQueryCacheParam cache_param;
        cache_param.node_id = 0;
        cache_param.digest = "file-payload-query";
        cache_param.output_slot_mapping[100] = reordered ? 11 : 10;
        cache_param.output_slot_mapping[101] = reordered ? 10 : 11;
        cache_param.tablet_to_range.insert({42, "test"});
        cache_param.force_refresh_query_cache = false;
        cache_param.entry_max_bytes = 1024 * 1024;
        cache_param.entry_max_rows = 1000;
        source = std::make_unique<CacheSourceOperatorX>(
                &pool, 0, 0, cache_param,
                std::make_shared<QueryCacheRuntime>(cache_param, query_cache));
        // Keep the output schema on subsequent pulls, as the pipeline driver does.
        source->_row_descriptor = *row_desc;
        child_op->set_mock_row_desc(std::move(row_desc));
        ASSERT_TRUE(source->set_child(child_op));
        create_local_state();
    };

    ASSERT_NO_FATAL_FAILURE(start_query(false));
    ASSERT_EQ(source_local_state->_cache_decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    ASSERT_TRUE(source_local_state->_need_insert_cache);
    for (size_t batch = 0; batch < inline_bytes.size(); ++batch) {
        auto input = make_block(batch);
        const auto st = sink->sink(state.get(), &input, batch == 1);
        ASSERT_TRUE(st.ok()) << st;
    }
    Block output;
    for (size_t batch = 0; batch < inline_bytes.size(); ++batch) {
        bool eos = false;
        const auto st = source->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_EQ(eos, batch == 1);
        ASSERT_NO_FATAL_FAILURE(expect_block(output, batch, false));
        output.clear_column_data(2);
    }
    ASSERT_EQ(query_cache->get_element_count(), 1);
    EXPECT_FALSE(source_local_state->_need_insert_cache);

    for (int query = 0; query < 2; ++query) {
        SCOPED_TRACE(query);
        ASSERT_NO_FATAL_FAILURE(start_query(true));
        ASSERT_EQ(source_local_state->_cache_decision->mode, QueryCacheInstanceDecision::Mode::HIT);
        const auto* hit = source_local_state->custom_profile()->get_info_string("HitCache");
        ASSERT_NE(hit, nullptr);
        EXPECT_EQ(*hit, "1");
        EXPECT_EQ(source_local_state->_hit_cache_column_orders, (std::vector<int> {1, 0}));
        ASSERT_FALSE(source_local_state->_need_insert_cache);
        // A hit skips the scan: only eos arrives from the sink, never replacement rows.
        Block empty;
        ASSERT_TRUE(sink->sink(state.get(), &empty, true).ok());
        output.clear();
        for (size_t batch = 0; batch < inline_bytes.size(); ++batch) {
            bool eos = false;
            const auto st = source->get_block(state.get(), &output, &eos);
            ASSERT_TRUE(st.ok()) << st;
            EXPECT_FALSE(eos);
            ASSERT_NO_FATAL_FAILURE(expect_block(output, batch, true));
            // Reusing/clearing a returned block must not mutate the next cache hit.
            output.clear_column_data(2);
        }
        bool eos = false;
        ASSERT_TRUE(source->get_block(state.get(), &output, &eos).ok());
        EXPECT_TRUE(eos);
        EXPECT_EQ(output.rows(), 0);
        EXPECT_EQ(query_cache->get_element_count(), 1);
    }
}

TEST_F(QueryCacheOperatorTest, test_no_hit_cache2) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 3;

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    create_local_state();

    std::cout << query_cache->get_element_count() << std::endl;

    {
        auto block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        std::cout << block.dump_data() << std::endl;
        std::cout << query_cache->get_element_count() << std::endl;
        EXPECT_EQ(block.rows(), 5);
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5})));
        EXPECT_EQ(query_cache->get_element_count(), 0);
    }
    EXPECT_FALSE(source_local_state->_need_insert_cache);
}

TEST_F(QueryCacheOperatorTest, test_hit_cache) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 3;

    {
        int64_t version = 0;
        std::string cache_key;
        EXPECT_TRUE(
                QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(query_cache->insert(cache_key, version, result, {0, 2, 3}, 1).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    create_local_state();

    std::cout << query_cache->get_element_count() << std::endl;
    EXPECT_EQ(source_local_state->_slot_orders.size(), 1);
    EXPECT_EQ(source_local_state->_slot_orders[0], 0);

    {
        auto block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        std::cout << block.dump_data() << std::endl;
        std::cout << query_cache->get_element_count() << std::endl;
        EXPECT_EQ(block.rows(), 5);
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5})));
    }

    {
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_TRUE(block.empty());
    }
}

TEST_F(QueryCacheOperatorTest, test_stale_full_recompute) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    std::string cache_key;
    {
        // A stale entry (version 100 < scan version 114514) without
        // allow_incremental: plain miss, full recompute, write back overwrites.
        int64_t version = 0;
        EXPECT_TRUE(
                QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt64>({100, 200});
        EXPECT_TRUE(query_cache->insert(cache_key, 100, result, {0}, 1).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    create_local_state();

    EXPECT_TRUE(source_local_state->_need_insert_cache);
    EXPECT_FALSE(source_local_state->_is_incremental);

    {
        auto block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 5);
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5})));
    }

    // The stale entry is overwritten by the recomputed one.
    doris::QueryCacheHandle handle;
    EXPECT_TRUE(query_cache->lookup(cache_key, 114514, &handle));
    EXPECT_EQ(handle.get_cache_delta_count(), 0);
}

TEST_F(QueryCacheOperatorTest, test_incremental_merge) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    {
        // The cached partial blocks of version 100, already merged once before.
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(query_cache->insert(cache_key, 100, result, {0}, 1, /*delta_count=*/1).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    // Hand-craft the INCREMENTAL decision (capturing a real delta read source
    // needs a storage engine, which unit tests do not have). The scan side
    // would scan only (100, 114514] and feed the delta through the sink.
    {
        auto decision = std::make_shared<QueryCacheInstanceDecision>();
        decision->mode = QueryCacheInstanceDecision::Mode::INCREMENTAL;
        decision->key_valid = true;
        decision->cache_key = cache_key;
        decision->current_version = version;
        decision->cached_version = 100;
        decision->cached_delta_count = 1;
        EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &decision->handle));
        source->_query_cache_runtime->inject_decision_for_test(cache_key, decision);
    }
    create_local_state();

    EXPECT_TRUE(source_local_state->_need_insert_cache);
    EXPECT_TRUE(source_local_state->_is_incremental);
    const std::string* stale =
            source_local_state->custom_profile()->get_info_string("HitCacheStale");
    ASSERT_NE(stale, nullptr);
    EXPECT_EQ(*stale, "1");
    const std::string* delta_versions =
            source_local_state->custom_profile()->get_info_string("IncrementalDeltaVersions");
    ASSERT_NE(delta_versions, nullptr);
    EXPECT_EQ(*delta_versions, "(100, 114514]");

    {
        // The delta partial result produced by scanning only (100, 114514].
        auto block = ColumnHelper::create_block<DataTypeInt64>({6, 7});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        // First the cached blocks are emitted ...
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        EXPECT_EQ(block.rows(), 5);
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5})));
    }
    {
        // ... then the delta from the data queue; both are partial aggregation
        // states merged by the upstream aggregation.
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 2);
        EXPECT_TRUE(ColumnHelper::block_equal(block,
                                              ColumnHelper::create_block<DataTypeInt64>({6, 7})));
    }

    // The merged entry is written back under the new version with an increased
    // delta count, holding both the cached and the delta blocks.
    doris::QueryCacheHandle handle;
    EXPECT_TRUE(query_cache->lookup(cache_key, 114514, &handle));
    EXPECT_EQ(handle.get_cache_delta_count(), 2);
    int64_t total_rows = 0;
    for (const auto& cached_block : *handle.get_cache_result()) {
        total_rows += cached_block->rows();
    }
    EXPECT_EQ(total_rows, 7);
}

TEST_F(QueryCacheOperatorTest, test_incremental_over_entry_limit) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    // The cached part alone (5 rows) already exceeds the limit, so the merged
    // entry must not be written back; the stale entry stays untouched.
    cache_param.entry_max_rows = 3;
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    {
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(query_cache->insert(cache_key, 100, result, {0}, 1, /*delta_count=*/0).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    {
        auto decision = std::make_shared<QueryCacheInstanceDecision>();
        decision->mode = QueryCacheInstanceDecision::Mode::INCREMENTAL;
        decision->key_valid = true;
        decision->cache_key = cache_key;
        decision->current_version = version;
        decision->cached_version = 100;
        decision->cached_delta_count = 0;
        EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &decision->handle));
        source->_query_cache_runtime->inject_decision_for_test(cache_key, decision);
    }
    create_local_state();

    EXPECT_TRUE(source_local_state->_need_insert_cache);

    {
        auto block = ColumnHelper::create_block<DataTypeInt64>({6, 7});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        // Emitting the cached blocks overruns entry_max_rows: caching stops but
        // the data still flows.
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        EXPECT_EQ(block.rows(), 5);
        EXPECT_FALSE(source_local_state->_need_insert_cache);
    }
    {
        // The delta passes through unchanged.
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 2);
        EXPECT_TRUE(ColumnHelper::block_equal(block,
                                              ColumnHelper::create_block<DataTypeInt64>({6, 7})));
    }

    // No write back happened: the stale entry still carries version 100.
    doris::QueryCacheHandle handle;
    EXPECT_FALSE(query_cache->lookup(cache_key, 114514, &handle));
    doris::QueryCacheHandle stale_handle;
    EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &stale_handle));
    EXPECT_EQ(stale_handle.get_cache_version(), 100);
}

TEST_F(QueryCacheOperatorTest, test_incremental_write_back_infeasible) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    {
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(query_cache->insert(cache_key, 100, result, {0}, 1).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    // The decision already knows the merged entry could never fit the limits:
    // scan only the delta, but never clone blocks for a doomed write back.
    {
        auto decision = std::make_shared<QueryCacheInstanceDecision>();
        decision->mode = QueryCacheInstanceDecision::Mode::INCREMENTAL;
        decision->key_valid = true;
        decision->write_back_feasible = false;
        decision->cache_key = cache_key;
        decision->current_version = version;
        decision->cached_version = 100;
        decision->cached_delta_count = 0;
        EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &decision->handle));
        source->_query_cache_runtime->inject_decision_for_test(cache_key, decision);
    }
    create_local_state();

    EXPECT_FALSE(source_local_state->_need_insert_cache);
    EXPECT_TRUE(source_local_state->_is_incremental);

    {
        auto block = ColumnHelper::create_block<DataTypeInt64>({6, 7});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        // Cached blocks flow through without being cloned for a write back.
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        EXPECT_EQ(block.rows(), 5);
        EXPECT_TRUE(source_local_state->_local_cache_blocks.empty());
    }
    {
        Block block;
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 2);
        EXPECT_TRUE(source_local_state->_local_cache_blocks.empty());
    }

    // No write back: the stale entry still carries version 100.
    doris::QueryCacheHandle handle;
    EXPECT_FALSE(query_cache->lookup(cache_key, 114514, &handle));
    doris::QueryCacheHandle stale_handle;
    EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &stale_handle));
    EXPECT_EQ(stale_handle.get_cache_version(), 100);
}

TEST_F(QueryCacheOperatorTest, test_incremental_fallback_reason_in_profile) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    // Use a tablet id that exists nowhere so fetching the tablet fails even if
    // another suite left a storage engine registered in this test process.
    constexpr int64_t kMissingTabletId = 424242424242;
    scan_ranges.clear();
    TScanRangeParams scan_range;
    TPaloScanRange palo_scan_range;
    palo_scan_range.__set_tablet_id(kMissingTabletId);
    palo_scan_range.__set_version("114514");
    scan_range.scan_range.__set_palo_scan_range(palo_scan_range);
    scan_ranges.push_back(scan_range);

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({kMissingTabletId, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    {
        // A stale entry with incremental allowed, but the tablet does not exist
        // in this test process: the decision falls back to a full recompute and
        // reports why in the query profile.
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt64>({100, 200});
        EXPECT_TRUE(query_cache->insert(cache_key, 100, result, {0}, 1).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    create_local_state();

    EXPECT_FALSE(source_local_state->_is_incremental);
    EXPECT_TRUE(source_local_state->_need_insert_cache);
    const std::string* reason =
            source_local_state->custom_profile()->get_info_string("IncrementalFallbackReason");
    ASSERT_NE(reason, nullptr);
    EXPECT_EQ(*reason, "tablet not found");
}

TEST_F(QueryCacheOperatorTest, test_missing_runtime_fails_init) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(
            new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool}));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    // No runtime injected: a pass-through here could silently drop data if
    // the paired scan still made a HIT decision, so init must fail loudly.
    source->_cache_param = cache_param;
    shared_state = sink->create_shared_state();
    source_local_state_uptr = CacheSourceLocalState::create_unique(state.get(), source.get());
    source_local_state = source_local_state_uptr.get();
    source_local_state->_global_cache = query_cache;
    LocalStateInfo info {.parent_profile = &profile,
                         .scan_ranges = scan_ranges,
                         .shared_state = shared_state.get(),
                         .shared_state_map = {},
                         .task_idx = 0};
    Status st = source_local_state_uptr->init(state.get(), info);
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.to_string().find("query cache runtime is absent at the cache source") !=
                std::string::npos)
            << st.to_string();
    EXPECT_EQ(query_cache->get_element_count(), 0);
}

TEST_F(QueryCacheOperatorTest, test_hit_cache_multi_block_reordered_slots) {
    // Two normalized-equivalent queries can share one digest with different
    // output slot orders, so the entry is served through a column
    // permutation. With MORE THAN ONE cached block the permutation must be
    // applied to each cached block before merging it into the reused output
    // block: the pipeline's clear_column_data() keeps the already-permuted
    // schema, so merging a cached-order block into it positionally breaks --
    // a type error for heterogeneous slots like these (BIGINT/INT swapped),
    // silently misplaced data for same-typed ones.
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    auto* row_desc = new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt32>()}, &pool};
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));
    // The mock descriptor leaves every slot id at its default; give the two
    // output slots distinct ids so the slot-order mapping is meaningful.
    auto& slots = static_cast<MockTupleDescriptor*>(row_desc->tuple_desc_map.front())->Slots;
    slots[0]->_id = 100;
    slots[1]->_id = 101;

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[100] = 10;
    cache_param.output_slot_mapping[101] = 11;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    {
        // The entry was written by the sibling query whose output order was
        // (INT32 slot 11, INT64 slot 10) -- the reverse of this query.
        int64_t version = 0;
        std::string cache_key;
        EXPECT_TRUE(
                QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = Block({ColumnHelper::create_column_with_name<DataTypeInt32>({1, 2}),
                                ColumnHelper::create_column_with_name<DataTypeInt64>({10, 20})});
        result.push_back(std::make_unique<Block>());
        *result.back() = Block({ColumnHelper::create_column_with_name<DataTypeInt32>({3}),
                                ColumnHelper::create_column_with_name<DataTypeInt64>({30})});
        EXPECT_TRUE(query_cache->insert(cache_key, version, result, {11, 10}, 1).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    // Give the source the real output layout so clear_column_data() preserves
    // the schema-carrying reused block between pulls.
    source->_row_descriptor = *row_desc;
    create_local_state();

    EXPECT_EQ(source_local_state->_slot_orders, (std::vector<int> {10, 11}));
    EXPECT_EQ(source_local_state->_hit_cache_column_orders, (std::vector<int> {1, 0}));

    {
        auto block = ColumnHelper::create_block<DataTypeInt64>({0});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    // ONE output block reused across pulls, exactly like the pipeline driver
    // (PipelineTask feeds the same block every iteration and
    // clear_column_data() keeps its schema): pull 2 is the shape that broke,
    // because the reused block already carries the permuted schema.
    Block block;
    {
        // First cached block, permuted to this query's order.
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        Block expected({ColumnHelper::create_column_with_name<DataTypeInt64>({10, 20}),
                        ColumnHelper::create_column_with_name<DataTypeInt32>({1, 2})});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected)) << block.dump_data();
    }
    {
        // Second cached block through the schema-carrying reused block.
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
        Block expected({ColumnHelper::create_column_with_name<DataTypeInt64>({30}),
                        ColumnHelper::create_column_with_name<DataTypeInt32>({3})});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected)) << block.dump_data();
    }
}

TEST_F(QueryCacheOperatorTest, test_incremental_reordered_write_back) {
    // An INCREMENTAL merge through a permuted entry: the cached blocks are
    // emitted in this query's slot order and the written-back entry must
    // hold "cached + delta" under this query's slot order as one consistent
    // whole, so a later exact hit through it permutes correctly again.
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    auto* row_desc = new MockRowDescriptor {
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt32>()}, &pool};
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));
    auto& slots = static_cast<MockTupleDescriptor*>(row_desc->tuple_desc_map.front())->Slots;
    slots[0]->_id = 100;
    slots[1]->_id = 101;

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[100] = 10;
    cache_param.output_slot_mapping[101] = 11;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    {
        // Two stale cached blocks written by the reverse-ordered sibling.
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = Block({ColumnHelper::create_column_with_name<DataTypeInt32>({1, 2}),
                                ColumnHelper::create_column_with_name<DataTypeInt64>({10, 20})});
        result.push_back(std::make_unique<Block>());
        *result.back() = Block({ColumnHelper::create_column_with_name<DataTypeInt32>({3}),
                                ColumnHelper::create_column_with_name<DataTypeInt64>({30})});
        EXPECT_TRUE(
                query_cache->insert(cache_key, 100, result, {11, 10}, 1, /*delta_count=*/0).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    {
        auto decision = std::make_shared<QueryCacheInstanceDecision>();
        decision->mode = QueryCacheInstanceDecision::Mode::INCREMENTAL;
        decision->key_valid = true;
        decision->cache_key = cache_key;
        decision->current_version = version;
        decision->cached_version = 100;
        decision->cached_delta_count = 0;
        EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &decision->handle));
        source->_query_cache_runtime->inject_decision_for_test(cache_key, decision);
    }
    // Pin the schema-carrying reused-block shape; see the rationale in
    // test_hit_cache_multi_block_reordered_slots.
    source->_row_descriptor = *row_desc;
    create_local_state();

    EXPECT_TRUE(source_local_state->_is_incremental);
    EXPECT_TRUE(source_local_state->_need_insert_cache);
    EXPECT_EQ(source_local_state->_hit_cache_column_orders, (std::vector<int> {1, 0}));

    {
        // The delta partial result arrives in THIS query's slot order.
        auto block = Block({ColumnHelper::create_column_with_name<DataTypeInt64>({40}),
                            ColumnHelper::create_column_with_name<DataTypeInt32>({4})});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    // ONE output block reused across pulls, like the pipeline driver: the
    // second cached pull must permute correctly into the schema-carrying
    // reused block before its write-back snapshot is taken.
    Block block;
    for (int i = 0; i < 2; ++i) {
        // Both cached blocks flow out permuted, without merge errors.
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_FALSE(eos);
    }
    // The write-back snapshots are zero-copy views over the pinned entry's
    // columns (in this query's order), not payload copies: the single
    // materialization happens at insert time.
    const auto& pinned_blocks = *source_local_state->_cache_decision->handle.get_cache_result();
    const auto& kept_blocks = source_local_state->_local_cache_blocks;
    ASSERT_EQ(kept_blocks.size(), 2);
    const auto* pinned_first_int64 = pinned_blocks[0]->get_by_position(1).column.get();
    EXPECT_EQ(kept_blocks[0]->get_by_position(0).column.get(), pinned_first_int64);
    EXPECT_EQ(kept_blocks[0]->get_by_position(1).column.get(),
              pinned_blocks[0]->get_by_position(0).column.get());
    EXPECT_EQ(kept_blocks[1]->get_by_position(0).column.get(),
              pinned_blocks[1]->get_by_position(1).column.get());
    {
        // Then the delta.
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        EXPECT_EQ(block.rows(), 1);
    }

    // The merged entry holds every block under THIS query's slot order.
    doris::QueryCacheHandle handle;
    EXPECT_TRUE(query_cache->lookup(cache_key, 114514, &handle));
    EXPECT_EQ(handle.get_cache_delta_count(), 1);
    EXPECT_EQ(*handle.get_cache_slot_orders(), (std::vector<int> {10, 11}));
    const auto& cached_blocks = *handle.get_cache_result();
    EXPECT_EQ(cached_blocks.size(), 3);
    // The insert materialized one cache-owned copy: the new entry does not
    // alias the old pinned columns.
    EXPECT_NE(cached_blocks[0]->get_by_position(0).column.get(), pinned_first_int64);
    Block expected0({ColumnHelper::create_column_with_name<DataTypeInt64>({10, 20}),
                     ColumnHelper::create_column_with_name<DataTypeInt32>({1, 2})});
    EXPECT_TRUE(ColumnHelper::block_equal(*cached_blocks[0], expected0))
            << cached_blocks[0]->dump_data();
    Block expected1({ColumnHelper::create_column_with_name<DataTypeInt64>({30}),
                     ColumnHelper::create_column_with_name<DataTypeInt32>({3})});
    EXPECT_TRUE(ColumnHelper::block_equal(*cached_blocks[1], expected1))
            << cached_blocks[1]->dump_data();
    Block expected2({ColumnHelper::create_column_with_name<DataTypeInt64>({40}),
                     ColumnHelper::create_column_with_name<DataTypeInt32>({4})});
    EXPECT_TRUE(ColumnHelper::block_equal(*cached_blocks[2], expected2))
            << cached_blocks[2]->dump_data();

    {
        // A spurious re-poll after eos must not re-publish: the commit is
        // latched off after the insert, so with the write-back set already
        // cleared the merged entry keeps its three blocks instead of being
        // replaced by an EMPTY set under the same version.
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(eos);
        doris::QueryCacheHandle repoll_handle;
        EXPECT_TRUE(query_cache->lookup(cache_key, 114514, &repoll_handle));
        EXPECT_EQ(repoll_handle.get_cache_result()->size(), 3);
    }
}

TEST_F(QueryCacheOperatorTest, test_failed_final_delta_merge_publishes_nothing) {
    // On the final delta block, eos is observed BEFORE the block is merged:
    // if that merge fails, the entry must NOT be committed, or an incomplete
    // prefix (cached blocks plus earlier deltas, missing the failed block)
    // would be served as the current version by later exact hits. The
    // malformed two-column final block makes the merge fail determinately.
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    auto* row_desc = new MockRowDescriptor {{std::make_shared<DataTypeInt64>()}, &pool};
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));
    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "test_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    {
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
        EXPECT_TRUE(query_cache->insert(cache_key, 100, result, {0}, 1, /*delta_count=*/0).ok());
    }

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    {
        auto decision = std::make_shared<QueryCacheInstanceDecision>();
        decision->mode = QueryCacheInstanceDecision::Mode::INCREMENTAL;
        decision->key_valid = true;
        decision->cache_key = cache_key;
        decision->current_version = version;
        decision->cached_version = 100;
        decision->cached_delta_count = 0;
        EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &decision->handle));
        source->_query_cache_runtime->inject_decision_for_test(cache_key, decision);
    }
    // Pin the schema-carrying reused-block shape (rationale in
    // test_hit_cache_multi_block_reordered_slots): with the default empty row
    // descriptor the reused block is wiped every pull and re-cloned from the
    // incoming block, so the malformed final block would merge into a clone
    // of itself and SUCCEED, unbinding this test from the bug it guards.
    source->_row_descriptor = *row_desc;
    create_local_state();
    EXPECT_TRUE(source_local_state->_need_insert_cache);

    {
        // A good delta block, then a malformed final one.
        auto good = ColumnHelper::create_block<DataTypeInt64>({6, 7});
        EXPECT_TRUE(sink->sink(state.get(), &good, false).ok());
        auto bad = Block({ColumnHelper::create_column_with_name<DataTypeInt64>({8}),
                          ColumnHelper::create_column_with_name<DataTypeInt64>({9})});
        EXPECT_TRUE(sink->sink(state.get(), &bad, true).ok());
    }
    Block block;
    {
        // Cached block, then the good delta block.
        bool eos = false;
        EXPECT_TRUE(source->get_block(state.get(), &block, &eos).ok());
        EXPECT_FALSE(eos);
        EXPECT_TRUE(source->get_block(state.get(), &block, &eos).ok());
        EXPECT_FALSE(eos);
    }
    {
        // The final block: eos flips to true first, then the merge fails.
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_FALSE(st.ok());
    }

    // Nothing was committed: no entry at the current version, and the stale
    // entry still carries version 100 untouched.
    doris::QueryCacheHandle handle;
    EXPECT_FALSE(query_cache->lookup(cache_key, 114514, &handle));
    doris::QueryCacheHandle stale_handle;
    EXPECT_TRUE(query_cache->lookup_any_version(cache_key, &stale_handle));
    EXPECT_EQ(stale_handle.get_cache_version(), 100);
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, test_quantile_write_back_oom_preserves_query_output) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheOperatorTest, test_quantile_write_back_oom_preserves_query_output) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    auto quantile_type = std::make_shared<DataTypeQuantileState>();
    auto* row_desc = new MockRowDescriptor {{quantile_type}, &pool};
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "quantile_oom_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    std::string cache_key;
    int64_t version = 0;
    ASSERT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    source->_row_descriptor = *row_desc;
    create_local_state();
    ASSERT_TRUE(source_local_state->_need_insert_cache);

    {
        auto column = ColumnQuantileState::create();
        auto& q = column->get_data().emplace_back();
        for (int i = 0; i < 4096; ++i) {
            q.add_value(i);
        }
        Block input;
        input.insert({std::move(column), quantile_type, "q"});
        ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());
    }

    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();
    const auto previous_limit = cache_tracker->limit();
    Defer restore_limit {[&] { cache_tracker->set_limit(previous_limit); }};
    // The entry fits entry_max_bytes and the LRU shard, but the cache-owned digest
    // copy exceeds the memory limit during optional write-back.
    cache_tracker->set_limit(baseline + 4096);

    Block output;
    bool eos = false;
    Status st;
    std::thread reader([&] {
        ScopedInitThreadContext init_ctx;
        st = source->get_block(state.get(), &output, &eos);
    });
    reader.join();

    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(eos);
    ASSERT_EQ(output.rows(), 1);
    const auto& out_col =
            assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
    EXPECT_EQ(4095, out_col.get_element(0).get_value_by_percentile(1.0));
    EXPECT_FALSE(source_local_state->_need_insert_cache);
    EXPECT_TRUE(source_local_state->_local_cache_blocks.empty());

    doris::QueryCacheHandle handle;
    EXPECT_FALSE(query_cache->lookup(cache_key, version, &handle));
    EXPECT_EQ(baseline, cache_tracker->consumption());
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, test_quantile_write_back_process_oom_preserves_wait_gc) {
    config::mem_tracker_consume_min_size_bytes = 1;
    config::thread_wait_gc_max_milliseconds = 200;
}

static Block make_processed_quantile_block(const DataTypePtr& quantile_type, int count) {
    auto column = ColumnQuantileState::create();
    auto& q = column->get_data().emplace_back();
    for (int i = 0; i < count; ++i) {
        q.add_value(i);
    }
    // Use a processed digest so write-back allocates the compact cached copy directly.
    EXPECT_GT(q.get_serialized_size(), 0);
    Block input;
    input.insert({std::move(column), quantile_type, "q"});
    return input;
}

static Status run_get_block_under_process_oom(CacheSourceOperatorX* source, RuntimeState* state,
                                              Block* output, bool* eos, bool* wait_gc_after) {
    const int64_t saved_mem_limit = MemInfo::mem_limit();
    const int64_t saved_soft_limit = MemInfo::soft_mem_limit();
    Status st;
    std::thread reader([&] {
        ScopedInitThreadContext init_ctx;
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        memory.enable_wait_gc();
        Defer restore_limits {[&] {
            MemInfo::set_mem_limit_for_test(saved_mem_limit);
            MemInfo::set_soft_mem_limit_for_test(saved_soft_limit);
        }};
        // Enough process headroom for small block staging, too small for the cached digest copy.
        const int64_t tight_limit = GlobalMemoryArbitrator::process_memory_usage() + 4096;
        MemInfo::set_mem_limit_for_test(tight_limit);
        MemInfo::set_soft_mem_limit_for_test(tight_limit);

        st = source->get_block(state, output, eos);
        *wait_gc_after = memory.wait_gc();
    });
    reader.join();
    return st;
}

TEST_F(QueryCacheOperatorTest, test_quantile_write_back_process_oom_preserves_wait_gc) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    auto quantile_type = std::make_shared<DataTypeQuantileState>();
    auto* row_desc = new MockRowDescriptor {{quantile_type}, &pool};
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "quantile_process_oom_wait_gc";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    std::string cache_key;
    int64_t version = 0;
    ASSERT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    source->_row_descriptor = *row_desc;
    create_local_state();
    ASSERT_TRUE(source_local_state->_need_insert_cache);

    Block input = make_processed_quantile_block(quantile_type, 4096);
    ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());

    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();
    Block output;
    bool eos = false;
    bool wait_gc_after = false;
    Status st = run_get_block_under_process_oom(source.get(), state.get(), &output, &eos,
                                                &wait_gc_after);

    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(eos);
    EXPECT_TRUE(wait_gc_after);
    ASSERT_EQ(output.rows(), 1);
    const auto& out_col =
            assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
    EXPECT_EQ(4095, out_col.get_element(0).get_value_by_percentile(1.0));
    EXPECT_FALSE(source_local_state->_need_insert_cache);
    EXPECT_TRUE(source_local_state->_local_cache_blocks.empty());

    doris::QueryCacheHandle handle;
    EXPECT_FALSE(query_cache->lookup(cache_key, version, &handle));
    EXPECT_EQ(baseline, cache_tracker->consumption());
}

static void verify_hit_block_serializes_once(
        CacheSourceOperatorX* source, RuntimeState* state,
        const std::shared_ptr<MemTrackerLimiter>& reader,
        const std::shared_ptr<MemTrackerLimiter>& cache_tracker, int64_t stored,
        std::atomic<int>* compress_count) {
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
    Block hit_block;
    bool eos = false;
    ASSERT_TRUE(source->get_block(state, &hit_block, &eos).ok());
    ASSERT_EQ(hit_block.rows(), 2);
    EXPECT_EQ(0, compress_count->load());

    size_t uncompressed_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compression_time = 0;
    PBlock wire;
    ASSERT_TRUE(hit_block
                        .serialize(BeExecVersionManager::get_newest_version(), &wire,
                                   &uncompressed_bytes, &compressed_bytes, &compression_time,
                                   segment_v2::NO_COMPRESSION)
                        .ok());
    EXPECT_EQ(1, compress_count->load());
    EXPECT_GT(reader->consumption(), 0);
    EXPECT_EQ(stored, cache_tracker->consumption());

    // A second serialization of the emitted hit block reuses the compressed digest.
    PBlock wire2;
    ASSERT_TRUE(hit_block
                        .serialize(BeExecVersionManager::get_newest_version(), &wire2,
                                   &uncompressed_bytes, &compressed_bytes, &compression_time,
                                   segment_v2::NO_COMPRESSION)
                        .ok());
    EXPECT_EQ(1, compress_count->load());
    EXPECT_EQ(stored, cache_tracker->consumption());
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, test_quantile_hit_serialize_compresses_once) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

void QueryCacheOperatorTest::init_pending_hit(std::initializer_list<size_t> block_rows,
                                              size_t groups) {
    std::vector<QuantileState> pending(groups);
    for (size_t g = 0; g < groups; ++g) {
        for (int i = 0; i < 4096; ++i) {
            pending[g].add_value(i * 2 + g);
        }
    }
    init_quantile_hit(block_rows, pending);
}

void QueryCacheOperatorTest::init_quantile_hit(std::initializer_list<size_t> block_rows,
                                               const std::vector<QuantileState>& pending) {
    auto quantile_type = std::make_shared<DataTypeQuantileState>();
    auto* row_desc = new MockRowDescriptor {{quantile_type}, &pool};

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "quantile_hit_serialize_once";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    CacheResult to_cache;
    int64_t block_bytes = 0;
    for (size_t rows : block_rows) {
        auto column = ColumnQuantileState::create();
        auto& data = column->get_data();
        for (const auto& group : pending) {
            data.insert(data.end(), rows, group);
        }
        auto& block = to_cache.emplace_back(Block::create_unique());
        block->insert({std::move(column), quantile_type, "q"});
        block_bytes += block->allocated_bytes();
    }
    std::string cache_key;
    int64_t version = 0;
    ASSERT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    ASSERT_TRUE(query_cache->insert(cache_key, version, to_cache, {0}, block_bytes).ok());

    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));
    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    source->_row_descriptor = *row_desc;
    create_local_state();
    ASSERT_NE(source_local_state->_hit_cache_results, nullptr);
}

TEST_F(QueryCacheOperatorTest, test_quantile_hit_serialize_compresses_once) {
    ASSERT_NO_FATAL_FAILURE(init_pending_hit({2}));
    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto stored = cache_tracker->consumption();
    std::atomic<int> compress_count {0};
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "QuantileState::read_processed:compress",
            [&](auto&&) { compress_count.fetch_add(1, std::memory_order_relaxed); }, &guard);
    sync->enable_processing();
    Defer disable_sync {[&] { sync->disable_processing(); }};

    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "hit-reader");
    ASSERT_NO_FATAL_FAILURE(verify_hit_block_serializes_once(
            source.get(), state.get(), reader, cache_tracker, stored, &compress_count));
    EXPECT_EQ(0, reader->consumption());
    EXPECT_EQ(stored, cache_tracker->consumption());
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, PendingAliasesShareOneDigestCopy) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheOperatorTest, PendingAliasesShareOneDigestCopy) {
    constexpr size_t rows = 512;
    ASSERT_NO_FATAL_FAILURE(init_pending_hit({rows}));
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "aliased-hit");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
    const auto& cached = assert_cast<const ColumnQuantileState&>(
            *source_local_state->_hit_cache_results->front()->get_by_position(0).column);
    constexpr int64_t pending_bytes = 4096 * sizeof(Centroid);
    reader->set_limit(pending_bytes);
    Block output;
    bool eos = false;
    auto st = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(rows, output.rows());
    const auto& hits = assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
    EXPECT_NE(cached.get_element(0)._tdigest_ptr, hits.get_element(0)._tdigest_ptr);
    for (size_t i = 1; i < rows; ++i) {
        EXPECT_EQ(hits.get_element(0)._tdigest_ptr, hits.get_element(i)._tdigest_ptr);
    }
    EXPECT_EQ(pending_bytes, reader->peak_consumption());
    EXPECT_EQ(pending_bytes, reader->consumption());
    output.clear();
    EXPECT_EQ(0, reader->consumption());
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, PendingHitRespectsReaderLimit) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheOperatorTest, PendingHitRespectsReaderLimit) {
    ASSERT_NO_FATAL_FAILURE(init_pending_hit({1}));
    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto stored = cache_tracker->consumption();
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "limited-hit");
    reader->set_limit(4096 * sizeof(Centroid) - 1);
    Status status;
    std::thread worker([&] {
        ScopedInitThreadContext init_ctx;
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
        Block output;
        bool eos = false;
        status = source->get_block(state.get(), &output, &eos);
    });
    worker.join();
    EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, status.code());
    EXPECT_EQ(0, reader->consumption());
    EXPECT_EQ(stored, cache_tracker->consumption());
}

TEST_F(QueryCacheOperatorTest, PendingAliasesShareFirstReadAcrossBlocks) {
    ASSERT_NO_FATAL_FAILURE(init_pending_hit({1, 1}));
    Block a;
    Block b;
    bool eos = false;
    ASSERT_TRUE(source->get_block(state.get(), &a, &eos).ok());
    ASSERT_TRUE(source->get_block(state.get(), &b, &eos).ok());
    ASSERT_EQ(1, a.rows());
    ASSERT_EQ(1, b.rows());
    const auto& first = assert_cast<const ColumnQuantileState&>(*a.get_by_position(0).column);
    const auto& second = assert_cast<const ColumnQuantileState&>(*b.get_by_position(0).column);
    EXPECT_DOUBLE_EQ(0, first.get_element(0).get_value_by_percentile(0));
    QuantileState result = second.get_element(0);
    QuantileState singleton;
    singleton.add_value(4095);
    result.merge(singleton);
    // Reading the first alias also processes the second on a miss. Pending inputs give 4095.
    EXPECT_DOUBLE_EQ(4094.5, result.get_value_by_percentile(0.5));
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, InterleavedAliasesOutliveFirstBlock) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheOperatorTest, InterleavedAliasesOutliveFirstBlock) {
    ASSERT_NO_FATAL_FAILURE(init_pending_hit({1, 1}, 2));
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "two-aliases");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
    Block output;
    bool eos = false;
    ASSERT_TRUE(source->get_block(state.get(), &output, &eos).ok());
    ASSERT_EQ(2, output.rows());
    const auto& first = assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
    std::weak_ptr<void> even = first.get_element(0)._tdigest_ptr;
    std::weak_ptr<void> odd = first.get_element(1)._tdigest_ptr;
    EXPECT_DOUBLE_EQ(1, first.get_element(1).get_value_by_percentile(0));
    output.clear();

    ASSERT_TRUE(source->get_block(state.get(), &output, &eos).ok());
    ASSERT_EQ(2, output.rows());
    const auto& last = assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
    EXPECT_EQ(even.lock(), last.get_element(0)._tdigest_ptr);
    EXPECT_EQ(odd.lock(), last.get_element(1)._tdigest_ptr);
    EXPECT_DOUBLE_EQ(0, last.get_element(0).get_value_by_percentile(0));
    output.clear();
    EXPECT_TRUE(even.expired());
    EXPECT_TRUE(odd.expired());
    // The weak references do not keep centroid buffers alive.
    EXPECT_EQ(0, reader->consumption());
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, DistinctPendingHitsCopyOnOutput) {
    config::mem_tracker_consume_min_size_bytes = 1;
    config::crash_in_memory_tracker_inaccurate = true;
}

static void verify_distinct_hit_reads(const ColumnQuantileState& hits,
                                      const std::shared_ptr<MemTrackerLimiter>& reader) {
    const auto copied = reader->consumption();
    EXPECT_DOUBLE_EQ(0, hits.get_element(0).get_value_by_percentile(0));
    const auto one_read = reader->consumption();
    EXPECT_GT(one_read, copied);
    EXPECT_DOUBLE_EQ(33, hits.get_element(0).get_value_by_percentile(1));
    EXPECT_EQ(one_read, reader->consumption());
    EXPECT_DOUBLE_EQ(100, hits.get_element(1).get_value_by_percentile(0));
    EXPECT_GT(reader->consumption(), one_read);
}

TEST_F(QueryCacheOperatorTest, DistinctPendingHitsCopyOnOutput) {
    constexpr size_t kGroups = 64;
    std::vector<QuantileState> rows;
    rows.reserve(kGroups);
    for (size_t g = 0; g < kGroups; ++g) {
        // Compression 32 auto-compresses at 33. Sample 34 stays pending.
        auto& q = rows.emplace_back(32.0F);
        for (int i = 0; i < 34; ++i) {
            q.add_value(static_cast<double>(g * 100 + i));
        }
    }
    ASSERT_NO_FATAL_FAILURE(init_quantile_hit({1}, rows));

    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "distinct-hit");
    auto stranger = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "stranger");
    Block hit_block;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
        bool eos = false;
        ASSERT_TRUE(source->get_block(state.get(), &hit_block, &eos).ok());
        ASSERT_EQ(hit_block.rows(), kGroups);
        const auto& hits =
                assert_cast<const ColumnQuantileState&>(*hit_block.get_by_position(0).column);
        const auto entry = source_local_state->_cache_decision->handle.get_cache_total_bytes();
        const int64_t copied =
                entry - hit_block.allocated_bytes() - kGroups * QueryCache::digest_holder_bytes();
        EXPECT_GT(copied, 0);
        EXPECT_EQ(copied, reader->consumption());
        EXPECT_EQ(copied, reader->peak_consumption());
        verify_distinct_hit_reads(hits, reader);
    }

    // Even a foreign thread must release the buffers under the allocating reader.
    std::thread releaser([&] {
        ScopedInitThreadContext init_ctx;
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(stranger);
        hit_block.clear();
    });
    releaser.join();
    EXPECT_EQ(0, reader->consumption());
    EXPECT_EQ(0, stranger->consumption());
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, test_write_back_oom_preserves_query_output) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheOperatorTest, test_write_back_oom_preserves_query_output) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    auto string_type = std::make_shared<DataTypeString>();
    auto* row_desc = new MockRowDescriptor {{string_type}, &pool};
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "string_oom_digest";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    std::string cache_key;
    int64_t version = 0;
    ASSERT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    source->_row_descriptor = *row_desc;
    create_local_state();
    ASSERT_TRUE(source_local_state->_need_insert_cache);

    const std::string payload(65536, 'q');
    {
        auto col = ColumnString::create();
        col->insert_data(payload.data(), payload.size());
        Block input;
        input.insert({std::move(col), string_type, "s"});
        ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());
    }

    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();
    const auto previous_limit = cache_tracker->limit();
    Defer restore_limit {[&] { cache_tracker->set_limit(previous_limit); }};
    cache_tracker->set_limit(baseline + 4096);

    Block output;
    bool eos = false;
    Status st;
    std::thread reader([&] {
        ScopedInitThreadContext init_ctx;
        st = source->get_block(state.get(), &output, &eos);
    });
    reader.join();

    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(eos);
    ASSERT_EQ(output.rows(), 1);
    const auto& out_col = assert_cast<const ColumnString&>(*output.get_by_position(0).column);
    EXPECT_EQ(payload, out_col.get_data_at(0).to_string());
    EXPECT_FALSE(source_local_state->_need_insert_cache);
    EXPECT_TRUE(source_local_state->_local_cache_blocks.empty());

    doris::QueryCacheHandle handle;
    EXPECT_FALSE(query_cache->lookup(cache_key, version, &handle));
    EXPECT_EQ(baseline, cache_tracker->consumption());
}

static Status query_cache_get_block_under_process_oom(CacheSourceOperatorX* source,
                                                      RuntimeState* state, Block* output, bool* eos,
                                                      bool* wait_gc_after, int* gc_waits) {
    const int64_t saved_mem_limit = MemInfo::mem_limit();
    const int64_t saved_soft_limit = MemInfo::soft_mem_limit();
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("Allocator::sys_memory_check:wait_gc", [gc_waits](auto&&) { ++*gc_waits; });
    sp->enable_processing();
    Defer clear_sp {[&] {
        sp->disable_processing();
        sp->clear_call_back("Allocator::sys_memory_check:wait_gc");
    }};
    Status st;
    std::thread reader([&] {
        ScopedInitThreadContext init_ctx;
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        memory.enable_wait_gc();
        Defer restore_limits {[&] {
            MemInfo::set_mem_limit_for_test(saved_mem_limit);
            MemInfo::set_soft_mem_limit_for_test(saved_soft_limit);
        }};
        // Enough headroom for the small result block, too small for the cached copy.
        const int64_t tight_limit = GlobalMemoryArbitrator::process_memory_usage() + 4096;
        MemInfo::set_mem_limit_for_test(tight_limit);
        MemInfo::set_soft_mem_limit_for_test(tight_limit);
        st = source->get_block(state, output, eos);
        *wait_gc_after = memory.wait_gc();
    });
    reader.join();
    return st;
}

DORIS_TEST_CONFIG(QueryCacheOperatorTest, test_write_back_process_oom_preserves_wait_gc) {
    config::mem_tracker_consume_min_size_bytes = 1;
    config::thread_wait_gc_max_milliseconds = 200;
}

TEST_F(QueryCacheOperatorTest, test_write_back_process_oom_preserves_wait_gc) {
    sink = std::make_unique<CacheSinkOperatorX>();
    source = std::make_unique<CacheSourceOperatorX>();
    auto string_type = std::make_shared<DataTypeString>();
    auto* row_desc = new MockRowDescriptor {{string_type}, &pool};
    child_op->set_mock_row_desc(std::unique_ptr<MockRowDescriptor>(row_desc));
    EXPECT_TRUE(source->set_child(child_op));

    TQueryCacheParam cache_param;
    cache_param.node_id = 0;
    cache_param.digest = "string_process_oom_wait_gc";
    cache_param.output_slot_mapping[0] = 0;
    cache_param.tablet_to_range.insert({42, "test"});
    cache_param.force_refresh_query_cache = false;
    cache_param.entry_max_bytes = 1024 * 1024;
    cache_param.entry_max_rows = 1000;

    std::string cache_key;
    int64_t version = 0;
    ASSERT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());

    source->_cache_param = cache_param;
    source->_query_cache_runtime = std::make_shared<QueryCacheRuntime>(cache_param, query_cache);
    source->_row_descriptor = *row_desc;
    create_local_state();
    ASSERT_TRUE(source_local_state->_need_insert_cache);

    // Block 1 (64 KiB) is buffered for write-back before process memory pressure starts.
    {
        auto col = ColumnString::create();
        const std::string payload(65536, 'p');
        col->insert_data(payload.data(), payload.size());
        Block input;
        input.insert({std::move(col), string_type, "s"});
        ASSERT_TRUE(sink->sink(state.get(), &input, false).ok());
    }
    {
        Block first_output;
        bool eos = false;
        ASSERT_TRUE(source->get_block(state.get(), &first_output, &eos).ok());
        ASSERT_FALSE(eos);
        ASSERT_EQ(1, first_output.rows());
    }

    // Block 2 (tiny) triggers eos and write-back under tight process memory limit.
    {
        auto col = ColumnString::create();
        col->insert_data("ok", 2);
        Block input;
        input.insert({std::move(col), string_type, "s"});
        ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());
    }

    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();
    Block output;
    bool eos = false;
    bool wait_gc_after = false;
    int gc_waits = 0;
    Status st = query_cache_get_block_under_process_oom(source.get(), state.get(), &output, &eos,
                                                        &wait_gc_after, &gc_waits);
    // The failed write-back must not enter the allocator's GC wait, and the thread
    // keeps its own wait_gc setting afterwards.
    EXPECT_EQ(0, gc_waits);

    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(eos);
    EXPECT_TRUE(wait_gc_after);
    ASSERT_EQ(output.rows(), 1);
    const auto& out_col = assert_cast<const ColumnString&>(*output.get_by_position(0).column);
    EXPECT_EQ("ok", out_col.get_data_at(0).to_string());
    EXPECT_FALSE(source_local_state->_need_insert_cache);
    EXPECT_TRUE(source_local_state->_local_cache_blocks.empty());

    doris::QueryCacheHandle handle;
    EXPECT_FALSE(query_cache->lookup(cache_key, version, &handle));
    EXPECT_EQ(baseline, cache_tracker->consumption());
}

} // namespace doris
