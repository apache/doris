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

#include "runtime/query_cache/query_cache.h"

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "cloud/config.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/metrics/doris_metrics.h"
#include "common/status.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_file.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/data_type_string.h"
#include "core/value/quantile_state.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "json2pb/json_to_pb.h"
#include "runtime/memory/cache_policy.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "storage/data_dir.h"
#include "storage/options.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/storage_engine.h"
#include "storage/tablet/base_tablet.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "testutil/column_helper.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/lru_cache.h"
#include "util/tdigest.h"
#include "util/uid_util.h"

namespace doris {
class QueryCacheTest : public testing::Test {
public:
    void SetUp() override {}
};

TEST_F(QueryCacheTest, create_global_cache) {
    auto* cache = QueryCache::create_global_cache(1024 * 1024 * 1024, 16);
    delete cache;
}

TEST_F(QueryCacheTest, build_cache_key) {
    {
        std::vector<TScanRangeParams> scan_ranges;
        TScanRangeParams scan_range1;
        TPaloScanRange palp_scan_range1;
        palp_scan_range1.__set_tablet_id(1);
        palp_scan_range1.__set_version("100");
        scan_range1.scan_range.__set_palo_scan_range(palp_scan_range1);
        scan_ranges.emplace_back(scan_range1);

        TScanRangeParams scan_range2;
        TPaloScanRange palp_scan_range2;
        palp_scan_range2.__set_tablet_id(2);
        palp_scan_range2.__set_version("100");
        scan_range2.scan_range.__set_palo_scan_range(palp_scan_range2);
        scan_ranges.emplace_back(scan_range2);

        TQueryCacheParam cache_param;
        cache_param.__set_digest("test_digest");
        cache_param.tablet_to_range.insert({1, "range_abc"});
        cache_param.tablet_to_range.insert({2, "range_xyz"});
        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);
        std::cout << st.msg() << std::endl;
        EXPECT_FALSE(st.ok());
    }

    {
        std::vector<TScanRangeParams> scan_ranges;
        TScanRangeParams scan_range;
        TPaloScanRange palp_scan_range;
        palp_scan_range.__set_tablet_id(42);
        palp_scan_range.__set_version("114514");
        scan_range.scan_range.__set_palo_scan_range(palp_scan_range);
        scan_ranges.push_back(scan_range);
        TQueryCacheParam cache_param;
        cache_param.__set_digest("test_digest");
        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);
        std::cout << st.msg() << std::endl;
        std::cout << version << std::endl;
        EXPECT_FALSE(st.ok());
    }
    {
        std::vector<TScanRangeParams> scan_ranges;
        TScanRangeParams scan_range;
        TPaloScanRange palp_scan_range;
        palp_scan_range.__set_tablet_id(42);
        palp_scan_range.__set_version("114514");
        scan_range.scan_range.__set_palo_scan_range(palp_scan_range);
        scan_ranges.push_back(scan_range);
        TQueryCacheParam cache_param;
        cache_param.__set_digest("be ut");
        cache_param.tablet_to_range.insert({42, "test"});
        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);
        std::cout << st.msg() << std::endl;
        std::cout << version << std::endl;
        std::cout << cache_key << std::endl;
        EXPECT_TRUE(st.ok());
    }
}

TEST_F(QueryCacheTest, build_cache_key_multiple_tablets) {
    {
        std::vector<TScanRangeParams> scan_ranges;
        TScanRangeParams scan_range1;
        TPaloScanRange palp_scan_range1;
        palp_scan_range1.__set_tablet_id(3);
        palp_scan_range1.__set_version("100");
        scan_range1.scan_range.__set_palo_scan_range(palp_scan_range1);
        scan_ranges.push_back(scan_range1);

        TScanRangeParams scan_range2;
        TPaloScanRange palp_scan_range2;
        palp_scan_range2.__set_tablet_id(1);
        palp_scan_range2.__set_version("100");
        scan_range2.scan_range.__set_palo_scan_range(palp_scan_range2);
        scan_ranges.push_back(scan_range2);

        TScanRangeParams scan_range3;
        TPaloScanRange palp_scan_range3;
        palp_scan_range3.__set_tablet_id(2);
        palp_scan_range3.__set_version("100");
        scan_range3.scan_range.__set_palo_scan_range(palp_scan_range3);
        scan_ranges.push_back(scan_range3);

        TQueryCacheParam cache_param;
        cache_param.__set_digest("test_digest");
        cache_param.tablet_to_range.insert({1, "range_abc"});
        cache_param.tablet_to_range.insert({2, "range_abc"});
        cache_param.tablet_to_range.insert({3, "range_abc"});

        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);

        EXPECT_TRUE(st.ok());
        EXPECT_EQ(version, 100);

        int64_t expected_tablet1 = 1;
        int64_t expected_tablet2 = 2;
        int64_t expected_tablet3 = 3;
        std::string expected_key =
                "test_digest" +
                std::string(reinterpret_cast<char*>(&expected_tablet1), sizeof(expected_tablet1)) +
                std::string(reinterpret_cast<char*>(&expected_tablet2), sizeof(expected_tablet2)) +
                std::string(reinterpret_cast<char*>(&expected_tablet3), sizeof(expected_tablet3)) +
                "range_abc";

        EXPECT_EQ(cache_key, expected_key);
    }

    {
        std::vector<TScanRangeParams> scan_ranges;
        TScanRangeParams scan_range1;
        TPaloScanRange palp_scan_range1;
        palp_scan_range1.__set_tablet_id(1);
        palp_scan_range1.__set_version("100");
        scan_range1.scan_range.__set_palo_scan_range(palp_scan_range1);
        scan_ranges.push_back(scan_range1);

        TScanRangeParams scan_range2;
        TPaloScanRange palp_scan_range2;
        palp_scan_range2.__set_tablet_id(2);
        palp_scan_range2.__set_version("200");
        scan_range2.scan_range.__set_palo_scan_range(palp_scan_range2);
        scan_ranges.push_back(scan_range2);

        TQueryCacheParam cache_param;
        cache_param.__set_digest("test_digest");
        cache_param.tablet_to_range.insert({1, "range_abc"});
        cache_param.tablet_to_range.insert({2, "range_abc"});

        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);

        EXPECT_FALSE(st.ok());
        EXPECT_TRUE(st.msg().find("same version") != std::string::npos);
    }

    {
        std::vector<TScanRangeParams> scan_ranges;
        TScanRangeParams scan_range1;
        TPaloScanRange palp_scan_range1;
        palp_scan_range1.__set_tablet_id(1);
        palp_scan_range1.__set_version("100");
        scan_range1.scan_range.__set_palo_scan_range(palp_scan_range1);
        scan_ranges.push_back(scan_range1);

        TScanRangeParams scan_range2;
        TPaloScanRange palp_scan_range2;
        palp_scan_range2.__set_tablet_id(2);
        palp_scan_range2.__set_version("100");
        scan_range2.scan_range.__set_palo_scan_range(palp_scan_range2);
        scan_ranges.push_back(scan_range2);

        TQueryCacheParam cache_param;
        cache_param.__set_digest("test_digest");
        cache_param.tablet_to_range.insert({1, "range_abc"});
        cache_param.tablet_to_range.insert({2, "range_xyz"});

        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);

        EXPECT_FALSE(st.ok());
        EXPECT_TRUE(st.msg().find("same tablet_to_range") != std::string::npos);
    }

    {
        std::vector<TScanRangeParams> scan_ranges;
        TScanRangeParams scan_range1;
        TPaloScanRange palp_scan_range1;
        palp_scan_range1.__set_tablet_id(1);
        palp_scan_range1.__set_version("100");
        scan_range1.scan_range.__set_palo_scan_range(palp_scan_range1);
        scan_ranges.push_back(scan_range1);

        TScanRangeParams scan_range2;
        TPaloScanRange palp_scan_range2;
        palp_scan_range2.__set_tablet_id(2);
        palp_scan_range2.__set_version("100");
        scan_range2.scan_range.__set_palo_scan_range(palp_scan_range2);
        scan_ranges.push_back(scan_range2);

        TQueryCacheParam cache_param;
        cache_param.__set_digest("test_digest");
        cache_param.tablet_to_range.insert({1, "range_abc"});
        cache_param.tablet_to_range.insert({3, "range_abc"});

        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);

        EXPECT_FALSE(st.ok());
        EXPECT_TRUE(st.msg().find("Not find tablet") != std::string::npos);
    }

    {
        std::vector<TScanRangeParams> scan_ranges;
        TQueryCacheParam cache_param;
        cache_param.__set_digest("test_digest");
        std::string cache_key;
        int64_t version = 0;
        auto st = QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version);

        EXPECT_FALSE(st.ok());
        EXPECT_TRUE(st.msg().find("empty") != std::string::npos);
    }
}

TEST_F(QueryCacheTest, insert_and_lookup) {
    std::unique_ptr<QueryCache> query_cache {QueryCache::create_global_cache(1024 * 1024 * 1024)};
    std::string cache_key = "be ut";
    {
        //insert
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        *result.back() = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5});
        EXPECT_TRUE(query_cache->insert(cache_key, 42, result, {1, 2, 3}, 1).ok());
    }

    {
        //lookup
        std::unique_ptr<QueryCacheHandle> handle = std::make_unique<QueryCacheHandle>();
        ASSERT_TRUE(query_cache->lookup(cache_key, 42, handle.get()));
        EXPECT_FALSE(handle->has_digests());
        EXPECT_TRUE(ColumnHelper::block_equal(
                *handle->get_cache_result()->back(),
                ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5})));
        EXPECT_EQ(handle->get_cache_slot_orders()->size(), 3);
        EXPECT_EQ(handle->get_cache_version(), 42);

        QueryCacheHandle handle1 {std::move(*handle)};
        QueryCacheHandle handle2;
        handle2 = std::move(handle1);

        EXPECT_TRUE(ColumnHelper::block_equal(
                *handle2.get_cache_result()->back(),
                ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5})));
        EXPECT_EQ(handle2.get_cache_slot_orders()->size(), 3);
        EXPECT_EQ(handle2.get_cache_version(), 42);
    }
}

// A fresh source for each hit, even when the lookup returns the same cached block.
static Block read_cache_hit(const Block& cached) {
    auto output = MutableBlock::build_mutable_block(cached.clone_empty());
    THROW_IF_ERROR(output.merge(cached));
    QuantileState::CacheReader reader;
    reader.copy_pending_digests(output);
    return output.to_block();
}

static QuantileState first_hit_row(const Block& cached) {
    auto output = read_cache_hit(cached);
    return assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column)
            .get_element(0);
}

DORIS_TEST_CONFIG(QueryCacheTest, RetainedQuantilesAreChargedOncePerEntry) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheTest, RetainedQuantilesAreChargedOncePerEntry) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();
    auto producer = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "producer");
    int64_t block_bytes = 0;
    int64_t digest_bytes = 0;
    std::vector<uint8_t> expected;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(producer);
        QuantileState value;
        for (int i = 0; i < 4096; ++i) {
            value.add_value(i);
        }
        CacheResult input;
        for (int i = 0; i < 2; ++i) {
            auto column = ColumnQuantileState::create();
            column->get_data().assign(2, value);
            auto block = Block::create_unique();
            block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
            block_bytes += static_cast<int64_t>(block->allocated_bytes());
            input.emplace_back(std::move(block));
        }
        // Only the unprocessed centroids have allocated storage in a compact copy.
        const auto producer_before_insert = producer->consumption();
        digest_bytes = 4096 * sizeof(Centroid) + QuantileState::cache_holder_bytes();

        const auto charge = block_bytes + digest_bytes;
        ASSERT_TRUE(cache->insert("quantiles", 1, input, {0}, block_bytes, 0, charge - 1).ok());
        QueryCacheHandle handle;
        EXPECT_FALSE(cache->lookup("quantiles", 1, &handle));
        EXPECT_EQ(baseline, cache_tracker->consumption());
        ASSERT_TRUE(cache->insert("quantiles", 1, input, {0}, block_bytes, 0, charge).ok());
        ASSERT_TRUE(cache->lookup("quantiles", 1, &handle));
        EXPECT_EQ(producer_before_insert, producer->consumption());
        EXPECT_EQ(charge, handle.get_cache_total_bytes());
        EXPECT_EQ(block_bytes, cache->value_mem_consumption());
        auto& cached = *handle.get_cache_result();
        const auto get_row = [&](size_t block, size_t row) -> const QuantileState& {
            return assert_cast<const ColumnQuantileState&>(
                           *cached[block]->get_by_position(0).column)
                    .get_element(row);
        };
        EXPECT_NE(value._tdigest_ptr, get_row(0, 0)._tdigest_ptr);
        EXPECT_EQ(get_row(0, 0)._tdigest_ptr, get_row(1, 1)._tdigest_ptr);
        EXPECT_EQ(4, get_row(0, 0)._tdigest_ptr.use_count());
        expected.resize(value.get_serialized_size());
        ASSERT_EQ(expected.size(), value.serialize(expected.data()));
    }
    EXPECT_EQ(0, producer->consumption());
    EXPECT_EQ(baseline + digest_bytes, cache_tracker->consumption());
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "reader");
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
        QuantileState retained;
        QuantileState unread;
        const auto usage = cache->get_usage();
        {
            QueryCacheHandle handle;
            ASSERT_TRUE(cache->lookup("quantiles", 1, &handle));
            ASSERT_TRUE(handle.has_digests());
            const auto& cached = *handle.get_cache_result()->front();
            const auto& cached_row =
                    assert_cast<const ColumnQuantileState&>(*cached.get_by_position(0).column)
                            .get_element(0);
            // Plain copies (including incremental staging) keep the snapshot.
            QuantileState copy_of_snapshot = cached_row;
            EXPECT_EQ(cached_row._tdigest_ptr, copy_of_snapshot._tdigest_ptr);
            retained = first_hit_row(cached);
            unread = first_hit_row(cached);
            EXPECT_NE(retained._tdigest_ptr, cached_row._tdigest_ptr);
            EXPECT_NE(retained._tdigest_ptr, unread._tdigest_ptr);
            // Two independent hits each own one copy of the pending samples.
            constexpr int64_t pending_bytes = 2 * 4096 * sizeof(Centroid);
            EXPECT_EQ(pending_bytes, reader->consumption());
            // The first read builds an index. Subsequent reads reuse it.
            EXPECT_EQ(4095, retained.get_value_by_percentile(1));
            const auto reader_after_first_read = reader->consumption();
            EXPECT_GT(reader_after_first_read, pending_bytes);
            std::vector<uint8_t> serialized(retained.get_serialized_size());
            EXPECT_EQ(serialized.size(), retained.serialize(serialized.data()));
            EXPECT_EQ(expected, serialized);
            EXPECT_EQ(reader_after_first_read, reader->consumption());
            EXPECT_EQ(baseline + digest_bytes, cache_tracker->consumption());
            EXPECT_EQ(block_bytes + digest_bytes, handle.get_cache_total_bytes());
            EXPECT_EQ(usage, cache->get_usage());
            auto copy = retained;
            copy.add_value(5000);
            EXPECT_GT(reader->consumption(), reader_after_first_read);
            EXPECT_EQ(5000, copy.get_value_by_percentile(1));
        }
        // Even the unread hit owns its samples, so pruning frees the whole entry.
        cache->prune_all(true);
        EXPECT_EQ(0, cache->get_usage());
        EXPECT_EQ(usage, cache->profile()->get_counter("FreedMemory")->value());
        EXPECT_EQ(0, cache->value_mem_consumption());
        EXPECT_EQ(baseline, cache_tracker->consumption());
        EXPECT_EQ(4095, unread.get_value_by_percentile(1));
        EXPECT_EQ(baseline, cache_tracker->consumption());
        EXPECT_EQ(4095, retained.get_value_by_percentile(1));
    }
    EXPECT_EQ(0, reader->consumption());
    EXPECT_EQ(baseline, cache_tracker->consumption());
}

TEST_F(QueryCacheTest, PinnedReplacementTriggersStaleSweep) {
    auto cache = std::unique_ptr<QueryCache>(
            QueryCache::create_global_cache(2 * CACHE_MIN_PRUNE_SIZE, 1));
    CacheResult input;
    input.emplace_back(Block::create_unique());
    constexpr int64_t mb = 1 << 20;
    ASSERT_TRUE(cache->insert("old", 1, input, {}, CACHE_MIN_PRUNE_SIZE - mb).ok());
    {
        QueryCacheHandle old;
        ASSERT_TRUE(cache->lookup("old", 1, &old));
        reinterpret_cast<LRUHandle*>(old._handle)->last_visit_time = 0;
    }
    ASSERT_TRUE(cache->insert("refresh", 1, input, {}, 4 * mb).ok());
    QueryCacheHandle pinned;
    ASSERT_TRUE(cache->lookup("refresh", 1, &pinned));
    ASSERT_TRUE(cache->insert("refresh", 2, input, {}, mb / 4).ok());
    ASSERT_GT(cache->mem_consumption(), CACHE_MIN_PRUNE_SIZE);
    ASSERT_LT(cache->get_usage(), CACHE_MIN_PRUNE_SIZE);
    cache->prune_stale();
    EXPECT_EQ(1, cache->get_element_count());
    EXPECT_EQ(1, pinned.get_cache_version());
}

DORIS_TEST_CONFIG(QueryCacheTest, DistinctSmallSnapshotBudget) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheTest, DistinctSmallSnapshotBudget) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = tracker->consumption();
    CacheResult input;
    auto column = ColumnQuantileState::create();
    constexpr int groups = 64;
    int64_t buffers = 0;
    const auto header = sizeof(float) + sizeof(uint8_t) + TDigest(32).serialized_size();
    for (int i = 0; i < groups; ++i) {
        auto& state = column->get_data().emplace_back(32);
        for (int j = 0; j < 33; ++j) {
            state.add_value(i + j);
        }
        ASSERT_EQ(TDIGEST, state._type);
        // The wire payload contains exactly the elements copied into compact vectors.
        buffers += state.get_serialized_size() - header;
    }
    auto block = Block::create_unique();
    block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    const auto bytes = static_cast<int64_t>(block->allocated_bytes());
    input.emplace_back(std::move(block));
    ASSERT_TRUE(cache->insert("small", 1, input, {0}, bytes).ok());
    const auto retained = tracker->consumption() - baseline;
    EXPECT_EQ(retained, buffers + groups * QuantileState::cache_holder_bytes());
    EXPECT_GT(retained, buffers);
    cache->prune_all(true);
    EXPECT_EQ(baseline, tracker->consumption());
    EXPECT_FALSE(QuantileState::cache_digests_fit(input, retained - 1));
    EXPECT_TRUE(QuantileState::cache_digests_fit(input, retained));
    const int64_t exact = bytes + retained;
    ASSERT_TRUE(cache->insert("small", 2, input, {0}, bytes, 0, exact - 1).ok());
    EXPECT_EQ(0, cache->get_usage());
    ASSERT_TRUE(cache->insert("small", 2, input, {0}, bytes, 0, exact).ok());
    QueryCacheHandle hit;
    ASSERT_TRUE(cache->lookup("small", 2, &hit));
    EXPECT_EQ(exact, hit.get_cache_total_bytes());
    const auto& cached = assert_cast<const ColumnQuantileState&>(
                                 *hit.get_cache_result()->front()->get_by_position(0).column)
                                 .get_element(0);
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "processed-hit");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
    reader->set_limit(1);
    QuantileState copy = first_hit_row(*hit.get_cache_result()->front());
    EXPECT_EQ(0, copy.get_value_by_percentile(0));
    EXPECT_EQ(cached._tdigest_ptr, copy._tdigest_ptr);
    EXPECT_EQ(0, reader->consumption());
    reader->set_limit(-1);
    copy.add_value(100);
    EXPECT_NE(cached._tdigest_ptr, copy._tdigest_ptr);
    EXPECT_GT(reader->consumption(), 0);
    EXPECT_EQ(32, cached.get_value_by_percentile(1));
}

TEST_F(QueryCacheTest, ResidentQuantilesTriggerStaleSweep) {
    auto cache = std::unique_ptr<QueryCache>(
            QueryCache::create_global_cache(2 * CACHE_MIN_PRUNE_SIZE, 1));
    CacheResult input;
    auto column = ColumnQuantileState::create();
    auto& value = column->get_data().emplace_back();
    for (int i = 0; i < 4096; ++i) {
        value.add_value(i);
    }
    auto block = Block::create_unique();
    block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    input.emplace_back(std::move(block));
    // Supply a logical block charge just below the threshold. Only the digest
    // pushes resident usage over it; no 64 MiB test block is necessary.
    ASSERT_TRUE(cache->insert("stale", 1, input, {0}, CACHE_MIN_PRUNE_SIZE - 1024).ok());
    ASSERT_LT(cache->mem_consumption(), CACHE_MIN_PRUNE_SIZE);
    ASSERT_GT(cache->get_usage(), CACHE_MIN_PRUNE_SIZE);
    cache->prune_stale();
    EXPECT_EQ(1, cache->get_element_count());
    {
        QueryCacheHandle handle;
        ASSERT_TRUE(cache->lookup("stale", 1, &handle));
        reinterpret_cast<LRUHandle*>(handle._handle)->last_visit_time = 0;
    }
    cache->prune_stale();
    EXPECT_EQ(0, cache->get_usage());
    EXPECT_EQ(0, cache->mem_consumption());
}

DORIS_TEST_CONFIG(QueryCacheTest, SkipUncacheableQuantilesBeforeAllocation) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheTest, SkipUncacheableQuantilesBeforeAllocation) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = tracker->consumption();
    const auto writes_before = DorisMetrics::instance()->query_cache_write_back_total->value();
    CacheResult input;
    auto column = ColumnQuantileState::create();
    auto& row = column->get_data().emplace_back();
    for (int i = 0; i < 4096; ++i) {
        row.add_value(i);
    }
    auto block = Block::create_unique();
    block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    const auto bytes = static_cast<int64_t>(block->allocated_bytes());
    input.emplace_back(std::move(block));

    const auto previous_limit = tracker->limit();
    Defer restore {[&] { tracker->set_limit(previous_limit); }};
    // The column fits, but allocating even one pending digest would fail.
    tracker->set_limit(baseline + 4096);
    const int64_t charge = bytes + 4096 * sizeof(Centroid) + QuantileState::cache_holder_bytes();
    std::thread writer([&] {
        EXPECT_TRUE(cache->insert("zero", 1, input, {0}, bytes, 0, bytes).ok());
        EXPECT_TRUE(cache->insert("short", 1, input, {0}, bytes, 0, charge - 1).ok());
    });
    writer.join();
    EXPECT_EQ(0, cache->get_usage());
    cache.reset();
    auto disabled = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(0, 1));
    std::thread disabled_writer([&] {
        EXPECT_TRUE(disabled->insert("disabled", 1, input, {0}, bytes, 0, charge).ok());
    });
    disabled_writer.join();
    EXPECT_EQ(writes_before + 3, DorisMetrics::instance()->query_cache_write_back_total->value());
    EXPECT_EQ(baseline, tracker->consumption());
}

DORIS_TEST_CONFIG(QueryCacheTest, SkipOverBudgetMultiDigestBeforeAllocation) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheTest, SkipOverBudgetMultiDigestBeforeAllocation) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = tracker->consumption();

    auto make_multi_digest_input = [](size_t count, int64_t* block_bytes) {
        CacheResult input;
        auto column = ColumnQuantileState::create();
        auto& rows = column->get_data();
        rows.resize(count);
        for (size_t r = 0; r < count; ++r) {
            for (int i = 0; i < 4096; ++i) {
                rows[r].add_value(i + static_cast<int>(r));
            }
        }
        auto block = Block::create_unique();
        block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
        *block_bytes = static_cast<int64_t>(block->allocated_bytes());
        input.emplace_back(std::move(block));
        return input;
    };

    const int64_t one_digest =
            4096 * static_cast<int64_t>(sizeof(Centroid)) + QuantileState::cache_holder_bytes();
    int64_t two_bytes = 0;
    auto two_input = make_multi_digest_input(2, &two_bytes);
    int64_t three_bytes = 0;
    auto three_input = make_multi_digest_input(3, &three_bytes);

    const auto previous_limit = tracker->limit();
    Defer restore {[&] { tracker->set_limit(previous_limit); }};
    // Enough for small metadata/block staging, too small to allocate even one digest copy.
    tracker->set_limit(baseline + 4096);

    Status two_st;
    Status three_st;
    std::thread writer([&] {
        // Budget fits one digest, not two.
        two_st = cache->insert("two", 1, two_input, {0}, two_bytes, 0,
                               two_bytes + one_digest + 4096);
        // Budget fits two digests, not three.
        three_st = cache->insert("three", 1, three_input, {0}, three_bytes, 0,
                                 three_bytes + 2 * one_digest + 4096);
    });
    writer.join();

    EXPECT_TRUE(two_st.ok()) << two_st.to_string();
    EXPECT_TRUE(three_st.ok()) << three_st.to_string();
    EXPECT_EQ(0, cache->get_usage());
    EXPECT_EQ(baseline, tracker->consumption());
}

static void verify_refreshed_array_aliases(const Block& previous, const Block& cached,
                                           size_t aliases) {
    auto rows = [](const Block& block) -> const ColumnQuantileState& {
        const auto& column = *block.get_by_position(0).column;
        const auto& nested = assert_cast<const ColumnArray&>(column).get_data();
        return assert_cast<const ColumnQuantileState&>(
                assert_cast<const ColumnNullable&>(nested).get_nested_column());
    };
    const auto& refreshed = rows(cached);
    ASSERT_EQ(aliases, refreshed.size());
    EXPECT_EQ(refreshed.get_element(0)._tdigest_ptr,
              refreshed.get_element(aliases - 1)._tdigest_ptr);
    EXPECT_NE(refreshed.get_element(0)._tdigest_ptr, rows(previous).get_element(0)._tdigest_ptr);

    // The reader also has to find pending aliases under Array(Nullable(...)).
    auto output = read_cache_hit(cached);
    const auto& hits = rows(output);
    ASSERT_EQ(aliases, hits.size());
    EXPECT_NE(hits.get_element(0)._tdigest_ptr, refreshed.get_element(0)._tdigest_ptr);
    EXPECT_EQ(hits.get_element(0)._tdigest_ptr, hits.get_element(aliases - 1)._tdigest_ptr);
}

DORIS_TEST_CONFIG(QueryCacheTest, IncrementalRefreshReusesPendingArrayAliases) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheTest, IncrementalRefreshReusesPendingArrayAliases) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = tracker->consumption();
    // A single array_agg partial can hold hundreds of aliases of a constant argument.
    constexpr size_t aliases = 512;
    QuantileState value;
    for (int i = 0; i < 4096; ++i) {
        value.add_value(i);
    }
    auto values = ColumnQuantileState::create();
    values->get_data().assign(aliases, value);
    auto elements = ColumnNullable::create(std::move(values), ColumnUInt8::create(aliases, 0));
    auto array = ColumnArray::create(std::move(elements),
                                     ColumnArray::ColumnOffsets::create(1, aliases));
    CacheResult input;
    auto& block = input.emplace_back(Block::create_unique());
    block->insert({std::move(array),
                   std::make_shared<DataTypeArray>(std::make_shared<DataTypeQuantileState>()),
                   "a"});
    const auto bytes = static_cast<int64_t>(block->allocated_bytes());
    const int64_t charge = bytes + 4096 * sizeof(Centroid) + QuantileState::cache_holder_bytes();
    ASSERT_TRUE(cache->insert("array", 1, input, {0}, bytes, 0, charge).ok());
    QueryCacheHandle old;
    ASSERT_TRUE(cache->lookup("array", 1, &old));
    const auto stored = tracker->consumption();
    ASSERT_GT(stored, baseline);
    {
        // Allow one more snapshot and bounded staging space for all 512 aliases.
        const auto limit = tracker->limit();
        Defer restore {[&] { tracker->set_limit(limit); }};
        tracker->set_limit(stored + (stored - baseline) + 4096);
        Status status;
        std::thread writer([&] {
            status = cache->insert("array", 2, *old.get_cache_result(), {0}, bytes, 1, charge);
        });
        writer.join();
        ASSERT_TRUE(status.ok()) << status;
    }
    QueryCacheHandle updated;
    ASSERT_TRUE(cache->lookup("array", 2, &updated));
    EXPECT_EQ(charge, updated.get_cache_total_bytes());
    verify_refreshed_array_aliases(*old.get_cache_result()->front(),
                                   *updated.get_cache_result()->front(), aliases);
    EXPECT_EQ(2 * (stored - baseline), tracker->consumption() - baseline);
}

DORIS_TEST_CONFIG(QueryCacheTest, FailedQuantileWriteBackKeepsPreviousEntry) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

static std::pair<double, std::vector<uint8_t>> union_median_and_bytes(
        const QuantileState& source, const QuantileState& singleton, bool read_before_union) {
    QuantileState state = source;
    QuantileState merged = state;
    if (read_before_union) {
        EXPECT_DOUBLE_EQ(0.0, state.get_value_by_percentile(0.0));
    }
    merged.merge(singleton);
    const double median = merged.get_value_by_percentile(0.5);
    std::vector<uint8_t> bytes(merged.get_serialized_size());
    EXPECT_EQ(bytes.size(), merged.serialize(bytes.data()));
    return {median, std::move(bytes)};
}

DORIS_TEST_CONFIG(QueryCacheTest, SkipOversizedShardEntryAndPreserveLruKHistory) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

static CacheResult make_string_cache_result(size_t payload_bytes, int64_t* block_bytes) {
    auto column = ColumnString::create();
    column->insert_data(std::string(payload_bytes, 'x').data(), payload_bytes);
    auto block = Block::create_unique();
    block->insert({std::move(column), std::make_shared<DataTypeString>(), "s"});
    *block_bytes = static_cast<int64_t>(block->allocated_bytes());
    CacheResult res;
    res.emplace_back(std::move(block));
    return res;
}

TEST_F(QueryCacheTest, SkipOversizedShardEntryAndPreserveLruKHistory) {
    // 1 shard of 24 KiB, while session entry_max_bytes defaults to 5 MiB.
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(24 * 1024, 1));
    const auto tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();

    int64_t ignored_bytes = 0;
    auto small = make_string_cache_result(64, &ignored_bytes);
    ASSERT_TRUE(cache->insert("filler", 1, small, {0}, 10 * 1024).ok());
    {
        QueryCacheHandle h;
        ASSERT_TRUE(cache->lookup("filler", 1, &h));
    }

    // First visit of "warm" (16 KiB): 10 KiB + 16 KiB > 24 KiB, so "warm" enters LRU-K visits.
    ASSERT_TRUE(cache->insert("warm", 1, small, {0}, 16 * 1024).ok());
    {
        QueryCacheHandle h;
        EXPECT_FALSE(cache->lookup("warm", 1, &h));
    }

    // A 32 KiB pending quantile result fits entry_max_bytes (5 MiB) but exceeds the 24 KiB
    // shard capacity. It must be skipped before digest allocation AND must not wipe "warm".
    CacheResult oversized;
    auto qcol = ColumnQuantileState::create();
    auto& q = qcol->get_data().emplace_back();
    for (int i = 0; i < 4096; ++i) {
        q.add_value(i);
    }
    auto qblock = Block::create_unique();
    qblock->insert({std::move(qcol), std::make_shared<DataTypeQuantileState>(), "q"});
    const auto q_block_bytes = static_cast<int64_t>(qblock->allocated_bytes());
    oversized.emplace_back(std::move(qblock));

    const auto baseline = tracker->consumption();
    const auto prev_limit = tracker->limit();
    Defer restore {[&] { tracker->set_limit(prev_limit); }};
    tracker->set_limit(baseline + 4096);

    Status oversized_st;
    std::thread writer([&] {
        oversized_st =
                cache->insert("oversized", 1, oversized, {0}, q_block_bytes, 0, 5 * 1024 * 1024);
    });
    writer.join();
    EXPECT_TRUE(oversized_st.ok()) << oversized_st.to_string();
    EXPECT_EQ(baseline, tracker->consumption());

    // Direct oversized insert into the underlying LRU-K shard must also keep "warm"'s visit.
    tracker->set_limit(prev_limit);
    {
        auto* raw_val = new QueryCache::CacheValue(1, CacheResult {}, {0}, 0, 32 * 1024);
        QueryCacheHandle huge(cache.get(),
                              cache->LRUCachePolicy::insert("huge-raw", raw_val, 32 * 1024,
                                                            32 * 1024, CachePriority::NORMAL));
    }

    // Second visit of "warm" must now be admitted because its first visit was preserved.
    ASSERT_TRUE(cache->insert("warm", 1, small, {0}, 16 * 1024).ok());
    QueryCacheHandle warm_handle;
    EXPECT_TRUE(cache->lookup("warm", 1, &warm_handle));
}

TEST_F(QueryCacheTest, CachedPendingQuantilePreservesDownstreamUnion) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();

    QuantileState group(2048);
    for (int i = 0; i < 4096; ++i) {
        group.add_value(static_cast<double>(i * 2));
    }
    QuantileState singleton(2048);
    singleton.add_value(4095.0);

    const auto [miss_median, miss_bytes] = union_median_and_bytes(group, singleton, false);
    EXPECT_DOUBLE_EQ(4095.0, miss_median);

    CacheResult input;
    auto column = ColumnQuantileState::create();
    column->get_data().push_back(group);
    auto block = Block::create_unique();
    block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    const auto block_bytes = static_cast<int64_t>(block->allocated_bytes());
    input.emplace_back(std::move(block));

    ASSERT_TRUE(cache->insert("pending-union", 1, input, {0}, block_bytes).ok());
    const auto stored = cache_tracker->consumption();
    ASSERT_GT(stored, baseline);

    QueryCacheHandle handle;
    ASSERT_TRUE(cache->lookup("pending-union", 1, &handle));
    const auto& cached = *handle.get_cache_result()->front();

    // Hit without an intervening read preserves pending samples.
    const auto [hit_median, hit_bytes] =
            union_median_and_bytes(first_hit_row(cached), singleton, false);
    EXPECT_DOUBLE_EQ(miss_median, hit_median);
    EXPECT_EQ(miss_bytes, hit_bytes);

    // Hit with a preceding scalar read matches a miss on its own copy.
    const auto [miss_read_median, miss_read_bytes] = union_median_and_bytes(group, singleton, true);
    EXPECT_DOUBLE_EQ(4094.5, miss_read_median);
    const auto [hit_read_median, hit_read_bytes] =
            union_median_and_bytes(first_hit_row(cached), singleton, true);
    EXPECT_DOUBLE_EQ(miss_read_median, hit_read_median);
    EXPECT_EQ(miss_read_bytes, hit_read_bytes);

    // A later independent hit without a preceding read still observes the pending snapshot.
    const auto [second_hit_median, second_hit_bytes] =
            union_median_and_bytes(first_hit_row(cached), singleton, false);
    EXPECT_DOUBLE_EQ(miss_median, second_hit_median);
    EXPECT_EQ(miss_bytes, second_hit_bytes);
    EXPECT_EQ(stored, cache_tracker->consumption());
}

static void run_concurrent_read_and_merge(const Block& cached, const QuantileState& singleton,
                                          const std::shared_ptr<MemTrackerLimiter>& reader) {
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
    QuantileState hit = first_hit_row(cached);
    QuantileState sibling = hit;
    QuantileState batch_copy = hit;

    constexpr auto timeout = std::chrono::seconds(10);
    std::promise<void> entered_compress;
    std::promise<void> entered_detach;
    std::promise<void> batch_retained;
    std::promise<void> release_compress;
    auto release_future = release_compress.get_future();
    std::atomic<bool> signaled {false};

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard compress_guard;
    SyncPoint::CallbackGuard detach_guard;
    sync->set_call_back(
            "QuantileState::read_processed:compress",
            [&](auto&&) {
                if (!signaled.exchange(true)) {
                    entered_compress.set_value();
                    EXPECT_EQ(std::future_status::ready, release_future.wait_for(3 * timeout));
                }
            },
            &compress_guard);
    sync->set_call_back(
            "QuantileState::detach:before_lock", [&](auto&&) { entered_detach.set_value(); },
            &detach_guard);
    sync->enable_processing();
    Defer disable_sync {[&] { sync->disable_processing(); }};

    double read_min = -1.0;
    double merged_median = -1.0;
    {
        std::jthread reader_thread;
        std::jthread merge_thread;
        std::jthread retain_thread;
        // Release the writer lock before joining any started threads, even on ASSERT timeout.
        Defer release {[&] { release_compress.set_value(); }};
        reader_thread = std::jthread([&] {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
            read_min = hit.get_value_by_percentile(0.0);
        });
        ASSERT_EQ(std::future_status::ready, entered_compress.get_future().wait_for(timeout));

        merge_thread = std::jthread([&] {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
            QuantileState acc = singleton;
            acc.merge(sibling);
            merged_median = acc.get_value_by_percentile(0.5);
        });
        retain_thread = std::jthread([&] {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
            auto col = ColumnQuantileState::create();
            col->get_data().push_back(batch_copy);
            Block b;
            b.insert({std::move(col), std::make_shared<DataTypeQuantileState>(), "q"});
            MutableBlock mb(std::move(b));
            // Ownership is immutable, so retaining a local digest need not wait for compression.
            QuantileState::own_batch_digests(mb, 0);
            batch_retained.set_value();
        });
        ASSERT_EQ(std::future_status::ready, entered_detach.get_future().wait_for(timeout));
        ASSERT_EQ(std::future_status::ready, batch_retained.get_future().wait_for(timeout));
    }
    EXPECT_DOUBLE_EQ(0.0, read_min);
    // The merge waits for the first read to finish compression.
    EXPECT_DOUBLE_EQ(4094.5, merged_median);
}

TEST_F(QueryCacheTest, ConcurrentFirstReadAndMergeOnSharedCacheHit) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();

    QuantileState group(2048);
    for (int i = 0; i < 4096; ++i) {
        group.add_value(static_cast<double>(i * 2));
    }
    QuantileState singleton(2048);
    singleton.add_value(4095.0);

    CacheResult input;
    auto col = ColumnQuantileState::create();
    col->get_data().push_back(group);
    auto block = Block::create_unique();
    block->insert({std::move(col), std::make_shared<DataTypeQuantileState>(), "q"});
    const auto block_bytes = static_cast<int64_t>(block->allocated_bytes());
    input.emplace_back(std::move(block));

    ASSERT_TRUE(cache->insert("concurrent-hit", 1, input, {0}, block_bytes).ok());
    const auto stored = cache_tracker->consumption();

    QueryCacheHandle handle;
    ASSERT_TRUE(cache->lookup("concurrent-hit", 1, &handle));
    const auto& cached = *handle.get_cache_result()->front();

    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "conc-reader");
    ASSERT_NO_FATAL_FAILURE(run_concurrent_read_and_merge(cached, singleton, reader));
    EXPECT_EQ(0, reader->consumption());
    EXPECT_EQ(stored, cache_tracker->consumption());
}

TEST_F(QueryCacheTest, FailedQuantileWriteBackKeepsPreviousEntry) {
    auto cache = std::unique_ptr<QueryCache>(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = tracker->consumption();
    CacheResult input;
    auto column = ColumnQuantileState::create();
    auto& rows = column->get_data();
    rows.resize(2);
    for (int i = 0; i < 4096; ++i) {
        rows[0].add_value(i);
        rows[1].add_value(i + 1);
    }
    // A hit shares the processed first row and copies the pending second row.
    const auto header = sizeof(float) + sizeof(uint8_t) + TDigest(2048).serialized_size();
    const int64_t held =
            rows[0].get_serialized_size() - header + QuantileState::cache_holder_bytes();
    auto block = Block::create_unique();
    block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    const auto bytes = static_cast<int64_t>(block->allocated_bytes());
    input.emplace_back(std::move(block));
    ASSERT_TRUE(cache->insert("replace", 1, input, {0}, bytes).ok());
    const auto stored = tracker->consumption();
    ASSERT_GT(stored, baseline);
    {
        // Leave room for one compact copy and its map node, but not the second copy.
        const auto previous_limit = tracker->limit();
        Defer restore {[&] { tracker->set_limit(previous_limit); }};
        tracker->set_limit(stored + held + 4096);
        Status status;
        std::thread writer([&] { status = cache->insert("replace", 2, input, {0}, bytes); });
        writer.join();
        EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, status.code());
        EXPECT_EQ(stored, tracker->consumption());
    }
    {
        QueryCacheHandle old;
        ASSERT_TRUE(cache->lookup("replace", 1, &old));
        // Incremental write-back must not share buffers with the independently pinned entry.
        ASSERT_TRUE(cache->insert("replace", 2, *old.get_cache_result(), {0}, bytes).ok());
        QueryCacheHandle updated;
        ASSERT_TRUE(cache->lookup("replace", 2, &updated));
        auto first_holder = [](QueryCacheHandle& handle) {
            return assert_cast<const ColumnQuantileState&>(
                           *handle.get_cache_result()->front()->get_by_position(0).column)
                    .get_element(0)
                    ._tdigest_ptr;
        };
        EXPECT_NE(first_holder(old), first_holder(updated));
        EXPECT_EQ(2 * (stored - baseline), tracker->consumption() - baseline);
    }
    EXPECT_EQ(stored, tracker->consumption());
    const auto usage = cache->get_usage();
    {
        QuantileState retained;
        {
            QueryCacheHandle handle;
            ASSERT_TRUE(cache->lookup("replace", 2, &handle));
            retained = first_hit_row(*handle.get_cache_result()->front());
        }
        // Shrinking capacity releases the second digest, but the first survives.
        EXPECT_EQ(1, cache->adjust_capacity_weighted(0));
        EXPECT_EQ(0, cache->get_usage());
        EXPECT_EQ(usage - held, cache->profile()->get_counter("FreedMemory")->value());
        EXPECT_EQ(baseline + held, tracker->consumption());
    }
    EXPECT_EQ(baseline, tracker->consumption());
}

DORIS_TEST_CONFIG(QueryCacheTest, PruneAllSwitchesToQueryCacheMemTracker) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheTest, PruneAllSwitchesToQueryCacheMemTracker) {
    auto cache = std::make_unique<QueryCache>(1024 * 1024, 1);
    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();
    auto other_tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "unrelated-prune");

    {
        CacheResult input;
        input.push_back(std::make_unique<Block>());
        auto col = ColumnString::create();
        const std::string payload(65536, 'p');
        col->insert_data(payload.data(), payload.size());
        input.back()->insert({std::move(col), std::make_shared<DataTypeString>(), "s"});
        EXPECT_TRUE(cache->insert("prune-all-key", 1, input, {0}, 65536).ok());
    }
    EXPECT_GT(cache_tracker->consumption(), baseline);

    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(other_tracker);
        cache->prune_all(true);
    }
    EXPECT_EQ(0, other_tracker->consumption());
    EXPECT_EQ(baseline, cache_tracker->consumption());
}

TEST_F(QueryCacheTest, SkipOversizedShardEntryPreservesLruKHistory) {
    auto cache = std::make_unique<QueryCache>(24 * 1024, 1);
    auto make_small_result = []() {
        CacheResult result;
        result.push_back(std::make_unique<Block>(ColumnHelper::create_block<DataTypeInt64>({1})));
        return result;
    };

    {
        auto filler = make_small_result();
        EXPECT_TRUE(cache->insert("filler", 1, filler, {0}, 10 * 1024).ok());
    }
    {
        auto warm = make_small_result();
        EXPECT_TRUE(cache->insert("warm", 1, warm, {0}, 16 * 1024).ok());
    }
    QueryCacheHandle handle;
    // Free resident entries under the cache limiter that charged them, also on early exit.
    Defer prune_entries {[&] {
        handle = QueryCacheHandle();
        cache->prune_all(true);
    }};
    ASSERT_FALSE(cache->lookup("warm", 1, &handle));

    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto previous_limit = cache_tracker->limit();
    Defer restore_limit {[&] { cache_tracker->set_limit(previous_limit); }};
    {
        CacheResult oversized;
        oversized.push_back(std::make_unique<Block>());
        auto col = ColumnString::create();
        const std::string payload(32 * 1024, 'o');
        col->insert_data(payload.data(), payload.size());
        oversized.back()->insert({std::move(col), std::make_shared<DataTypeString>(), "s"});
        // Must skip before staging the 32 KiB block; a tight limit verifies no copy occurs.
        cache_tracker->set_limit(cache_tracker->consumption() + 4096);
        EXPECT_TRUE(cache->insert("oversized", 1, oversized, {0}, 32 * 1024).ok());
        cache_tracker->set_limit(previous_limit);
    }
    EXPECT_FALSE(cache->lookup("oversized", 1, &handle));

    // Second insert of warm must still find its visit history and admit the entry.
    {
        auto warm = make_small_result();
        EXPECT_TRUE(cache->insert("warm", 1, warm, {0}, 16 * 1024).ok());
    }
    EXPECT_TRUE(cache->lookup("warm", 1, &handle));
}

DORIS_TEST_CONFIG(QueryCacheTest, InsertOomReturnsErrorInsteadOfCrashing) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(QueryCacheTest, InsertOomReturnsErrorInsteadOfCrashing) {
    auto cache = std::make_unique<QueryCache>(1024 * 1024, 1);
    const auto cache_tracker = ExecEnv::GetInstance()->query_cache_mem_tracker();
    const auto baseline = cache_tracker->consumption();
    const auto previous_limit = cache_tracker->limit();
    Defer restore_limit {[&] { cache_tracker->set_limit(previous_limit); }};

    auto make_large_result = []() {
        CacheResult result;
        result.push_back(std::make_unique<Block>());
        auto col = ColumnString::create();
        const std::string payload(65536, 'm');
        col->insert_data(payload.data(), payload.size());
        result.back()->insert({std::move(col), std::make_shared<DataTypeString>(), "s"});
        return result;
    };

    // The entry fits the shard, but copying it exceeds the query cache tracker limit.
    // insert() returns MEM_LIMIT_EXCEEDED instead of crashing on DORIS_CHECK.
    {
        auto input = make_large_result();
        cache_tracker->set_limit(baseline + 4096);
        Status st;
        std::thread writer([&] {
            ScopedInitThreadContext init_ctx;
            st = cache->insert("oom-entry", 1, input, {0}, 65536);
        });
        writer.join();
        cache_tracker->set_limit(previous_limit);
        EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, st.code()) << st;
        QueryCacheHandle handle;
        EXPECT_FALSE(cache->lookup("oom-entry", 1, &handle));
        EXPECT_EQ(baseline, cache_tracker->consumption());
    }
}

TEST_F(QueryCacheTest, FilePayloadInsertLookupOwnsAllChildren) {
    // Keep both versioned payloads within one shard's budget so LRU-K admission
    // does not mask the value-ownership and replacement checks below.
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024, 1));
    const auto type = make_nullable(std::make_shared<DataTypeFile>());
    const std::string bytes = std::string("\0\xff\x80", 3) + std::string(4096, 'q');
    auto column = type->create_column();
    File value {Field::create_field<TYPE_STRING>("s3://bucket/a%2Fb?versionId=cache"),
                Field::create_field<TYPE_BIGINT>(7),
                Field::create_field<TYPE_BIGINT>(4099),
                Field::create_field<TYPE_STRING>("application/octet-stream"),
                Field::create_field<TYPE_STRING>("ETAG:cache"),
                Field::create_field<TYPE_VARBINARY>(StringView(bytes))};
    column->insert(Field::create_field<TYPE_FILE>(value));
    value[5] = Field::create_field<TYPE_VARBINARY>(StringView());
    column->insert(Field::create_field<TYPE_FILE>(value));
    for (size_t child = 1; child < value.size(); ++child) {
        value[child] = Field();
    }
    column->insert(Field::create_field<TYPE_FILE>(value));
    column->insert_default();

    auto expect_payload = [&](const Block& block) {
        ASSERT_EQ(block.rows(), 4);
        ASSERT_EQ(block.columns(), 1);
        ASSERT_TRUE(block.get_by_position(0).type->equals(*type));
        const auto& nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        const auto& file = assert_cast<const ColumnFile&>(nullable.get_nested_column());
        ASSERT_EQ(file.get_columns().size(), 6);
        EXPECT_TRUE(nullable.is_null_at(3));
        for (size_t row = 0; row < 3; ++row) {
            ASSERT_FALSE(nullable.is_null_at(row));
            const auto actual = file[row];
            ASSERT_EQ(actual.get_type(), TYPE_FILE);
            const auto& fields = actual.get<TYPE_FILE>();
            ASSERT_EQ(fields.size(), 6);
            EXPECT_EQ(fields[0].get<TYPE_STRING>(), "s3://bucket/a%2Fb?versionId=cache");
            if (row == 2) {
                for (size_t child = 1; child < fields.size(); ++child) {
                    EXPECT_TRUE(fields[child].is_null());
                }
            } else {
                EXPECT_EQ(fields[1].get<TYPE_BIGINT>(), 7);
                EXPECT_EQ(fields[2].get<TYPE_BIGINT>(), 4099);
                EXPECT_EQ(fields[3].get<TYPE_STRING>(), "application/octet-stream");
                EXPECT_EQ(fields[4].get<TYPE_STRING>(), "ETAG:cache");
                ASSERT_FALSE(fields[5].is_null());
                EXPECT_EQ(fields[5].get<TYPE_VARBINARY>().to_string_ref().to_string(),
                          row == 0 ? bytes : std::string());
            }
        }
    };

    CacheResult input;
    input.emplace_back(std::make_unique<Block>());
    input.back()->insert({std::move(column), type, "f"});
    EXPECT_TRUE(
            cache->insert("file-payload", 42, input, {17}, input.back()->allocated_bytes()).ok());
    QueryCacheHandle handle;
    ASSERT_TRUE(cache->lookup("file-payload", 42, &handle));
    ASSERT_EQ(handle.get_cache_result()->size(), 1);
    EXPECT_EQ(*handle.get_cache_slot_orders(), (std::vector<int> {17}));
    EXPECT_EQ(handle.get_cache_total_rows(), 4);
    const auto& original = assert_cast<const ColumnFile&>(
            assert_cast<const ColumnNullable&>(*input.front()->get_by_position(0).column)
                    .get_nested_column());
    const auto& cached = assert_cast<const ColumnFile&>(
            assert_cast<const ColumnNullable&>(
                    *handle.get_cache_result()->front()->get_by_position(0).column)
                    .get_nested_column());
    for (size_t child = 0; child < 6; ++child) {
        EXPECT_NE(&original.get_column(child), &cached.get_column(child));
    }
    EXPECT_NE(original.get_column(5).get_data_at(0).data, cached.get_column(5).get_data_at(0).data);
    // Reuse the producer's block and release its storage before another lookup.
    input.front()->clear_column_data(1);
    input.front()->get_by_position(0).column->assert_mutable()->insert_default();
    input.clear();
    expect_payload(*handle.get_cache_result()->front());
    {
        QueryCacheHandle again;
        ASSERT_TRUE(cache->lookup("file-payload", 42, &again));
        expect_payload(*again.get_cache_result()->front());
    }
    QueryCacheHandle wrong_version;
    EXPECT_FALSE(cache->lookup("file-payload", 43, &wrong_version));

    CacheResult replacement;
    replacement.emplace_back(std::make_unique<Block>());
    auto null_column = type->create_column();
    null_column->insert_default();
    replacement.back()->insert({std::move(null_column), type, "f"});
    EXPECT_TRUE(cache->insert("file-payload", 43, replacement, {17},
                              replacement.back()->allocated_bytes())
                        .ok());
    replacement.clear();
    // Replacement must not invalidate a pinned old entry's FILE children/inline arena.
    QueryCacheHandle pinned(std::move(handle));
    expect_payload(*pinned.get_cache_result()->front());
    QueryCacheHandle latest;
    ASSERT_TRUE(cache->lookup("file-payload", 43, &latest));
    EXPECT_EQ(latest.get_cache_total_rows(), 1);
    EXPECT_TRUE(latest.get_cache_result()->front()->get_by_position(0).column->is_null_at(0));
}

// ./run-be-ut.sh --run --filter=DataQueueTest.*

namespace {

std::vector<TScanRangeParams> make_scan_ranges(int64_t tablet_id, const std::string& version) {
    std::vector<TScanRangeParams> scan_ranges;
    TScanRangeParams scan_range;
    TPaloScanRange palo_scan_range;
    palo_scan_range.__set_tablet_id(tablet_id);
    palo_scan_range.__set_version(version);
    scan_range.scan_range.__set_palo_scan_range(palo_scan_range);
    scan_ranges.push_back(scan_range);
    return scan_ranges;
}

TQueryCacheParam make_cache_param(int64_t tablet_id) {
    TQueryCacheParam cache_param;
    cache_param.__set_digest("runtime_test_digest");
    cache_param.tablet_to_range.insert({tablet_id, "range"});
    // FE always sets the entry limits; keep them roomy so decision tests do
    // not trip the write-back feasibility check unintentionally.
    cache_param.__set_entry_max_bytes(1024 * 1024);
    cache_param.__set_entry_max_rows(100000);
    return cache_param;
}

void insert_entry(QueryCache* cache, const std::string& cache_key, int64_t version,
                  int64_t delta_count) {
    CacheResult result;
    result.push_back(std::make_unique<Block>());
    *result.back() = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
    EXPECT_TRUE(cache->insert(cache_key, version, result, {0}, 1, delta_count).ok());
}

} // namespace

TEST_F(QueryCacheTest, runtime_decision_miss_and_idempotent) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    QueryCacheRuntime runtime(make_cache_param(42), cache.get());

    auto decision = runtime.get_or_make_decision(scan_ranges);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_EQ(decision->current_version, 100);
    EXPECT_FALSE(decision->handle.valid());

    // Idempotent: the second caller (e.g. the other operator) observes the
    // same decision object.
    auto decision2 = runtime.get_or_make_decision(scan_ranges);
    EXPECT_EQ(decision.get(), decision2.get());
}

TEST_F(QueryCacheTest, runtime_decision_invalid_key) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    // Tablet 42 is missing from tablet_to_range, so build_cache_key fails and
    // the query degrades to an uncached scan instead of failing.
    TQueryCacheParam cache_param;
    cache_param.__set_digest("runtime_test_digest");
    cache_param.tablet_to_range.insert({43, "range"});
    QueryCacheRuntime runtime(cache_param, cache.get());

    int64_t stale_before = DorisMetrics::instance()->query_cache_stale_hit_total->value();
    int64_t fallback_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    auto decision = runtime.get_or_make_decision(scan_ranges);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_FALSE(decision->key_valid);
    // Every caller shares one immutable invalid decision (and one log line).
    EXPECT_EQ(decision.get(), runtime.get_or_make_decision(scan_ranges).get());
    // The degraded-scan path returns before the candidate build, so it must
    // settle no metrics at all.
    EXPECT_EQ(DorisMetrics::instance()->query_cache_stale_hit_total->value(), stale_before);
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallback_before);
}

TEST_F(QueryCacheTest, runtime_decision_hit) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    auto cache_param = make_cache_param(42);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(cache.get(), cache_key, 100, 0);

    int64_t stale_before = DorisMetrics::instance()->query_cache_stale_hit_total->value();
    int64_t fallback_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    QueryCacheRuntime runtime(cache_param, cache.get());
    auto decision = runtime.get_or_make_decision(scan_ranges);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::HIT);
    EXPECT_TRUE(decision->handle.valid());
    EXPECT_EQ(decision->handle.get_cache_version(), 100);
    // An exact hit is neither a stale hit nor a fallback.
    EXPECT_EQ(DorisMetrics::instance()->query_cache_stale_hit_total->value(), stale_before);
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallback_before);
}

TEST_F(QueryCacheTest, runtime_decision_force_refresh) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    auto cache_param = make_cache_param(42);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(cache.get(), cache_key, 100, 0);

    cache_param.__set_force_refresh_query_cache(true);
    int64_t fallback_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    QueryCacheRuntime runtime(cache_param, cache.get());
    auto decision = runtime.get_or_make_decision(scan_ranges);
    // Recompute and write back even though a fresh entry exists.
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_FALSE(decision->handle.valid());
    // A forced refresh is a deliberate MISS with an empty reason, not a
    // fallback: the caller-side settlement must not count it.
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallback_before);
}

TEST_F(QueryCacheTest, runtime_decision_changelog_scan) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    auto cache_param = make_cache_param(42);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(cache.get(), cache_key, 100, 0);

    int64_t fallback_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    QueryCacheRuntime runtime(cache_param, cache.get());
    runtime.disable_for_changelog_scan();
    auto decision = runtime.get_or_make_decision(scan_ranges);
    // A changelog scan must neither serve the cached entry nor write back, and
    // its deliberate MISS (empty reason) must not count as a fallback.
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_FALSE(decision->key_valid);
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallback_before);
}

TEST_F(QueryCacheTest, runtime_decision_stale_without_incremental) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    auto cache_param = make_cache_param(42);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(cache.get(), cache_key, 50, 0);

    // allow_incremental unset: a stale entry is a plain miss (full recompute).
    int64_t fallback_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    QueryCacheRuntime runtime(cache_param, cache.get());
    auto decision = runtime.get_or_make_decision(scan_ranges);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_FALSE(decision->handle.valid());
    // Incremental merge never engaged (empty reason), so the caller-side
    // settlement must not count a fallback.
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallback_before);
}

TEST_F(QueryCacheTest, runtime_decision_stale_incremental_fallbacks) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    auto cache_param = make_cache_param(42);
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());

    {
        // The entry is newer than the version this replica is asked to read:
        // never usable, fall back to a full scan of the requested version.
        insert_entry(cache.get(), cache_key, 200, 0);
        QueryCacheRuntime runtime(cache_param, cache.get());
        auto decision = runtime.get_or_make_decision(scan_ranges);
        EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
        EXPECT_TRUE(decision->key_valid);
        EXPECT_EQ(decision->incremental_fallback_reason, "cached entry is newer");
    }
    {
        // Too many accumulated incremental merges: force a full recompute to
        // compact the entry. (Checked before any tablet access.)
        insert_entry(cache.get(), cache_key, 50, config::query_cache_max_incremental_merge_count);
        QueryCacheRuntime runtime(cache_param, cache.get());
        auto decision = runtime.get_or_make_decision(scan_ranges);
        EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
        EXPECT_TRUE(decision->key_valid);
        EXPECT_EQ(decision->incremental_fallback_reason,
                  "delta count reached compaction threshold");
    }
    {
        // Use a tablet id that exists nowhere, so fetching the tablet fails
        // regardless of whether some other suite left a storage engine behind
        // in this test process, and the decision safely falls back to MISS.
        auto missing_scan_ranges = make_scan_ranges(424242424242, "100");
        auto missing_cache_param = make_cache_param(424242424242);
        missing_cache_param.__set_allow_incremental(true);
        std::string missing_cache_key;
        int64_t missing_version = 0;
        EXPECT_TRUE(QueryCache::build_cache_key(missing_scan_ranges, missing_cache_param,
                                                &missing_cache_key, &missing_version)
                            .ok());
        insert_entry(cache.get(), missing_cache_key, 50, 0);
        QueryCacheRuntime runtime(missing_cache_param, cache.get());
        auto decision = runtime.get_or_make_decision(missing_scan_ranges);
        EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
        EXPECT_TRUE(decision->key_valid);
        EXPECT_FALSE(decision->handle.valid());
        EXPECT_EQ(decision->incremental_fallback_reason, "tablet not found");
    }
}

TEST_F(QueryCacheTest, lookup_any_version_and_delta_count) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    auto cache_param = make_cache_param(42);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());

    QueryCacheHandle handle;
    EXPECT_FALSE(cache->lookup_any_version(cache_key, &handle));

    int64_t write_backs_before = DorisMetrics::instance()->query_cache_write_back_total->value();
    insert_entry(cache.get(), cache_key, 50, 3);
    EXPECT_EQ(DorisMetrics::instance()->query_cache_write_back_total->value(),
              write_backs_before + 1);
    QueryCacheHandle handle2;
    EXPECT_TRUE(cache->lookup_any_version(cache_key, &handle2));
    EXPECT_EQ(handle2.get_cache_version(), 50);
    EXPECT_EQ(handle2.get_cache_delta_count(), 3);
    // insert_entry stores one 3-row block with cache_size 1.
    EXPECT_EQ(handle2.get_cache_total_rows(), 3);
    EXPECT_EQ(handle2.get_cache_total_bytes(), 1);

    // Exact-version lookup still rejects the stale entry.
    QueryCacheHandle handle3;
    EXPECT_FALSE(cache->lookup(cache_key, 100, &handle3));
}

TEST_F(QueryCacheTest, runtime_default_global_cache) {
    // The single-argument constructor falls back to the global instance
    // (whatever it is in this test environment).
    QueryCacheRuntime runtime(make_cache_param(42));
    EXPECT_EQ(runtime.cache(), QueryCache::instance());
}

TEST_F(QueryCacheTest, take_delta_read_source) {
    auto decision = std::make_shared<QueryCacheInstanceDecision>();
    decision->_delta_read_sources[42] = std::make_unique<TabletReadSource>();

    EXPECT_EQ(decision->take_delta_read_source(41), nullptr);
    auto source = decision->take_delta_read_source(42);
    EXPECT_NE(source, nullptr);
    // Each read source can be consumed exactly once.
    EXPECT_EQ(decision->take_delta_read_source(42), nullptr);
}

TEST_F(QueryCacheTest, runtime_decision_stale_incremental_cloud_mode) {
    std::unique_ptr<QueryCache> cache(QueryCache::create_global_cache(1024 * 1024));
    auto scan_ranges = make_scan_ranges(42, "100");
    auto cache_param = make_cache_param(42);
    cache_param.__set_allow_incremental(true);

    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(cache.get(), cache_key, 50, 0);

    // Incremental merge only supports local storage for now.
    std::string saved_deploy_mode = config::deploy_mode;
    test::set_config(config::deploy_mode, "cloud");
    QueryCacheRuntime runtime(cache_param, cache.get());
    auto decision = runtime.get_or_make_decision(scan_ranges);
    test::set_config(config::deploy_mode, saved_deploy_mode);

    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_EQ(decision->incremental_fallback_reason, "cloud mode");
}

// Exercises the per-tablet part of the incremental decision against a real
// (metadata-only) tablet registered in a real storage engine: capturing the
// delta read source never touches segment files, so no data is needed.
class QueryCacheIncrementalTest : public testing::Test {
protected:
    static constexpr int64_t kTabletId = 15673;
    static constexpr const char* kTestDir = "/ut_dir/query_cache_incremental_test";

    // Fatal assertions: every test in this fixture dereferences the storage
    // engine and the data dir, so a failed setup must not fall through to the
    // test body (TearDown still runs and tolerates the partial state).
    void SetUp() override {
        char buffer[1024];
        ASSERT_NE(getcwd(buffer, sizeof(buffer)), nullptr);
        _absolute_dir = std::string(buffer) + kTestDir;
        Status st = io::global_local_filesystem()->delete_directory(_absolute_dir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(_absolute_dir);
        ASSERT_TRUE(st.ok()) << st;

        auto engine = std::make_unique<StorageEngine>(EngineOptions {});
        _engine = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
        _data_dir = std::make_unique<DataDir>(*_engine, _absolute_dir);
        st = _data_dir->init();
        ASSERT_TRUE(st.ok()) << st;
        _cache.reset(QueryCache::create_global_cache(1024 * 1024));
    }

    void TearDown() override {
        // Idempotent guard: a fatal assertion between enable_processing() and
        // the in-test cleanup (see the racer tests) must not leak an enabled
        // SyncPoint with callbacks over dead stack variables to later tests.
        auto* sp = SyncPoint::get_instance();
        sp->disable_processing();
        sp->clear_all_call_backs();
        _cache.reset();
        _data_dir.reset();
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        _engine = nullptr;
        Status st = io::global_local_filesystem()->delete_directory(_absolute_dir);
        EXPECT_TRUE(st.ok()) << st;
    }

    void init_rs_meta(RowsetMetaSharedPtr& rs_meta, const TabletMetaSharedPtr& tablet_meta,
                      int64_t start, int64_t end, bool with_delete_predicate) {
        static const std::string json_rowset_meta = R"({
            "rowset_id": 540081,
            "tablet_id": 15673,
            "txn_id": 4042,
            "tablet_schema_hash": 567997577,
            "rowset_type": "BETA_ROWSET",
            "rowset_state": "VISIBLE",
            "start_version": 2,
            "end_version": 2,
            "num_rows": 3929,
            "total_disk_size": 84699,
            "data_disk_size": 84464,
            "index_disk_size": 235,
            "empty": false,
            "load_id": {
                "hi": -5350970832824939812,
                "lo": -6717994719194512122
            },
            "creation_time": 1553765670
        })";
        RowsetMetaPB rowset_meta_pb;
        ASSERT_TRUE(json2pb::JsonToProtoMessage(json_rowset_meta, &rowset_meta_pb));
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        // One distinct rowset id per rowset (the json template repeats one id):
        // the merge-on-write history-rewrite check tells baseline and delta
        // rowsets apart by rowset id, see rowset_id_for().
        rowset_meta_pb.set_rowset_id(540081 + start);
        rowset_meta_pb.set_creation_time(10000);
        if (with_delete_predicate) {
            DeletePredicatePB* delete_predicate = rowset_meta_pb.mutable_delete_predicate();
            delete_predicate->set_version(static_cast<int32_t>(start));
            delete_predicate->add_sub_predicates("k1='1'");
        }
        ASSERT_TRUE(rs_meta->init_from_pb(rowset_meta_pb));
        rs_meta->set_tablet_schema(tablet_meta->tablet_schema());
    }

    TabletSharedPtr create_tablet(TKeysType::type keys_type, bool enable_merge_on_write,
                                  const std::vector<std::pair<int64_t, int64_t>>& versions,
                                  int64_t delete_predicate_start_version = -1) {
        TTabletSchema schema;
        schema.keys_type = keys_type;
        TabletMetaSharedPtr tablet_meta(new TabletMeta(
                1, 2, kTabletId, 15674, 4, 5, schema, 6, {{7, 8}}, UniqueId(9, 10),
                TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F, 0, enable_merge_on_write));
        for (auto [start, end] : versions) {
            RowsetMetaSharedPtr rs_meta(new RowsetMeta());
            init_rs_meta(rs_meta, tablet_meta, start, end, start == delete_predicate_start_version);
            Status st = tablet_meta->add_rs_meta(rs_meta);
            EXPECT_TRUE(st.ok()) << st;
            if (!st.ok()) {
                return nullptr;
            }
        }
        auto tablet = std::make_shared<Tablet>(*_engine, std::move(tablet_meta), _data_dir.get());
        Status st = tablet->init();
        EXPECT_TRUE(st.ok()) << st;
        if (!st.ok()) {
            return nullptr;
        }
        auto& tablet_map = _engine->tablet_manager()->_get_tablet_map(kTabletId);
        tablet_map[kTabletId] = tablet;
        return tablet;
    }

    // The rowset id a fixture rowset starting at `start_version` ends up with,
    // matching init_rs_meta() above (numeric ids use the v1 format).
    static RowsetId rowset_id_for(int64_t start_version) {
        RowsetId id;
        id.init(540081 + start_version);
        return id;
    }

    // Common scenario: a stale entry of version 50 while the query reads
    // version 100 with allow_incremental set.
    std::shared_ptr<QueryCacheInstanceDecision> make_stale_decision() {
        auto scan_ranges = make_scan_ranges(kTabletId, "100");
        auto cache_param = make_cache_param(kTabletId);
        cache_param.__set_allow_incremental(true);
        std::string cache_key;
        int64_t version = 0;
        EXPECT_TRUE(
                QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
        insert_entry(_cache.get(), cache_key, 50, 0);
        QueryCacheRuntime runtime(cache_param, _cache.get());
        return runtime.get_or_make_decision(scan_ranges);
    }

    // Runs two get_or_make_decision callers concurrently, parked at the
    // pre-publish sync point until both built a live candidate, so the
    // publish genuinely races. Returns both results (same object expected).
    std::pair<std::shared_ptr<QueryCacheInstanceDecision>,
              std::shared_ptr<QueryCacheInstanceDecision>>
    race_two_callers(QueryCacheRuntime& runtime, const std::vector<TScanRangeParams>& scan_ranges) {
        auto* sp = SyncPoint::get_instance();
        std::atomic<int> arrived {0};
        sp->set_call_back("QueryCacheRuntime::get_or_make_decision.before_publish", [&](auto&&) {
            arrived.fetch_add(1);
            // Deadline instead of an unbounded spin: if publication ever
            // stops passing through this sync point, fail the test instead
            // of hanging the whole UT binary.
            auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            while (arrived.load() < 2 && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            EXPECT_GE(arrived.load(), 2) << "racer barrier timed out";
        });
        sp->enable_processing();

        std::shared_ptr<QueryCacheInstanceDecision> d1;
        std::shared_ptr<QueryCacheInstanceDecision> d2;
        std::thread t1;
        std::thread t2;
        // If the second thread's constructor ever throws (resource
        // exhaustion), destroying the still-joinable first one would
        // std::terminate() the whole UT binary; join both on every exit.
        Defer join_guard {[&] {
            if (t1.joinable()) {
                t1.join();
            }
            if (t2.joinable()) {
                t2.join();
            }
        }};
        t1 = std::thread([&] { d1 = runtime.get_or_make_decision(scan_ranges); });
        t2 = std::thread([&] { d2 = runtime.get_or_make_decision(scan_ranges); });
        t1.join();
        t2.join();
        sp->disable_processing();
        sp->clear_all_call_backs();
        // Guard against vacuous passes: if the production sync point is ever
        // renamed or removed, the barrier never fires and the racer tests
        // would silently stop exercising the two-candidate race.
        EXPECT_EQ(arrived.load(), 2);
        return {d1, d2};
    }

    std::string _absolute_dir;
    StorageEngine* _engine = nullptr;
    std::unique_ptr<DataDir> _data_dir;
    std::unique_ptr<QueryCache> _cache;
};

TEST_F(QueryCacheIncrementalTest, incremental_success) {
    create_tablet(TKeysType::DUP_KEYS, false, {{0, 50}, {51, 80}, {81, 100}});
    int64_t stale_hits_before = DorisMetrics::instance()->query_cache_stale_hit_total->value();
    auto decision = make_stale_decision();
    EXPECT_EQ(DorisMetrics::instance()->query_cache_stale_hit_total->value(),
              stale_hits_before + 1);

    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::INCREMENTAL);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_TRUE(decision->handle.valid());
    EXPECT_TRUE(decision->write_back_feasible);
    EXPECT_TRUE(decision->incremental_fallback_reason.empty());
    EXPECT_EQ(decision->cached_version, 50);
    EXPECT_EQ(decision->cached_delta_count, 0);
    EXPECT_EQ(decision->current_version, 100);

    // The pre-captured read source covers exactly the delta (50, 100].
    auto source = decision->take_delta_read_source(kTabletId);
    ASSERT_NE(source, nullptr);
    EXPECT_EQ(source->rs_splits.size(), 2);
    EXPECT_TRUE(source->delete_predicates.empty());
    // Consumable exactly once.
    EXPECT_EQ(decision->take_delta_read_source(kTabletId), nullptr);
}

TEST_F(QueryCacheIncrementalTest, incremental_write_back_infeasible) {
    create_tablet(TKeysType::DUP_KEYS, false, {{0, 50}, {51, 100}});
    // The cached entry alone (3 rows) already exceeds entry_max_rows, so the
    // merged entry could never be written back: still scan only the delta, but
    // announce upfront that cloning blocks for a write back is pointless.
    auto scan_ranges = make_scan_ranges(kTabletId, "100");
    auto cache_param = make_cache_param(kTabletId);
    cache_param.__set_allow_incremental(true);
    cache_param.__set_entry_max_rows(2);
    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(_cache.get(), cache_key, 50, 0);

    QueryCacheRuntime runtime(cache_param, _cache.get());
    auto decision = runtime.get_or_make_decision(scan_ranges);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::INCREMENTAL);
    EXPECT_FALSE(decision->write_back_feasible);
}

TEST_F(QueryCacheIncrementalTest, fallback_on_agg_keys) {
    create_tablet(TKeysType::AGG_KEYS, false, {{0, 50}, {51, 100}});
    int64_t fallbacks_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    auto decision = make_stale_decision();
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallbacks_before + 1);
    // Storage-layer aggregation breaks "cached + delta == new snapshot".
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_FALSE(decision->handle.valid());
    EXPECT_EQ(decision->incremental_fallback_reason, "keys type not append-only");
}

TEST_F(QueryCacheIncrementalTest, fallback_on_merge_on_read) {
    // Merge-on-read UNIQUE resolves duplicates by merging across rowsets at
    // read time, so a delta-only scan cannot stand alone: always fall back.
    create_tablet(TKeysType::UNIQUE_KEYS, false, {{0, 50}, {51, 100}});
    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_EQ(decision->incremental_fallback_reason, "keys type not append-only");
}

TEST_F(QueryCacheIncrementalTest, mow_pure_append_incremental) {
    // Merge-on-write UNIQUE with no delete-bitmap entry in the delta window:
    // the hourly-append pattern. Incremental merge is as safe as on DUP.
    create_tablet(TKeysType::UNIQUE_KEYS, true, {{0, 50}, {51, 80}, {81, 100}});
    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::INCREMENTAL);
    EXPECT_TRUE(decision->incremental_fallback_reason.empty());
    auto source = decision->take_delta_read_source(kTabletId);
    ASSERT_NE(source, nullptr);
    EXPECT_EQ(source->rs_splits.size(), 2);
    // capture_read_source hands the delete bitmap to the delta scan, so rows
    // replaced within the delta window itself are filtered by the reader.
    EXPECT_NE(source->delete_bitmap, nullptr);
}

TEST_F(QueryCacheIncrementalTest, mow_history_rewrite_falls_back) {
    // A load inside the delta window marked a row of a baseline rowset as
    // deleted (an upsert / backfill hit a pre-existing key): rows already
    // folded into the cached entry cannot be subtracted, so fall back.
    auto tablet = create_tablet(TKeysType::UNIQUE_KEYS, true, {{0, 50}, {51, 100}});
    ASSERT_NE(tablet, nullptr);
    // Stamped exactly at the window's upper edge (= current_version), which
    // must be inclusive.
    tablet->tablet_meta()->delete_bitmap().add({rowset_id_for(0), 0, 100}, 7);
    int64_t fallbacks_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    auto decision = make_stale_decision();
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallbacks_before + 1);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_FALSE(decision->handle.valid());
    EXPECT_EQ(decision->incremental_fallback_reason, "delta rewrites history rows");
}

TEST_F(QueryCacheIncrementalTest, mow_cached_side_pinned_across_classification) {
    // The rewrite markers classification looks for live on the cached side,
    // which the delta capture does not pin. Unpinned, a compaction spanning
    // both sides can retire such a rowset without relocating the marker of a
    // row it dropped, and the unused-rowset GC can then wipe that marker
    // before classification reads it -- a stale entry would silently merge
    // with the rows that replaced it. So the pin must cover the whole cached
    // range and must still be held while classification runs, which is where
    // this sync point observes it.
    ASSERT_NE(create_tablet(TKeysType::UNIQUE_KEYS, true, {{0, 50}, {51, 100}}), nullptr);
    auto* sp = SyncPoint::get_instance();
    int64_t pinned_start = -1;
    int64_t pinned_end = -1;
    int observed = 0;
    sp->set_call_back("QueryCacheRuntime::_capture_tablet_delta.cached_side_pinned",
                      [&](auto&& args) {
                          auto* pinned = try_any_cast<std::vector<RowsetSharedPtr>*>(args[0]);
                          ++observed;
                          EXPECT_FALSE(pinned->empty());
                          if (!pinned->empty()) {
                              pinned_start = pinned->front()->start_version();
                              pinned_end = pinned->back()->end_version();
                          }
                      });
    sp->enable_processing();
    Defer clear_sp {[&] {
        sp->disable_processing();
        sp->clear_all_call_backs();
    }};

    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::INCREMENTAL);
    // Guard against a vacuous pass: a renamed or removed sync point would
    // leave the pin unobserved while the assertions below still held.
    EXPECT_EQ(observed, 1);
    // The cached snapshot is everything up to the cached version, and every
    // bit of it must be pinned: an unpinned tail is evidence we could lose.
    EXPECT_EQ(pinned_start, 0);
    EXPECT_EQ(pinned_end, 50);
}

TEST_F(QueryCacheIncrementalTest, mow_cached_side_not_pinnable_falls_back) {
    // Part of the cached snapshot is gone (compacted away and swept), so its
    // rewrite markers may already have been collected: classification could no
    // longer tell an append from an overwrite. The delta is unaffected and
    // still captures, so only the cached-side pin can catch this. The pin asks
    // quietly, which yields whatever prefix it walked -- here [0, 40], short
    // of the cached version 50 -- so it is the coverage check, not emptiness,
    // that must reject it.
    ASSERT_NE(create_tablet(TKeysType::UNIQUE_KEYS, true, {{0, 40}, {51, 80}, {81, 100}}), nullptr);
    int64_t fallbacks_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    auto decision = make_stale_decision();
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallbacks_before + 1);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_EQ(decision->incremental_fallback_reason, "cached versions not pinnable");
}

TEST_F(QueryCacheIncrementalTest, mow_irrelevant_bitmap_entries_ignored) {
    // Delete-bitmap entries that cannot affect the cached snapshot must not
    // spoil the incremental path: entries targeting the delta rowsets (a key
    // written twice within the window, a lost sequence-column race or a delete
    // sign on a window-local key), entries outside the version window (older
    // dedup history, a concurrent load newer than the read version, pending
    // entries at TEMP_VERSION_COMMON = 0) and empty bitmaps.
    auto tablet = create_tablet(TKeysType::UNIQUE_KEYS, true, {{0, 50}, {51, 100}});
    ASSERT_NE(tablet, nullptr);
    auto& delete_bitmap = tablet->tablet_meta()->delete_bitmap();
    delete_bitmap.add({rowset_id_for(51), 0, 90}, 3); // targets the delta itself
    delete_bitmap.add({rowset_id_for(0), 0, 40}, 1);  // version <= cached
    delete_bitmap.add({rowset_id_for(0), 0, 150}, 2); // version > current
    delete_bitmap.add({rowset_id_for(0), 0, 0}, 4);   // pending (TEMP_VERSION_COMMON)
    delete_bitmap.set({rowset_id_for(0), 0, 60}, roaring::Roaring()); // empty bitmap
    // An out-of-int64-range version, only producible by corrupt persisted
    // meta: must take the above-window hop and stay skipped. Placed as the
    // ONLY entry of its (rowset, segment) group on purpose -- the int64-cast
    // predecessor of the skip-scan classified such a key as below-window and
    // its lower_bound hop then landed back on the key itself, livelocking.
    // An above-window sibling in the same group would mask that: its own hop
    // overshoots this key so it is never classified (an in-window sibling
    // would merely relocate the landing into a two-entry livelock).
    delete_bitmap.add({rowset_id_for(0), 1, std::numeric_limits<uint64_t>::max()}, 5);
    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::INCREMENTAL);
    EXPECT_TRUE(decision->incremental_fallback_reason.empty());
}

TEST_F(QueryCacheIncrementalTest, mow_rewrite_on_later_segment_still_detected) {
    // Pins two precision properties of the bitmap skip-scan: the above-window
    // hop must stay within its (rowset, segment) group -- an in-window
    // rewrite on a LATER segment of the same rowset must still be seen --
    // and the window's lower edge (cached_version + 1) is inclusive. A hop
    // that jumped the whole rowset would miss the segment-1 evidence and
    // wrongly keep the incremental path.
    auto tablet = create_tablet(TKeysType::UNIQUE_KEYS, true, {{0, 50}, {51, 100}});
    ASSERT_NE(tablet, nullptr);
    auto& delete_bitmap = tablet->tablet_meta()->delete_bitmap();
    delete_bitmap.add({rowset_id_for(0), 0, 150}, 1); // segment 0: above window, hops
    delete_bitmap.add({rowset_id_for(0), 1, 51}, 2);  // segment 1: at window begin, foreign
    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_EQ(decision->incremental_fallback_reason, "delta rewrites history rows");
}

TEST_F(QueryCacheIncrementalTest, fallback_on_version_gap) {
    // The whole history lives in one compacted rowset [0, 100]: no version
    // path can serve (50, 100] alone, so the capture comes back empty and we
    // fall back.
    create_tablet(TKeysType::DUP_KEYS, false, {{0, 100}});
    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_EQ(decision->incremental_fallback_reason, "delta versions not capturable");
}

TEST_F(QueryCacheIncrementalTest, fallback_on_capture_error) {
    // Non-pathfinding capture failures surface as real errors even under the
    // quiet option (a pathfinding miss instead returns an empty or partial
    // read source, see fallback_on_version_gap and fallback_on_partial_capture).
    // The storage debug point simulates such a failure, e.g. a rowset object
    // missing for a found path.
    create_tablet(TKeysType::DUP_KEYS, false, {{0, 50}, {51, 100}});
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add_with_params("Tablet::capture_consistent_versions.inject_failure",
                                             {{"tablet_id", "-2"}});
    auto decision = make_stale_decision();
    DebugPoints::instance()->remove("Tablet::capture_consistent_versions.inject_failure");
    test::set_config(config::enable_debug_points, false);
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_EQ(decision->incremental_fallback_reason, "delta versions not capturable");
}

TEST_F(QueryCacheIncrementalTest, fallback_on_delete_predicate) {
    // A delete predicate inside the delta logically removes rows that are
    // already folded into the cached blocks; that cannot be merged away.
    create_tablet(TKeysType::DUP_KEYS, false, {{0, 50}, {51, 60}, {61, 100}},
                  /*delete_predicate_start_version=*/61);
    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_EQ(decision->incremental_fallback_reason, "delta contains delete predicates");
}

TEST_F(QueryCacheIncrementalTest, fallback_on_partial_capture) {
    // The quiet capture returns whatever prefix of the version path it could
    // walk: with rowsets {0,50},{51,80} and a query at version 100 (a replica
    // whose local view ends short of the queried version), the (50,100]
    // window walks up to 80 and stops, yielding a non-empty partial prefix.
    // Treating it as INCREMENTAL would silently drop the (80,100] rows, so
    // the endpoint coverage check must reject it.
    create_tablet(TKeysType::DUP_KEYS, false, {{0, 50}, {51, 80}});
    auto decision = make_stale_decision();
    EXPECT_EQ(decision->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(decision->key_valid);
    EXPECT_EQ(decision->incremental_fallback_reason, "delta versions not capturable");
}

TEST_F(QueryCacheIncrementalTest, concurrent_racers_share_one_decision) {
    // The candidate decision is built outside the runtime lock (a stale
    // merge-on-write decision may scan a large delete bitmap there), so two
    // operators of the same instance can race: the sync point parks both
    // threads right before publication, forcing two live candidates. Exactly
    // one must win, both callers must observe the winner, and the metrics
    // must be settled once.
    create_tablet(TKeysType::DUP_KEYS, false, {{0, 50}, {51, 100}});
    auto scan_ranges = make_scan_ranges(kTabletId, "100");
    auto cache_param = make_cache_param(kTabletId);
    cache_param.__set_allow_incremental(true);
    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(_cache.get(), cache_key, 50, 0);
    QueryCacheRuntime runtime(cache_param, _cache.get());

    int64_t stale_hits_before = DorisMetrics::instance()->query_cache_stale_hit_total->value();
    auto [d1, d2] = race_two_callers(runtime, scan_ranges);

    ASSERT_NE(d1, nullptr);
    EXPECT_EQ(d1.get(), d2.get());
    EXPECT_EQ(d1->mode, QueryCacheInstanceDecision::Mode::INCREMENTAL);
    EXPECT_EQ(DorisMetrics::instance()->query_cache_stale_hit_total->value(),
              stale_hits_before + 1);
    // The winner's captured read source is intact no matter which candidate
    // won: the loser's duplicate capture released with its own candidate.
    auto source = d1->take_delta_read_source(kTabletId);
    ASSERT_NE(source, nullptr);
    EXPECT_EQ(source->rs_splits.size(), 1);
}

TEST_F(QueryCacheIncrementalTest, concurrent_racers_on_miss_settle_no_metrics) {
    // No cache entry exists at all: both racers build plain-MISS candidates
    // with an empty fallback reason (incremental merge never engaged), so
    // publication must settle neither metric while both callers still adopt
    // one shared object.
    auto scan_ranges = make_scan_ranges(kTabletId, "100");
    auto cache_param = make_cache_param(kTabletId);
    cache_param.__set_allow_incremental(true);
    QueryCacheRuntime runtime(cache_param, _cache.get());

    int64_t stale_before = DorisMetrics::instance()->query_cache_stale_hit_total->value();
    int64_t fallback_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    auto [d1, d2] = race_two_callers(runtime, scan_ranges);

    ASSERT_NE(d1, nullptr);
    EXPECT_EQ(d1.get(), d2.get());
    EXPECT_EQ(d1->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_TRUE(d1->incremental_fallback_reason.empty());
    EXPECT_EQ(DorisMetrics::instance()->query_cache_stale_hit_total->value(), stale_before);
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallback_before);
}

TEST_F(QueryCacheIncrementalTest, concurrent_racers_settle_fallback_once) {
    // Both racers build a fallback candidate (an AGG-keys tablet rejects the
    // incremental path with a non-empty reason): the fallback counter must
    // move exactly once, by the published winner.
    create_tablet(TKeysType::AGG_KEYS, false, {{0, 50}, {51, 100}});
    auto scan_ranges = make_scan_ranges(kTabletId, "100");
    auto cache_param = make_cache_param(kTabletId);
    cache_param.__set_allow_incremental(true);
    std::string cache_key;
    int64_t version = 0;
    EXPECT_TRUE(QueryCache::build_cache_key(scan_ranges, cache_param, &cache_key, &version).ok());
    insert_entry(_cache.get(), cache_key, 50, 0);
    QueryCacheRuntime runtime(cache_param, _cache.get());

    int64_t fallback_before =
            DorisMetrics::instance()->query_cache_incremental_fallback_total->value();
    auto [d1, d2] = race_two_callers(runtime, scan_ranges);

    ASSERT_NE(d1, nullptr);
    EXPECT_EQ(d1.get(), d2.get());
    EXPECT_EQ(d1->mode, QueryCacheInstanceDecision::Mode::MISS);
    EXPECT_EQ(d1->incremental_fallback_reason, "keys type not append-only");
    EXPECT_EQ(DorisMetrics::instance()->query_cache_incremental_fallback_total->value(),
              fallback_before + 1);
}

} // namespace doris
