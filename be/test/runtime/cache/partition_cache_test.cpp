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

#include <gen_cpp/internal_service.pb.h>
#include <gen_cpp/types.pb.h>
#include <glog/logging.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <chrono>
#include <memory>
#include <memory_resource>
#include <ostream>
#include <string>
#include <thread>
#include <unordered_map>

#include "common/config.h"
#include "common/metrics/doris_metrics.h"
#include "cpp/sync_point.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/cache/result_cache.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "storage/olap_define.h"
#include "testutil/test_config.h"
#include "testutil/test_util.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"

namespace doris {

class PartitionCacheTest : public testing::Test {
public:
    PartitionCacheTest() {}
    virtual ~PartitionCacheTest() {
        //        clear();
    }

protected:
    virtual void SetUp() {}

private:
    void init_default() {
        LOG(WARNING) << "init test default\n";
        init(16, 4);
    }
    void init(int max_size, int ela_size);
    void clear();
    PCacheStatus init_batch_data(int sql_num, int part_begin, int part_num, CacheType cache_type);
    ResultCache* _cache;
    PUpdateCacheRequest* _update_request;
    PCacheResponse* _update_response;
    PFetchCacheRequest* _fetch_request;
    PFetchCacheResult* _fetch_result;
    PClearCacheRequest* _clear_request;
    PCacheResponse* _clear_response;
};

void PartitionCacheTest::init(int max_size, int ela_size) {
    LOG(WARNING) << "init test\n";
    _cache = new ResultCache(max_size, ela_size);
    _update_request = new PUpdateCacheRequest();
    _update_response = new PCacheResponse();
    _fetch_request = new PFetchCacheRequest();
    _fetch_result = new PFetchCacheResult();
    _clear_request = new PClearCacheRequest();
    _clear_response = new PCacheResponse();
}

void PartitionCacheTest::clear() {
    _clear_request->set_clear_type(PClearType::CLEAR_ALL);
    _cache->clear(_clear_request, _clear_response);
    SAFE_DELETE(_cache);
    SAFE_DELETE(_update_request);
    SAFE_DELETE(_update_response);
    SAFE_DELETE(_fetch_request);
    SAFE_DELETE(_fetch_result);
    SAFE_DELETE(_clear_request);
    SAFE_DELETE(_clear_response);
}

void set_sql_key(PUniqueId* sql_key, int64_t hi, int64_t lo) {
    sql_key->set_hi(hi);
    sql_key->set_lo(lo);
}

PCacheStatus PartitionCacheTest::init_batch_data(int sql_num, int part_begin, int part_num,
                                                 CacheType cache_type) {
    LOG(WARNING) << "init data, sql_num:" << sql_num << ",part_num:" << part_num;
    PUpdateCacheRequest* up_req = nullptr;
    PCacheResponse* up_res = nullptr;
    PCacheStatus st = PCacheStatus::DEFAULT;
    for (int i = 1; i < sql_num + 1; i++) {
        LOG(WARNING) << "Sql:" << i;
        up_req = new PUpdateCacheRequest();
        up_res = new PCacheResponse();
        set_sql_key(up_req->mutable_sql_key(), i, i);
        //partition
        for (int j = part_begin; j < part_begin + part_num; j++) {
            PCacheValue* value = up_req->add_values();
            value->mutable_param()->set_partition_key(j);
            value->mutable_param()->set_last_version(j);
            value->mutable_param()->set_last_version_time(j);
            value->set_data_size(16);
            value->add_rows("0123456789abcdef"); //16 byte
        }
        up_req->set_cache_type(cache_type);
        _cache->update(up_req, up_res);
        LOG(WARNING) << "finish update data";
        st = up_res->status();
        SAFE_DELETE(up_req);
        SAFE_DELETE(up_res);
    }
    return st;
}

// Observe the standard library's node allocations independently of the cache estimate.
// Reserving first keeps the bucket array out of the measurement.
class ResultCacheAllocationProbe : public std::pmr::monotonic_buffer_resource {
public:
    template <typename Map>
    static size_t node_bytes() {
        ResultCacheAllocationProbe probe;
        std::pmr::unordered_map<typename Map::key_type, typename Map::mapped_type> map(&probe);
        map.reserve(1);
        const size_t before = probe._bytes;
        map.emplace(typename Map::key_type {}, nullptr);
        return probe._bytes - before;
    }

private:
    void* do_allocate(size_t bytes, size_t alignment) override {
        _bytes += bytes;
        return std::pmr::monotonic_buffer_resource::do_allocate(bytes, alignment);
    }

    size_t _bytes = 0;
};

class ResultCacheMemoryTest : public testing::Test {
protected:
    void SetUp() override {
        request.set_cache_type(CacheType::SQL_CACHE);
        set_sql_key(request.mutable_sql_key(), 1, 1);
        value = request.add_values();
        value->mutable_param()->set_partition_key(1);
        value->set_data_size(2);
        value->add_rows("42");
    }

    void TearDown() override {
        // The gauges are process-wide, even though this cache belongs to one test.
        metrics->query_cache_memory_total_byte->set_value(saved_bytes);
        metrics->query_cache_sql_total_count->set_value(saved_keys);
        metrics->query_cache_partition_total_count->set_value(saved_partitions);
    }

    void update() {
        cache.update(&request, &response);
        EXPECT_EQ(PCacheStatus::CACHE_OK, response.status());
    }

    void update_two_partitions(int first_key, int empty_key) {
        request.set_cache_type(CacheType::PARTITION_CACHE);
        request.clear_values();
        for (int key : {first_key, first_key + 1}) {
            auto* part = request.add_values();
            part->mutable_param()->set_partition_key(key);
            part->set_data_size(key == empty_key ? 0 : 2);
            if (key != empty_key) {
                part->add_rows("42");
            }
        }
        update();
    }

    void check_partial_eviction(int empty_key);

    DorisMetrics* const metrics = DorisMetrics::instance();
    const uint64_t saved_bytes = metrics->query_cache_memory_total_byte->value();
    const uint64_t saved_keys = metrics->query_cache_sql_total_count->value();
    const uint64_t saved_partitions = metrics->query_cache_partition_total_count->value();
    ResultCache cache {1, 0};
    PUpdateCacheRequest request;
    PCacheResponse response;
    PCacheValue* value = nullptr;
};

TEST_F(ResultCacheMemoryTest, ShrinkSharedBucketsAfterSweep) {
    // Scale down the target and keep enough elasticity for the index alone to outgrow it.
    cache._max_size = 2048;
    cache._elasticity_size = 1024 * 1024;
    for (int key = 1; key <= 512; ++key) {
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
    }
    ASSERT_EQ(512, cache._node_map.size());
    ASSERT_GT(cache._node_map.bucket_count() * sizeof(void*), cache._max_size);

    // The next write crosses the high watermark and triggers a single large sweep.
    cache._elasticity_size = cache.get_cache_size() - cache._max_size;
    set_sql_key(request.mutable_sql_key(), 513, 1);
    update();
    ASSERT_FALSE(cache._node_map.empty());
    const size_t buckets = cache._node_map.bucket_count() * sizeof(void*);
    EXPECT_LE(buckets, cache._max_size);
    EXPECT_LE(cache.get_cache_size(), cache._max_size);
    EXPECT_GE(cache.get_cache_size(), buckets + cache._node_map.size() * sizeof(ResultNode));
    // All entries have identical values. Count the shared buckets just once.
    const size_t per_key = cache._node_map.begin()->second->get_memory_size() +
                           ResultCacheAllocationProbe::node_bytes<ResultNodeMap>();
    EXPECT_EQ(buckets + cache._node_map.size() * per_key, cache.get_cache_size());
    EXPECT_EQ(cache.get_cache_size(), cache._mem_tracker->consumption());
    EXPECT_EQ(cache.get_cache_size(), metrics->query_cache_memory_total_byte->value());

    cache._max_size = 0;
    cache._elasticity_size = 0;
    PClearCacheRequest prune;
    prune.set_clear_type(PClearType::PRUNE_CACHE);
    cache.clear(&prune, &response);
    EXPECT_TRUE(cache._node_map.empty());
    EXPECT_EQ(ResultNodeMap().bucket_count(), cache._node_map.bucket_count());
    EXPECT_EQ(0, cache._mem_tracker->consumption());
}

TEST_F(ResultCacheMemoryTest, RefillAfterSweepKeepsBucketCapacity) {
    // Warm up a large index, then leave space for 100 entries and up to 150 buckets.
    value->set_rows(0, std::string(2048, 'x'));
    value->set_data_size(2048);
    for (int key = 1; key <= 250; ++key) {
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
    }
    ASSERT_EQ(250, cache._node_map.size());
    const size_t per_key = cache._entry_bytes / cache._node_map.size();
    cache._max_size = 100 * per_key + 150 * sizeof(void*);
    cache._elasticity_size = 10 * per_key;
    PClearCacheRequest prune;
    prune.set_clear_type(PClearType::PRUNE_CACHE);
    cache.clear(&prune, &response);
    ASSERT_EQ(100, cache._node_map.size());
    ASSERT_LE(cache.get_cache_size(), cache._max_size);

    // Ten bursts fit in the same index if each sweep leaves insertion headroom.
    size_t buckets = cache._node_map.bucket_count();
    size_t resizes = 0;
    for (int key = 251; key <= 360; ++key) {
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
        if (cache._node_map.bucket_count() != buckets) {
            ++resizes;
            buckets = cache._node_map.bucket_count();
        }
    }
    EXPECT_EQ(0, resizes);
    EXPECT_EQ(100, cache._node_map.size());
    EXPECT_LE(cache.get_cache_size(), cache._max_size);
}

TEST_F(ResultCacheMemoryTest, TightIndexBudgetStillLeavesRoomForNextInsert) {
    for (int key = 1; key <= 100; ++key) {
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
    }
    // Ten entries would fit only in a completely full ten-bucket table.
    cache._max_size = cache._entry_bytes / 100 * 10 + 10 * sizeof(void*);
    PClearCacheRequest prune;
    prune.set_clear_type(PClearType::PRUNE_CACHE);
    cache.clear(&prune, &response);
    ASSERT_FALSE(cache._node_map.empty());
    EXPECT_LE(cache.get_cache_size(), cache._max_size);
    const size_t buckets = cache._node_map.bucket_count();
    EXPECT_GT(buckets, cache._node_map.size());
    set_sql_key(request.mutable_sql_key(), 101, 1);
    update();
    EXPECT_EQ(buckets, cache._node_map.bucket_count());
    EXPECT_LE(cache.get_cache_size(), cache._max_size);
}

TEST_F(ResultCacheMemoryTest, TightElasticRefillAvoidsResizeRoundTrips) {
    // Fill a table to its actual bucket count. Three writes fit in the elasticity band.
    cache._node_map.reserve(64);
    const size_t capacity = cache._node_map.bucket_count();
    value->set_rows(0, std::string(2048, 'x'));
    value->set_data_size(2048);
    for (size_t key = 1; key <= capacity; ++key) {
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
    }
    ASSERT_EQ(capacity, cache._node_map.size());
    ASSERT_EQ(capacity, cache._node_map.bucket_count());
    cache._elasticity_size = 3 * (cache._entry_bytes / capacity);
    cache._max_size = cache.get_cache_size() - cache._elasticity_size;

    // Sampling only the end of update() misses a grow and shrink in the same write.
    auto* sp = SyncPoint::get_instance();
    const bool was_enabled = sp->get_enable();
    sp->enable_processing();
    Defer restore {[&] {
        if (!was_enabled) {
            sp->disable_processing();
        }
    }};
    size_t after_insert = 0;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "ResultCache::update:after_insert",
            [&](auto&&) { after_insert = cache._node_map.bucket_count(); }, &guard);

    size_t growths = 0;
    size_t round_trips = 0;
    for (size_t key = capacity + 1; key <= capacity + 40; ++key) {
        const size_t before = cache._node_map.bucket_count();
        after_insert = 0;
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
        ASSERT_GE(after_insert, before);
        if (after_insert > before) {
            ++growths;
            round_trips += cache._node_map.bucket_count() < after_insert;
        }
        EXPECT_LE(cache.get_cache_size(), cache._max_size + cache._elasticity_size);
    }
    EXPECT_EQ(0, round_trips);
    EXPECT_EQ(1, growths);
    EXPECT_FALSE(cache._node_map.empty());
}

TEST_F(ResultCacheMemoryTest, ClearBetweenFetchAndPromotion) {
    update();
    PFetchCacheRequest fetch;
    *fetch.mutable_sql_key() = request.sql_key();
    *fetch.add_params() = value->param();
    PFetchCacheResult result;
    {
        CountDownLatch copied(1);
        CountDownLatch cleared(1);
        bool cleared_before_promotion = false;
        auto* sp = SyncPoint::get_instance();
        const bool was_enabled = sp->get_enable();
        sp->enable_processing();
        Defer restore {[&] {
            if (!was_enabled) {
                sp->disable_processing();
            }
        }};
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "ResultCache::fetch:before_promotion",
                [&](auto&&) {
                    copied.count_down();
                    cleared_before_promotion = cleared.wait_for(std::chrono::seconds(10));
                },
                &guard);

        std::thread reader([&] { cache.fetch(&fetch, &result); });
        const bool copied_before_clear = copied.wait_for(std::chrono::seconds(10));
        PClearCacheRequest clear;
        clear.set_clear_type(PClearType::CLEAR_ALL);
        cache.clear(&clear, &response);
        cleared.count_down();
        reader.join();
        ASSERT_TRUE(copied_before_clear);
        ASSERT_TRUE(cleared_before_promotion);
    }
    ASSERT_EQ(PCacheStatus::CACHE_OK, result.status());
    ASSERT_EQ(1, result.values_size());
    ASSERT_EQ(1, result.values(0).rows_size());
    EXPECT_EQ("42", result.values(0).rows(0));
    EXPECT_FALSE(cache.contains(request.sql_key()));
    EXPECT_EQ(0, cache.get_cache_size());

    // Reuse the same key after the reader tried to promote the deleted node.
    value->set_rows(0, "73");
    update();
    PFetchCacheResult next;
    cache.fetch(&fetch, &next);
    ASSERT_EQ(PCacheStatus::CACHE_OK, next.status());
    ASSERT_EQ(1, next.values_size());
    ASSERT_EQ(1, next.values(0).rows_size());
    EXPECT_EQ("73", next.values(0).rows(0));
}

TEST_F(ResultCacheMemoryTest, OversizedSqlResultPreservesHotKeys) {
    update();
    set_sql_key(request.mutable_sql_key(), 2, 1);
    update();
    const size_t before = cache.get_cache_size();

    // The rows fit by 32 bytes. The complete entry cannot fit even in an empty cache.
    set_sql_key(request.mutable_sql_key(), 3, 1);
    value->clear_rows();
    for (int i = 0; i < 32; ++i) {
        value->add_rows(std::string(32767, 'x'));
    }
    value->set_data_size(32 * 32767);
    update();
    EXPECT_TRUE(cache.contains(UniqueId(1, 1)));
    EXPECT_TRUE(cache.contains(UniqueId(2, 1)));
    EXPECT_FALSE(cache.contains(request.sql_key()));
    EXPECT_EQ(before, cache.get_cache_size());
    EXPECT_EQ(2, cache._partition_count);

    // A skipped replacement must leave the previously cached value intact.
    set_sql_key(request.mutable_sql_key(), 1, 1);
    update();
    ASSERT_TRUE(cache.contains(request.sql_key()));
    EXPECT_EQ(before, cache.get_cache_size());
    EXPECT_EQ("42",
              cache._node_map.at(UniqueId(1, 1))->_partition_list.front()->get_value()->rows(0));
}

TEST_F(ResultCacheMemoryTest, ElasticityDoesNotAdmitAnOversizedSqlResult) {
    update();
    const size_t first = cache.get_cache_size();
    // The entire entry would fit only if the shared index were free.
    cache._max_size = first - cache._node_map.bucket_count() * sizeof(void*);
    cache._elasticity_size = 1024 * 1024;
    PClearCacheRequest clear;
    clear.set_clear_type(PClearType::CLEAR_ALL);
    cache.clear(&clear, &response);
    update();
    EXPECT_FALSE(cache.contains(request.sql_key()));
    EXPECT_EQ(0, cache.get_cache_size());

    cache._max_size = first;
    update();
    EXPECT_TRUE(cache.contains(request.sql_key()));
    EXPECT_EQ(first, cache.get_cache_size());
}

TEST_F(ResultCacheMemoryTest, ManyTinyResultsRespectConfiguredBudget) {
    // 4,096 distinct results hold only 8 KiB of row data, but their nodes, indexes
    // and protobufs exceed the 1 MiB cache constructed by this fixture.
    for (int key = 1; key <= 4096; ++key) {
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
    }
    EXPECT_GT(cache._node_map.size(), 0);
    EXPECT_LT(cache._node_map.size(), 4096);
    EXPECT_LE(cache.get_cache_size(), 1024 * 1024);
}

TEST_F(ResultCacheMemoryTest, ChargeTerminatorsOnlyForHeapRows) {
    // Keep the row count and all index sizes fixed across replacements.
    value->add_rows("");
    value->add_rows("");
    value->add_rows("");
    update();
    const size_t inline_bytes = cache.get_cache_size();

    value->set_rows(2, std::string(64, 'x'));
    value->set_rows(3, std::string(128, '\0'));
    value->set_data_size(194);
    update();
    const auto* stored = cache._node_map.at(UniqueId(1, 1))->_partition_list.front()->get_value();
    const size_t expected =
            inline_bytes + stored->rows(2).capacity() + 1 + stored->rows(3).capacity() + 1;
    EXPECT_EQ(expected, cache.get_cache_size());
    EXPECT_EQ(expected, cache._mem_tracker->consumption());
    EXPECT_EQ(expected, metrics->query_cache_memory_total_byte->value());

    value->set_rows(2, "");
    value->set_rows(3, "");
    value->set_data_size(2);
    update();
    EXPECT_EQ(inline_bytes, cache.get_cache_size());
}

TEST_F(ResultCacheMemoryTest, SmallAndEmptyResultsUseCapacity) {
    // Even one ResultNode exceeds this budget, although both payloads fit together.
    cache._max_size = sizeof(ResultNode) - 1;
    update();
    EXPECT_FALSE(cache.contains(request.sql_key()));
    EXPECT_EQ(0, cache.get_cache_size());

    set_sql_key(request.mutable_sql_key(), 2, 1);
    value->set_data_size(0);
    value->clear_rows();
    update();
    EXPECT_FALSE(cache.contains(request.sql_key()));
    EXPECT_EQ(0, cache.get_cache_size());
}

TEST_F(ResultCacheMemoryTest, SmallResultsRespectElasticity) {
    update();
    const size_t charge = cache.get_cache_size();
    EXPECT_GE(charge, sizeof(ResultNode) + sizeof(PartitionRowBatch) + value->SpaceUsedLong());
    const size_t per_key = charge - cache._node_map.bucket_count() * sizeof(void*);
    set_sql_key(request.mutable_sql_key(), 2, 1);
    update();
    const size_t high = cache.get_cache_size();
    cache._max_size = charge;
    cache._elasticity_size = high - charge;

    // Replacing the second value exactly at the watermark must not start a sweep.
    update();
    EXPECT_EQ(high, cache.get_cache_size());
    EXPECT_EQ(2, cache._node_map.size());
    set_sql_key(request.mutable_sql_key(), 3, 1);
    update();
    // The victim order depends on wall time. Only the surviving count and charge matter.
    EXPECT_EQ(1, cache._node_map.size());
    EXPECT_EQ(1, cache._partition_count);
    EXPECT_EQ(per_key + cache._node_map.bucket_count() * sizeof(void*), cache.get_cache_size());
    EXPECT_LE(cache.get_cache_size(), cache._max_size);
}

TEST_F(ResultCacheMemoryTest, ReplacingPartitionChargesOnlyCurrentValue) {
    request.set_cache_type(CacheType::PARTITION_CACHE);
    auto* param = value->mutable_param();
    param->set_last_version(1);
    param->set_last_version_time(1);
    update();
    const size_t original = cache.get_cache_size();

    param->set_last_version(2);
    value->set_data_size(4096);
    value->set_rows(0, std::string(4096, 'x'));
    update();
    const size_t larger = cache.get_cache_size();
    EXPECT_GE(larger, sizeof(ResultNode) + sizeof(PartitionRowBatch) + value->SpaceUsedLong());

    param->set_last_version(1);
    value->set_data_size(2);
    value->set_rows(0, "42");
    update();
    EXPECT_EQ(larger, cache.get_cache_size());
    param->set_last_version(3);
    update();
    EXPECT_EQ(original, cache.get_cache_size());
}

void ResultCacheMemoryTest::check_partial_eviction(int empty_key) {
    update_two_partitions(1, empty_key);
    PFetchCacheRequest fetch;
    *fetch.mutable_sql_key() = request.sql_key();
    for (const auto& part : request.values()) {
        *fetch.add_params() = part.param();
    }
    const auto* node = cache._node_map.at(UniqueId(1, 1));
    const auto* removed = node->_partition_list.front()->get_value();
    // Removing one partition releases its copy, one list node and one hash node.
    // Both bucket arrays stay allocated.
    const size_t released = sizeof(PartitionRowBatch) + removed->SpaceUsedLong() +
                            sizeof(PartitionRowBatchList::value_type) + 2 * sizeof(void*) +
                            ResultCacheAllocationProbe::node_bytes<PartitionRowBatchMap>();
    const size_t expected = cache.get_cache_size() - released;
    cache._max_size = expected;
    PClearCacheRequest clear;
    clear.set_clear_type(PClearType::PRUNE_CACHE);
    cache.clear(&clear, &response);
    EXPECT_EQ(1, cache._partition_count);
    EXPECT_EQ(expected, cache.get_cache_size());
    EXPECT_EQ(expected, cache._mem_tracker->consumption());
    EXPECT_EQ(expected, metrics->query_cache_memory_total_byte->value());

    PFetchCacheResult result;
    cache.fetch(&fetch, &result);
    ASSERT_EQ(PCacheStatus::CACHE_OK, result.status());
    ASSERT_EQ(1, result.values_size());
    const auto& suffix = result.values(0);
    EXPECT_EQ(2, suffix.param().partition_key());
    EXPECT_EQ(request.values(1).data_size(), suffix.data_size());
    ASSERT_EQ(request.values(1).rows_size(), suffix.rows_size());
    if (empty_key == 1) {
        EXPECT_EQ("42", suffix.rows(0));
    }
}

TEST_F(ResultCacheMemoryTest, EvictEmptyPartitionAndRetainRows) {
    check_partial_eviction(1);
}

TEST_F(ResultCacheMemoryTest, EvictRowsAndRetainEmptyPartition) {
    check_partial_eviction(2);
}

DORIS_TEST_CONFIG(ResultCacheMemoryTest, EnforcePartitionCapAcrossUpdates) {
    config::query_cache_max_partition_count = 2;
}

TEST_F(ResultCacheMemoryTest, EnforcePartitionCapAcrossUpdates) {
    update_two_partitions(1, 1);
    ASSERT_EQ(2, cache._partition_count);
    update_two_partitions(3, 1);
    EXPECT_EQ(2, cache._partition_count);
    const auto* node = cache._node_map.at(UniqueId(1, 1));
    ASSERT_EQ(2, node->get_partition_count());
    EXPECT_EQ(3, node->_partition_list.front()->get_partition_key());
    EXPECT_EQ(4, node->_partition_list.back()->get_partition_key());
    EXPECT_EQ(2, metrics->query_cache_partition_total_count->value());
}

TEST_F(ResultCacheMemoryTest, RejectedUpdateDoesNotRetainAKey) {
    request.add_values()->CopyFrom(*value);
    cache.update(&request, &response);
    EXPECT_EQ(PCacheStatus::PARAM_ERROR, response.status());
    EXPECT_FALSE(cache.contains(request.sql_key()));
    EXPECT_EQ(0, cache.get_cache_size());
}

TEST_F(ResultCacheMemoryTest, RejectedReplacementPreservesExistingEntry) {
    update();
    const size_t charge = cache.get_cache_size();
    PUpdateCacheRequest invalid = request;
    invalid.clear_values();
    cache.update(&invalid, &response);
    EXPECT_EQ(PCacheStatus::PARAM_ERROR, response.status());
    EXPECT_TRUE(cache.contains(request.sql_key()));
    EXPECT_EQ(charge, cache.get_cache_size());
    EXPECT_EQ(1, cache._partition_count);
}

TEST_F(ResultCacheMemoryTest, TrackerFollowsReplacementAndClear) {
    update();
    const auto charge = cache._mem_tracker->consumption();
    EXPECT_EQ(static_cast<int64_t>(cache.get_cache_size()), charge);
    EXPECT_GT(charge, 2);
    update();
    EXPECT_EQ(charge, cache._mem_tracker->consumption());

    PClearCacheRequest clear;
    clear.set_clear_type(PClearType::CLEAR_ALL);
    cache.clear(&clear, &response);
    EXPECT_EQ(0, cache._mem_tracker->consumption());
    EXPECT_EQ(nullptr, cache._node_list.get_tail());
    update();
    EXPECT_EQ(charge, cache._mem_tracker->consumption());
}

TEST_F(PartitionCacheTest, update_data) {
    init_default();
    PCacheStatus st = init_batch_data(1, 1, 1, CacheType::SQL_CACHE);
    EXPECT_TRUE(st == PCacheStatus::CACHE_OK);
    LOG(WARNING) << "clear cache";
    clear();
}

TEST_F(PartitionCacheTest, update_over_partition) {
    init_default();
    PCacheStatus st = init_batch_data(1, 1, config::query_cache_max_partition_count + 1,
                                      CacheType::PARTITION_CACHE);
    EXPECT_TRUE(st == PCacheStatus::PARAM_ERROR);
    EXPECT_FALSE(_cache->contains(UniqueId(1, 1)));
    clear();
}

TEST_F(PartitionCacheTest, cache_clear) {
    init_default();
    init_batch_data(1, 1, 1, CacheType::SQL_CACHE);
    _cache->clear(_clear_request, _clear_response);
    EXPECT_EQ(_cache->get_cache_size(), 0);
    clear();
}

TEST_F(PartitionCacheTest, fetch_simple_data) {
    init_default();
    init_batch_data(1, 1, 1, CacheType::SQL_CACHE);

    LOG(WARNING) << "finish init\n";
    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(1);
    p1->set_last_version(1);
    p1->set_last_version_time(1);
    LOG(WARNING) << "begin fetch\n";
    _cache->fetch(_fetch_request, _fetch_result);
    LOG(WARNING) << "finish fetch1\n";
    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::CACHE_OK);
    EXPECT_EQ(_fetch_result->values_size(), 1);
    EXPECT_EQ(_fetch_result->values(0).rows(0), "0123456789abcdef");

    LOG(WARNING) << "finish fetch2\n";
    clear();
    LOG(WARNING) << "finish fetch3\n";
}

TEST_F(PartitionCacheTest, fetch_not_sqlid) {
    init_default();
    init_batch_data(1, 1, 1, CacheType::SQL_CACHE);

    set_sql_key(_fetch_request->mutable_sql_key(), 2, 2);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(1);
    p1->set_last_version(1);
    p1->set_last_version_time(1);
    _cache->fetch(_fetch_request, _fetch_result);
    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::NO_SQL_KEY);

    clear();
}

TEST_F(PartitionCacheTest, fetch_range_data) {
    init_default();
    init_batch_data(1, 1, 3, CacheType::PARTITION_CACHE);

    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(2);
    p1->set_last_version(2);
    p1->set_last_version_time(2);
    PCacheParam* p2 = _fetch_request->add_params();
    p2->set_partition_key(3);
    p2->set_last_version(3);
    p2->set_last_version_time(3);
    _cache->fetch(_fetch_request, _fetch_result);

    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::CACHE_OK);
    EXPECT_EQ(_fetch_result->values_size(), 2);

    clear();
}

TEST_F(PartitionCacheTest, fetch_invalid_right_range) {
    init_default();
    init_batch_data(1, 1, 3, CacheType::PARTITION_CACHE);

    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(4);
    p1->set_last_version(4);
    p1->set_last_version_time(4);
    PCacheParam* p2 = _fetch_request->add_params();
    p2->set_partition_key(5);
    p2->set_last_version(5);
    p2->set_last_version_time(5);
    _cache->fetch(_fetch_request, _fetch_result);

    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::NO_PARTITION_KEY);
    EXPECT_EQ(_fetch_result->values_size(), 0);
    clear();
}

TEST_F(PartitionCacheTest, fetch_invalid_left_range) {
    init_default();
    init_batch_data(1, 1, 3, CacheType::PARTITION_CACHE);

    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(0);
    p1->set_last_version(0);
    p1->set_last_version_time(0);
    _cache->fetch(_fetch_request, _fetch_result);

    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::NO_PARTITION_KEY);
    EXPECT_EQ(_fetch_result->values_size(), 0);
    clear();
}

TEST_F(PartitionCacheTest, fetch_invalid_key_range) {
    init_default();
    init_batch_data(1, 2, 1, CacheType::PARTITION_CACHE);

    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(1);
    p1->set_last_version(1);
    p1->set_last_version_time(1);

    PCacheParam* p2 = _fetch_request->add_params();
    p2->set_partition_key(2);
    p2->set_last_version(2);
    p2->set_last_version_time(2);

    PCacheParam* p3 = _fetch_request->add_params();
    p3->set_partition_key(3);
    p3->set_last_version(3);
    p3->set_last_version_time(3);
    _cache->fetch(_fetch_request, _fetch_result);
    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::INVALID_KEY_RANGE);
    EXPECT_EQ(_fetch_result->values_size(), 0);
    clear();
}

TEST_F(PartitionCacheTest, fetch_data_overdue) {
    init_default();
    init_batch_data(1, 1, 1, CacheType::PARTITION_CACHE);

    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(1);
    //cache version is 1, request version is 2
    p1->set_last_version(2);
    p1->set_last_version_time(2);
    _cache->fetch(_fetch_request, _fetch_result);

    LOG(WARNING) << "fetch_data_overdue:" << _fetch_result->status();

    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::DATA_OVERDUE);
    EXPECT_EQ(_fetch_result->values_size(), 0);

    clear();
}

TEST_F(PartitionCacheTest, prune_data) {
    // Disable elasticity so the final size is bounded regardless of the platform's
    // per-partition overhead. The watermark boundary is tested separately.
    init(1, 0);
    const int sql_count = LOOP_LESS_OR_MORE(10, 129);
    init_batch_data(sql_count, 1, 1024, CacheType::PARTITION_CACHE);
    EXPECT_LE(_cache->get_cache_size(), 1024 * 1024);
    EXPECT_GT(_cache->_node_map.size(), 0);
    EXPECT_LT(_cache->_node_map.size(), sql_count);
    clear();
}

TEST_F(PartitionCacheTest, fetch_not_continue_partition) {
    init_default();
    init_batch_data(1, 1, 1, CacheType::PARTITION_CACHE);
    init_batch_data(1, 3, 1, CacheType::PARTITION_CACHE);
    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(1);
    p1->set_last_version(1);
    p1->set_last_version_time(1);
    PCacheParam* p2 = _fetch_request->add_params();
    p2->set_partition_key(2);
    p2->set_last_version(2);
    p2->set_last_version_time(2);
    PCacheParam* p3 = _fetch_request->add_params();
    p3->set_partition_key(3);
    p3->set_last_version(1);
    p3->set_last_version_time(1);
    _cache->fetch(_fetch_request, _fetch_result);
    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::CACHE_OK);
    EXPECT_EQ(_fetch_result->values_size(), 2);
    EXPECT_EQ(_fetch_result->values(0).rows(0), "0123456789abcdef");
    EXPECT_EQ(_fetch_result->values(1).rows(0), "0123456789abcdef");
    clear();
}

TEST_F(PartitionCacheTest, update_sql_cache) {
    init_default();
    init_batch_data(1, 1, 1, CacheType::SQL_CACHE);
    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    PCacheParam* p1 = _fetch_request->add_params();
    p1->set_partition_key(1);
    p1->set_last_version(1);
    p1->set_last_version_time(1);
    _cache->fetch(_fetch_request, _fetch_result);
    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::CACHE_OK);
    EXPECT_EQ(_fetch_result->values_size(), 1);
    EXPECT_EQ(_fetch_result->values(0).rows(0), "0123456789abcdef");
    // update sql cache and fetch cache again
    init_batch_data(1, 2, 1, CacheType::SQL_CACHE);
    set_sql_key(_fetch_request->mutable_sql_key(), 1, 1);
    p1 = _fetch_request->add_params();
    p1->set_partition_key(1);
    p1->set_last_version(1);
    p1->set_last_version_time(1);
    _cache->fetch(_fetch_request, _fetch_result);
    EXPECT_TRUE(_fetch_result->status() == PCacheStatus::NO_PARTITION_KEY);
    clear();
}

} // namespace doris

/* vim: set ts=4 sw=4 sts=4 tw=100 */
