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

#include <memory>
#include <ostream>
#include <string>

#include "common/config.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/cache/result_cache.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "storage/olap_define.h"
#include "testutil/test_util.h"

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

    void update() {
        cache.update(&request, &response);
        EXPECT_EQ(PCacheStatus::CACHE_OK, response.status());
    }

    ResultCache cache {1, 0};
    PUpdateCacheRequest request;
    PCacheResponse response;
    PCacheValue* value = nullptr;
};

TEST_F(ResultCacheMemoryTest, ManyTinyResultsRespectConfiguredBudget) {
    // 4,096 distinct results hold only 8 KiB of row data, but their nodes, indexes
    // and protobufs exceed the 1 MiB cache constructed by this fixture.
    for (int key = 1; key <= 4096; ++key) {
        set_sql_key(request.mutable_sql_key(), key, 1);
        update();
    }
    EXPECT_FALSE(cache.contains(UniqueId(1, 1)));
    EXPECT_TRUE(cache.contains(UniqueId(4096, 1)));
    EXPECT_LE(cache.get_cache_size(), 1024 * 1024);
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
    cache._max_size = charge;
    cache._elasticity_size = charge;

    // At the high watermark both keys fit. The next insert must evict down to one.
    set_sql_key(request.mutable_sql_key(), 2, 1);
    update();
    EXPECT_EQ(2 * charge, cache.get_cache_size());
    EXPECT_TRUE(cache.contains(UniqueId(1, 1)));
    set_sql_key(request.mutable_sql_key(), 3, 1);
    update();
    EXPECT_EQ(charge, cache.get_cache_size());
    EXPECT_FALSE(cache.contains(UniqueId(1, 1)));
    EXPECT_FALSE(cache.contains(UniqueId(2, 1)));
    EXPECT_TRUE(cache.contains(UniqueId(3, 1)));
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

TEST_F(ResultCacheMemoryTest, EmptyPartitionSurvivesPartialEviction) {
    request.set_cache_type(CacheType::PARTITION_CACHE);
    auto* second = request.add_values();
    second->mutable_param()->set_partition_key(2);
    second->set_data_size(0);
    update();
    const size_t both = cache.get_cache_size();
    cache._max_size = both - 1;
    PClearCacheRequest prune;
    prune.set_clear_type(PClearType::PRUNE_CACHE);
    cache.clear(&prune, &response);
    EXPECT_LT(cache.get_cache_size(), both);
    EXPECT_GT(cache.get_cache_size(), 0);
    EXPECT_EQ(1, cache._partition_count);

    PFetchCacheRequest fetch;
    *fetch.mutable_sql_key() = request.sql_key();
    *fetch.add_params() = second->param();
    PFetchCacheResult result;
    cache.fetch(&fetch, &result);
    ASSERT_EQ(PCacheStatus::CACHE_OK, result.status());
    ASSERT_EQ(1, result.values_size());
    EXPECT_EQ(0, result.values(0).rows_size());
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
    EXPECT_FALSE(_cache->contains(UniqueId(1, 1)));
    EXPECT_TRUE(_cache->contains(UniqueId(sql_count, sql_count)));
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
