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

#include "storage/cache/page_cache.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <utility>

#include "gtest/gtest_pred_impl.h"
#include "testutil/scoped_storage_page_cache.h"

namespace doris {

static int kNumShards = StoragePageCache::kDefaultNumShards;

class StoragePageCacheTest : public testing::Test {
public:
    StoragePageCacheTest() {
        mem_tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::GLOBAL,
                                                       "StoragePageCacheTest");
    }
    ~StoragePageCacheTest() override = default;

    std::shared_ptr<MemTrackerLimiter> mem_tracker;
};

namespace {

void insert_probe_test_page(StoragePageCache& cache, const StoragePageCache::CacheKey& key,
                            char value) {
    auto* page = new DataPage(1, true, segment_v2::DATA_PAGE);
    page->data()[0] = value;
    PageCacheHandle handle;
    cache.insert(key, page, &handle, segment_v2::DATA_PAGE);
}

} // namespace

TEST_F(StoragePageCacheTest, ProbeMissPreservesAnExistingHandle) {
    ScopedStoragePageCache isolated;
    auto& cache = *StoragePageCache::instance();
    const StoragePageCache::CacheKey key("page", 100, 0);
    insert_probe_test_page(cache, key, 'a');
    PageCacheHandle handle;
    ASSERT_TRUE(cache.probe(key, &handle, segment_v2::DATA_PAGE));
    EXPECT_FALSE(cache.probe({"page", 100, 1}, &handle, segment_v2::DATA_PAGE));
    EXPECT_FALSE(cache.probe({"page", 101, 0}, &handle, segment_v2::DATA_PAGE));
    EXPECT_FALSE(cache.probe({"other", 100, 0}, &handle, segment_v2::DATA_PAGE));
    ASSERT_NE(handle.cache(), nullptr);
    EXPECT_EQ(handle.data().data[0], 'a');
}

TEST_F(StoragePageCacheTest, ProbeHonorsDisabledPageCaches) {
    ScopedStoragePageCache isolated;
    auto& cache = *StoragePageCache::instance();
    const StoragePageCache::CacheKey key("page", 100, 0);
    insert_probe_test_page(cache, key, 'a');
    PageCacheHandle handle;
    EXPECT_FALSE(cache.probe(key, &handle, segment_v2::INDEX_PAGE));
    EXPECT_FALSE(cache.probe(key, &handle, segment_v2::PRIMARY_KEY_INDEX_PAGE));
    EXPECT_EQ(handle.cache(), nullptr);
    ASSERT_TRUE(cache.probe(key, &handle, segment_v2::DATA_PAGE));
    EXPECT_EQ(handle.data().data[0], 'a');
}

TEST_F(StoragePageCacheTest, MovedProbeCanBeConsumedAfterErase) {
    ScopedStoragePageCache isolated;
    auto& cache = *StoragePageCache::instance();
    const StoragePageCache::CacheKey key("page", 100, 0);
    insert_probe_test_page(cache, key, 'a');
    PageCacheHandle pending;
    ASSERT_TRUE(cache.probe(key, &pending, segment_v2::DATA_PAGE));
    PageCacheHandle reader(std::move(pending));
    cache.erase(key, segment_v2::DATA_PAGE);
    PageCacheHandle missing;
    ASSERT_FALSE(cache.lookup(key, &missing, segment_v2::DATA_PAGE));
    reader.promote();
    EXPECT_EQ(reader.data().data[0], 'a');
    EXPECT_FALSE(cache.probe(key, &missing, segment_v2::DATA_PAGE));
}

TEST_F(StoragePageCacheTest, ReplacingPageKeepsProbeAndNewReaderIndependent) {
    ScopedStoragePageCache isolated;
    auto& cache = *StoragePageCache::instance();
    const StoragePageCache::CacheKey key("page", 100, 0);
    insert_probe_test_page(cache, key, 'a');
    PageCacheHandle original;
    ASSERT_TRUE(cache.probe(key, &original, segment_v2::DATA_PAGE));
    insert_probe_test_page(cache, key, 'b');
    original.promote();
    PageCacheHandle reader;
    ASSERT_TRUE(cache.lookup(key, &reader, segment_v2::DATA_PAGE));
    EXPECT_EQ(original.data().data[0], 'a');
    EXPECT_EQ(reader.data().data[0], 'b');
}

TEST_F(StoragePageCacheTest, LastProbeDestructorReleasesPageAfterShrink) {
    ScopedStoragePageCache isolated;
    auto& cache = *StoragePageCache::instance();
    const StoragePageCache::CacheKey key("page", 100, 0);
    insert_probe_test_page(cache, key, 'a');
    auto* policy = cache._get_page_cache(segment_v2::DATA_PAGE);
    const auto initial = policy->get_usage();
    ASSERT_GT(initial, 0);
    {
        PageCacheHandle reader;
        {
            PageCacheHandle pending;
            ASSERT_TRUE(cache.probe(key, &pending, segment_v2::DATA_PAGE));
            ASSERT_TRUE(cache.probe(key, &reader, segment_v2::DATA_PAGE));
            policy->adjust_capacity_weighted(0);
            EXPECT_EQ(policy->get_usage(), initial);
        }
        EXPECT_EQ(policy->get_usage(), initial);
        reader.promote();
        EXPECT_EQ(reader.data().data[0], 'a');
    }
    EXPECT_EQ(policy->get_usage(), 0);
    PageCacheHandle missing;
    EXPECT_FALSE(cache.probe(key, &missing, segment_v2::DATA_PAGE));
}

// All cache space is allocated to data pages
TEST_F(StoragePageCacheTest, data_page_only) {
    StoragePageCache cache(kNumShards * 2048, 0, 0, kNumShards);

    StoragePageCache::CacheKey key("abc", 0, 0);
    StoragePageCache::CacheKey memory_key("mem", 0, 0);

    segment_v2::PageTypePB page_type = segment_v2::DATA_PAGE;

    {
        // insert normal page
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type);
        cache.insert(key, data, &handle, page_type, false);

        EXPECT_EQ(handle.data().data, data->data());

        auto found = cache.lookup(key, &handle, page_type);
        EXPECT_TRUE(found);
        EXPECT_EQ(data->data(), handle.data().data);
    }

    {
        // insert in_memory page
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type);
        cache.insert(memory_key, data, &handle, page_type, true);

        EXPECT_EQ(handle.data().data, data->data());

        auto found = cache.lookup(memory_key, &handle, page_type);
        EXPECT_TRUE(found);
    }

    // Page Cache is LRU-K, K=2.
    // Put too many page, after cache is full, no key is inserted twice and no evict occurs.
    for (int i = 0; i < 10 * kNumShards; ++i) {
        StoragePageCache::CacheKey key("bcd", 0, i);
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type);
        cache.insert(key, data, &handle, page_type, false);
    }

    // cache miss, different offset
    {
        PageCacheHandle handle;
        StoragePageCache::CacheKey miss_key("abc", 0, 1);
        auto found = cache.lookup(miss_key, &handle, page_type);
        EXPECT_FALSE(found);
    }

    // cache miss, different file size
    {
        PageCacheHandle handle;
        StoragePageCache::CacheKey miss_key("abc", 1, 0);
        auto found = cache.lookup(miss_key, &handle, page_type);
        EXPECT_FALSE(found);
    }

    // After cache is full, no key is inserted twice and no evict occurs.
    {
        PageCacheHandle handle;
        auto found = cache.lookup(key, &handle, page_type);
        EXPECT_TRUE(found);
    }

    // put too many page twice to eliminate first page
    for (int i = 0; i < 10 * kNumShards; ++i) {
        StoragePageCache::CacheKey key("bcde", 0, i);
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type);
        cache.insert(key, data, &handle, page_type, false);
        auto found = cache.lookup(key, &handle, page_type); // after handle destruct, free data.
        EXPECT_FALSE(found);
        data = new DataPage(1024, true, page_type);
        cache.insert(key, data, &handle, page_type, false);
        found = cache.lookup(key, &handle, page_type);
        EXPECT_TRUE(found);
    }

    // cache miss for eliminated key
    {
        PageCacheHandle handle;
        auto found = cache.lookup(key, &handle, page_type);
        EXPECT_FALSE(found);
    }
}

// All cache space is allocated to index pages
TEST_F(StoragePageCacheTest, index_page_only) {
    StoragePageCache cache(kNumShards * 2048, 100, 0, kNumShards);

    StoragePageCache::CacheKey key("abc", 0, 0);
    StoragePageCache::CacheKey memory_key("mem", 0, 0);

    segment_v2::PageTypePB page_type = segment_v2::INDEX_PAGE;

    {
        // insert normal page
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type);
        cache.insert(key, data, &handle, page_type, false);

        EXPECT_EQ(handle.data().data, data->data());

        auto found = cache.lookup(key, &handle, page_type);
        EXPECT_TRUE(found);
        EXPECT_EQ(data->data(), handle.data().data);
    }

    {
        // insert in_memory page
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type);
        cache.insert(memory_key, data, &handle, page_type, true);

        EXPECT_EQ(handle.data().data, data->data());

        auto found = cache.lookup(memory_key, &handle, page_type);
        EXPECT_TRUE(found);
    }

    // put too many page to eliminate first page
    for (int i = 0; i < 10 * kNumShards; ++i) {
        StoragePageCache::CacheKey key("bcd", 0, i);
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type);
        cache.insert(key, data, &handle, page_type, false);
    }

    // cache miss, different offset
    {
        PageCacheHandle handle;
        StoragePageCache::CacheKey miss_key("abc", 1, 1);
        auto found = cache.lookup(miss_key, &handle, page_type);
        EXPECT_FALSE(found);
    }

    // cache miss, different file size
    {
        PageCacheHandle handle;
        StoragePageCache::CacheKey miss_key("abc", 1, 0);
        auto found = cache.lookup(miss_key, &handle, page_type);
        EXPECT_FALSE(found);
    }

    // cache miss for eliminated key
    {
        PageCacheHandle handle;
        auto found = cache.lookup(key, &handle, page_type);
        EXPECT_FALSE(found);
    }
}

// Cache space is allocated by index_page_cache_ratio
TEST_F(StoragePageCacheTest, mixed_pages) {
    StoragePageCache cache(kNumShards * 2048, 10, 0, kNumShards);

    StoragePageCache::CacheKey data_key("data", 0, 0);
    StoragePageCache::CacheKey index_key("index", 0, 0);
    StoragePageCache::CacheKey data_key_mem("data_mem", 0, 0);
    StoragePageCache::CacheKey index_key_mem("index_mem", 0, 0);

    segment_v2::PageTypePB page_type_data = segment_v2::DATA_PAGE;
    segment_v2::PageTypePB page_type_index = segment_v2::INDEX_PAGE;

    {
        // insert both normal pages
        PageCacheHandle data_handle, index_handle;
        auto* data = new DataPage(1024, true, page_type_data);
        auto* index = new DataPage(1024, true, page_type_index);
        cache.insert(data_key, data, &data_handle, page_type_data, false);
        cache.insert(index_key, index, &index_handle, page_type_index, false);

        EXPECT_EQ(data_handle.data().data, data->data());
        EXPECT_EQ(index_handle.data().data, index->data());

        auto found_data = cache.lookup(data_key, &data_handle, page_type_data);
        auto found_index = cache.lookup(index_key, &index_handle, page_type_index);
        EXPECT_TRUE(found_data);
        EXPECT_TRUE(found_index);
        EXPECT_EQ(data->data(), data_handle.data().data);
        EXPECT_EQ(index->data(), index_handle.data().data);
    }

    {
        // insert both in_memory pages
        PageCacheHandle data_handle, index_handle;
        auto* data = new DataPage(1024, true, page_type_data);
        auto* index = new DataPage(1024, true, page_type_index);
        cache.insert(data_key_mem, data, &data_handle, page_type_data, true);
        cache.insert(index_key_mem, index, &index_handle, page_type_index, true);

        EXPECT_EQ(data_handle.data().data, data->data());
        EXPECT_EQ(index_handle.data().data, index->data());

        auto found_data = cache.lookup(data_key_mem, &data_handle, page_type_data);
        auto found_index = cache.lookup(index_key_mem, &index_handle, page_type_index);
        EXPECT_TRUE(found_data);
        EXPECT_TRUE(found_index);
    }

    // put too many page to eliminate first page of both cache
    for (int i = 0; i < 10 * kNumShards; ++i) {
        StoragePageCache::CacheKey key("bcd", 0, i);
        PageCacheHandle handle;
        std::unique_ptr<DataPage> data = std::make_unique<DataPage>(1024, true, page_type_data);
        std::unique_ptr<DataPage> index = std::make_unique<DataPage>(1024, true, page_type_index);
        cache.insert(key, data.release(), &handle, page_type_data, false);
        cache.insert(key, index.release(), &handle, page_type_index, false);
    }

    // cache miss by key
    {
        PageCacheHandle data_handle, index_handle;
        StoragePageCache::CacheKey miss_key("abc", 0, 1);
        auto found_data = cache.lookup(miss_key, &data_handle, page_type_data);
        auto found_index = cache.lookup(miss_key, &index_handle, page_type_index);
        EXPECT_FALSE(found_data);
        EXPECT_FALSE(found_index);
    }

    // cache miss by page type
    {
        PageCacheHandle data_handle, index_handle;
        StoragePageCache::CacheKey miss_key_data("data_miss", 0, 1);
        StoragePageCache::CacheKey miss_key_index("index_miss", 0, 1);
        std::unique_ptr<DataPage> data = std::make_unique<DataPage>(1024, true, page_type_data);
        std::unique_ptr<DataPage> index = std::make_unique<DataPage>(1024, true, page_type_index);
        cache.insert(miss_key_data, data.release(), &data_handle, page_type_data, false);
        cache.insert(miss_key_index, index.release(), &index_handle, page_type_index, false);

        auto found_data = cache.lookup(miss_key_data, &data_handle, page_type_index);
        auto found_index = cache.lookup(miss_key_index, &index_handle, page_type_data);
        EXPECT_FALSE(found_data);
        EXPECT_FALSE(found_index);
    }

    {
        PageCacheHandle data_handle, index_handle;
        auto found_data = cache.lookup(data_key, &data_handle, page_type_data);
        auto found_index = cache.lookup(index_key, &index_handle, page_type_index);
        // after cache is full, no key is inserted twice and no evict occurs
        EXPECT_TRUE(found_data);
        // cache miss for eliminated key
        EXPECT_FALSE(found_index);
    }
}

TEST_F(StoragePageCacheTest, zero_index_cache_percentage) {
    StoragePageCache cache(kNumShards * 2048, 0, 0, kNumShards);

    StoragePageCache::CacheKey data_key("data", 0, 0);
    StoragePageCache::CacheKey index_key("index", 0, 0);

    segment_v2::PageTypePB page_type_data = segment_v2::DATA_PAGE;
    segment_v2::PageTypePB page_type_index = segment_v2::INDEX_PAGE;

    {
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type_data);
        cache.insert(data_key, data, &handle, page_type_data, false);
        auto found = cache.lookup(data_key, &handle, page_type_data);
        EXPECT_TRUE(found);
    }

    {
        PageCacheHandle handle;
        auto* index = new DataPage(1024, true, page_type_index);
        cache.insert(index_key, index, &handle, page_type_index, false);
        auto found = cache.lookup(index_key, &handle, page_type_index);
        EXPECT_FALSE(found);
    }
}

TEST_F(StoragePageCacheTest, full_index_cache_percentage) {
    StoragePageCache cache(kNumShards * 2048, 100, 0, kNumShards);

    StoragePageCache::CacheKey data_key("data", 0, 0);
    StoragePageCache::CacheKey index_key("index", 0, 0);

    segment_v2::PageTypePB page_type_data = segment_v2::DATA_PAGE;
    segment_v2::PageTypePB page_type_index = segment_v2::INDEX_PAGE;

    {
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type_data);
        cache.insert(data_key, data, &handle, page_type_data, false);
        auto found = cache.lookup(data_key, &handle, page_type_data);
        EXPECT_FALSE(found);
    }

    {
        PageCacheHandle handle;
        auto* index = new DataPage(1024, true, page_type_index);
        cache.insert(index_key, index, &handle, page_type_index, false);
        auto found = cache.lookup(index_key, &handle, page_type_index);
        EXPECT_TRUE(found);
    }
}

TEST_F(StoragePageCacheTest, zero_total_capacity) {
    StoragePageCache cache(0, 50, 0, kNumShards);

    StoragePageCache::CacheKey data_key("data", 0, 0);
    StoragePageCache::CacheKey index_key("index", 0, 0);

    segment_v2::PageTypePB page_type_data = segment_v2::DATA_PAGE;
    segment_v2::PageTypePB page_type_index = segment_v2::INDEX_PAGE;

    {
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type_data);
        cache.insert(data_key, data, &handle, page_type_data, false);
        auto found = cache.lookup(data_key, &handle, page_type_data);
        EXPECT_FALSE(found);
    }

    {
        PageCacheHandle handle;
        auto* index = new DataPage(1024, true, page_type_index);
        cache.insert(index_key, index, &handle, page_type_index, false);
        auto found = cache.lookup(index_key, &handle, page_type_index);
        EXPECT_FALSE(found);
    }
}

TEST_F(StoragePageCacheTest, capacity_less_than_num_shards) {
    StoragePageCache cache(10, 50, 0, kNumShards);

    StoragePageCache::CacheKey data_key("data", 0, 0);
    StoragePageCache::CacheKey index_key("index", 0, 0);

    segment_v2::PageTypePB page_type_data = segment_v2::DATA_PAGE;
    segment_v2::PageTypePB page_type_index = segment_v2::INDEX_PAGE;

    {
        PageCacheHandle handle;
        auto* data = new DataPage(1024, true, page_type_data);
        cache.insert(data_key, data, &handle, page_type_data, false);
        auto found = cache.lookup(data_key, &handle, page_type_data);
        EXPECT_FALSE(found);
    }

    {
        PageCacheHandle handle;
        auto* index = new DataPage(1024, true, page_type_index);
        cache.insert(index_key, index, &handle, page_type_index, false);
        auto found = cache.lookup(index_key, &handle, page_type_index);
        EXPECT_FALSE(found);
    }
}

} // namespace doris
