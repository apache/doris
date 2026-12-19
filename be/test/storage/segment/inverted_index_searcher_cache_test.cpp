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

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <atomic>
// IWYU pragma: no_include <bits/chrono.h>
#include <chrono> // IWYU pragma: keep
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common/exception.h"
#include "common/status.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/local_file_system.h"
#include "storage/index/inverted/inverted_index_cache.h"
#include "storage/index/inverted/inverted_index_desc.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/index/inverted/norm_length_sums.h"
#include "storage/olap_common.h"
#include "util/lru_cache.h"
#include "util/time.h"

namespace doris {
namespace segment_v2 {

auto fs = io::global_local_filesystem();

class InvertedIndexSearcherCacheTest : public testing::Test {
public:
    // there is set 1 shard in ShardedLRUCache
    // And the LRUHandle size is about 100B. So the cache size should big enough
    // to run the UT.
    static const int kCacheSize = 1000;
    const std::string kTestDir = "./ut_dir/invertedInvertedIndexSearcherCache::instance()_test";

    void SetUp() override {
        auto st = io::global_local_filesystem()->delete_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
    }
    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }
};

TEST_F(InvertedIndexSearcherCacheTest, insert_lookup) {
    InvertedIndexSearcherCache* index_searcher_cache =
            new InvertedIndexSearcherCache(kCacheSize, 1);
    std::string file_name_1 = "test_1.idx";
    std::string file_name_2 = "test_2.idx";
    {
        auto* cache_value_1 = new InvertedIndexSearcherCache::CacheValue(
                FulltextIndexSearcherPtr(nullptr), 0, UnixMillis());
        InvertedIndexSearcherCache::CacheKey searcher_cache_key1(kTestDir + "/" + file_name_1);
        index_searcher_cache->insert(searcher_cache_key1, cache_value_1);
    }

    {
        auto* cache_value_2 = new InvertedIndexSearcherCache::CacheValue(
                FulltextIndexSearcherPtr(nullptr), 0, UnixMillis());
        InvertedIndexSearcherCache::CacheKey searcher_cache_key2(kTestDir + "/" + file_name_2);
        index_searcher_cache->insert(searcher_cache_key2, cache_value_2);
    }

    // lookup after insert
    {
        // case 1: lookup exist entry
        InvertedIndexCacheHandle inverted_index_cache_handle;
        auto index_file_path = kTestDir + "/" + file_name_1;
        auto searcher_cache_key1 = index_file_path;
        auto status =
                index_searcher_cache->lookup(searcher_cache_key1, &inverted_index_cache_handle);
        EXPECT_TRUE(status);

        auto cache_value_1 = inverted_index_cache_handle.get_index_cache_value();
        EXPECT_GE(UnixMillis(), cache_value_1->last_visit_time);
    }
    {
        InvertedIndexCacheHandle inverted_index_cache_handle;
        auto index_file_path = kTestDir + "/" + file_name_2;
        auto searcher_cache_key2 = index_file_path;
        auto status =
                index_searcher_cache->lookup(searcher_cache_key2, &inverted_index_cache_handle);
        EXPECT_TRUE(status);

        auto cache_value_2 = inverted_index_cache_handle.get_index_cache_value();
        EXPECT_GE(UnixMillis(), cache_value_2->last_visit_time);
    }

    {
        // case 2: lookup not exist entry
        // use cache
        {
            std::string file_name_not_exist_1 = "test_3.idx";
            InvertedIndexCacheHandle inverted_index_cache_handle_1;
            auto index_file_path = kTestDir + "/" + file_name_not_exist_1;
            auto searcher_cache_key = index_file_path;
            auto status = index_searcher_cache->lookup(searcher_cache_key,
                                                       &inverted_index_cache_handle_1);
            EXPECT_FALSE(status);
        }

        // lookup again
        {
            std::string file_name_not_exist_1 = "test_4.idx";
            InvertedIndexCacheHandle inverted_index_cache_handle_1;
            auto index_file_path = kTestDir + "/" + file_name_not_exist_1;
            auto searcher_cache_key = index_file_path;
            auto status = index_searcher_cache->lookup(searcher_cache_key,
                                                       &inverted_index_cache_handle_1);
            EXPECT_FALSE(status);
        }
    }

    delete index_searcher_cache;
}

TEST_F(InvertedIndexSearcherCacheTest, evict_by_usage) {
    InvertedIndexSearcherCache* index_searcher_cache =
            new InvertedIndexSearcherCache(kCacheSize, 1);
    // no need evict
    std::string file_name_1 = "test_1.idx";
    InvertedIndexSearcherCache::CacheKey key_1(file_name_1);
    auto* cache_value_1 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 200, 10);
    index_searcher_cache->insert(key_1, cache_value_1);

    // should evict {key_1, cache_value_1}
    std::string file_name_2 = "test_2.idx";
    InvertedIndexSearcherCache::CacheKey key_2(file_name_2);
    auto* cache_value_2 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 800, 20);
    index_searcher_cache->insert(key_2, cache_value_2);
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_1
        EXPECT_FALSE(index_searcher_cache->lookup(key_1, &cache_handle));
        // lookup key_2
        EXPECT_TRUE(index_searcher_cache->lookup(key_2, &cache_handle));
    }

    // should evict {key_2, cache_value_2}
    std::string file_name_3 = "test_3.idx";
    InvertedIndexSearcherCache::CacheKey key_3(file_name_3);
    auto* cache_value_3 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 400, 30);
    index_searcher_cache->insert(key_3, cache_value_3);
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_2
        EXPECT_FALSE(index_searcher_cache->lookup(key_2, &cache_handle));
        // lookup key_3
        EXPECT_TRUE(index_searcher_cache->lookup(key_3, &cache_handle));
    }

    // no need evict
    std::string file_name_4 = "test_4.idx";
    InvertedIndexSearcherCache::CacheKey key_4(file_name_4);
    auto* cache_value_4 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 100, 40);
    index_searcher_cache->insert(key_4, cache_value_4);
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_3
        EXPECT_TRUE(index_searcher_cache->lookup(key_3, &cache_handle));
        // lookup key_4
        EXPECT_TRUE(index_searcher_cache->lookup(key_4, &cache_handle));
    }

    delete index_searcher_cache;
}

TEST_F(InvertedIndexSearcherCacheTest, evict_by_element_count_limit) {
    InvertedIndexSearcherCache* index_searcher_cache =
            new InvertedIndexSearcherCache(kCacheSize, 1);
    // no need evict
    std::string file_name_1 = "test_1.idx";
    InvertedIndexSearcherCache::CacheKey key_1(file_name_1);
    auto* cache_value_1 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 20, 10);
    index_searcher_cache->insert(key_1, cache_value_1);

    // no need evict
    std::string file_name_2 = "test_2.idx";
    InvertedIndexSearcherCache::CacheKey key_2(file_name_2);
    auto* cache_value_2 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 50, 20);
    index_searcher_cache->insert(key_2, cache_value_2);
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_1
        EXPECT_TRUE(index_searcher_cache->lookup(key_1, &cache_handle));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_2
        EXPECT_TRUE(index_searcher_cache->lookup(key_2, &cache_handle));
    }

    // should evict {key_1, cache_value_1}
    std::string file_name_3 = "test_3.idx";
    InvertedIndexSearcherCache::CacheKey key_3(file_name_3);
    auto* cache_value_3 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 80, 30);
    index_searcher_cache->insert(key_3, cache_value_3);
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_1
        EXPECT_FALSE(index_searcher_cache->lookup(key_1, &cache_handle));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_2
        EXPECT_TRUE(index_searcher_cache->lookup(key_2, &cache_handle));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_3
        EXPECT_TRUE(index_searcher_cache->lookup(key_3, &cache_handle));
    }

    // should evict {key_2, cache_value_2}
    std::string file_name_4 = "test_4.idx";
    InvertedIndexSearcherCache::CacheKey key_4(file_name_4);
    auto* cache_value_4 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 100, 40);
    index_searcher_cache->insert(key_4, cache_value_4);
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_1
        EXPECT_FALSE(index_searcher_cache->lookup(key_1, &cache_handle));
        // lookup key_2
        EXPECT_FALSE(index_searcher_cache->lookup(key_2, &cache_handle));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_3
        EXPECT_TRUE(index_searcher_cache->lookup(key_3, &cache_handle));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_4
        EXPECT_TRUE(index_searcher_cache->lookup(key_4, &cache_handle));
    }

    delete index_searcher_cache;
}

TEST_F(InvertedIndexSearcherCacheTest, remove_element_only_in_table) {
    InvertedIndexSearcherCache* index_searcher_cache =
            new InvertedIndexSearcherCache(kCacheSize, 1);
    // no need evict
    std::string file_name_1 = "test_1.idx";
    InvertedIndexSearcherCache::CacheKey key_1(file_name_1);
    auto* cache_value_1 =
            new InvertedIndexSearcherCache::CacheValue(FulltextIndexSearcherPtr(nullptr), 200, 10);
    index_searcher_cache->insert(key_1, cache_value_1);

    std::string file_name_2 = "test_2.idx";
    InvertedIndexSearcherCache::CacheKey key_2(file_name_2);
    IndexCacheValuePtr cache_value_2 = std::make_unique<InvertedIndexSearcherCache::CacheValue>();

    // lookup key_1, insert key_2, release key_2, release key_1
    {
        InvertedIndexCacheHandle cache_handle;
        // lookup key_1
        EXPECT_TRUE(index_searcher_cache->lookup(key_1, &cache_handle));

        // insert key_2, and then evict {key_1, cache_value_1}
        cache_value_2->size = 800;
        cache_value_2->index_searcher = FulltextIndexSearcherPtr(nullptr);
        cache_value_2->last_visit_time = 20;
        index_searcher_cache->insert(key_2, cache_value_2.release());

        // lookup key_2, key_2 has removed from table due to cache is full
        {
            InvertedIndexCacheHandle cache_handle_2;
            EXPECT_FALSE(index_searcher_cache->lookup(key_2, &cache_handle_2));
        }
    }

    // lookup key_1 exist
    {
        InvertedIndexCacheHandle cache_handle;
        EXPECT_TRUE(index_searcher_cache->lookup(key_1, &cache_handle));
    }

    // lookup key_2 not exist, then insert into cache, and evict key_1
    {
        InvertedIndexCacheHandle inverted_index_cache_handle;
        cache_value_2.reset(new InvertedIndexSearcherCache::CacheValue(
                FulltextIndexSearcherPtr(nullptr), 0, UnixMillis()));
        InvertedIndexSearcherCache::CacheKey searcher_cache_key2(kTestDir + "/" + file_name_2);
        index_searcher_cache->insert(searcher_cache_key2, cache_value_2.release());
    }
    // lookup key_2 again
    {
        InvertedIndexCacheHandle inverted_index_cache_handle;
        auto index_file_path = kTestDir + "/" + file_name_2;
        auto searcher_cache_key2 = index_file_path;
        auto status =
                index_searcher_cache->lookup(searcher_cache_key2, &inverted_index_cache_handle);
        EXPECT_TRUE(status);

        auto cache_value_use_cache = inverted_index_cache_handle.get_index_cache_value();
        EXPECT_GE(UnixMillis(), cache_value_use_cache->last_visit_time);
    }

    delete index_searcher_cache;
}

// The non-NULL norm length sum of a field is computed once per cached index reader, kept apart
// from the other fields' sums, and not kept when computing it fails.
TEST(NormLengthSumsTest, NonNullNormLengthSumIsComputedOncePerField) {
    NormLengthSums value;
    int computed = 0;
    auto compute = [&computed](uint64_t sum) {
        return [&computed, sum](uint64_t* out) {
            ++computed;
            *out = sum;
            return Status::OK();
        };
    };
    uint64_t sum = 0;
    ASSERT_TRUE(value.non_null_norm_length_sum(L"a", compute(7), &sum).ok());
    EXPECT_EQ(sum, 7);
    ASSERT_TRUE(value.non_null_norm_length_sum(L"a", compute(9), &sum).ok());
    EXPECT_EQ(sum, 7);
    ASSERT_TRUE(value.non_null_norm_length_sum(L"b", compute(9), &sum).ok());
    EXPECT_EQ(sum, 9);
    EXPECT_EQ(computed, 2);

    auto fail = [&computed](uint64_t*) {
        ++computed;
        return Status::Corruption("bad norms");
    };
    EXPECT_FALSE(value.non_null_norm_length_sum(L"c", fail, &sum).ok());
    ASSERT_TRUE(value.non_null_norm_length_sum(L"c", compute(3), &sum).ok());
    EXPECT_EQ(sum, 3);
    EXPECT_EQ(computed, 4);
}

// The norm length sum of a set of hidden rows is computed once per field and set, and a few sets
// per field are kept, the oldest given up first.
TEST(NormLengthSumsTest, // NOLINT(readability-function-cognitive-complexity) --
     HiddenNormLengthSumIsComputedOncePerRowSet) { // GoogleTest assertions inflate the metric.
    NormLengthSums value;
    int computed = 0;
    auto compute = [&computed](uint64_t sum) {
        return [&computed, sum](uint64_t* out) {
            ++computed;
            *out = sum;
            return Status::OK();
        };
    };
    const std::vector<uint32_t> rows {1, 5, 9};
    const std::vector<uint32_t> other_rows {1, 5, 10};
    uint64_t sum = 0;
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", rows, compute(7), &sum).ok());
    EXPECT_EQ(sum, 7);
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", rows, compute(8), &sum).ok());
    EXPECT_EQ(sum, 7);
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", other_rows, compute(8), &sum).ok());
    EXPECT_EQ(sum, 8);
    ASSERT_TRUE(value.hidden_norm_length_sum(L"b", rows, compute(9), &sum).ok());
    EXPECT_EQ(sum, 9);
    EXPECT_EQ(computed, 3);

    auto fail = [](uint64_t*) { return Status::Corruption("bad norms"); };
    const std::vector<uint32_t> failing_rows {2};
    EXPECT_FALSE(value.hidden_norm_length_sum(L"a", failing_rows, fail, &sum).ok());
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", failing_rows, compute(4), &sum).ok());
    EXPECT_EQ(sum, 4);
    EXPECT_EQ(computed, 4);

    // Field "a" holds {1,5,9}, {1,5,10} and {2}; two more sets give up {1,5,9}.
    const std::vector<uint32_t> fourth {3};
    const std::vector<uint32_t> fifth {4};
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", fourth, compute(1), &sum).ok());
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", fifth, compute(1), &sum).ok());
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", rows, compute(6), &sum).ok());
    EXPECT_EQ(sum, 6);
    EXPECT_EQ(computed, 7);
}

// The sum of a set of hidden rows and that of a set of hidden non-NULL rows are kept apart, also of
// the same rows, and a few sets of each are kept per field, each kind giving up its own oldest.
TEST(NormLengthSumsTest, // NOLINT(readability-function-cognitive-complexity) --
     HiddenAndHiddenNonNullSumsAreKeptApart) { // GoogleTest assertions inflate the metric.
    NormLengthSums value;
    int computed = 0;
    auto compute = [&computed](uint64_t sum) {
        return [&computed, sum](uint64_t* out) {
            ++computed;
            *out = sum;
            return Status::OK();
        };
    };
    uint64_t sum = 0;
    const std::vector<uint32_t> rows {1, 5};
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", rows, compute(4), &sum).ok());
    EXPECT_EQ(sum, 4);
    ASSERT_TRUE(value.hidden_non_null_norm_length_sum(L"a", rows, compute(3), &sum).ok());
    EXPECT_EQ(sum, 3);
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", rows, compute(9), &sum).ok());
    EXPECT_EQ(sum, 4);
    ASSERT_TRUE(value.hidden_non_null_norm_length_sum(L"a", rows, compute(9), &sum).ok());
    EXPECT_EQ(sum, 3);
    EXPECT_EQ(computed, 2);

    // Four more sets of hidden rows give up the first one, not the set of hidden non-NULL rows.
    for (const uint32_t row : {2U, 3U, 4U, 6U}) {
        const std::vector<uint32_t> other_rows {row};
        ASSERT_TRUE(value.hidden_norm_length_sum(L"a", other_rows, compute(1), &sum).ok());
    }
    EXPECT_EQ(computed, 6);
    ASSERT_TRUE(value.hidden_norm_length_sum(L"a", rows, compute(4), &sum).ok());
    EXPECT_EQ(computed, 7);
    ASSERT_TRUE(value.hidden_non_null_norm_length_sum(L"a", rows, compute(9), &sum).ok());
    EXPECT_EQ(sum, 3);
    EXPECT_EQ(computed, 7);
}

// A query whose computation of a sum throws gives the sum up, as one whose computation fails does:
// the next query computes it.
TEST(NormLengthSumsTest, ThrowingComputationGivesUpTheSum) {
    auto value = std::make_shared<NormLengthSums>();
    uint64_t sum = 0;
    auto throwing = [](uint64_t*) -> Status {
        throw Exception(Status::InternalError("bad norms"));
    };
    EXPECT_THROW(static_cast<void>(value->non_null_norm_length_sum(L"a", throwing, &sum)),
                 Exception);

    // Computed on a thread of its own, so that a sum left taken fails the test rather than blocks
    // it: the thread then waits for ever, holding `value` and the promise it shares.
    auto retried = std::make_shared<std::promise<uint64_t>>();
    auto retried_sum = retried->get_future();
    std::thread([value, retried] {
        uint64_t out = 0;
        const Status status = value->non_null_norm_length_sum(
                L"a",
                [](uint64_t* computed) {
                    *computed = 5;
                    return Status::OK();
                },
                &out);
        retried->set_value(status.ok() ? out : 0);
    }).detach();
    ASSERT_EQ(retried_sum.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    EXPECT_EQ(retried_sum.get(), 5);
}

// Queries that need a sum being computed wait for it instead of reading the same norms, while a
// query of another set of rows goes on. When computing a sum fails, a waiting query computes it.
TEST(NormLengthSumsTest,                 // NOLINT(readability-function-cognitive-complexity) --
     ConcurrentQueriesComputeASumOnce) { // GoogleTest assertions inflate the metric.
    NormLengthSums value;
    const std::vector<uint32_t> rows {1, 5, 9};
    const std::vector<uint32_t> other_rows {2};
    std::atomic<int> computed = 0;
    std::promise<void> release;
    std::shared_future<void> released = release.get_future().share();
    std::promise<void> started;
    auto blocking_compute = [&](uint64_t* out) {
        ++computed;
        started.set_value();
        released.wait();
        *out = 7;
        return Status::OK();
    };
    auto compute = [&computed](uint64_t* out) {
        ++computed;
        *out = 8;
        return Status::OK();
    };

    uint64_t first_sum = 0;
    std::thread first([&] {
        EXPECT_TRUE(value.hidden_norm_length_sum(L"a", rows, blocking_compute, &first_sum).ok());
    });
    started.get_future().wait();
    std::vector<uint64_t> waiter_sums(4, 0);
    std::vector<std::thread> waiters;
    for (auto& sum : waiter_sums) {
        waiters.emplace_back([&value, &rows, &compute, &sum] {
            EXPECT_TRUE(value.hidden_norm_length_sum(L"a", rows, compute, &sum).ok());
        });
    }
    // Another set of rows is computed while the first one is.
    auto other = std::async(std::launch::async, [&] {
        uint64_t sum = 0;
        EXPECT_TRUE(value.hidden_norm_length_sum(L"a", other_rows, compute, &sum).ok());
        return sum;
    });
    // Asserted only once every thread is released: were the other set to wait for the first,
    // asserting at once would return with the threads still blocked on `release`.
    const bool other_went_on =
            other.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    release.set_value();
    first.join();
    for (auto& waiter : waiters) {
        waiter.join();
    }
    ASSERT_TRUE(other_went_on) << "the other set of rows waited for the first one";
    EXPECT_EQ(other.get(), 8);
    EXPECT_EQ(first_sum, 7);
    for (const uint64_t sum : waiter_sums) {
        EXPECT_EQ(sum, 7);
    }
    EXPECT_EQ(computed, 2);

    std::promise<void> fail_release;
    std::shared_future<void> fail_released = fail_release.get_future().share();
    std::promise<void> fail_started;
    auto failing_compute = [&](uint64_t*) {
        fail_started.set_value();
        fail_released.wait();
        return Status::Corruption("bad norms");
    };
    std::thread failing([&] {
        uint64_t sum = 0;
        EXPECT_FALSE(value.non_null_norm_length_sum(L"a", failing_compute, &sum).ok());
    });
    fail_started.get_future().wait();
    uint64_t retried_sum = 0;
    std::thread retrying(
            [&] { EXPECT_TRUE(value.non_null_norm_length_sum(L"a", compute, &retried_sum).ok()); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    fail_release.set_value();
    failing.join();
    retrying.join();
    EXPECT_EQ(retried_sum, 8);
    EXPECT_EQ(computed, 3);
}

} // namespace segment_v2
} // namespace doris
