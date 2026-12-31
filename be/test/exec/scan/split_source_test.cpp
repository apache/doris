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

#include "exec/scan/split_source.h"

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace doris {
namespace {

class TestScanSplit final : public ScanSplit {
public:
    explicit TestScanSplit(bool refinable = false) { is_source_split = refinable; }

    std::string debug_string() const override { return "test"; }
};

// The first range is pruned. The last range can yield several executable splits.
class BatchSplitSource final : public SplitSource {
public:
    explicit BatchSplitSource(std::vector<ScanSplitSPtr> batch) : _batch(std::move(batch)) {}

    int num_scan_ranges() const override { return 2; }
    int calls = 0;

private:
    Status _generate_splits(std::vector<ScanSplitSPtr>* splits, bool* eos,
                            const std::atomic_bool*) override {
        ++calls;
        if (calls == 1) {
            *eos = false;
            return Status::OK();
        }
        *eos = true;
        *splits = std::move(_batch);
        return Status::OK();
    }

    std::vector<ScanSplitSPtr> _batch;
};

TEST(SplitSourceTest, DrainsLastBatchWithoutRetiringExecutableSplits) {
    auto first = std::make_shared<TestScanSplit>();
    auto second = std::make_shared<TestScanSplit>();
    BatchSplitSource source({first, second});
    ScanSplitSPtr split;
    bool has_next = false;
    for (const auto& expected : {first, second}) {
        ASSERT_TRUE(source.get_next_split(&split, &has_next).ok());
        ASSERT_TRUE(has_next);
        EXPECT_EQ(split, expected);
        EXPECT_FALSE(source.finish_source_split(split, {}).ok());
    }
    ASSERT_TRUE(source.get_next_split(&split, &has_next).ok());
    EXPECT_FALSE(has_next);
    EXPECT_EQ(split, nullptr);
    EXPECT_EQ(source.calls, 2);
}

TEST(SplitSourceTest, OnlyOwnerCanRetireSourceOnce) {
    BatchSplitSource left({std::make_shared<TestScanSplit>(true)});
    BatchSplitSource right({std::make_shared<TestScanSplit>(true)});
    ScanSplitSPtr a;
    ScanSplitSPtr b;
    bool has_next = false;
    ASSERT_TRUE(left.get_next_split(&a, &has_next).ok());
    ASSERT_TRUE(has_next);
    ASSERT_TRUE(right.get_next_split(&b, &has_next).ok());
    ASSERT_TRUE(has_next);
    ASSERT_EQ(a->source_split_id, b->source_split_id);
    EXPECT_FALSE(left.finish_source_split(b, {}).ok());
    EXPECT_FALSE(left.finish_source_split(a, {nullptr}).ok());
    auto child = std::make_shared<TestScanSplit>();
    ASSERT_TRUE(left.finish_source_split(a, {child}).ok());
    EXPECT_FALSE(left.finish_source_split(a, {child}).ok());
    ASSERT_TRUE(right.finish_source_split(b, {}).ok());

    ScanSplitSPtr split;
    ASSERT_TRUE(left.get_next_split(&split, &has_next).ok());
    ASSERT_TRUE(has_next);
    EXPECT_EQ(split, child);
    EXPECT_EQ(split->source_split_id, a->source_split_id);
    ASSERT_TRUE(left.get_next_split(&split, &has_next).ok());
    EXPECT_FALSE(has_next);
}

TEST(SplitSourceTest, StopWakesWaiterAndRejectsLateWork) {
    using namespace std::chrono_literals;
    BatchSplitSource source({std::make_shared<TestScanSplit>(true)});
    ScanSplitSPtr parent;
    bool has_next = false;
    ASSERT_TRUE(source.get_next_split(&parent, &has_next).ok());
    ASSERT_TRUE(has_next);
    auto waiter = std::async(std::launch::async, [&] {
        ScanSplitSPtr split;
        bool available = true;
        auto status = source.get_next_split(&split, &available);
        return std::make_pair(status, available);
    });
    EXPECT_EQ(waiter.wait_for(50ms), std::future_status::timeout);
    source.stop();
    source.stop();
    EXPECT_EQ(waiter.wait_for(2s), std::future_status::ready);
    auto late = std::make_shared<TestScanSplit>();
    EXPECT_TRUE(source.finish_source_split(parent, {late}).ok());
    EXPECT_EQ(late.use_count(), 1);
    auto [status, available] = waiter.get();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_FALSE(available);
}

TEST(SplitSourceTest, StopReleasesQueuedSplits) {
    auto queued = std::make_shared<TestScanSplit>();
    BatchSplitSource source({std::make_shared<TestScanSplit>(), queued});
    ScanSplitSPtr split;
    bool has_next = false;
    ASSERT_TRUE(source.get_next_split(&split, &has_next).ok());
    ASSERT_TRUE(has_next);
    std::weak_ptr<ScanSplit> weak = queued;
    queued.reset();
    EXPECT_FALSE(weak.expired());
    source.stop();
    EXPECT_TRUE(weak.expired());
    ASSERT_TRUE(source.get_next_split(&split, &has_next).ok());
    EXPECT_FALSE(has_next);
}

TEST(SplitSourceTest, FailedGenerationIsNotReplayed) {
    class FailingSource final : public SplitSource {
    public:
        int num_scan_ranges() const override { return 1; }
        int calls = 0;

        Status _generate_splits(std::vector<ScanSplitSPtr>*, bool*,
                                const std::atomic_bool*) override {
            ++calls;
            return Status::IOError<false>("failed fetch");
        }
    } source;
    for (int i = 0; i < 2; ++i) {
        ScanSplitSPtr split;
        bool has_next = true;
        auto status = source.get_next_split(&split, &has_next);
        EXPECT_TRUE(status.is<ErrorCode::IO_ERROR>()) << status;
        EXPECT_FALSE(has_next);
    }
    EXPECT_EQ(source.calls, 1);
}

} // namespace
} // namespace doris
