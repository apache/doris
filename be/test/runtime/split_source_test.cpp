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

#include "runtime/split_source.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "util/defer_op.h"

namespace doris {
namespace {

class TestScanSplit final : public ScanSplit {
public:
    explicit TestScanSplit(bool refinable = false) { is_source_split = refinable; }

    int index = -1;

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
    EXPECT_TRUE(left.finish_source_split(b, {}).is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_TRUE(left.finish_source_split(nullptr, {}).is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_TRUE(left.finish_source_split(a, {a}).is<ErrorCode::INVALID_ARGUMENT>());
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
    Defer cleanup([&] {
        source.stop();
        source._split_ready.notify_all();
    });
    ASSERT_TRUE(source.TEST_wait_for_waiters(1));
    source.stop();
    source.stop();
    ASSERT_EQ(waiter.wait_for(2s), std::future_status::ready);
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

// Block the first generation until the test has parked the other consumers.
// Later calls can run immediately, so overlapping generators are observable.
class GatedSplitSource final : public SplitSource {
public:
    enum class FirstBatch { SUCCESS, ERROR, EXCEPTION, MEMORY_EXCEPTION };

    explicit GatedSplitSource(FirstBatch mode, int batches = 1, int batch_size = 1)
            : _mode(mode), _batches(batches), _batch_size(batch_size) {}

    int num_scan_ranges() const override { return _batches; }
    bool wait_for_generation() {
        return _started.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    }
    void release() {
        std::call_once(_released, [&] { _release.set_value(); });
    }

    std::atomic<int> calls {0};
    std::atomic<bool> overlapped {false};
    std::weak_ptr<ScanSplit> first_split;

private:
    Status _generate_splits(std::vector<ScanSplitSPtr>* splits, bool* eos,
                            const std::atomic_bool*) override {
        if (_running.fetch_add(1) != 0) {
            overlapped = true;
        }
        Defer done([&] { _running.fetch_sub(1); });
        const int batch = calls.fetch_add(1);
        if (batch >= _batches) {
            return Status::InternalError("Unexpected generation after EOS");
        }
        for (int i = 0; i < _batch_size; ++i) {
            auto split = std::make_shared<TestScanSplit>();
            split->index = batch * _batch_size + i;
            splits->push_back(std::move(split));
        }
        *eos = batch + 1 == _batches;
        if (batch == 0) {
            first_split = splits->front();
            _started.set_value();
            if (_release.get_future().wait_for(std::chrono::seconds(10)) !=
                std::future_status::ready) {
                return Status::InternalError("Test did not release the first batch");
            }
            if (_mode == FirstBatch::ERROR) {
                return Status::IOError<false>("failed fetch");
            }
            if (_mode == FirstBatch::EXCEPTION) {
                throw std::runtime_error("generation interrupted");
            }
            if (_mode == FirstBatch::MEMORY_EXCEPTION) {
                throw Exception(ErrorCode::MEM_ALLOC_FAILED, "generation interrupted");
            }
        }
        return Status::OK();
    }

    const FirstBatch _mode;
    const int _batches;
    const int _batch_size;
    std::atomic<int> _running {0};
    std::promise<void> _started;
    std::promise<void> _release;
    std::once_flag _released;
};

struct SplitClaim {
    Status status;
    bool has_next = true;
    ScanSplitSPtr split = std::make_shared<TestScanSplit>();
};

std::future<SplitClaim> claim_async(SplitSource& source, const std::atomic_bool* stop = nullptr) {
    return std::async(std::launch::async, [&source, stop] {
        SplitClaim result;
        result.status = source.get_next_split(&result.split, &result.has_next, stop);
        return result;
    });
}

TEST(SplitSourceTest, ConcurrentConsumersDrainEveryBatchExactlyOnce) {
    constexpr int consumers = 16;
    constexpr int batches = 100;
    constexpr int batch_size = 100;
    GatedSplitSource source(GatedSplitSource::FirstBatch::SUCCESS, batches, batch_size);
    std::vector<std::future<std::vector<int>>> workers;
    Defer cleanup([&] {
        source.release();
        source.stop();
    });
    for (int i = 0; i < consumers; ++i) {
        workers.emplace_back(std::async(std::launch::async, [&] {
            std::vector<int> seen;
            ScanSplitSPtr split;
            bool has_next = false;
            while (true) {
                auto status = source.get_next_split(&split, &has_next);
                EXPECT_TRUE(status.ok()) << status;
                if (!status.ok() || !has_next) {
                    EXPECT_EQ(split, nullptr);
                    return seen;
                }
                seen.push_back(std::static_pointer_cast<TestScanSplit>(split)->index);
            }
        }));
    }
    ASSERT_TRUE(source.TEST_wait_for_waiters(consumers - 1));
    EXPECT_EQ(source.calls.load(), 1);
    source.release();

    std::vector<int> counts(batches * batch_size);
    for (auto& worker : workers) {
        ASSERT_EQ(worker.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        for (int index : worker.get()) {
            ASSERT_GE(index, 0);
            ASSERT_LT(index, batches * batch_size);
            ASSERT_EQ(++counts[index], 1) << index;
        }
    }
    EXPECT_EQ(std::count(counts.begin(), counts.end(), 1), batches * batch_size);
    EXPECT_EQ(source.calls.load(), batches);
    EXPECT_FALSE(source.overlapped.load());
}

TEST(SplitSourceTest, ConcurrentParentsPublishDisjointChildren) {
    constexpr int num_parents = 4;
    std::vector<ScanSplitSPtr> inputs;
    for (int i = 0; i < num_parents; ++i) {
        inputs.push_back(std::make_shared<TestScanSplit>(true));
    }
    BatchSplitSource source(std::move(inputs));
    std::vector<ScanSplitSPtr> parents(num_parents);
    std::vector<std::future<SplitClaim>> consumers;
    std::vector<std::future<Status>> publishers;
    std::future<SplitClaim> end;
    Defer cleanup([&] { source.stop(); });
    // Claim all parents before any publication so a child cannot become a parent
    // in this test. Each blocked consumer should receive one of the eight children.
    for (auto& parent : parents) {
        bool has_next = false;
        ASSERT_TRUE(source.get_next_split(&parent, &has_next).ok());
        ASSERT_TRUE(has_next);
    }
    for (int i = 0; i < 2 * num_parents; ++i) {
        consumers.push_back(claim_async(source));
    }
    ASSERT_TRUE(source.TEST_wait_for_waiters(2 * num_parents));
    for (int i = 0; i < num_parents; ++i) {
        publishers.emplace_back(std::async(std::launch::async, [&, i] {
            auto a = std::make_shared<TestScanSplit>();
            auto b = std::make_shared<TestScanSplit>();
            a->index = 2 * i;
            b->index = 2 * i + 1;
            return source.finish_source_split(parents[i], {a, b});
        }));
    }
    for (auto& publisher : publishers) {
        ASSERT_EQ(publisher.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        ASSERT_TRUE(publisher.get().ok());
    }
    std::vector<int> counts(2 * num_parents);
    for (auto& consumer : consumers) {
        ASSERT_EQ(consumer.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        auto result = consumer.get();
        ASSERT_TRUE(result.status.ok()) << result.status;
        ASSERT_TRUE(result.has_next);
        const auto child = std::static_pointer_cast<TestScanSplit>(result.split);
        ASSERT_NE(child, nullptr);
        ASSERT_GE(child->index, 0);
        ASSERT_LT(child->index, 2 * num_parents);
        EXPECT_EQ(++counts[child->index], 1);
        EXPECT_EQ(child->source_split_id, parents[child->index / 2]->source_split_id);
        EXPECT_FALSE(child->is_source_split);
    }
    end = claim_async(source);
    ASSERT_EQ(end.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto result = end.get();
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_FALSE(result.has_next);
}

TEST(SplitSourceTest, LastParentControlsEosWhileEarlierChildrenAreConsumed) {
    for (bool last_publishes : {false, true}) {
        SCOPED_TRACE(last_publishes);
        BatchSplitSource source({std::make_shared<TestScanSplit>(true),
                                 std::make_shared<TestScanSplit>(true),
                                 std::make_shared<TestScanSplit>(true)});
        ScanSplitSPtr parents[3];
        bool has_next = false;
        for (auto& parent : parents) {
            ASSERT_TRUE(source.get_next_split(&parent, &has_next).ok());
            ASSERT_TRUE(has_next);
        }
        EXPECT_NE(parents[0]->source_split_id, parents[1]->source_split_id);
        auto first = std::make_shared<TestScanSplit>(true);
        auto last = std::make_shared<TestScanSplit>();
        auto a = claim_async(source);
        std::future<SplitClaim> b;
        Defer cleanup([&] { source.stop(); });
        ASSERT_TRUE(source.TEST_wait_for_waiters(1));

        auto publish = std::async(std::launch::async,
                                  [&] { return source.finish_source_split(parents[0], {first}); });
        auto prune = std::async(std::launch::async,
                                [&] { return source.finish_source_split(parents[1], {}); });
        ASSERT_EQ(publish.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        ASSERT_EQ(prune.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        ASSERT_TRUE(publish.get().ok());
        ASSERT_TRUE(prune.get().ok());
        // A child must be available before the last parent has made its decision.
        ASSERT_EQ(a.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        auto one = a.get();
        ASSERT_TRUE(one.status.ok()) << one.status;
        ASSERT_TRUE(one.has_next);
        EXPECT_EQ(one.split, first);
        EXPECT_FALSE(first->is_source_split);
        b = claim_async(source);
        ASSERT_TRUE(source.TEST_wait_for_waiters(1));
        std::weak_ptr<ScanSplit> released_parent = parents[0];
        parents[0].reset();
        EXPECT_TRUE(released_parent.expired());

        std::vector<ScanSplitSPtr> children;
        if (last_publishes) {
            children.push_back(last);
        }
        ASSERT_TRUE(source.finish_source_split(parents[2], std::move(children)).ok());
        ASSERT_EQ(b.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        auto two = b.get();
        ASSERT_TRUE(two.status.ok()) << two.status;
        EXPECT_EQ(two.has_next, last_publishes);
        EXPECT_EQ(two.split, last_publishes ? last : nullptr);
        ScanSplitSPtr end;
        ASSERT_TRUE(source.get_next_split(&end, &has_next).ok());
        EXPECT_FALSE(has_next);
    }
}

TEST(SplitSourceTest, StopBeforeFirstClaimSkipsGeneration) {
    BatchSplitSource source({});
    source.stop();
    EXPECT_TRUE(source.is_stopped());
    ScanSplitSPtr split = std::make_shared<TestScanSplit>();
    bool has_next = true;
    ASSERT_TRUE(source.get_next_split(&split, &has_next).ok());
    EXPECT_FALSE(has_next);
    EXPECT_EQ(split, nullptr);
    EXPECT_EQ(source.calls, 0);
}

TEST(SplitSourceTest, StopWakesAllWaitersBeforeGenerationReturns) {
    GatedSplitSource source(GatedSplitSource::FirstBatch::SUCCESS);
    auto generator = claim_async(source);
    std::vector<std::future<SplitClaim>> waiters;
    Defer cleanup([&] {
        source.release();
        source.stop();
        source._split_ready.notify_all();
    });
    ASSERT_TRUE(source.wait_for_generation());
    for (int i = 0; i < 3; ++i) {
        waiters.push_back(claim_async(source));
    }
    ASSERT_TRUE(source.TEST_wait_for_waiters(3));
    auto stop = std::async(std::launch::async, [&] { source.stop(); });
    source.stop();
    ASSERT_EQ(stop.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    stop.get();
    for (auto& waiter : waiters) {
        ASSERT_EQ(waiter.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        auto result = waiter.get();
        EXPECT_TRUE(result.status.ok()) << result.status;
        EXPECT_FALSE(result.has_next);
        EXPECT_EQ(result.split, nullptr);
    }
    // No waiter should depend on the blocked generator returning.
    EXPECT_EQ(generator.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
    source.release();
    ASSERT_EQ(generator.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto result = generator.get();
    EXPECT_TRUE(result.status.ok()) << result.status;
    EXPECT_FALSE(result.has_next);
    EXPECT_EQ(result.split, nullptr);
    EXPECT_TRUE(source.first_split.expired());
}

TEST(SplitSourceTest, FailedGenerationWakesAllWaitersWithoutPublishingPartialBatch) {
    GatedSplitSource source(GatedSplitSource::FirstBatch::ERROR);
    std::vector<std::future<SplitClaim>> claims;
    Defer cleanup([&] {
        source.release();
        source.stop();
    });
    for (int i = 0; i < 4; ++i) {
        claims.push_back(claim_async(source));
    }
    ASSERT_TRUE(source.TEST_wait_for_waiters(3));
    source.release();
    for (auto& claim : claims) {
        ASSERT_EQ(claim.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        auto result = claim.get();
        EXPECT_TRUE(result.status.is<ErrorCode::IO_ERROR>()) << result.status;
        EXPECT_EQ(result.status.msg(), "failed fetch");
        EXPECT_FALSE(result.has_next);
        EXPECT_EQ(result.split, nullptr);
    }
    EXPECT_EQ(source.calls.load(), 1);
    EXPECT_TRUE(source.first_split.expired());
}

TEST(SplitSourceTest, GenerationExceptionFailsWaitersAndPreventsAnotherFetch) {
    using FirstBatch = GatedSplitSource::FirstBatch;
    for (auto mode : {FirstBatch::EXCEPTION, FirstBatch::MEMORY_EXCEPTION}) {
        SCOPED_TRACE(static_cast<int>(mode));
        // Leave a second batch available so an accidental retry would return a real split.
        GatedSplitSource source(mode, 2);
        auto generator = claim_async(source);
        std::future<SplitClaim> waiter;
        Defer cleanup([&] {
            source.release();
            source.stop();
        });
        ASSERT_TRUE(source.wait_for_generation());
        waiter = claim_async(source);
        ASSERT_TRUE(source.TEST_wait_for_waiters(1));
        source.release();
        ASSERT_EQ(generator.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        auto first = generator.get();
        EXPECT_EQ(first.status.code(), mode == FirstBatch::MEMORY_EXCEPTION
                                               ? ErrorCode::MEM_LIMIT_EXCEEDED
                                               : ErrorCode::INTERNAL_ERROR);
        EXPECT_NE(first.status.msg().find("generation interrupted"), std::string::npos);
        EXPECT_FALSE(first.has_next);
        EXPECT_EQ(first.split, nullptr);

        ASSERT_EQ(waiter.wait_for(std::chrono::seconds(5)), std::future_status::ready);
        auto waiting = waiter.get();
        SplitClaim later;
        later.status = source.get_next_split(&later.split, &later.has_next);
        for (const auto* result : {&waiting, &later}) {
            EXPECT_EQ(result->status.code(), first.status.code());
            EXPECT_EQ(result->status.msg(), first.status.msg());
            EXPECT_FALSE(result->has_next);
            EXPECT_EQ(result->split, nullptr);
        }
        EXPECT_EQ(source.calls.load(), 1);
        EXPECT_TRUE(source.first_split.expired());
    }
}

TEST(SplitSourceTest, LocalStopLeavesFetchedBatchForAnotherScanner) {
    GatedSplitSource source(GatedSplitSource::FirstBatch::SUCCESS);
    std::atomic_bool stop {false};
    auto generator = claim_async(source, &stop);
    std::future<SplitClaim> waiter;
    Defer cleanup([&] {
        source.release();
        source.stop();
    });
    ASSERT_TRUE(source.wait_for_generation());
    waiter = claim_async(source);
    ASSERT_TRUE(source.TEST_wait_for_waiters(1));
    stop.store(true);
    source.release();
    ASSERT_EQ(generator.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto stopped = generator.get();
    EXPECT_TRUE(stopped.status.ok()) << stopped.status;
    EXPECT_FALSE(stopped.has_next);
    EXPECT_EQ(stopped.split, nullptr);
    ASSERT_EQ(waiter.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto result = waiter.get();
    ASSERT_TRUE(result.status.ok()) << result.status;
    EXPECT_TRUE(result.has_next);
    EXPECT_EQ(result.split, source.first_split.lock());
    EXPECT_EQ(source.calls.load(), 1);
    EXPECT_FALSE(source.is_stopped());
}

TEST(SplitSourceTest, EmptyInputStaysExhausted) {
    BatchSplitSource source({});
    for (int i = 0; i < 2; ++i) {
        ScanSplitSPtr split = std::make_shared<TestScanSplit>();
        bool has_next = true;
        ASSERT_TRUE(source.get_next_split(&split, &has_next).ok());
        EXPECT_FALSE(has_next);
        EXPECT_EQ(split, nullptr);
    }
    EXPECT_EQ(source.calls, 2);
    EXPECT_FALSE(source.is_stopped());
}

} // namespace
} // namespace doris
