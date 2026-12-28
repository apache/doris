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
#include <bvar/variable.h>
#include <fcntl.h>
#include <gen_cpp/internal_service.pb.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "common/object_pool.h"
#include "core/column/column_complex.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/value/quantile_state.h"
#include "cpp/sync_point.h"
#include "exec/exchange/vdata_stream_mgr.h"
#include "exec/exchange/vdata_stream_recvr.h"
#include "exec/pipeline/dependency.h"
#include "gmock/gmock.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "io/fs/local_file_writer.h"
#include "load/group_commit/group_commit_mgr.h"
#include "load/group_commit/wal/wal_file_reader.h"
#include "load/group_commit/wal/wal_writer.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "service/brpc.h"
#include "testutil/test_config.h"
#include "testutil/test_util.h"
#include "util/defer_op.h"
#include "util/proto_util.h"

using ::testing::_;
using ::testing::SetArgPointee;
using std::string;

namespace doris {

class WalReaderWriterTest : public testing::Test {
public:
    // create a mock cgroup folder
    virtual void SetUp() {
        static_cast<void>(io::global_local_filesystem()->create_directory(_s_test_data_path));
    }

    // delete the mock cgroup folder
    virtual void TearDown() {
        static_cast<void>(io::global_local_filesystem()->delete_directory(_s_test_data_path));
    }

    static std::string _s_test_data_path;
};

std::string WalReaderWriterTest::_s_test_data_path = "./log/wal_reader_writer_test/0/0";
size_t block_rows = 1024;

void covert_block_to_pb(
        const Block& block, PBlock* pblock,
        segment_v2::CompressionTypePB compression_type = segment_v2::CompressionTypePB::SNAPPY) {
    size_t uncompressed_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compressed_time = 0;
    Status st =
            block.serialize(BeExecVersionManager::get_newest_version(), pblock, &uncompressed_bytes,
                            &compressed_bytes, &compressed_time, compression_type);
    EXPECT_TRUE(st.ok());
    EXPECT_TRUE(uncompressed_bytes >= compressed_bytes);
    EXPECT_EQ(compressed_bytes, pblock->column_values().size());

    const ColumnWithTypeAndName& type_and_name = block.get_columns_with_type_and_name()[0];
    EXPECT_EQ(type_and_name.name, pblock->column_metas()[0].name());
}

void generate_block(PBlock& pblock, int row_index) {
    auto vec = ColumnInt32::create();
    auto& data = vec->get_data();
    for (int i = 0; i < block_rows; ++i) {
        data.push_back(i + row_index);
    }
    DataTypePtr data_type(std::make_shared<DataTypeInt32>());
    ColumnWithTypeAndName type_and_name(vec->get_ptr(), data_type, "test_int");
    Block block({type_and_name});
    covert_block_to_pb(block, &pblock, segment_v2::CompressionTypePB::SNAPPY);
}

TEST_F(WalReaderWriterTest, TestWriteAndRead1) {
    std::string file_name = _s_test_data_path + "/abcd123.txt";
    auto wal_writer = WalWriter(file_name);
    static_cast<void>(wal_writer.init(io::global_local_filesystem()));
    size_t file_len = 0;
    int64_t file_size = -1;
    // add 1 block
    {
        PBlock pblock;
        generate_block(pblock, 0);

        EXPECT_EQ(Status::OK(), wal_writer.append_blocks(std::vector<PBlock*> {&pblock}));
        file_len += pblock.ByteSizeLong() + WalWriter::LENGTH_SIZE + WalWriter::CHECKSUM_SIZE;
        EXPECT_TRUE(io::global_local_filesystem()->file_size(file_name, &file_size).ok());
        EXPECT_EQ(file_len, file_size);
    }
    // add 2 block
    {
        PBlock pblock;
        generate_block(pblock, 1024);
        file_len += pblock.ByteSizeLong() + WalWriter::LENGTH_SIZE + WalWriter::CHECKSUM_SIZE;

        PBlock pblock1;
        generate_block(pblock1, 2048);
        file_len += pblock1.ByteSizeLong() + WalWriter::LENGTH_SIZE + WalWriter::CHECKSUM_SIZE;

        EXPECT_EQ(Status::OK(), wal_writer.append_blocks(std::vector<PBlock*> {&pblock, &pblock1}));
        EXPECT_TRUE(io::global_local_filesystem()->file_size(file_name, &file_size).ok());
        EXPECT_EQ(file_len, file_size);
    }
    static_cast<void>(wal_writer.finalize());
    // read block
    auto wal_reader = WalFileReader(file_name);
    static_cast<void>(wal_reader.init());
    auto block_count = 0;
    while (true) {
        doris::PBlock pblock;
        Status st = wal_reader.read_block(pblock);
        EXPECT_TRUE(st.ok() || st.is<ErrorCode::END_OF_FILE>());
        if (st.ok()) {
            ++block_count;
        } else if (st.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        Block block;
        size_t uncompress_size = 0;
        int64_t uncompressed_time = 0;
        EXPECT_TRUE(block.deserialize(pblock, &uncompress_size, &uncompressed_time).ok());
        EXPECT_EQ(block_rows, block.rows());
    }
    static_cast<void>(wal_reader.finalize());
    EXPECT_EQ(3, block_count);
}

namespace wal_reader_writer_test {
class ScopedSyncPointProcessing {
public:
    ScopedSyncPointProcessing() : _sp(SyncPoint::get_instance()), _was_enabled(_sp->get_enable()) {
        _sp->enable_processing();
    }
    ~ScopedSyncPointProcessing() {
        if (!_was_enabled) {
            _sp->disable_processing();
        }
    }
    SyncPoint* operator->() const { return _sp; }

private:
    SyncPoint* _sp;
    bool _was_enabled;
};

enum class WalSyncOutcome { SUCCESS, IO_ERROR, CANCEL, CANCEL_THEN_IO_ERROR };

class FakeWalFile final : public io::FileWriter {
public:
    explicit FakeWalFile(std::function<Status()> on_sync = nullptr,
                         std::function<Status()> on_append = nullptr, size_t initial_bytes = 0)
            : _on_sync(std::move(on_sync)),
              _on_append(std::move(on_append)),
              _bytes(initial_bytes) {}
    Status sync() override { return _on_sync ? _on_sync() : Status::OK(); }
    Status appendv(const Slice* slices, size_t n) override {
        if (_on_append) {
            RETURN_IF_ERROR(_on_append());
        }
        for (size_t i = 0; i < n; ++i) {
            _bytes += slices[i].size;
        }
        return Status::OK();
    }
    Status close(bool) override { return Status::OK(); }
    const io::Path& path() const override { return _path; }
    size_t bytes_appended() const override { return _bytes; }
    State state() const override { return State::OPENED; }

private:
    std::function<Status()> _on_sync;
    std::function<Status()> _on_append;
    size_t _bytes = 0;
    io::Path _path;
};

std::shared_ptr<LoadBlockQueue> make_wal_queue(const std::string& wal_dir, std::string& label,
                                               std::vector<TSlotDescriptor>& slots,
                                               io::FileWriterPtr file_writer,
                                               bool wait_internal = false, int64_t data_bytes = 1) {
    auto queue = std::make_shared<LoadBlockQueue>(UniqueId(), label, 1, 0, 1,
                                                  std::make_shared<std::atomic_size_t>(0),
                                                  wait_internal, 60000, data_bytes);
    queue->_v_wal_writer = std::make_shared<VWalWriter>(1, 1, 1, label, nullptr, slots,
                                                        BeExecVersionManager::get_newest_version());
    auto writer = std::make_shared<WalWriter>(wal_dir + "/" + label);
    writer->_file_writer = std::move(file_writer);
    queue->_v_wal_writer->_wal_writer = writer;
    return queue;
}
} // namespace wal_reader_writer_test

class WalGroupSyncTest
        : public WalReaderWriterTest,
          public testing::WithParamInterface<wal_reader_writer_test::WalSyncOutcome> {
protected:
    class MockWalFile final : public io::FileWriter {
    public:
        MOCK_METHOD(Status, sync, (), (override));
        MOCK_METHOD(Status, appendv, (const Slice*, size_t), (override));
        MOCK_METHOD(Status, close, (bool), (override));
        MOCK_METHOD(const io::Path&, path, (), (const, override));
        MOCK_METHOD(size_t, bytes_appended, (), (const, override));
        MOCK_METHOD(State, state, (), (const, override));
    };
};

TEST_P(WalGroupSyncTest, ConcurrentAsyncAcksShareWalSync) {
    using wal_reader_writer_test::WalSyncOutcome;
    auto metric = [](const char* name) {
        return std::stoull(bvar::Variable::describe_exposed(name));
    };
    constexpr auto synced_loads = "group_commit_wal_sync_synced_loads_total";
    constexpr auto successes = "group_commit_wal_sync_success_total";
    constexpr auto failures = "group_commit_wal_sync_failed_total";
    constexpr auto samples = "group_commit_wal_sync_duration_us_count";
    constexpr auto queue_wait_samples = "group_commit_wal_sync_queue_wait_us_count";
    const auto initial_synced_loads = metric(synced_loads);
    const auto initial_successes = metric(successes);
    const auto initial_failures = metric(failures);
    const auto initial_samples = metric(samples);
    const auto initial_queue_wait_samples = metric(queue_wait_samples);
    std::string label = "wal_group_sync";
    std::vector<TSlotDescriptor> slots;
    auto file = std::make_unique<MockWalFile>();
    size_t bytes = 0;
    EXPECT_CALL(*file, appendv(_, _)).WillRepeatedly([&](const Slice* slices, size_t n) {
        for (size_t i = 0; i < n; ++i) {
            bytes += slices[i].size;
        }
        return Status::OK();
    });
    EXPECT_CALL(*file, bytes_appended()).WillRepeatedly([&] { return bytes; });
    const auto outcome = GetParam();
    const bool sync_fails =
            outcome == WalSyncOutcome::IO_ERROR || outcome == WalSyncOutcome::CANCEL_THEN_IO_ERROR;
    const auto timeout = std::chrono::seconds(5);
    std::promise<void> first_sync, release_first, second_sync, release_second;
    std::atomic<bool> second_released {false};
    GroupCommitMgr mgr(nullptr);
    EXPECT_CALL(*file, close(_)).WillOnce([&](bool) {
        EXPECT_TRUE(second_released.load());
        return Status::OK();
    });
    EXPECT_CALL(*file, sync())
            .WillOnce([&] {
                first_sync.set_value();
                EXPECT_EQ(std::future_status::ready, release_first.get_future().wait_for(timeout));
                return Status::OK();
            })
            .WillOnce([&] {
                // BE_TEST disables the Orphan DCHECK, so verify the worker's tracker directly.
                EXPECT_EQ(mgr.group_commit_mem_tracker().get(),
                          thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker());
                second_sync.set_value();
                EXPECT_EQ(std::future_status::ready, release_second.get_future().wait_for(timeout));
                return sync_fails ? Status::IOError("second sync failed") : Status::OK();
            });
    auto queue = wal_reader_writer_test::make_wal_queue(_s_test_data_path, label, slots,
                                                        std::move(file));

    RuntimeState state;
    std::array<UniqueId, 5> ids = {UniqueId(0, 1), UniqueId(0, 2), UniqueId(0, 3), UniqueId(0, 4),
                                   UniqueId(0, 5)};
    std::array<size_t, 5> ends {};
    std::array<std::shared_ptr<WalSyncWaiter>, 5> waiters;
    for (size_t i = 0; i < ids.size(); ++i) {
        ASSERT_TRUE(queue->add_load_id(ids[i], std::make_shared<Dependency>(0, 0, label)).ok());
        waiters[i] = std::make_shared<WalSyncWaiter>();
        waiters[i]->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
    }
    auto append = [&](size_t i) {
        auto col = ColumnInt32::create();
        col->insert_value(1);
        auto block = std::make_shared<Block>(
                ColumnsWithTypeAndName {{std::move(col), std::make_shared<DataTypeInt32>(), "k"}});
        return queue->add_block(&state, block, true, ids[i], &ends[i]);
    };
    auto finish = [&](size_t i) {
        return queue->finish_wal_load(ids[i], ends[i], waiters[i], mgr);
    };
    ASSERT_TRUE(append(4).ok());
    ASSERT_TRUE(append(0).ok());
    ASSERT_TRUE(append(1).ok());
    ASSERT_TRUE(append(0).ok());
    ASSERT_TRUE(finish(0).ok());
    ASSERT_EQ(std::future_status::ready, first_sync.get_future().wait_for(timeout));
    ASSERT_TRUE(append(2).ok());
    ASSERT_TRUE(append(3).ok());
    ASSERT_LT(ends[1], ends[0]);
    ASSERT_LT(ends[0], ends[2]);
    ASSERT_LT(ends[2], ends[3]);
    // Load 1 finishes late, but its bytes were part of the first snapshot.
    for (size_t i : {2, 3, 1}) {
        ASSERT_TRUE(finish(i).ok());
    }
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_FALSE(waiters[i]->finish_dep->ready());
        EXPECT_FALSE(queue->contain_load_id(ids[i]));
    }
    release_first.set_value();
    ASSERT_EQ(std::future_status::ready, second_sync.get_future().wait_for(timeout));
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(i < 2, waiters[i]->finish_dep->ready());
        EXPECT_FALSE(queue->contain_load_id(ids[i]));
    }
    // The byte threshold has been reached but producer 4 can still append.
    auto read_dep = std::make_shared<Dependency>(0, 0, label, true);
    queue->append_read_dependency(read_dep);
    bool found = false;
    bool eos = false;
    auto read = [&] {
        Block block;
        return queue->get_block(&state, &block, &found, &eos, read_dep);
    };
    do {
        ASSERT_TRUE(read().ok());
        EXPECT_FALSE(eos);
    } while (found);
    EXPECT_TRUE(read_dep->ready());

    // An EOS arriving after its bytes are durable skips the ongoing second sync.
    EXPECT_EQ(initial_synced_loads + 2, metric(synced_loads));
    ASSERT_TRUE(finish(4).ok());
    EXPECT_EQ(initial_synced_loads + 3, metric(synced_loads));
    EXPECT_EQ(initial_successes + 1, metric(successes));
    EXPECT_TRUE(waiters[4]->finish_dep->ready());
    EXPECT_FALSE(queue->contain_load_id(ids[4]));
    // Only the ACKs for loads 2 and 3 remain pending.
    ASSERT_TRUE(read().ok());
    EXPECT_FALSE(found);
    EXPECT_FALSE(eos);
    EXPECT_FALSE(read_dep->ready());

    if (outcome == WalSyncOutcome::CANCEL || outcome == WalSyncOutcome::CANCEL_THEN_IO_ERROR) {
        queue->cancel(Status::Cancelled("internal load cancelled"));
        EXPECT_FALSE(waiters[2]->finish_dep->ready());
        EXPECT_FALSE(waiters[3]->finish_dep->ready());
    }
    wal_reader_writer_test::ScopedSyncPointProcessing sp;
    SyncPoint::CallbackGuard close_wait_guard;
    std::promise<void> entered_close_wait;
    sp->set_call_back(
            "LoadBlockQueue::close_wal:before_wait",
            [&](auto&&) { entered_close_wait.set_value(); }, &close_wait_guard);
    auto close = std::async(std::launch::async, [&] { return queue->close_wal(); });
    ASSERT_EQ(std::future_status::ready, entered_close_wait.get_future().wait_for(timeout));
    EXPECT_EQ(std::future_status::timeout, close.wait_for(std::chrono::milliseconds(10)));
    second_released.store(true);
    release_second.set_value();
    EXPECT_TRUE(close.get().ok());
    mgr.stop();
    EXPECT_TRUE(read_dep->ready());
    if (outcome == WalSyncOutcome::SUCCESS) {
        EXPECT_TRUE(read().ok());
        EXPECT_TRUE(eos);
    } else {
        EXPECT_FALSE(read().ok());
    }
    EXPECT_EQ(initial_synced_loads + (sync_fails ? 3 : 5), metric(synced_loads));
    EXPECT_EQ(initial_successes + (sync_fails ? 1 : 2), metric(successes));
    EXPECT_EQ(initial_failures + (sync_fails ? 1 : 0), metric(failures));
    EXPECT_EQ(initial_samples + 2, metric(samples));
    EXPECT_EQ(initial_queue_wait_samples + 2, metric(queue_wait_samples));
    for (size_t i = 0; i < ids.size(); ++i) {
        EXPECT_TRUE(waiters[i]->finish_dep->ready());
        EXPECT_FALSE(queue->contain_load_id(ids[i]));
        ASSERT_TRUE(waiters[i]->result.has_value());
        EXPECT_EQ(i < 2 || i == 4 || !sync_fails, waiters[i]->result->ok());
        if (!waiters[i]->result->ok()) {
            EXPECT_TRUE(waiters[i]->result->is<ErrorCode::IO_ERROR>());
        }
    }
    const auto late_st = finish(3);
    EXPECT_FALSE(late_st.ok());
    if (sync_fails) {
        EXPECT_TRUE(late_st.is<ErrorCode::IO_ERROR>());
    }
}

INSTANTIATE_TEST_SUITE_P(
        SyncResult, WalGroupSyncTest,
        testing::Values(wal_reader_writer_test::WalSyncOutcome::SUCCESS,
                        wal_reader_writer_test::WalSyncOutcome::IO_ERROR,
                        wal_reader_writer_test::WalSyncOutcome::CANCEL,
                        wal_reader_writer_test::WalSyncOutcome::CANCEL_THEN_IO_ERROR));

TEST_F(WalReaderWriterTest, LateEosAfterInternalCancellation) {
    GroupCommitMgr mgr(nullptr);
    // No call below may schedule I/O, even if the original writer has already closed.
    mgr.stop();
    for (bool wait_internal : {false, true}) {
        std::string label = "late_eos";
        LoadBlockQueue queue(UniqueId(), label, 1, 0, 1, std::make_shared<std::atomic_size_t>(0),
                             wait_internal, 60000, 1);
        const UniqueId covered(0, 1), uncovered(0, 2), empty(0, 3);
        for (const auto& id : {covered, uncovered, empty}) {
            ASSERT_TRUE(queue.add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
        }
        queue._wal_header_end = 16;
        queue._wal_synced_offset = 100;
        queue.cancel(Status::Cancelled("internal load timed out"));
        ASSERT_TRUE(queue.close_wal().ok());

        auto finish = [&](const UniqueId& id, size_t target) {
            auto waiter = std::make_shared<WalSyncWaiter>();
            waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
            auto st = queue.finish_wal_load(id, target, waiter, mgr);
            if (st.ok()) {
                EXPECT_FALSE(queue.contain_load_id(id));
                EXPECT_TRUE(waiter->result && waiter->result->ok());
                EXPECT_TRUE(waiter->finish_dep->ready());
            }
            return st;
        };
        EXPECT_EQ(!wait_internal, finish(covered, 100).ok());
        EXPECT_EQ(!wait_internal, finish(empty, 0).ok());
        EXPECT_FALSE(finish(uncovered, 101).ok());
        EXPECT_TRUE(queue._pending_wal_acks.empty());
        EXPECT_FALSE(queue._wal_sync_running);
    }
}

TEST_F(WalReaderWriterTest, LateEosPreservesWalFailure) {
    GroupCommitMgr mgr(nullptr);
    std::string label = "late_wal_error";
    LoadBlockQueue queue(UniqueId(), label, 1, 0, 1, std::make_shared<std::atomic_size_t>(0), false,
                         60000, 1);
    const UniqueId id(0, 1);
    ASSERT_TRUE(queue.add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    queue._wal_synced_offset = 100;
    queue.cancel(Status::Cancelled("internal load timed out"));
    LoadBlockQueue::WakeupDeps wakeups;
    queue._fail_wal_sync(Status::IOError("sync failed"), wakeups);
    LoadBlockQueue::_notify_wal_waiters(wakeups);
    auto waiter = std::make_shared<WalSyncWaiter>();
    EXPECT_TRUE(queue.finish_wal_load(id, 100, waiter, mgr).is<ErrorCode::IO_ERROR>());
    EXPECT_FALSE(waiter->result.has_value());
    mgr.stop();
}

static std::shared_ptr<Block> make_wal_quantile_block(int samples) {
    QuantileState value;
    for (int i = 0; i < samples; ++i) {
        value.add_value(i);
    }
    auto column = ColumnQuantileState::create();
    column->insert_value(std::move(value));
    auto block = Block::create_shared();
    block->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    return block;
}

TEST_F(WalReaderWriterTest, SkipsDigestPreparationForTerminalQueues) {
    ScopedInitThreadContext context;
    RuntimeState state;
    std::string label = "digest_rejected";
    std::vector<TSlotDescriptor> slots;
    auto make_queue = [&] {
        return wal_reader_writer_test::make_wal_queue(
                _s_test_data_path, label, slots,
                std::make_unique<wal_reader_writer_test::FakeWalFile>(nullptr));
    };
    UniqueId id(0, 1);
    int compressions = 0;
    wal_reader_writer_test::ScopedSyncPointProcessing sp;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "QuantileState::before_compress", [&](auto&&) { ++compressions; }, &guard);

    // Prove that the input reaches the compression hook when preparation is allowed.
    ASSERT_TRUE(QuantileState::prepare_for_serialization(*make_wal_quantile_block(4096)).ok());
    ASSERT_EQ(1, compressions);
    compressions = 0;

    auto check_rejected = [&](LoadBlockQueue& queue, const std::string& reason) {
        auto pending = make_wal_quantile_block(4096);
        size_t end = 0;
        auto st = queue.add_block(&state, pending, true, id, &end);
        EXPECT_TRUE(st.is<ErrorCode::CANCELLED>()) << st;
        EXPECT_NE(std::string::npos, st.to_string().find(reason)) << st;
        EXPECT_EQ(0, end);
        EXPECT_TRUE(queue._block_queue.empty());
        EXPECT_EQ(0, compressions);
    };

    auto failed = make_queue();
    failed->cancel(Status::IOError("earlier WAL error"));
    check_rejected(*failed, "earlier WAL error");
    ASSERT_TRUE(failed->close_wal().ok());

    auto closed = make_queue();
    ASSERT_TRUE(closed->close_wal().ok());
    check_rejected(*closed, "WAL is closing");

    auto active = make_queue();
    state.cancel(Status::Cancelled("producer stopped"));
    check_rejected(*active, "producer stopped");
    ASSERT_TRUE(active->close_wal().ok());
}

static void check_wal_progress_during_compression(bool prior_block) {
    ScopedInitThreadContext context;
    RuntimeState state;
    std::string label = "digest_progress";
    std::vector<TSlotDescriptor> slots;
    auto queue = wal_reader_writer_test::make_wal_queue(
            WalReaderWriterTest::_s_test_data_path, label, slots,
            std::make_unique<wal_reader_writer_test::FakeWalFile>(nullptr), false, 1 << 20);
    GroupCommitMgr mgr(nullptr);
    UniqueId a(0, 1), b(0, 2);
    for (auto id : {a, b}) {
        ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    }
    size_t end_a = 0, end_b = 0;
    ASSERT_TRUE(queue->add_block(&state, make_wal_quantile_block(1), true, a, &end_a).ok());
    if (prior_block) {
        ASSERT_TRUE(queue->add_block(&state, make_wal_quantile_block(1), true, b, &end_b).ok());
    }
    const auto before = queue->_v_wal_writer->bytes_appended();
    const auto previous_end = end_b;
    // Hold B at the allocation site, where a process memory check can wait for GC.
    auto pending = make_wal_quantile_block(4096);
    const auto timeout = std::chrono::seconds(5);
    std::promise<void> compressing, resume;
    auto resumed = resume.get_future();
    wal_reader_writer_test::ScopedSyncPointProcessing sp;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "QuantileState::before_compress",
            [&](auto&&) {
                compressing.set_value();
                EXPECT_EQ(std::future_status::ready, resumed.wait_for(timeout));
            },
            &guard);
    auto producer = std::async(std::launch::async, [&] {
        ScopedInitThreadContext producer_context;
        RuntimeState producer_state;
        return queue->add_block(&producer_state, pending, true, b, &end_b);
    });
    {
        Defer release([&] { resume.set_value(); });
        ASSERT_EQ(std::future_status::ready, compressing.get_future().wait_for(timeout));
        Block out;
        bool found = false, eos = false;
        auto dep = std::make_shared<Dependency>(0, 0, label);
        ASSERT_TRUE(queue->get_block(&state, &out, &found, &eos, dep).ok());
        EXPECT_TRUE(found);
        EXPECT_EQ(1, out.rows());
        EXPECT_FALSE(eos);
        auto waiter = std::make_shared<WalSyncWaiter>();
        waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
        ASSERT_TRUE(queue->finish_wal_load(a, end_a, waiter, mgr).ok());
        mgr.stop();
        ASSERT_TRUE(waiter->result.has_value());
        EXPECT_TRUE(waiter->result->ok());
        EXPECT_TRUE(waiter->finish_dep->ready());
        // Cancellation during preparation must win over publishing B.
        queue->cancel(Status::Cancelled("stopped during compression"));
    }
    EXPECT_TRUE(producer.get().is<ErrorCode::CANCELLED>());
    EXPECT_EQ(previous_end, end_b);
    EXPECT_EQ(before, queue->_v_wal_writer->bytes_appended());
    EXPECT_TRUE(queue->_block_queue.empty());
    EXPECT_TRUE(queue->close_wal().ok());
}

DORIS_TEST_CONFIG(WalReaderWriterTest, DigestCompressionAllowsReadAndSync) {
    config::group_commit_wal_sync_before_ack = true;
}

TEST_F(WalReaderWriterTest, DigestCompressionAllowsReadAndSync) {
    ASSERT_NO_FATAL_FAILURE(check_wal_progress_during_compression(false));
    ASSERT_NO_FATAL_FAILURE(check_wal_progress_during_compression(true));
}

// Hold A's successful sync open while B reaches WAL serialization with pending samples.
// Only B's first block can fail locally: later blocks already have rows in this transaction.
static void check_digest_wal_failure(bool prior_block) {
    ScopedInitThreadContext context;
    RuntimeState state;
    std::string label = "digest_prepare";
    std::vector<TSlotDescriptor> slots;
    std::promise<void> in_sync, release_sync;
    const auto timeout = std::chrono::seconds(5);
    auto queue = wal_reader_writer_test::make_wal_queue(
            WalReaderWriterTest::_s_test_data_path, label, slots,
            std::make_unique<wal_reader_writer_test::FakeWalFile>([&] {
                in_sync.set_value();
                EXPECT_EQ(std::future_status::ready, release_sync.get_future().wait_for(timeout));
                return Status::OK();
            }),
            false, 1 << 20);
    GroupCommitMgr mgr(nullptr);
    UniqueId a(0, 1), b(0, 2);
    for (auto id : {a, b}) {
        ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    }
    size_t end_a = 0, end_b = 0;
    ASSERT_TRUE(queue->add_block(&state, make_wal_quantile_block(1), true, a, &end_a).ok());
    if (prior_block) {
        ASSERT_TRUE(queue->add_block(&state, make_wal_quantile_block(1), true, b, &end_b).ok());
    }
    const auto before = queue->_v_wal_writer->bytes_appended();
    auto waiter = std::make_shared<WalSyncWaiter>();
    waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
    ASSERT_TRUE(queue->finish_wal_load(a, end_a, waiter, mgr).ok());
    ASSERT_EQ(std::future_status::ready, in_sync.get_future().wait_for(timeout));

    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, label);
    tracker->set_enable_check_limit(true);
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        auto block = make_wal_quantile_block(4096);
        tracker->set_limit(tracker->consumption() + 1024);
        auto st = queue->add_block(&state, block, true, b, &end_b);
        EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, st.code()) << st;
    }
    EXPECT_TRUE(queue->remove_load_id(b).ok());
    release_sync.set_value();
    mgr.stop();
    EXPECT_EQ(before, queue->_v_wal_writer->bytes_appended());
    ASSERT_TRUE(waiter->result.has_value());
    if (prior_block) {
        EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, waiter->result->code());
    } else {
        EXPECT_TRUE(waiter->result->ok()) << *waiter->result;
    }
    EXPECT_EQ(!prior_block, queue->status.ok());
    EXPECT_EQ(prior_block ? 0 : 1, queue->_block_queue.size());
    EXPECT_TRUE(queue->close_wal().ok());
}

DORIS_TEST_CONFIG(WalReaderWriterTest, DigestPreparationFailureRespectsPublishedRows) {
    config::group_commit_wal_sync_before_ack = true;
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(WalReaderWriterTest, DigestPreparationFailureRespectsPublishedRows) {
    ASSERT_NO_FATAL_FAILURE(check_digest_wal_failure(false));
    ASSERT_NO_FATAL_FAILURE(check_digest_wal_failure(true));
}

TEST_F(WalReaderWriterTest, SupersededSyncAfterAppendFailureDoesNotCountSuccess) {
    auto metric = [](const char* name) {
        return std::stoull(bvar::Variable::describe_exposed(name));
    };
    constexpr auto successes = "group_commit_wal_sync_success_total";
    const auto initial_successes = metric(successes);

    std::string label = "superseded_sync";
    std::vector<TSlotDescriptor> slots;
    std::promise<void> in_sync, release_sync;
    std::atomic<bool> fail_append {false};
    const auto timeout = std::chrono::seconds(5);
    auto queue = wal_reader_writer_test::make_wal_queue(
            _s_test_data_path, label, slots,
            std::make_unique<wal_reader_writer_test::FakeWalFile>(
                    [&] {
                        in_sync.set_value();
                        EXPECT_EQ(std::future_status::ready,
                                  release_sync.get_future().wait_for(timeout));
                        return Status::OK();
                    },
                    [&] {
                        return fail_append.load() ? Status::IOError("append failed during sync")
                                                  : Status::OK();
                    }),
            false, 1 << 20);

    GroupCommitMgr mgr(nullptr);
    RuntimeState state;
    UniqueId id_a(0, 1), id_b(0, 2);
    ASSERT_TRUE(queue->add_load_id(id_a, std::make_shared<Dependency>(0, 0, label)).ok());
    ASSERT_TRUE(queue->add_load_id(id_b, std::make_shared<Dependency>(0, 0, label)).ok());

    auto make_block = [] {
        auto col = ColumnInt32::create();
        col->insert_value(1);
        return std::make_shared<Block>(
                ColumnsWithTypeAndName {{std::move(col), std::make_shared<DataTypeInt32>(), "k"}});
    };
    size_t end_a = 0;
    ASSERT_TRUE(queue->add_block(&state, make_block(), true, id_a, &end_a).ok());
    auto waiter = std::make_shared<WalSyncWaiter>();
    waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
    ASSERT_TRUE(queue->finish_wal_load(id_a, end_a, waiter, mgr).ok());
    ASSERT_EQ(std::future_status::ready, in_sync.get_future().wait_for(timeout));

    fail_append.store(true);
    size_t end_b = 0;
    EXPECT_TRUE(
            queue->add_block(&state, make_block(), true, id_b, &end_b).is<ErrorCode::IO_ERROR>());
    release_sync.set_value();
    EXPECT_TRUE(queue->close_wal().ok());
    mgr.stop();
    EXPECT_EQ(initial_successes, metric(successes));
    EXPECT_EQ(0, queue->_wal_synced_offset);
    ASSERT_TRUE(waiter->result.has_value());
    EXPECT_TRUE(waiter->result->is<ErrorCode::IO_ERROR>());
}

TEST_F(WalReaderWriterTest, UncoveredAsyncEosAfterInternalCancellationBeforeClose) {
    for (bool wait_internal : {false, true}) {
        GroupCommitMgr mgr(nullptr);
        std::string label = "uncovered_cancel_before_close";
        std::vector<TSlotDescriptor> slots;
        auto queue = wal_reader_writer_test::make_wal_queue(
                _s_test_data_path, label, slots,
                std::make_unique<wal_reader_writer_test::FakeWalFile>(nullptr, nullptr, 100),
                wait_internal);
        queue->_wal_header_end = 16;
        queue->_wal_appended_offset = 100;

        const UniqueId id(0, 1);
        ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
        queue->cancel(Status::Cancelled("internal load failed before close"));

        auto waiter = std::make_shared<WalSyncWaiter>();
        waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
        auto st = queue->finish_wal_load(id, 100, waiter, mgr);
        EXPECT_EQ(!wait_internal, st.ok());
        EXPECT_TRUE(queue->close_wal().ok());
        mgr.stop();
        if (!wait_internal) {
            ASSERT_TRUE(waiter->result.has_value());
            EXPECT_TRUE(waiter->result->ok());
            EXPECT_TRUE(waiter->finish_dep->ready());
            EXPECT_EQ(100, queue->_wal_synced_offset);
        }
    }
}

TEST_F(WalReaderWriterTest, CancelledProducerAckCannotRemoveReusedLoadId) {
    std::string label = "reuse_while_syncing";
    LoadBlockQueue queue(UniqueId(), label, 1, 0, 1, std::make_shared<std::atomic_size_t>(0), false,
                         60000, 1 << 20);
    GroupCommitMgr mgr(nullptr);
    UniqueId id(0, 1);
    auto make_waiter = [&] {
        auto waiter = std::make_shared<WalSyncWaiter>();
        waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
        return waiter;
    };

    // Drive the worker's two sync completions explicitly so the ID reuse happens between them.
    queue._wal_sync_running = true;
    ASSERT_TRUE(queue.add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    auto first = make_waiter();
    ASSERT_TRUE(queue.finish_wal_load(id, 100, first, mgr).ok());
    EXPECT_FALSE(first->finish_dep->ready());
    // Producer cancellation unblocks its pipeline dependencies and releases the local state.
    first->finish_dep->set_always_ready();
    first.reset();

    // A second execution of the cached plan must acquire its own producer registration.
    ASSERT_FALSE(queue.contain_load_id(id));
    ASSERT_TRUE(queue.add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    queue._wal_synced_offset = 100;
    LoadBlockQueue::WakeupDeps first_wakeups;
    static_cast<void>(queue._take_completed_wal_acks(Status::OK(), first_wakeups));
    LoadBlockQueue::_notify_wal_waiters(first_wakeups);
    ASSERT_TRUE(queue.contain_load_id(id));

    auto second = make_waiter();
    ASSERT_TRUE(queue.finish_wal_load(id, 200, second, mgr).ok());
    EXPECT_FALSE(second->finish_dep->ready());
    EXPECT_FALSE(second->result.has_value());
    queue._wal_synced_offset = 200;
    LoadBlockQueue::WakeupDeps second_wakeups;
    static_cast<void>(queue._take_completed_wal_acks(Status::OK(), second_wakeups));
    LoadBlockQueue::_notify_wal_waiters(second_wakeups);
    ASSERT_TRUE(second->result.has_value());
    EXPECT_TRUE(second->result->ok());
    EXPECT_TRUE(second->finish_dep->ready());
    queue._wal_sync_running = false;
    mgr.stop();
}

TEST_F(WalReaderWriterTest, StoppedWalSyncPoolReleasesPendingLoad) {
    std::string label = "stopped_wal_sync";
    auto queue = std::make_shared<LoadBlockQueue>(UniqueId(), label, 1, 0, 1,
                                                  std::make_shared<std::atomic_size_t>(0), false,
                                                  60000, 1 << 20);
    GroupCommitMgr mgr(nullptr);
    mgr.stop();
    UniqueId id(0, 1);
    ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    // Empty input still needs a newly created WAL header to be durable.
    queue->_wal_appended_offset = queue->_wal_header_end = 16;
    auto waiter = std::make_shared<WalSyncWaiter>();
    waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
    EXPECT_FALSE(queue->finish_wal_load(id, 0, waiter, mgr).ok());
    EXPECT_TRUE(waiter->finish_dep->ready());
    ASSERT_TRUE(waiter->result.has_value());
    EXPECT_FALSE(waiter->result->ok());
    EXPECT_FALSE(queue->contain_load_id(id));
    EXPECT_TRUE(queue->close_wal().ok());
}

DORIS_TEST_CONFIG(WalReaderWriterTest, LateEosObservesFinalSyncDuringAndAfterClose) {
    config::group_commit_wal_sync_before_ack = true;
}

TEST_F(WalReaderWriterTest, LateEosObservesFinalSyncDuringAndAfterClose) {
    const auto timeout = std::chrono::seconds(5);
    for (bool final_sync_fails : {false, true}) {
        std::string label =
                final_sync_fails ? "late_eos_final_sync_fail" : "late_eos_final_sync_ok";
        std::vector<TSlotDescriptor> slots;
        std::promise<void> in_final_sync, release_final_sync;
        auto queue = wal_reader_writer_test::make_wal_queue(
                _s_test_data_path, label, slots,
                std::make_unique<wal_reader_writer_test::FakeWalFile>([&] {
                    in_final_sync.set_value();
                    EXPECT_EQ(std::future_status::ready,
                              release_final_sync.get_future().wait_for(timeout));
                    return final_sync_fails ? Status::IOError("final sync failed") : Status::OK();
                }),
                false, 1 << 20);
        GroupCommitMgr mgr(nullptr);
        RuntimeState state;
        UniqueId id_during(0, 1), id_after(0, 2);
        ASSERT_TRUE(queue->add_load_id(id_during, std::make_shared<Dependency>(0, 0, label)).ok());
        ASSERT_TRUE(queue->add_load_id(id_after, std::make_shared<Dependency>(0, 0, label)).ok());

        auto make_block = [] {
            auto col = ColumnInt32::create();
            col->insert_value(1);
            return std::make_shared<Block>(ColumnsWithTypeAndName {
                    {std::move(col), std::make_shared<DataTypeInt32>(), "k"}});
        };
        size_t end_during = 0, end_after = 0;
        ASSERT_TRUE(queue->add_block(&state, make_block(), true, id_during, &end_during).ok());
        ASSERT_TRUE(queue->add_block(&state, make_block(), true, id_after, &end_after).ok());

        // Internal fragment fails and closes the WAL while both producers have not yet reached EOS.
        queue->cancel(Status::Cancelled("internal load failed"));
        auto close = std::async(std::launch::async, [&] { return queue->close_wal(); });
        ASSERT_EQ(std::future_status::ready, in_final_sync.get_future().wait_for(timeout));

        // Producer arriving during close_wal()'s final sync attaches to that sync.
        auto waiter_during = std::make_shared<WalSyncWaiter>();
        waiter_during->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
        ASSERT_TRUE(queue->finish_wal_load(id_during, end_during, waiter_during, mgr).ok());
        EXPECT_FALSE(waiter_during->finish_dep->ready());
        EXPECT_FALSE(queue->contain_load_id(id_during));

        release_final_sync.set_value();
        EXPECT_TRUE(close.get().ok());
        EXPECT_TRUE(waiter_during->finish_dep->ready());
        ASSERT_TRUE(waiter_during->result.has_value());
        EXPECT_EQ(!final_sync_fails, waiter_during->result->ok());
        if (final_sync_fails) {
            EXPECT_TRUE(waiter_during->result->is<ErrorCode::IO_ERROR>());
        }

        // Producer arriving after close_wal() finishes observes the final sync result directly.
        auto waiter_after = std::make_shared<WalSyncWaiter>();
        waiter_after->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
        auto after_st = queue->finish_wal_load(id_after, end_after, waiter_after, mgr);
        if (final_sync_fails) {
            EXPECT_TRUE(after_st.is<ErrorCode::IO_ERROR>());
        } else {
            EXPECT_TRUE(after_st.ok());
            ASSERT_TRUE(waiter_after->result.has_value());
            EXPECT_TRUE(waiter_after->result->ok());
            EXPECT_TRUE(waiter_after->finish_dep->ready());
            EXPECT_FALSE(queue->contain_load_id(id_after));
        }
        mgr.stop();
    }
}

TEST_F(WalReaderWriterTest, RealLocalFileWriterSyncBeforeAckAndCloseReclaimsFd) {
    wal_reader_writer_test::ScopedSyncPointProcessing sp;
    auto fs = io::global_local_filesystem();
    auto make_block = [] {
        auto col = ColumnInt32::create();
        col->insert_value(42);
        return std::make_shared<Block>(
                ColumnsWithTypeAndName {{std::move(col), std::make_shared<DataTypeInt32>(), "k"}});
    };

    // 1. Healthy path: real LocalFileWriter::_sync_file_data() must execute before ACK and close.
    {
        const std::string wal_file = _s_test_data_path + "/real_local_sync_ok";
        std::filesystem::remove(wal_file);
        std::mutex mu;
        std::vector<io::Path> synced_paths;
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "LocalFileWriter::_sync_file_data",
                [&](auto&& args) {
                    std::lock_guard lock(mu);
                    synced_paths.push_back(try_any_cast<io::Path>(args[0]));
                },
                &guard);

        auto wal_writer = std::make_shared<WalWriter>(wal_file);
        ASSERT_TRUE(wal_writer->init(fs).ok());
        ASSERT_TRUE(wal_writer->append_header("0").ok());
        std::string label = "real_sync_ok";
        std::vector<TSlotDescriptor> slots;
        auto queue = std::make_shared<LoadBlockQueue>(UniqueId(), label, 1, 0, 1,
                                                      std::make_shared<std::atomic_size_t>(0),
                                                      false, 60000, 1 << 20);
        queue->_v_wal_writer = std::make_shared<VWalWriter>(
                1, 1, 1, label, nullptr, slots, BeExecVersionManager::get_newest_version());
        queue->_v_wal_writer->_wal_writer = wal_writer;
        queue->_wal_header_end = queue->_wal_appended_offset = wal_writer->bytes_appended();

        GroupCommitMgr mgr(nullptr);
        RuntimeState state;
        UniqueId id(0, 1);
        size_t end_offset = 0;
        ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
        ASSERT_TRUE(queue->add_block(&state, make_block(), true, id, &end_offset).ok());
        auto waiter = std::make_shared<WalSyncWaiter>();
        waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
        ASSERT_TRUE(queue->finish_wal_load(id, end_offset, waiter, mgr).ok());
        mgr.stop();

        EXPECT_TRUE(waiter->finish_dep->ready());
        ASSERT_TRUE(waiter->result.has_value());
        EXPECT_TRUE(waiter->result->ok());
        {
            std::lock_guard lock(mu);
            EXPECT_EQ(synced_paths, (std::vector<io::Path> {io::Path(wal_file)}));
        }
        EXPECT_TRUE(queue->close_wal().ok());
        {
            std::lock_guard lock(mu);
            // LocalFileWriter::sync() flushed before ACK; close() also runs its normal close sync.
            EXPECT_EQ(synced_paths,
                      (std::vector<io::Path> {io::Path(wal_file), io::Path(wal_file)}));
        }
        std::filesystem::remove(wal_file);
    }

    // 2. Failure path: error from LocalFileWriter::_sync_file_data() propagates to async ACK.
    {
        const std::string wal_file = _s_test_data_path + "/real_local_sync_fail";
        std::filesystem::remove(wal_file);
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "LocalFileWriter::_sync_file_data",
                [&](auto&& args) {
                    if (try_any_cast<io::Path>(args[0]) == io::Path(wal_file)) {
                        *try_any_cast_ret<Status>(args) = {
                                Status::IOError("injected local file sync failure"), true};
                    }
                },
                &guard);

        auto wal_writer = std::make_shared<WalWriter>(wal_file);
        ASSERT_TRUE(wal_writer->init(fs).ok());
        ASSERT_TRUE(wal_writer->append_header("0").ok());
        std::string label = "real_sync_fail";
        std::vector<TSlotDescriptor> slots;
        auto queue = std::make_shared<LoadBlockQueue>(UniqueId(), label, 1, 0, 1,
                                                      std::make_shared<std::atomic_size_t>(0),
                                                      false, 60000, 1 << 20);
        queue->_v_wal_writer = std::make_shared<VWalWriter>(
                1, 1, 1, label, nullptr, slots, BeExecVersionManager::get_newest_version());
        queue->_v_wal_writer->_wal_writer = wal_writer;
        queue->_wal_header_end = queue->_wal_appended_offset = wal_writer->bytes_appended();

        GroupCommitMgr mgr(nullptr);
        RuntimeState state;
        UniqueId id(0, 1);
        size_t end_offset = 0;
        ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
        ASSERT_TRUE(queue->add_block(&state, make_block(), true, id, &end_offset).ok());
        auto waiter = std::make_shared<WalSyncWaiter>();
        waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
        ASSERT_TRUE(queue->finish_wal_load(id, end_offset, waiter, mgr).ok());
        mgr.stop();

        EXPECT_TRUE(waiter->finish_dep->ready());
        ASSERT_TRUE(waiter->result.has_value());
        EXPECT_TRUE(waiter->result->is<ErrorCode::IO_ERROR>());
        EXPECT_TRUE(wal_writer->sync().is<ErrorCode::IO_ERROR>());
        EXPECT_TRUE(queue->close_wal().ok());
        std::filesystem::remove(wal_file);
    }

    // 3. Injected LocalFileWriter::close failure still reclaims the file descriptor.
    {
        const std::string close_file = _s_test_data_path + "/local_close_reclaim_fd";
        std::filesystem::remove(close_file);
        io::FileWriterPtr writer;
        ASSERT_TRUE(fs->create_file(close_file, &writer).ok());
        ASSERT_TRUE(writer->append(Slice("data")).ok());
        auto* local_writer = dynamic_cast<io::LocalFileWriter*>(writer.get());
        ASSERT_NE(nullptr, local_writer);
        const int fd = local_writer->_fd;
        ASSERT_GT(fd, 0);

        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "LocalFileWriter::close",
                [](auto&& args) {
                    *try_any_cast_ret<Status>(args) = {Status::IOError("injected close failure"),
                                                       true};
                },
                &guard);
        EXPECT_TRUE(writer->close().is<ErrorCode::IO_ERROR>());
        EXPECT_EQ(-1, local_writer->_fd);
        EXPECT_EQ(-1, ::fcntl(fd, F_GETFD));
        EXPECT_EQ(EBADF, errno);
        std::filesystem::remove(close_file);
    }
}

TEST_F(WalReaderWriterTest, WalSyncWakeupAllowsReentrantCancelAndClose) {
    wal_reader_writer_test::ScopedSyncPointProcessing sp;
    const auto timeout = std::chrono::seconds(5);
    for (bool sync_fails : {false, true}) {
        std::string label = sync_fails ? "reentrant_wakeup_fail" : "reentrant_wakeup_ok";
        std::vector<TSlotDescriptor> slots;
        std::promise<void> sync_started, release_sync;
        std::thread::id worker_tid;
        auto queue = wal_reader_writer_test::make_wal_queue(
                _s_test_data_path, label, slots,
                std::make_unique<wal_reader_writer_test::FakeWalFile>(
                        [&] {
                            worker_tid = std::this_thread::get_id();
                            sync_started.set_value();
                            EXPECT_EQ(std::future_status::ready,
                                      release_sync.get_future().wait_for(timeout));
                            return sync_fails ? Status::IOError("sync failed") : Status::OK();
                        },
                        nullptr, 16),
                false, 1 << 20);
        queue->_wal_header_end = queue->_wal_appended_offset = 16;

        auto read_dep = std::make_shared<Dependency>(0, 0, label + "_read", true);
        queue->append_read_dependency(read_dep);
        auto open_write_dep = std::make_shared<Dependency>(0, 0, label + "_write", false);
        const UniqueId id_sync(0, 1), id_open(0, 2);
        ASSERT_TRUE(queue->add_load_id(id_sync, std::make_shared<Dependency>(0, 0, label)).ok());
        ASSERT_TRUE(queue->add_load_id(id_open, open_write_dep).ok());

        GroupCommitMgr mgr(nullptr);
        auto waiter = std::make_shared<WalSyncWaiter>();
        waiter->finish_dep = std::make_shared<Dependency>(0, 0, label + "_finish", true);
        ASSERT_TRUE(queue->finish_wal_load(id_sync, 16, waiter, mgr).ok());
        ASSERT_EQ(std::future_status::ready, sync_started.get_future().wait_for(timeout));

        // Simulate the reader blocking while WAL sync is in flight, then trigger reentrant
        // cancel() + close_wal() on the WAL sync worker thread inside read_dep wakeup.
        read_dep->block();
        std::atomic<bool> reentrant_closed {false};
        std::atomic<bool> reentrant_removed {false};
        std::thread::id reentrant_tid;
        SyncPoint::CallbackGuard ready_guard, always_ready_guard;
        sp->set_call_back(
                "LoadBlockQueue::_notify_wal_waiters:after_ready",
                [&](auto&& args) {
                    if (try_any_cast<Dependency*>(args[0]) == read_dep.get() &&
                        !reentrant_closed.exchange(true)) {
                        reentrant_tid = std::this_thread::get_id();
                        queue->cancel(Status::Cancelled("reentrant cancel during wakeup"));
                        EXPECT_TRUE(queue->close_wal().ok());
                    }
                },
                &ready_guard);
        sp->set_call_back(
                "LoadBlockQueue::_notify_wal_waiters:after_always_ready",
                [&](auto&& args) {
                    if (try_any_cast<Dependency*>(args[0]) == open_write_dep.get() &&
                        !reentrant_removed.exchange(true)) {
                        static_cast<void>(queue->remove_load_id(id_open));
                    }
                },
                &always_ready_guard);

        release_sync.set_value();
        auto stop_future = std::async(std::launch::async, [&] { mgr.stop(); });
        ASSERT_EQ(std::future_status::ready, stop_future.wait_for(timeout));
        EXPECT_TRUE(reentrant_closed.load());
        EXPECT_EQ(worker_tid, reentrant_tid);
        if (sync_fails) {
            EXPECT_TRUE(reentrant_removed.load());
        }
        EXPECT_TRUE(read_dep->ready());
        EXPECT_TRUE(waiter->finish_dep->ready());
        ASSERT_TRUE(waiter->result.has_value());
        EXPECT_EQ(!sync_fails, waiter->result->ok());
    }
}

DORIS_TEST_CONFIG(WalReaderWriterTest, HotTableYieldsWalSyncPoolToWaitingTable) {
    config::group_commit_wal_sync_max_threads = 1;
}

TEST_F(WalReaderWriterTest, HotTableYieldsWalSyncPoolToWaitingTable) {
    const auto timeout = std::chrono::seconds(5);

    std::mutex order_mu;
    std::condition_variable order_cv;
    std::vector<std::string> order;
    std::promise<void> hot_first_started, release_hot_first;
    std::atomic<int> hot_sync_calls {0};

    std::string hot_label = "hot_table";
    std::string cold_label = "cold_table";
    std::vector<TSlotDescriptor> slots;
    auto hot_queue = wal_reader_writer_test::make_wal_queue(
            _s_test_data_path, hot_label, slots,
            std::make_unique<wal_reader_writer_test::FakeWalFile>([&] {
                const int call = hot_sync_calls.fetch_add(1) + 1;
                {
                    std::lock_guard lock(order_mu);
                    order.push_back("hot_" + std::to_string(call));
                }
                order_cv.notify_all();
                if (call == 1) {
                    hot_first_started.set_value();
                    EXPECT_EQ(std::future_status::ready,
                              release_hot_first.get_future().wait_for(timeout));
                }
                return Status::OK();
            }),
            false, 1 << 20);
    auto cold_queue = wal_reader_writer_test::make_wal_queue(
            _s_test_data_path, cold_label, slots,
            std::make_unique<wal_reader_writer_test::FakeWalFile>([&] {
                {
                    std::lock_guard lock(order_mu);
                    order.push_back("cold_1");
                }
                order_cv.notify_all();
                return Status::OK();
            }),
            false, 1 << 20);

    GroupCommitMgr mgr(nullptr);
    RuntimeState state;
    auto make_block = [] {
        auto col = ColumnInt32::create();
        col->insert_value(1);
        return std::make_shared<Block>(
                ColumnsWithTypeAndName {{std::move(col), std::make_shared<DataTypeInt32>(), "k"}});
    };

    UniqueId hot1(0, 1), hot2(0, 2), cold1(0, 3);
    size_t hot1_end = 0, hot2_end = 0, cold1_end = 0;
    ASSERT_TRUE(hot_queue->add_load_id(hot1, std::make_shared<Dependency>(0, 0, hot_label)).ok());
    ASSERT_TRUE(hot_queue->add_load_id(hot2, std::make_shared<Dependency>(0, 0, hot_label)).ok());
    ASSERT_TRUE(
            cold_queue->add_load_id(cold1, std::make_shared<Dependency>(0, 0, cold_label)).ok());
    ASSERT_TRUE(hot_queue->add_block(&state, make_block(), true, hot1, &hot1_end).ok());
    ASSERT_TRUE(cold_queue->add_block(&state, make_block(), true, cold1, &cold1_end).ok());

    auto make_waiter = [&](const std::string& name) {
        auto waiter = std::make_shared<WalSyncWaiter>();
        waiter->finish_dep = std::make_shared<Dependency>(0, 0, name, true);
        return waiter;
    };
    auto hot1_waiter = make_waiter("hot1");
    auto hot2_waiter = make_waiter("hot2");
    auto cold1_waiter = make_waiter("cold1");

    ASSERT_TRUE(hot_queue->finish_wal_load(hot1, hot1_end, hot1_waiter, mgr).ok());
    ASSERT_EQ(std::future_status::ready, hot_first_started.get_future().wait_for(timeout));
    // Cold table enters the single-threaded pool queue before hot table's second batch arrives.
    ASSERT_TRUE(cold_queue->finish_wal_load(cold1, cold1_end, cold1_waiter, mgr).ok());
    ASSERT_TRUE(hot_queue->add_block(&state, make_block(), true, hot2, &hot2_end).ok());
    ASSERT_TRUE(hot_queue->finish_wal_load(hot2, hot2_end, hot2_waiter, mgr).ok());

    release_hot_first.set_value();
    // Wait for all three syncs to start before stopping mgr; calling stop() immediately can
    // close submissions before hot_1 yields and force it to drain hot_2 in place ahead of cold_1.
    {
        std::unique_lock lock(order_mu);
        ASSERT_TRUE(order_cv.wait_for(lock, timeout, [&] { return order.size() >= 3; }));
    }
    mgr.stop();

    EXPECT_EQ(order, (std::vector<std::string> {"hot_1", "cold_1", "hot_2"}));
    for (const auto& w : {hot1_waiter, hot2_waiter, cold1_waiter}) {
        EXPECT_TRUE(w->finish_dep->ready());
        ASSERT_TRUE(w->result.has_value());
        EXPECT_TRUE(w->result->ok());
    }
    EXPECT_TRUE(hot_queue->close_wal().ok());
    EXPECT_TRUE(cold_queue->close_wal().ok());

    // Stop while a second ACK is pending must drain in place instead of failing on resubmit.
    std::promise<void> drain_first_started, release_drain_first;
    std::atomic<int> drain_sync_calls {0};
    std::string drain_label = "stop_drain_table";
    auto drain_queue = wal_reader_writer_test::make_wal_queue(
            _s_test_data_path, drain_label, slots,
            std::make_unique<wal_reader_writer_test::FakeWalFile>([&] {
                if (drain_sync_calls.fetch_add(1) == 0) {
                    drain_first_started.set_value();
                    EXPECT_EQ(std::future_status::ready,
                              release_drain_first.get_future().wait_for(timeout));
                }
                return Status::OK();
            }),
            false, 1 << 20);
    GroupCommitMgr drain_mgr(nullptr);
    UniqueId d1(0, 11), d2(0, 12);
    size_t d1_end = 0, d2_end = 0;
    ASSERT_TRUE(drain_queue->add_load_id(d1, std::make_shared<Dependency>(0, 0, drain_label)).ok());
    ASSERT_TRUE(drain_queue->add_load_id(d2, std::make_shared<Dependency>(0, 0, drain_label)).ok());
    ASSERT_TRUE(drain_queue->add_block(&state, make_block(), true, d1, &d1_end).ok());
    auto d1_waiter = make_waiter("d1");
    auto d2_waiter = make_waiter("d2");
    ASSERT_TRUE(drain_queue->finish_wal_load(d1, d1_end, d1_waiter, drain_mgr).ok());
    ASSERT_EQ(std::future_status::ready, drain_first_started.get_future().wait_for(timeout));
    ASSERT_TRUE(drain_queue->add_block(&state, make_block(), true, d2, &d2_end).ok());
    ASSERT_TRUE(drain_queue->finish_wal_load(d2, d2_end, d2_waiter, drain_mgr).ok());

    auto stop_future = std::async(std::launch::async, [&] { drain_mgr.stop(); });
    // Wait until stop() has closed submissions so resubmission is rejected.
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (drain_mgr.submit_wal_sync([] {}).ok()) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    release_drain_first.set_value();
    ASSERT_EQ(std::future_status::ready, stop_future.wait_for(timeout));
    EXPECT_EQ(2, drain_sync_calls.load());
    for (const auto& w : {d1_waiter, d2_waiter}) {
        EXPECT_TRUE(w->finish_dep->ready());
        ASSERT_TRUE(w->result.has_value());
        EXPECT_TRUE(w->result->ok());
    }
    EXPECT_TRUE(drain_queue->close_wal().ok());
}

DORIS_TEST_CONFIG(WalReaderWriterTest, CloseWalSkipsFinalSyncWhenDisabledAndTracksPostSyncAppend) {
    config::group_commit_wal_sync_before_ack = false;
}

TEST_F(WalReaderWriterTest, CloseWalSkipsFinalSyncWhenDisabledAndTracksPostSyncAppend) {
    auto metric = [](const char* name) {
        return std::stoull(bvar::Variable::describe_exposed(name));
    };
    constexpr auto successes = "group_commit_wal_sync_success_total";
    const auto initial_successes = metric(successes);

    // 1. When group_commit_wal_sync_before_ack is false, close_wal() must not run _sync_wal_once().
    {
        std::atomic<int> sync_calls {0};
        std::string label = "close_skip_sync_disabled";
        std::vector<TSlotDescriptor> slots;
        auto queue = wal_reader_writer_test::make_wal_queue(
                _s_test_data_path, label, slots,
                std::make_unique<wal_reader_writer_test::FakeWalFile>(
                        [&] {
                            sync_calls.fetch_add(1);
                            return Status::OK();
                        },
                        nullptr, 16),
                false, 1 << 20);
        queue->_wal_header_end = queue->_wal_appended_offset = 16;

        RuntimeState state;
        UniqueId id(0, 1);
        ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
        auto col = ColumnInt32::create();
        col->insert_value(1);
        auto block = std::make_shared<Block>(
                ColumnsWithTypeAndName {{std::move(col), std::make_shared<DataTypeInt32>(), "k"}});
        ASSERT_TRUE(queue->add_block(&state, block, true, id).ok());
        queue->cancel(Status::Cancelled("internal load failed"));
        EXPECT_TRUE(queue->close_wal().ok());
        EXPECT_EQ(0, sync_calls.load());
        EXPECT_EQ(initial_successes, metric(successes));
    }

    // 2. LocalFileWriter::close() must still sync if more data is appended after sync().
    {
        wal_reader_writer_test::ScopedSyncPointProcessing sp;
        const std::string file = _s_test_data_path + "/local_append_after_sync";
        std::filesystem::remove(file);
        std::atomic<int> sync_count {0};
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "LocalFileWriter::_sync_file_data",
                [&](auto&& args) {
                    if (try_any_cast<io::Path>(args[0]) == io::Path(file)) {
                        sync_count.fetch_add(1);
                    }
                },
                &guard);

        io::FileWriterPtr writer;
        ASSERT_TRUE(io::global_local_filesystem()->create_file(file, &writer).ok());
        ASSERT_TRUE(writer->append(Slice("first")).ok());
        ASSERT_TRUE(writer->sync().ok());
        EXPECT_EQ(1, sync_count.load());
        ASSERT_TRUE(writer->append(Slice("second")).ok());
        ASSERT_TRUE(writer->close().ok());
        EXPECT_EQ(2, sync_count.load());
        std::filesystem::remove(file);
    }
}

TEST_F(WalReaderWriterTest, TestReadIncompleteLastRecord) {
    PBlock first_block;
    PBlock last_block;
    generate_block(first_block, 0);
    generate_block(last_block, block_rows);

    const size_t first_record_size =
            WalWriter::LENGTH_SIZE + first_block.ByteSizeLong() + WalWriter::CHECKSUM_SIZE;
    const size_t last_block_end =
            first_record_size + WalWriter::LENGTH_SIZE + last_block.ByteSizeLong();
    const std::array<size_t, 6> truncated_sizes = {
            first_record_size + WalWriter::LENGTH_SIZE / 2,
            first_record_size + WalWriter::LENGTH_SIZE + last_block.ByteSizeLong() / 2,
            last_block_end,
            last_block_end + 1,
            last_block_end + 2,
            last_block_end + 3};

    for (size_t i = 0; i < truncated_sizes.size(); ++i) {
        std::string file_name = _s_test_data_path + "/incomplete_last_record_" + std::to_string(i);
        auto wal_writer = WalWriter(file_name);
        ASSERT_TRUE(wal_writer.init(io::global_local_filesystem()).ok());
        ASSERT_TRUE(wal_writer.append_blocks({&first_block}).ok());
        ASSERT_TRUE(wal_writer.sync().ok());
        ASSERT_TRUE(wal_writer.append_blocks({&last_block}).ok());
        ASSERT_TRUE(wal_writer.finalize().ok());
        ASSERT_NO_THROW(std::filesystem::resize_file(file_name, truncated_sizes[i]));

        auto wal_reader = WalFileReader(file_name);
        ASSERT_TRUE(wal_reader.init().ok());
        PBlock block;
        EXPECT_TRUE(wal_reader.read_block(block).ok());
        auto st = wal_reader.read_block(block);
        if (i < 2) {
            EXPECT_TRUE(st.is<ErrorCode::END_OF_FILE>());
            // Subsequent reads after an ignored incomplete tail must remain at EOF instead of
            // interpreting leftover truncated payload bytes as another block length.
            EXPECT_TRUE(wal_reader.read_block(block).is<ErrorCode::END_OF_FILE>());
        } else {
            EXPECT_TRUE(st.ok());
            Block deserialized_block;
            size_t uncompressed_size = 0;
            int64_t uncompressed_time = 0;
            EXPECT_TRUE(
                    deserialized_block.deserialize(block, &uncompressed_size, &uncompressed_time)
                            .ok());
            EXPECT_EQ(block_rows, deserialized_block.rows());
            EXPECT_TRUE(wal_reader.read_block(block).is<ErrorCode::END_OF_FILE>());
        }
        EXPECT_TRUE(wal_reader.finalize().ok());
    }
}

TEST_F(WalReaderWriterTest, TestRejectsWrongChecksum) {
    const std::string path = _s_test_data_path + "/wrong_checksum";
    PBlock written;
    generate_block(written, 0);
    WalWriter writer(path);
    ASSERT_TRUE(writer.init(io::global_local_filesystem()).ok());
    ASSERT_TRUE(writer.append_blocks({&written}).ok());
    ASSERT_TRUE(writer.finalize().ok());

    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    ASSERT_TRUE(file.is_open());
    file.seekg(-1, std::ios::end);
    char byte = 0;
    ASSERT_TRUE(file.get(byte));
    file.seekp(-1, std::ios::end);
    ASSERT_TRUE(file.put(static_cast<char>(byte ^ 1)));
    file.close();

    WalFileReader reader(path);
    ASSERT_TRUE(reader.init().ok());
    PBlock block;
    const auto status = reader.read_block(block);
    EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("checksum failed"), std::string::npos) << status;
}

TEST_F(WalReaderWriterTest, TestReadIncompleteHeader) {
    const std::string column_ids = "1,2";
    const size_t version_header_size = k_wal_magic_length + WalWriter::VERSION_SIZE;
    const size_t fixed_header_size = version_header_size + WalWriter::LENGTH_SIZE;
    const std::array<size_t, 8> truncated_sizes = {0,
                                                   k_wal_magic_length - 1,
                                                   k_wal_magic_length,
                                                   version_header_size - 1,
                                                   version_header_size,
                                                   fixed_header_size - 1,
                                                   fixed_header_size,
                                                   fixed_header_size + column_ids.size() - 1};

    for (size_t i = 0; i < truncated_sizes.size(); ++i) {
        std::string file_name = _s_test_data_path + "/incomplete_header_" + std::to_string(i);
        auto wal_writer = WalWriter(file_name);
        ASSERT_TRUE(wal_writer.init(io::global_local_filesystem()).ok());
        ASSERT_TRUE(wal_writer.append_header(column_ids).ok());
        ASSERT_TRUE(wal_writer.finalize().ok());
        ASSERT_NO_THROW(std::filesystem::resize_file(file_name, truncated_sizes[i]));

        auto wal_reader = WalFileReader(file_name);
        ASSERT_TRUE(wal_reader.init().ok());
        uint32_t version = 0;
        std::string actual_column_ids;
        EXPECT_TRUE(wal_reader.read_header(version, actual_column_ids)
                            .is<ErrorCode::DATA_QUALITY_ERROR>());
        EXPECT_TRUE(wal_reader.finalize().ok());
    }
}
} // namespace doris
