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
#include <gen_cpp/internal_service.pb.h>
#include <gtest/gtest.h>

#include <array>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "common/object_pool.h"
#include "core/data_type/data_type_number.h"
#include "cpp/sync_point.h"
#include "exec/exchange/vdata_stream_mgr.h"
#include "exec/exchange/vdata_stream_recvr.h"
#include "exec/pipeline/dependency.h"
#include "gmock/gmock.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "load/group_commit/group_commit_mgr.h"
#include "load/group_commit/wal/wal_file_reader.h"
#include "load/group_commit/wal/wal_writer.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "service/brpc.h"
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

enum class WalSyncOutcome { SUCCESS, IO_ERROR, CANCEL, CANCEL_THEN_IO_ERROR };

class WalGroupSyncTest : public WalReaderWriterTest,
                         public testing::WithParamInterface<WalSyncOutcome> {
protected:
    class MockWalFile final : public io::FileWriter {
    public:
        MOCK_METHOD(Status, sync, (), (override));
        MOCK_METHOD(Status, appendv, (const Slice*, size_t), (override));
        Status close(bool) override { return Status::OK(); }
        MOCK_METHOD(const io::Path&, path, (), (const, override));
        MOCK_METHOD(size_t, bytes_appended, (), (const, override));
        MOCK_METHOD(State, state, (), (const, override));
    };
};

TEST_P(WalGroupSyncTest, ConcurrentAsyncAcksShareWalSync) {
    auto metric = [](const char* name) {
        return std::stoull(bvar::Variable::describe_exposed(name));
    };
    constexpr auto acked = "group_commit_wal_sync_acked_loads_total";
    constexpr auto successes = "group_commit_wal_sync_success_total";
    constexpr auto samples = "group_commit_wal_sync_duration_us_count";
    const auto initial_acks = metric(acked);
    const auto initial_successes = metric(successes);
    const auto initial_samples = metric(samples);
    std::string label = "wal_group_sync";
    auto queue = std::make_shared<LoadBlockQueue>(
            UniqueId(), label, 1, 0, 1, std::make_shared<std::atomic_size_t>(0), false, 60000, 1);
    std::vector<TSlotDescriptor> slots;
    queue->_v_wal_writer = std::make_shared<VWalWriter>(1, 1, 1, label, nullptr, slots,
                                                        BeExecVersionManager::get_newest_version());
    auto writer = std::make_shared<WalWriter>(_s_test_data_path + "/" + label);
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
    EXPECT_CALL(*file, sync())
            .WillOnce([&] {
                first_sync.set_value();
                EXPECT_EQ(std::future_status::ready, release_first.get_future().wait_for(timeout));
                return Status::OK();
            })
            .WillOnce([&] {
                second_sync.set_value();
                EXPECT_EQ(std::future_status::ready, release_second.get_future().wait_for(timeout));
                return sync_fails ? Status::IOError("second sync failed") : Status::OK();
            });
    writer->_file_writer = std::move(file);
    queue->_v_wal_writer->_wal_writer = writer;

    RuntimeState state;
    GroupCommitMgr mgr(nullptr);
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
    EXPECT_EQ(initial_acks + 2, metric(acked));
    ASSERT_TRUE(finish(4).ok());
    EXPECT_EQ(initial_acks + 3, metric(acked));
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
    std::promise<void> closing;
    auto close = std::async(std::launch::async, [&] {
        closing.set_value();
        return queue->close_wal();
    });
    closing.get_future().wait();
    EXPECT_EQ(std::future_status::timeout, close.wait_for(std::chrono::milliseconds(10)));
    release_second.set_value();
    EXPECT_TRUE(close.get().ok());
    EXPECT_TRUE(read_dep->ready());
    if (outcome == WalSyncOutcome::SUCCESS) {
        EXPECT_TRUE(read().ok());
        EXPECT_TRUE(eos);
    } else {
        EXPECT_FALSE(read().ok());
    }
    mgr.stop();
    EXPECT_EQ(initial_acks + (sync_fails ? 3 : 5), metric(acked));
    EXPECT_EQ(initial_successes + (sync_fails ? 1 : 2), metric(successes));
    EXPECT_EQ(initial_samples + 2, metric(samples));
    for (size_t i = 0; i < ids.size(); ++i) {
        EXPECT_TRUE(waiters[i]->finish_dep->ready());
        EXPECT_FALSE(queue->contain_load_id(ids[i]));
        ASSERT_TRUE(waiters[i]->result.has_value());
        EXPECT_EQ(i < 2 || i == 4 || !sync_fails, waiters[i]->result->ok());
        if (!waiters[i]->result->ok()) {
            EXPECT_TRUE(waiters[i]->result->is<ErrorCode::IO_ERROR>());
        }
    }
    if (outcome != WalSyncOutcome::SUCCESS) {
        EXPECT_FALSE(finish(3).ok());
    }
}

INSTANTIATE_TEST_SUITE_P(SyncResult, WalGroupSyncTest,
                         testing::Values(WalSyncOutcome::SUCCESS, WalSyncOutcome::IO_ERROR,
                                         WalSyncOutcome::CANCEL,
                                         WalSyncOutcome::CANCEL_THEN_IO_ERROR));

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
    queue._prefix_sync_inflight = true;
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
    queue._complete_wal_acks(Status::OK());
    ASSERT_TRUE(queue.contain_load_id(id));

    auto second = make_waiter();
    ASSERT_TRUE(queue.finish_wal_load(id, 200, second, mgr).ok());
    EXPECT_FALSE(second->finish_dep->ready());
    EXPECT_FALSE(second->result.has_value());
    queue._wal_synced_offset = 200;
    queue._complete_wal_acks(Status::OK());
    ASSERT_TRUE(second->result.has_value());
    EXPECT_TRUE(second->result->ok());
    EXPECT_TRUE(second->finish_dep->ready());
    queue._prefix_sync_inflight = false;
    mgr.stop();
}

TEST_F(WalReaderWriterTest, AutomaticQueueBudgetTracksBatchSizeAndHonorsExplicitLimits) {
    const auto original_limit = config::group_commit_queue_mem_limit;
    const auto original_batch = config::group_commit_wal_batch_bytes;
    Defer restore([&] {
        config::group_commit_queue_mem_limit = original_limit;
        config::group_commit_wal_batch_bytes = original_batch;
    });
    std::string label = "queue_budget";
    auto bytes = std::make_shared<std::atomic_size_t>(0);
    LoadBlockQueue queue(UniqueId(), label, 1, 0, 1, bytes, false, 60000, 1);
    auto dep = std::make_shared<Dependency>(0, 0, label, true);
    ASSERT_TRUE(queue.add_load_id(UniqueId(0, 1), dep).ok());
    auto can_resume = [&](size_t usage) {
        bytes->store(usage);
        dep->block();
        queue._wake_producers_if_memory_available();
        return dep->ready();
    };
    config::group_commit_queue_mem_limit = -1;
    for (int32_t batch : {4194304, 33554432}) {
        config::group_commit_wal_batch_bytes = batch;
        const size_t budget = size_t(batch) * config::group_commit_parallel_batch_write_max_threads;
        EXPECT_TRUE(can_resume(budget - 1));
        EXPECT_FALSE(can_resume(budget));
    }
    config::group_commit_queue_mem_limit = 12345;
    EXPECT_TRUE(can_resume(12344));
    EXPECT_FALSE(can_resume(12345));
    config::group_commit_queue_mem_limit = 0;
    EXPECT_FALSE(can_resume(0));
}

TEST_F(WalReaderWriterTest, BatchWriteAndSyncAdvanceIndependentPrefixes) {
    std::string label = "batch_prefix";
    for (bool fail_first : {false, true}) {
        LoadBlockQueue queue(UniqueId(), label, 1, 0, 1, std::make_shared<std::atomic_size_t>(0),
                             false, 60000, 1);
        queue._wal_synced_offset = queue._wal_appended_offset = 100;
        auto written = std::make_shared<WalSyncWaiter>();
        auto durable = std::make_shared<WalSyncWaiter>();
        written->finish_dep = std::make_shared<Dependency>(0, 0, label);
        durable->finish_dep = std::make_shared<Dependency>(0, 0, label);
        queue._pending_write_acks.emplace(180, written);
        queue._pending_wal_acks.emplace(180, durable);
        queue._batches.emplace(140, LoadBlockQueue::BatchState {100});
        queue._batches.emplace(180, LoadBlockQueue::BatchState {140});
        queue._mark_batch_written(180);
        queue._batches.at(180).finished = queue._batches.at(180).synced = true;
        queue._retire_batches();
        EXPECT_FALSE(written->result.has_value());
        EXPECT_FALSE(durable->result.has_value());
        if (fail_first) {
            queue._fail_wal_sync(Status::IOError("first pwritev failed"));
            ASSERT_TRUE(written->result.has_value());
            ASSERT_TRUE(durable->result.has_value());
            EXPECT_FALSE(written->result->ok());
            EXPECT_FALSE(durable->result->ok());
            EXPECT_EQ(100, queue._wal_appended_offset);
        } else {
            queue._mark_batch_written(140);
            ASSERT_TRUE(written->result.has_value());
            EXPECT_TRUE(written->result->ok());
            EXPECT_FALSE(durable->result.has_value());
            queue._batches.at(140).finished = queue._batches.at(140).synced = true;
            queue._retire_batches();
            queue._complete_wal_acks(Status::OK());
            ASSERT_TRUE(durable->result.has_value());
            EXPECT_TRUE(durable->result->ok());
            EXPECT_EQ(180, queue._wal_synced_offset);
        }
    }
}

#ifdef __linux__
TEST_F(WalReaderWriterTest, ConcurrentWalBatchesSealAtThresholdAndEos) {
    std::string label = "positioned_batches";
    GroupCommitMgr mgr(nullptr);
    auto bytes = std::make_shared<std::atomic_size_t>(0);
    auto queue =
            std::make_shared<LoadBlockQueue>(UniqueId(), label, 1, 0, 1, bytes, false, 60000, 1);
    std::vector<TSlotDescriptor> slots;
    queue->_v_wal_writer = std::make_shared<VWalWriter>(1, 1, 1, label, nullptr, slots,
                                                        BeExecVersionManager::get_newest_version());
    const auto path = _s_test_data_path + "/" + label;
    auto writer = std::make_shared<WalWriter>(path);
    ASSERT_TRUE(writer->init(io::global_local_filesystem()).ok());
    ASSERT_TRUE(writer->append_header("1").ok());
    queue->_v_wal_writer->_wal_writer = writer;
    queue->_batch_mgr = &mgr;
    const size_t header = writer->bytes_appended();
    queue->_reserved_end = queue->_retired_end = queue->_wal_appended_offset =
            queue->_wal_header_end = header;
    RuntimeState state;
    const auto original_batch = config::group_commit_wal_batch_bytes;
    config::group_commit_wal_batch_bytes = 65536;
    Defer restore_batch([&] { config::group_commit_wal_batch_bytes = original_batch; });
    // Four-byte integer encodings make the second Block exceed the configured threshold.
    constexpr int large_value = 0x12345678;
    UniqueId id(0, 1);
    ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    UniqueId late(0, 2);
    ASSERT_TRUE(queue->add_load_id(late, std::make_shared<Dependency>(0, 0, label)).ok());
    size_t late_end = 0;
    size_t end = 0;
    auto append = [&](UniqueId& producer, size_t rows, int32_t value) {
        auto col = ColumnInt32::create();
        col->get_data().resize(rows);
        std::fill(col->get_data().begin(), col->get_data().end(), value);
        auto block = std::make_shared<Block>(
                ColumnsWithTypeAndName {{std::move(col), std::make_shared<DataTypeInt32>(), "k"}});
        return queue->add_block(&state, block, true, producer, &end);
    };
    std::promise<void> entered, release;
    auto released = release.get_future().share();
    auto* sp = SyncPoint::get_instance();
    const bool enabled = sp->get_enable();
    sp->enable_processing();
    Defer restore([&] {
        if (!enabled) sp->disable_processing();
    });
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "WalWriter::before_pwritev",
            [&](auto&& args) {
                if (try_any_cast<size_t>(args[0]) == header) {
                    entered.set_value();
                    released.wait();
                }
            },
            &guard);
    auto waiter = std::make_shared<WalSyncWaiter>();
    waiter->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
    {
        Defer unblock([&] {
            release.set_value();
            mgr._wal_io_pool->wait();
        });
        ASSERT_TRUE(append(late, 1, 10).ok());
        late_end = end;
        EXPECT_EQ(header, queue->_reserved_end);
        ASSERT_TRUE(append(id, 16384, large_value).ok());
        const size_t first_batch_bytes = end - header;
        ASSERT_EQ(std::future_status::ready,
                  entered.get_future().wait_for(std::chrono::seconds(5)));
        ASSERT_TRUE(append(id, 1, 30).ok());
        ASSERT_TRUE(queue->finish_wal_load(id, end, waiter, mgr, false).ok());
        std::unique_lock lock(queue->mutex);
        ASSERT_TRUE(queue->_wal_sync_cv.wait_for(lock, std::chrono::seconds(5),
                                                 [&] { return queue->_batches.at(end).finished; }));
        EXPECT_EQ(header, queue->_wal_appended_offset);
        EXPECT_EQ(queue->_data_bytes + first_batch_bytes, bytes->load());
        EXPECT_FALSE(waiter->result.has_value());
    }
    ASSERT_TRUE(waiter->result.has_value());
    EXPECT_TRUE(waiter->result->ok());
    EXPECT_EQ(end, queue->_wal_appended_offset);
    EXPECT_EQ(queue->_data_bytes, bytes->load());
    // A different execution can request durability after the write-only ACK.
    auto durable = std::make_shared<WalSyncWaiter>();
    durable->finish_dep = std::make_shared<Dependency>(0, 0, label, true);
    ASSERT_TRUE(queue->finish_wal_load(late, late_end, durable, mgr, true).ok());
    ASSERT_TRUE(queue->close_wal().ok());
    ASSERT_TRUE(durable->result.has_value());
    EXPECT_TRUE(durable->result->ok());
    EXPECT_GE(queue->_wal_synced_offset, late_end);
    WalFileReader reader(path);
    ASSERT_TRUE(reader.init().ok());
    uint32_t version = 0;
    std::string ids;
    ASSERT_TRUE(reader.read_header(version, ids).ok());
    for (int value : {10, large_value, 30}) {
        PBlock pb;
        ASSERT_TRUE(reader.read_block(pb).ok());
        Block block;
        size_t size = 0;
        int64_t time = 0;
        ASSERT_TRUE(block.deserialize(pb, &size, &time).ok());
        EXPECT_EQ(value == large_value ? 16384 : 1, block.rows());
        EXPECT_EQ(value, block.get_by_position(0).column->get_int(0));
    }
    PBlock eof;
    EXPECT_TRUE(reader.read_block(eof).is<ErrorCode::END_OF_FILE>());
}
#endif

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
