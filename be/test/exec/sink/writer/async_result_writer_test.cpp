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

#include "exec/sink/writer/async_result_writer.h"

#include <gtest/gtest.h>

#include <any>
#include <thread>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "common/exception.h"
#include "core/block/block.h"
#include "core/column/column_complex.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/value/quantile_state.h"
#include "cpp/sync_point.h"
#include "exec/pipeline/dependency.h"
#include "exec/sink/sink_test_utils.h"
#include "exec/sink/vtablet_block_convertor.h"
#include "exec/sink/vtablet_finder.h"
#include "exec/sink/writer/vfile_result_writer.h"
#include "exec/sink/writer/vtablet_writer.h"
#include "exec/sink/writer/vtablet_writer_v2.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/memory/global_memory_arbitrator.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/query_context.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/resource_context.h"
#include "runtime/workload_management/task_controller.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

namespace {

const VExprContextSPtrs EMPTY_OUTPUT_EXPRS;

Block make_block() {
    auto values = ColumnInt32::create();
    values->insert_value(1);
    Block block;
    block.insert({std::move(values), std::make_shared<DataTypeInt32>(), "value"});
    return block;
}

class RecordingAsyncWriter final : public AsyncResultWriter {
public:
    RecordingAsyncWriter(std::shared_ptr<Dependency> dependency,
                         std::shared_ptr<Dependency> finish_dependency, Status open_status)
            : AsyncResultWriter(EMPTY_OUTPUT_EXPRS, std::move(dependency),
                                std::move(finish_dependency)),
              _open_status(std::move(open_status)) {}

    Status open(RuntimeState*, RuntimeProfile*) override { return _open_status; }

    Status write(RuntimeState*, Block&) override {
        reservation_seen_by_write = thread_context()->thread_mem_tracker_mgr->reserved_mem();
        ++writes;
        return writes == fail_on_write ? Status::IOError("injected batch failure") : Status::OK();
    }

    Status finish(RuntimeState*) override {
        ++finishes;
        reservation_seen_by_finish = thread_context()->thread_mem_tracker_mgr->reserved_mem();
        return Status::OK();
    }

    Status close(Status status) override {
        ++closes;
        terminal_status = status;
        reservation_seen_by_close = thread_context()->thread_mem_tracker_mgr->reserved_mem();
        return close_status;
    }

    int writes = 0;
    int finishes = 0;
    int closes = 0;
    int fail_on_write = 0;
    Status terminal_status;
    Status close_status;
    int64_t reservation_seen_by_write = 0;
    int64_t reservation_seen_by_finish = 0;
    int64_t reservation_seen_by_close = 0;

private:
    Status _open_status;
};

struct AsyncWriterHarness {
    AsyncWriterHarness()
            : dependency(std::make_shared<Dependency>(0, 0, "writer", true)),
              finish_dependency(std::make_shared<Dependency>(0, 0, "finish", false)),
              common_profile("CommonCounters"),
              memory_usage(common_profile.AddHighWaterMarkCounter("MemoryUsage", TUnit::BYTES)) {}

    void prepare(AsyncResultWriter* writer) {
        writer->_operator_profile = &operator_profile;
        writer->_memory_used_counter = memory_usage;
    }

    void process(AsyncResultWriter* writer) { writer->process_block(nullptr, &operator_profile); }

    std::shared_ptr<Dependency> dependency;
    std::shared_ptr<Dependency> finish_dependency;
    RuntimeProfile operator_profile {"operator"};
    RuntimeProfile common_profile;
    RuntimeProfile::Counter* memory_usage;
};

} // namespace

class AsyncResultWriterTest : public testing::Test {
protected:
    void SetUp() override {
        _exec_env = ExecEnv::GetInstance();
        if (_exec_env->fragment_mgr() == nullptr) {
            _fragment_mgr = std::make_unique<FragmentMgr>(_exec_env);
            _exec_env->_fragment_mgr = _fragment_mgr.get();
        }
        _tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                    "UT-AsyncResultWriterReservation");
        _resource_context = ResourceContext::create_shared();
        _resource_context->memory_context()->set_mem_tracker(_tracker);
        thread_context()->attach_task(_resource_context);
    }

    void TearDown() override {
        thread_context()->thread_mem_tracker_mgr->shrink_reserved();
        thread_context()->detach_task();
        EXPECT_EQ(0, GlobalMemoryArbitrator::process_reserved_memory());
        if (_fragment_mgr != nullptr) {
            _fragment_mgr->stop();
            _exec_env->_fragment_mgr = nullptr;
            _fragment_mgr.reset();
        }
    }

    std::shared_ptr<MemTrackerLimiter> _tracker;
    std::shared_ptr<ResourceContext> _resource_context;
    ExecEnv* _exec_env = nullptr;
    std::unique_ptr<FragmentMgr> _fragment_mgr;
};

template <typename Writer>
static void check_recycled_digest(MemTrackerLimiter::Type type) {
    auto tracker = MemTrackerLimiter::create_shared(type, "recycled digest");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    AsyncWriterHarness harness;
    TDataSink sink;
    sink.__isset.olap_table_sink = true;
    Writer writer(sink, EMPTY_OUTPUT_EXPRS, harness.dependency, harness.finish_dependency);
    harness.prepare(&writer);

    auto fill = [](Block& block) -> Status {
        RETURN_IF_CATCH_EXCEPTION({
            QuantileState state;
            for (int i = 0; i < 4096; ++i) {
                state.add_value(i);
            }
            auto column = ColumnQuantileState::create();
            column->insert_value(std::move(state));
            block.insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
        });
        return Status::OK();
    };

    Block first;
    ASSERT_TRUE(fill(first).ok());
    ASSERT_TRUE(writer.sink(&first, false).ok());
    auto consumed = writer._get_block_from_queue();
    const auto& values =
            assert_cast<const ColumnQuantileState&>(*consumed.block->get_by_position(0).column);
    std::weak_ptr<void> digest = values.get_data()[0]._tdigest_ptr;
    ASSERT_FALSE(digest.expired());
    writer._return_free_block(std::move(consumed.block));
    EXPECT_TRUE(digest.expired());

    // Budget for one batch plus the pooled column. Build the second batch before sink()
    // can take a recycled block, just as the producer does.
    ASSERT_GT(tracker->peak_consumption(), 4096);
    tracker->set_limit(tracker->peak_consumption() + 4096);
    Block second;
    auto st = fill(second);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_TRUE(writer.sink(&second, true).ok());
    EXPECT_EQ(0, second.rows());
    EXPECT_EQ(1, writer._get_block_from_queue().block->rows());
}

// RuntimeState and the task controller must start with the same reservation option.
static std::shared_ptr<QueryContext> create_v1_load_query(ExecEnv* env, bool reserve_memory) {
    TQueryOptions options;
    options.__set_query_type(TQueryType::LOAD);
    options.__set_dry_run_query(false);
    options.__set_enable_reserve_memory(reserve_memory);
    options.__set_be_exec_version(BeExecVersionManager::get_newest_version());
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9030;
    return QueryContext::create(TUniqueId(), env, options, fe, true, fe,
                                QuerySource::INTERNAL_FRONTEND);
}

DORIS_TEST_CONFIG(AsyncResultWriterTest, V1SendsDigestsBeforeEndOfStreamUnderLoadPressure) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(AsyncResultWriterTest, V1SendsDigestsBeforeEndOfStreamUnderLoadPressure) {
    struct TabletStub final : PBackendService_Stub {
        TabletStub() : PBackendService_Stub(nullptr) {}
        void tablet_writer_add_block(google::protobuf::RpcController*,
                                     const PTabletWriterAddBlockRequest* request,
                                     PTabletWriterAddBlockResult*,
                                     google::protobuf::Closure* done) override {
            EXPECT_FALSE(request->eos());
            EXPECT_TRUE(request->has_block());
            EXPECT_EQ(calls++, request->packet_seq());
            EXPECT_EQ(2, request->tablet_ids_size());
            for (auto id : request->tablet_ids()) {
                EXPECT_EQ(100, id);
            }
            done->Run();
        }
        int calls = 0;
    };

    auto query = create_v1_load_query(_exec_env, false);
    RuntimeState state(TUniqueId(), 0, query->query_options(), query->query_globals, _exec_env,
                       query.get());
    auto load = state.query_mem_tracker();
    ASSERT_FALSE(query->resource_ctx()->task_controller()->is_enable_reserve_memory());

    // One index and one node. Drive the sender explicitly so the test never races the poller.
    AsyncWriterHarness harness;
    VTabletWriter writer(TDataSink {}, EMPTY_OUTPUT_EXPRS, harness.dependency,
                         harness.finish_dependency);
    harness.prepare(&writer);
    writer._state = &state;
    writer._pool = state.obj_pool();
    writer._mem_tracker = std::make_shared<MemTracker>("V1");
    TDescriptorTableBuilder builder;
    TTupleDescriptorBuilder tuple;
    tuple.add_slot(TSlotDescriptorBuilder()
                           .type(TYPE_INT)
                           .nullable(false)
                           .column_name("c1")
                           .column_pos(1)
                           .build());
    tuple.add_slot(TSlotDescriptorBuilder()
                           .type(TYPE_QUANTILE_STATE)
                           .nullable(false)
                           .column_name("q")
                           .column_pos(2)
                           .build());
    tuple.build(&builder);
    auto descriptors = builder.desc_tbl();
    TOlapTableSchemaParam schema;
    schema.slot_descs = descriptors.slotDescriptors;
    schema.tuple_desc = descriptors.tupleDescriptors.front();
    auto& index = schema.indexes.emplace_back();
    index.id = 10;
    index.columns = {"c1", "q"};
    writer._schema = std::make_shared<OlapTableSchemaParam>();
    ASSERT_TRUE(writer._schema->init(schema).ok());
    auto partition = sink_test_utils::build_partition_param(index.id);
    writer._vpartition = writer._pool->add(new VOlapTablePartitionParam(writer._schema, partition));
    ASSERT_TRUE(writer._vpartition->init().ok());
    writer._tablet_finder = std::make_unique<OlapTabletFinder>(
            writer._vpartition, OlapTabletFinder::FindTabletMode::FIND_TABLET_EVERY_ROW);
    writer._block_convertor =
            std::make_unique<OlapTableBlockConvertor>(writer._schema->tuple_desc());
    ASSERT_TRUE(writer._init_row_distribution().ok());
    auto channel = std::make_shared<IndexChannel>(&writer, index.id, nullptr);
    writer._channels.push_back(channel);
    auto node = std::make_shared<VNodeChannel>(&writer, channel.get(), 1);
    channel->_channels_by_tablet[100].push_back(node);
    node->_state = &state;
    node->_batch_size = 8192;
    auto stub = std::make_shared<TabletStub>();
    node->_stub = stub;
    node->_send_block_callback = WriteBlockCallback<PTabletWriterAddBlockResult>::create_shared();
    node->_send_block_callback->addSuccessHandler([](const auto&, const auto&) {});

    // Copy already processed states so first-read compression does not set the budget.
    QuantileState samples;
    for (int i = 0; i < 4096; ++i) {
        samples.add_value(i);
    }
    (void)samples.get_serialized_size();
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);
    auto make_batch = [&](Block& block) -> Status {
        RETURN_IF_CATCH_EXCEPTION({
            auto values = ColumnQuantileState::create();
            values->insert_value(samples.copy_for_result());
            values->insert_value(samples.copy_for_result());
            block.insert({ColumnInt32::create(2, 1), std::make_shared<DataTypeInt32>(), "c1"});
            block.insert({std::move(values), std::make_shared<DataTypeQuantileState>(), "q"});
        });
        return Status::OK();
    };

    Block first;
    ASSERT_TRUE(make_batch(first).ok());
    const auto bytes = load->consumption();
    ASSERT_GT(bytes, 0);
    load->set_limit(bytes + bytes / 2);
    for (int batch = 0; batch < 2; ++batch) {
        Block input;
        if (batch == 0) {
            input.swap(first);
        } else {
            auto st = make_batch(input);
            ASSERT_TRUE(st.ok()) << st;
        }
        const auto& values =
                assert_cast<const ColumnQuantileState&>(*input.get_by_position(1).column);
        std::weak_ptr<void> digest = values.get_data()[0]._tdigest_ptr;
        ASSERT_LT(input.bytes(), config::doris_scanner_row_bytes);
        auto st = writer.write(&state, input);
        ASSERT_TRUE(st.ok()) << st;
        input.clear_column_data();
        ASSERT_FALSE(digest.expired());
        // Confirm the cap really excludes a second batch while the node holds this one.
        Block blocked;
        auto rejected = make_batch(blocked);
        ASSERT_TRUE(rejected.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << rejected;
        ASSERT_EQ(1, node->_pending_batches_num.load());
        ASSERT_TRUE(node->_send_block_callback->try_set_in_flight());
        std::thread sender([&] { node->try_send_pending_block(&state); });
        sender.join();
        EXPECT_EQ(batch + 1, stub->calls);
        EXPECT_EQ(0, node->_pending_batches_num.load());
        EXPECT_TRUE(digest.expired());
    }
}

DORIS_TEST_CONFIG(AsyncResultWriterTest, V1SendsBufferedDigestAfterReservationFallback) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(AsyncResultWriterTest, V1SendsBufferedDigestAfterReservationFallback) {
    auto query = create_v1_load_query(_exec_env, true);
    RuntimeState state(TUniqueId(), 0, query->query_options(), query->query_globals, _exec_env,
                       query.get());
    auto load = state.query_mem_tracker();
    auto* controller = query->resource_ctx()->task_controller();
    ASSERT_TRUE(controller->is_enable_reserve_memory());
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);
    AsyncWriterHarness harness;
    VTabletWriter writer(TDataSink {}, EMPTY_OUTPUT_EXPRS, harness.dependency,
                         harness.finish_dependency);
    writer._tablet_finder = std::make_unique<OlapTabletFinder>(
            nullptr, OlapTabletFinder::FindTabletMode::FIND_TABLET_EVERY_ROW);
    IndexChannel index(&writer, 10, nullptr);
    VNodeChannel node(&writer, &index, 1);
    node._state = &state;
    node._batch_size = 8192;

    QuantileState value;
    for (int i = 0; i < 4096; ++i) {
        value.add_value(i);
    }
    auto column = ColumnQuantileState::create();
    column->insert_value(std::move(value));
    column->insert_default();
    Block input;
    input.insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    RowPartTabletIds routes;
    routes.partition_ids.push_back(1);
    routes.tablet_ids.push_back(100);
    Payload payload {std::make_unique<IColumn::Selector>(), &routes, {0}, {}};
    payload.row_ids->push_back(0);
    const auto bytes = load->consumption();
    ASSERT_GT(bytes, 0);
    load->set_limit(bytes + bytes / 2);
    ASSERT_TRUE(load->check_limit(bytes).ok());
    ASSERT_TRUE(node.add_block(&input, &payload).ok());
    EXPECT_EQ(0, node._pending_batches_num.load());

    // The pipeline falls back to hard limit checks without changing the session option.
    controller->disable_reserve_memory();
    ASSERT_TRUE(state.query_options().enable_reserve_memory);
    ASSERT_FALSE(controller->is_enable_reserve_memory());
    ASSERT_TRUE(load->check_limit(bytes).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    payload.row_ids->front() = 1;
    ASSERT_TRUE(node.add_block(&input, &payload).ok());
    ASSERT_EQ(1, node._pending_batches_num.load());
    EXPECT_EQ(2, node._pending_blocks.front().first->rows());
}

DORIS_TEST_CONFIG(AsyncResultWriterTest, V1KeepsBatchingWithoutDigestPressure) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(AsyncResultWriterTest, V1KeepsBatchingWithoutDigestPressure) {
    auto query = create_v1_load_query(_exec_env, false);
    RuntimeState state(TUniqueId(), 0, query->query_options(), query->query_globals, _exec_env,
                       query.get());
    auto load = state.query_mem_tracker();
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);
    AsyncWriterHarness harness;
    VTabletWriter writer(TDataSink {}, EMPTY_OUTPUT_EXPRS, harness.dependency,
                         harness.finish_dependency);
    writer._tablet_finder = std::make_unique<OlapTabletFinder>(
            nullptr, OlapTabletFinder::FindTabletMode::FIND_TABLET_EVERY_ROW);
    IndexChannel index(&writer, 10, nullptr);
    VNodeChannel node(&writer, &index, 1);
    node._state = &state;
    node._batch_size = 8192;

    QuantileState value;
    auto column = ColumnQuantileState::create();
    for (int i = 0; i < 4096; ++i) {
        value.add_value(i);
        if (i == 7) {
            column->insert_value(value);
        }
    }
    column->insert_value(std::move(value));
    Block input;
    input.insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
    RowPartTabletIds routes;
    routes.partition_ids.push_back(1);
    routes.tablet_ids.push_back(100);
    Payload payload {std::make_unique<IColumn::Selector>(), &routes, {0}, {}};
    payload.row_ids->push_back(0);
    const auto bytes = load->consumption();
    ASSERT_GT(bytes, 0);
    load->set_limit(bytes + bytes / 2);
    auto* sync = SyncPoint::get_instance();
    const bool was_enabled = sync->get_enable();
    std::vector<size_t> starts;
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "QuantileState::has_digest:first_row",
            [&](auto&& args) { starts.push_back(std::any_cast<size_t>(args[0])); }, &guard);
    sync->enable_processing();
    Defer restore([&] {
        if (!was_enabled) {
            sync->disable_processing();
        }
    });

    // Many small appends under pressure should each advance the checked prefix by
    // one. The source has a digest, but only explicit values reach this node.
    constexpr size_t prefix = 16;
    for (size_t row = 0; row < prefix; ++row) {
        ASSERT_TRUE(node.add_block(&input, &payload).ok());
        ASSERT_EQ(row + 1, starts.size());
        EXPECT_EQ(row, starts.back());
    }
    EXPECT_EQ(0, node._pending_batches_num.load());

    // A digest added without pressure must be scanned when pressure returns.
    payload.row_ids->front() = 1;
    load->set_limit(4 * bytes);
    ASSERT_TRUE(node.add_block(&input, &payload).ok());
    EXPECT_EQ(prefix, node._digest_checked_rows);
    EXPECT_EQ(0, node._pending_batches_num.load());
    payload.row_ids->front() = 0;
    load->set_limit(bytes + bytes / 2);
    EXPECT_EQ(prefix, starts.size());
    ASSERT_TRUE(node.add_block(&input, &payload).ok());
    ASSERT_EQ(1, node._pending_batches_num.load());
    const auto& queued = *node._pending_blocks.front().first;
    ASSERT_EQ(prefix + 2, queued.rows());
    ASSERT_EQ(prefix + 1, starts.size());
    EXPECT_EQ(prefix, starts.back());
    EXPECT_TRUE(QuantileState::has_digest(queued, prefix));
    EXPECT_FALSE(QuantileState::has_digest(queued, prefix + 1));
    EXPECT_EQ(0, node._digest_checked_rows);

    // A queued batch still allows normal batching at the original row threshold.
    payload.row_ids->front() = 1;
    ASSERT_TRUE(node.add_block(&input, &payload).ok());
    EXPECT_EQ(0, node._digest_checked_rows);
    EXPECT_EQ(1, node._pending_batches_num.load());
    node._batch_size = 2;
    ASSERT_TRUE(node.add_block(&input, &payload).ok());
    EXPECT_EQ(2, node._pending_batches_num.load());
}

DORIS_TEST_CONFIG(AsyncResultWriterTest, VTabletWriterRecyclesDigestWithinOneBatchLimit) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(AsyncResultWriterTest, VTabletWriterRecyclesDigestWithinOneBatchLimit) {
    check_recycled_digest<VTabletWriter>(MemTrackerLimiter::Type::LOAD);
}

DORIS_TEST_CONFIG(AsyncResultWriterTest, VTabletWriterV2RecyclesDigestWithinOneBatchLimit) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(AsyncResultWriterTest, VTabletWriterV2RecyclesDigestWithinOneBatchLimit) {
    check_recycled_digest<VTabletWriterV2>(MemTrackerLimiter::Type::LOAD);
}

DORIS_TEST_CONFIG(AsyncResultWriterTest, VFileResultWriterRecyclesDigestWithinOneBatchLimit) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST_F(AsyncResultWriterTest, VFileResultWriterRecyclesDigestWithinOneBatchLimit) {
    check_recycled_digest<VFileResultWriter>(MemTrackerLimiter::Type::QUERY);
}

TEST_F(AsyncResultWriterTest, TransfersQueuedReservationIntoActualWrite) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    constexpr int64_t reservation = 4 * 1024 * 1024;
    Block block = make_block();
    ASSERT_TRUE(thread_context()->thread_mem_tracker_mgr->try_reserve(reservation).ok());

    ASSERT_TRUE(writer.sink(&block, true).ok());
    EXPECT_EQ(0, thread_context()->thread_mem_tracker_mgr->reserved_mem());
    harness.process(&writer);

    EXPECT_GT(writer.reservation_seen_by_write, 0);
    EXPECT_LE(writer.reservation_seen_by_write, reservation);
    EXPECT_EQ(0, thread_context()->thread_mem_tracker_mgr->reserved_mem());
}

TEST_F(AsyncResultWriterTest, RetainsEosReservationThroughActualClose) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    constexpr int64_t reservation = 4 * 1024 * 1024;
    ASSERT_TRUE(thread_context()->thread_mem_tracker_mgr->try_reserve(reservation).ok());
    Block block;

    ASSERT_TRUE(writer.sink(&block, true).ok());
    harness.process(&writer);

    EXPECT_EQ(reservation, writer.reservation_seen_by_finish);
    EXPECT_EQ(reservation, writer.reservation_seen_by_close);
    EXPECT_EQ(0, thread_context()->thread_mem_tracker_mgr->reserved_mem());
}

TEST_F(AsyncResultWriterTest, OpenFailureDrainsQueuedReservation) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency,
                                Status::IOError("injected open failure"));
    harness.prepare(&writer);
    constexpr int64_t reservation = 4 * 1024 * 1024;
    Block block = make_block();
    ASSERT_TRUE(thread_context()->thread_mem_tracker_mgr->try_reserve(reservation).ok());

    ASSERT_TRUE(writer.sink(&block, true).ok());
    harness.process(&writer);

    EXPECT_FALSE(writer.get_writer_status().ok());
    EXPECT_EQ(0, thread_context()->thread_mem_tracker_mgr->reserved_mem());
    EXPECT_EQ(0, GlobalMemoryArbitrator::process_reserved_memory());
}

TEST_F(AsyncResultWriterTest, SuccessfulEosFinishesAndClosesOnce) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    Block block = make_block();
    ASSERT_TRUE(writer.sink(&block, true).ok());
    harness.process(&writer);
    EXPECT_EQ(1, writer.writes);
    EXPECT_EQ(1, writer.finishes);
    EXPECT_EQ(1, writer.closes);
    EXPECT_TRUE(writer.terminal_status.ok());
    EXPECT_TRUE(harness.finish_dependency->ready());
}

TEST_F(AsyncResultWriterTest, SecondBatchFailureSkipsFinishAndPreservesFirstError) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    writer.fail_on_write = 2;
    writer.close_status = Status::IOError("secondary cleanup failure");
    Block first = make_block();
    Block second = make_block();
    ASSERT_TRUE(writer.sink(&first, false).ok());
    ASSERT_TRUE(writer.sink(&second, true).ok());
    harness.process(&writer);
    EXPECT_EQ(2, writer.writes);
    EXPECT_EQ(0, writer.finishes);
    EXPECT_EQ(1, writer.closes);
    EXPECT_EQ(Status::IOError("injected batch failure").to_string(),
              writer.terminal_status.to_string());
    EXPECT_EQ(writer.terminal_status.to_string(), writer.get_writer_status().to_string());
    EXPECT_TRUE(harness.finish_dependency->ready());
}

TEST_F(AsyncResultWriterTest, ForcedCancellationSkipsWritesAndFinishButStillCloses) {
    AsyncWriterHarness harness;
    RecordingAsyncWriter writer(harness.dependency, harness.finish_dependency, Status::OK());
    harness.prepare(&writer);
    Block block = make_block();
    ASSERT_TRUE(writer.sink(&block, true).ok());
    Status cancelled = Status::Cancelled("cancel before processing");
    writer.force_close(cancelled);
    harness.process(&writer);
    EXPECT_EQ(0, writer.writes);
    EXPECT_EQ(0, writer.finishes);
    EXPECT_EQ(1, writer.closes);
    EXPECT_EQ(cancelled.to_string(), writer.terminal_status.to_string());
    EXPECT_TRUE(harness.finish_dependency->ready());
}

} // namespace doris
