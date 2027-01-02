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

#include "exec/scan/scanner_context.h"

#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Metrics_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <tuple>

#include "common/config.h"
#include "common/logging.h"
#include "common/object_pool.h"
#include "core/block/block.h"
#include "cpp/sync_point.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/pipeline/dependency.h"
#include "exec/pipeline/shared_state.h"
#include "exec/scan/mock_simplified_scan_scheduler.h"
#include "exec/scan/olap_scanner.h"
#include "exec/scan/scan_node.h"
#include "exec/scan/scanner.h"
#include "exec/scan/scanner_scheduler.h"
#include "runtime/descriptors.h"
#include "runtime/query_context.h"
#include "runtime/task_execution_context.h"
#include "storage/options.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"
#include "util/countdown_latch.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

namespace doris {
// A scanner that produces `blocks_per_scanner` one-row blocks and then reports EOS, without any
// tablet or file behind it. It lets the ThreadPool scheduler chain (admit -> execute -> publish ->
// consume -> re-admit) run end to end in a unit test. `overlap` is counted down the first time two
// attempts run concurrently; the first attempt waits for it so the peak concurrency observed by the
// test does not depend on timing.
class ChainMockScanner : public Scanner {
public:
    ChainMockScanner(RuntimeState* state, ScanLocalStateBase* local_state, RuntimeProfile* profile,
                     int blocks_per_scanner, std::atomic<int>* running,
                     std::atomic<int>* peak_running, CountDownLatch* overlap, int pending_reads = 0)
            : Scanner(state, local_state, -1, profile),
              _blocks_left(blocks_per_scanner),
              _running(running),
              _peak_running(peak_running),
              _overlap(overlap),
              _pending_reads(pending_reads) {}

protected:
    Status _get_block_impl(RuntimeState* /*state*/, Block* block, bool* eof) override {
        if (_pending_reads > 0) {
            --_pending_reads;
            *eof = false;
            return Status::NeedSendAgain("fixture scanner resource is busy");
        }
        const int running = ++*_running;
        Defer done([&] { --*_running; });
        int peak = _peak_running->load();
        while (running > peak && !_peak_running->compare_exchange_weak(peak, running)) {
        }
        if (running >= 2) {
            _overlap->count_down();
        } else {
            // Bounded so a scheduler that never admits a second scanner fails the test instead of
            // hanging it.
            static_cast<void>(_overlap->wait_for(std::chrono::seconds(5)));
        }
        if (_blocks_left == 0) {
            *eof = true;
            return Status::OK();
        }
        --_blocks_left;
        block->get_by_position(0).column->assert_mutable()->insert_default();
        *eof = false;
        return Status::OK();
    }

    // The local state in these tests has no profile counters.
    void _collect_profile_before_close() override {}

private:
    int _blocks_left;
    std::atomic<int>* _running;
    std::atomic<int>* _peak_running;
    CountDownLatch* _overlap;
    int _pending_reads;
};

// Model one exclusive client whose holder needs another turn to release it.
class LeaseMockScanner : public ChainMockScanner {
public:
    struct Lease {
        Scanner* holder = nullptr;
        bool released = false;
    };
    LeaseMockScanner(RuntimeState* state, ScanLocalStateBase* local, RuntimeProfile* profile,
                     std::atomic<int>* running, std::atomic<int>* peak, CountDownLatch* overlap,
                     Lease* lease)
            : ChainMockScanner(state, local, profile, 1, running, peak, overlap), _lease(lease) {}

protected:
    Status _get_block_impl(RuntimeState* state, Block* block, bool* eof) override {
        if (!_lease->released) {
            if (_lease->holder == nullptr) {
                _lease->holder = this;
            } else if (_lease->holder != this) {
                *eof = false;
                return Status::NeedSendAgain("fixture client is leased");
            } else {
                _lease->released = true;
            }
        }
        return ChainMockScanner::_get_block_impl(state, block, eof);
    }

private:
    Lease* _lease;
};

class ScannerContextTest : public testing::Test {
public:
    void SetUp() override {
        obj_pool = std::make_unique<ObjectPool>();
        // This ScanNode has two tuples.
        // First one is input tuple, second one is output tuple.
        tnode.row_tuples.push_back(TTupleId(0));
        tnode.row_tuples.push_back(TTupleId(1));
        // Match the fixture's unlimited shared_limit. The Thrift default is LIMIT 0.
        tnode.__set_limit(-1);
        tbl_desc.tableType = TTableType::OLAP_TABLE;

        tuple_desc.id = 0;
        tuple_descs.push_back(tuple_desc);
        tuple_desc.id = 1;
        tuple_descs.push_back(tuple_desc);

        type_node.type = TTypeNodeType::SCALAR;

        scalar_type.__set_type(TPrimitiveType::STRING);
        type_node.__set_scalar_type(scalar_type);
        slot_desc.slotType.types.push_back(type_node);
        slot_desc.id = 0;
        slot_desc.parent = 0;
        slot_descs.push_back(slot_desc);
        slot_desc.id = 1;
        slot_desc.parent = 1;
        slot_descs.push_back(slot_desc);
        thrift_tbl.tableDescriptors.push_back(tbl_desc);
        thrift_tbl.tupleDescriptors = tuple_descs;
        thrift_tbl.slotDescriptors = slot_descs;
        std::ignore = DescriptorTbl::create(obj_pool.get(), thrift_tbl, &descs);
        auto task_exec_ctx = std::make_shared<TaskExecutionContext>();
        state->set_task_execution_context(task_exec_ctx);
        output_tuple_desc = descs->get_tuple_descriptor(0);
    }

protected:
    void verify_exhausted_limit_drain(ScanTask::State first_result);

private:
    class MockBlock : public Block {
        MockBlock() = default;
        MOCK_CONST_METHOD0(allocated_bytes, size_t());
        MOCK_METHOD0(mem_reuse, bool());
        MOCK_METHOD1(clear_column_data, void(int64_t));
    };

    class MockRuntimeStateLocal : public RuntimeState {
        MockRuntimeStateLocal() = default;
        MOCK_CONST_METHOD0(is_cancelled, bool());
        MOCK_CONST_METHOD0(cancel_reason, Status());
    };

protected:
    std::unique_ptr<ObjectPool> obj_pool;
    TPlanNode tnode;
    TTableDescriptor tbl_desc;
    std::vector<TTupleDescriptor> tuple_descs;
    TTupleDescriptor tuple_desc;
    std::vector<TSlotDescriptor> slot_descs;
    TSlotDescriptor slot_desc;
    TTypeNode type_node;
    TScalarType scalar_type;
    TDescriptorTable thrift_tbl;
    DescriptorTbl* descs = nullptr;
    std::unique_ptr<RuntimeState> state = std::make_unique<MockRuntimeState>();
    std::unique_ptr<RuntimeProfile> profile = std::make_unique<RuntimeProfile>("TestProfile");
    std::unique_ptr<RuntimeProfile::Counter> max_concurrency_counter =
            std::make_unique<RuntimeProfile::Counter>(TUnit::UNIT, 1, 3);
    std::unique_ptr<RuntimeProfile::Counter> min_concurrency_counter =
            std::make_unique<RuntimeProfile::Counter>(TUnit::UNIT, 1, 3);

    std::unique_ptr<RuntimeProfile::Counter> newly_create_free_blocks_num =
            std::make_unique<RuntimeProfile::Counter>(TUnit::UNIT, 1, 3);
    std::unique_ptr<RuntimeProfile::Counter> scanner_memory_used_counter =
            std::make_unique<RuntimeProfile::Counter>(TUnit::UNIT, 1, 3);

    TupleDescriptor* output_tuple_desc = nullptr;
    std::shared_ptr<Dependency> scan_dependency =
            Dependency::create_shared(0, 0, "TestScanDependency");
    std::shared_ptr<CgroupCpuCtl> cgroup_cpu_ctl = std::make_shared<CgroupV2CpuCtl>(1);
    std::unique_ptr<ScannerScheduler> scan_scheduler =
            std::make_unique<ThreadPoolSimplifiedScanScheduler>("ForTest", cgroup_cpu_ctl);
    std::atomic<int64_t> shared_limit {-1};
};

TEST_F(ScannerContextTest, test_init) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    scan_operator->_should_run_serial = false;

    olap_scan_local_state->_max_scan_concurrency = max_concurrency_counter.get();
    olap_scan_local_state->_min_scan_concurrency = min_concurrency_counter.get();

    olap_scan_local_state->_parent = scan_operator.get();

    // User specified max_scanners_concurrency is less than _max_scan_concurrency that we calculated
    TQueryOptions query_options;
    query_options.__set_max_scanners_concurrency(2);
    query_options.__set_max_column_reader_num(0);
    state->set_query_options(query_options);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    // init() is invoked twice below, and each invocation performs one initial scheduling attempt.
    // Keep this expectation explicit so changing bootstrap scheduling updates this test too.
    EXPECT_CALL(*scheduler, schedule_scan_task(testing::_, testing::_, testing::_))
            .Times(2)
            .WillRepeatedly(testing::Return(Status::OK()));
    scanner_context->_scanner_scheduler = scheduler.get();

    // max_scan_concurrency that we calculate will be 10 / 1 = 10;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 10;
    Status st = scanner_context->init();
    ASSERT_TRUE(st.ok());
    // actual max_scan_concurrency will be 2 since user specified max_scanners_concurrency is 2.
    ASSERT_EQ(scanner_context->_max_scan_concurrency, 1);

    query_options.__set_max_scanners_concurrency(0);
    state->set_query_options(query_options);

    st = scanner_context->init();
    ASSERT_TRUE(st.ok());
}

TEST_F(ScannerContextTest, inverted_index_profile_collection_is_additive_and_idempotent) {
    auto engine = std::make_unique<StorageEngine>(EngineOptions {});
    auto tablet_meta = std::make_shared<TabletMeta>(1, 2, 15673, 15674, 4, 5, TTabletSchema {}, 6,
                                                    std::unordered_map<uint32_t, uint32_t> {{7, 8}},
                                                    UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK,
                                                    TCompressionType::LZ4F);
    auto tablet = std::make_shared<Tablet>(*engine, std::move(tablet_meta), nullptr);
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto local_state = OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    const std::vector<TScanRangeParams> scan_ranges;
    const std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                  std::vector<std::shared_ptr<Dependency>>>>
            shared_state_map;
    LocalStateInfo local_state_info {profile.get(), scan_ranges, nullptr, shared_state_map, 0};
    const Status init_status = local_state->init(state.get(), local_state_info);
    ASSERT_TRUE(init_status.ok()) << init_status.to_string();

    auto make_scanner = [&]() {
        OlapScanner::Params params;
        params.state = state.get();
        params.profile = profile.get();
        params.version = 0;
        params.limit = -1;
        params.aggregation = false;
        return OlapScanner::create_shared(local_state.get(), std::move(params));
    };
    auto scanner1 = make_scanner();
    auto scanner2 = make_scanner();
    scanner1->_tablet_reader_params.tablet = tablet;
    scanner2->_tablet_reader_params.tablet = tablet;
    scanner1->_tablet_reader = std::make_unique<TabletReader>();
    scanner2->_tablet_reader = std::make_unique<TabletReader>();
    auto* stats1 = scanner1->_tablet_reader->mutable_stats();
    stats1->snii_stats.prx_raw_frames = 1;
    stats1->snii_stats.prx_plaintext_bytes = 10;
    stats1->snii_stats.prx_decode_ns = 100;
    auto* stats2 = scanner2->_tablet_reader->mutable_stats();
    stats2->snii_stats.prx_raw_frames = 2;
    stats2->snii_stats.prx_plaintext_bytes = 20;
    stats2->snii_stats.prx_decode_ns = 200;

    RuntimeProfile* index_filter = local_state->_index_filter_profile.get();
    ASSERT_NE(index_filter, nullptr);
    auto* raw_frames = index_filter->get_counter("SniiPrxRawFrames");
    auto* plaintext_bytes = index_filter->get_counter("SniiPrxPlaintextBytes");
    auto* decode_time = index_filter->get_counter("SniiPrxInclusiveDecodeTime");

    std::vector<TRuntimeProfileNode> zero_nodes;
    index_filter->to_thrift(&zero_nodes);
    ASSERT_EQ(zero_nodes.size(), 1U);
    ASSERT_NE(raw_frames, nullptr);
    ASSERT_NE(plaintext_bytes, nullptr);
    ASSERT_NE(decode_time, nullptr);

    scanner1->_collect_profile_before_close();
    EXPECT_EQ(raw_frames->value(), 1);
    EXPECT_EQ(plaintext_bytes->value(), 10);
    EXPECT_EQ(decode_time->value(), 100);

    scanner1->_collect_profile_before_close();
    EXPECT_EQ(raw_frames->value(), 1);
    EXPECT_EQ(plaintext_bytes->value(), 10);
    EXPECT_EQ(decode_time->value(), 100);

    scanner2->_collect_profile_before_close();
    EXPECT_EQ(raw_frames->value(), 3);
    EXPECT_EQ(plaintext_bytes->value(), 30);
    EXPECT_EQ(decode_time->value(), 300);
}

TEST_F(ScannerContextTest, test_serial_run) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    scan_operator->_should_run_serial = true;

    olap_scan_local_state->_max_scan_concurrency = max_concurrency_counter.get();
    olap_scan_local_state->_min_scan_concurrency = min_concurrency_counter.get();

    olap_scan_local_state->_parent = scan_operator.get();

    TQueryOptions query_options;
    query_options.__set_max_scanners_concurrency(2);
    query_options.__set_max_column_reader_num(0);
    state->set_query_options(query_options);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, schedule_scan_task(testing::_, testing::_, testing::_))
            .WillRepeatedly(testing::Return(Status::OK()));
    scanner_context->_scanner_scheduler = scheduler.get();

    scanner_context->_min_scan_concurrency_of_scan_scheduler = 10;
    Status st = scanner_context->init();
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(scanner_context->_max_scan_concurrency, 1);

    query_options.__set_max_scanners_concurrency(0);
    state->set_query_options(query_options);
    st = scanner_context->init();
    ASSERT_TRUE(st.ok());

    ASSERT_EQ(scanner_context->_max_scan_concurrency, 1);
}

TEST_F(ScannerContextTest, test_max_column_reader_num) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 20; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    scan_operator->_should_run_serial = false;

    olap_scan_local_state->_max_scan_concurrency = max_concurrency_counter.get();
    olap_scan_local_state->_min_scan_concurrency = min_concurrency_counter.get();

    olap_scan_local_state->_parent = scan_operator.get();

    TQueryOptions query_options;
    query_options.__set_max_scanners_concurrency(20);
    query_options.__set_max_column_reader_num(1);
    state->set_query_options(query_options);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, schedule_scan_task(testing::_, testing::_, testing::_))
            .WillRepeatedly(testing::Return(Status::OK()));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 10;
    Status st = scanner_context->init();
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(scanner_context->_max_scan_concurrency, 1);
}

TEST_F(ScannerContextTest, test_push_completed_scan_task) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    scanner_context->_in_flight_tasks_num = 11;

    for (int i = 0; i < 5; ++i) {
        auto scan_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
        scanner_context->push_completed_scan_task(scan_task);
        ASSERT_EQ(scanner_context->_in_flight_tasks_num, 10 - i);
    }
}

TEST_F(ScannerContextTest, get_margin) {
    const int parallel_tasks = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    std::mutex transfer_mutex;
    std::unique_lock<std::mutex> transfer_lock(transfer_mutex);
    std::shared_mutex scheduler_mutex;
    std::unique_lock<std::shared_mutex> scheduler_lock(scheduler_mutex);
    scanner_context->_scanner_scheduler = scan_scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    // _task_queue.size is 0.
    // _num_schedule_scanners is 0.
    std::shared_ptr<CgroupCpuCtl> cgroup_cpu_ctl = std::make_shared<CgroupV2CpuCtl>(1);

    // Has not submit any scan tasks.
    // ScanScheduler is empty too.
    // So margin shuold be equal to _min_scan_concurrency_of_scan_scheduler / parallel_tasks.
    // We can make full utilization of the resource.
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillOnce(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillOnce(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    int32_t margin = scanner_context->_get_margin(transfer_lock, scheduler_lock);

    ASSERT_EQ(margin, scanner_context->_min_scan_concurrency_of_scan_scheduler);

    // ScanSchedule has 5 active threads and 10 tasks in queue.
    // So remaing margin(3) is less than parallel_tasks(4).
    scheduler = std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillOnce(testing::Return(5));
    EXPECT_CALL(*scheduler, get_queue_size()).WillOnce(testing::Return(10));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 18;
    margin = scanner_context->_get_margin(transfer_lock, scheduler_lock);
    // 18 - （5 + 10） = 3
    ASSERT_EQ(margin, 3);

    // ScanSchedule has 10 active threads and 2 tasks in queue.
    // Remaing margin(8) is greater than parallel_tasks(4).
    // So margin should be equal to margin(8)/parallel_tasks(4) == 2.
    scheduler = std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillOnce(testing::Return(10));
    EXPECT_CALL(*scheduler, get_queue_size()).WillOnce(testing::Return(2));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    margin = scanner_context->_get_margin(transfer_lock, scheduler_lock);
    ASSERT_EQ(margin, (scanner_context->_min_scan_concurrency_of_scan_scheduler - 12));

    // ScanSchedule is busy.
    // Just submit _min_scan_concurrency tasks.
    scheduler = std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillOnce(testing::Return(50));
    EXPECT_CALL(*scheduler, get_queue_size()).WillOnce(testing::Return(10));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    scanner_context->_in_flight_tasks_num = 0;
    margin = scanner_context->_get_margin(transfer_lock, scheduler_lock);
    ASSERT_EQ(margin, scanner_context->_min_scan_concurrency);

    // ScanSchedule is busy.
    // _min_scan_concurrency is already satisfied.
    scheduler = std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillOnce(testing::Return(50));
    EXPECT_CALL(*scheduler, get_queue_size()).WillOnce(testing::Return(10));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    scanner_context->_in_flight_tasks_num = 20;
    margin = scanner_context->_get_margin(transfer_lock, scheduler_lock);
    ASSERT_EQ(margin, 0);
}

TEST_F(ScannerContextTest, pull_next_scan_task) {
    const int parallel_tasks = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    std::mutex transfer_mutex;
    std::unique_lock<std::mutex> transfer_lock(transfer_mutex);
    std::shared_mutex scheduler_mutex;
    std::unique_lock<std::shared_mutex> scheduler_lock(scheduler_mutex);
    scanner_context->_scanner_scheduler = scan_scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    std::shared_ptr<CgroupCpuCtl> cgroup_cpu_ctl = std::make_shared<CgroupV2CpuCtl>(1);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);

    scanner_context->_scanner_scheduler = scan_scheduler.get();
    scanner_context->_max_scan_concurrency = 1;
    std::shared_ptr<ScanTask> pull_scan_task =
            scanner_context->_pull_next_scan_task(nullptr, scanner_context->_max_scan_concurrency);
    ASSERT_EQ(pull_scan_task, nullptr);
    auto scan_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
    pull_scan_task = scanner_context->_pull_next_scan_task(scan_task,
                                                           scanner_context->_max_scan_concurrency);
    ASSERT_EQ(pull_scan_task, nullptr);

    scanner_context->_max_scan_concurrency = 2;
    BlockUPtr cached_block = Block::create_unique();
    scan_task->cached_block = std::move(cached_block);
    EXPECT_ANY_THROW(scanner_context->_pull_next_scan_task(
            scan_task, scanner_context->_max_scan_concurrency - 1));
    scan_task->cached_block.reset();
    scan_task->_state = ScanTask::State::IN_FLIGHT;
    scan_task->set_state(ScanTask::State::EOS);
    EXPECT_ANY_THROW(scanner_context->_pull_next_scan_task(
            scan_task, scanner_context->_max_scan_concurrency - 1));

    scan_task->cached_block.reset();
    scan_task->_state = ScanTask::State::IN_FLIGHT;
    pull_scan_task = scanner_context->_pull_next_scan_task(
            scan_task, scanner_context->_max_scan_concurrency - 1);
    EXPECT_EQ(pull_scan_task.get(), scan_task.get());

    scanner_context->_pending_tasks = std::deque<std::shared_ptr<ScanTask>>();
    pull_scan_task = scanner_context->_pull_next_scan_task(
            nullptr, scanner_context->_max_scan_concurrency - 1);
    EXPECT_EQ(pull_scan_task, nullptr);

    scanner_context->_pending_tasks.push_back(
            std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner)));
    pull_scan_task = scanner_context->_pull_next_scan_task(
            nullptr, scanner_context->_max_scan_concurrency - 1);
    EXPECT_NE(pull_scan_task, nullptr);
}

TEST_F(ScannerContextTest, thread_pool_admission_state) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));
    std::list<std::shared_ptr<ScannerDelegate>> scanners {
            std::make_shared<ScannerDelegate>(scanner)};
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    // An idle pool: admission is bounded only by the per-Context limit.
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;

    std::unique_lock<std::mutex> context_transfer_lock(scanner_context->transfer_lock());
    scanner_context->_pending_tasks = std::deque<std::shared_ptr<ScanTask>>();
    scanner_context->_completed_tasks.clear();
    scanner_context->_in_flight_tasks_num = 0;
    // Even if the effective limit is temporarily zero, one pending task must run so it can publish
    // a block or EOS and prevent the Context from stalling.
    scanner_context->_max_scan_concurrency = 0;

    EXPECT_FALSE(scanner_context->can_admit_scan_task(context_transfer_lock));

    auto completed_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
    completed_task->set_state(ScanTask::State::IN_FLIGHT);
    completed_task->cached_block = Block::create_unique();
    completed_task->set_state(ScanTask::State::COMPLETED);
    completed_task->cached_block.reset();
    // A consumed non-EOS result must be eligible for another Context admission. This also covers
    // the COMPLETED -> PENDING transition used by ThreadPool scheduling.
    scanner_context->push_pending_scan_task(completed_task, context_transfer_lock);
    EXPECT_TRUE(scanner_context->can_admit_scan_task(context_transfer_lock));

    EXPECT_FALSE(scanner_context->is_context_queued(context_transfer_lock));
    scanner_context->set_context_queued(true, context_transfer_lock);
    EXPECT_TRUE(scanner_context->is_context_queued(context_transfer_lock));
    scanner_context->set_context_queued(false, context_transfer_lock);

    // The Context can admit exactly one scanner at its configured concurrency limit.
    auto admitted_task = scanner_context->try_get_next_scan_task(context_transfer_lock);
    EXPECT_EQ(admitted_task, completed_task);
    EXPECT_EQ(admitted_task->_state, ScanTask::State::IN_FLIGHT);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 1);

    auto blocked_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
    scanner_context->push_pending_scan_task(blocked_task, context_transfer_lock);
    EXPECT_FALSE(scanner_context->can_admit_scan_task(context_transfer_lock));
    EXPECT_EQ(scanner_context->try_get_next_scan_task(context_transfer_lock), nullptr);
}

TEST_F(ScannerContextTest, thread_pool_admission_ignores_shared_limit) {
    const int parallel_tasks = 1;
    const int64_t limit = 100;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));
    std::list<std::shared_ptr<ScannerDelegate>> scanners {
            std::make_shared<ScannerDelegate>(scanner)};
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    scanner_context->_max_scan_concurrency = 4;

    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    scanner_context->_pending_tasks = std::deque<std::shared_ptr<ScanTask>>();
    scanner_context->_completed_tasks.clear();
    scanner_context->push_pending_scan_task(
            std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner)), transfer_lock);

    // The shared LIMIT is exhausted while a task is in flight and a completed result waits for the
    // operator. Admission only applies the concurrency limit: the pending scanner is still
    // admitted, and Scanner::get_block_after_projects() returns an empty block without reading
    // (and without EOS, which the scan operator decides from the LIMIT). Holding it back based on
    // the in-flight or completed tasks is what can leave a context with nothing to wake the
    // operator.
    shared_limit.store(0);
    scanner_context->_in_flight_tasks_num = 1;
    auto completed_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
    completed_task->set_state(ScanTask::State::IN_FLIGHT);
    completed_task->set_state(ScanTask::State::EOS);
    scanner_context->_completed_tasks.push_back(completed_task);
    EXPECT_TRUE(scanner_context->can_admit_scan_task(transfer_lock));
    auto admitted_task = scanner_context->try_get_next_scan_task(transfer_lock);
    ASSERT_NE(admitted_task, nullptr);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 2);
    EXPECT_TRUE(scanner_context->_pending_tasks.empty());
}

TEST_F(ScannerContextTest, peer_exhausts_shared_limit_after_last_result_snapshot) {
    tnode.__set_limit(10);
    auto op = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs, 2,
                                                  TQueryCacheParam {});
    auto local = OlapScanLocalState::create_unique(state.get(), op.get());
    OlapScanner::Params params {};
    params.state = state.get();
    params.profile = profile.get();
    params.limit = tnode.limit;
    std::shared_ptr<Scanner> scanner = OlapScanner::create_shared(local.get(), std::move(params));
    std::list<std::shared_ptr<ScannerDelegate>> scanners {
            std::make_shared<ScannerDelegate>(scanner)};
    MockSimplifiedScanScheduler scheduler(cgroup_cpu_ctl);
    auto ctx = ScannerContext::create_shared(
            state.get(), local.get(), output_tuple_desc, false, scanners, tnode.limit,
            scan_dependency, &op->_shared_scan_limit, nullptr, nullptr, 0, false, 1);
    ctx->_scanner_scheduler = &scheduler;
    ctx->_scanner_memory_used_counter = scanner_memory_used_counter.get();
    std::shared_ptr<ScanTask> task;
    {
        std::unique_lock lock(ctx->transfer_lock());
        task = ctx->try_get_next_scan_task(lock);
    }
    ASSERT_NE(task, nullptr);
    task->cached_block = Block::create_unique();
    task->set_state(ScanTask::State::COMPLETED);
    ctx->push_completed_scan_task(task);

    // Simulate a peer consuming the remaining rows between the old finish and retry checks.
    // A second load would skip the only retry and leave the dependency blocked forever.
    std::shared_ptr<ScanTask> retry;
    EXPECT_CALL(scheduler, schedule_scan_task(ctx, task, testing::_))
            .WillOnce([&](auto context, auto current, auto& lock) {
                context->push_pending_scan_task(current, lock);
                retry = context->try_get_next_scan_task(lock);
                return Status::OK();
            });
    Block block;
    bool eos = false;
    {
        auto* sp = SyncPoint::get_instance();
        const bool was_enabled = sp->get_enable();
        sp->enable_processing();
        Defer restore([&] {
            if (!was_enabled) {
                sp->disable_processing();
            }
        });
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "ScannerContext::get_block_from_queue:after_limit_snapshot",
                [&](auto&&) { op->_shared_scan_limit.fetch_sub(tnode.limit); }, &guard);
        ASSERT_TRUE(ctx->get_block_from_queue(state.get(), &block, &eos, 0).ok());
    }
    ASSERT_EQ(op->_shared_scan_limit.load(), 0);
    EXPECT_FALSE(eos);
    EXPECT_FALSE(scan_dependency->ready());

    // The retry observes the exhausted LIMIT and publishes an empty non-EOS result.
    ASSERT_EQ(retry, task);
    retry->cached_block = Block::create_unique();
    bool scanner_eos = false;
    ASSERT_TRUE(
            scanner->get_block_after_projects(state.get(), retry->cached_block.get(), &scanner_eos)
                    .ok());
    EXPECT_FALSE(scanner_eos);
    EXPECT_EQ(retry->cached_block->rows(), 0);
    retry->set_state(ScanTask::State::COMPLETED);
    ctx->push_completed_scan_task(retry);
    EXPECT_TRUE(scan_dependency->ready());
    ASSERT_TRUE(ctx->get_block_from_queue(state.get(), &block, &eos, 0).ok());
    EXPECT_TRUE(eos);
    EXPECT_TRUE(scan_dependency->ready());
}

TEST_F(ScannerContextTest, exhausted_shared_limit_drains_without_resubmitting) {
    ASSERT_NO_FATAL_FAILURE(verify_exhausted_limit_drain(ScanTask::State::COMPLETED));
}

TEST_F(ScannerContextTest, exhausted_shared_limit_skips_eos_submission_with_task_in_flight) {
    ASSERT_NO_FATAL_FAILURE(verify_exhausted_limit_drain(ScanTask::State::EOS));
}

void ScannerContextTest::verify_exhausted_limit_drain(ScanTask::State first_result) {
    const int parallel_tasks = 2;
    tnode.__set_limit(10);
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < parallel_tasks; ++i) {
        OlapScanner::Params params {};
        params.state = state.get();
        params.profile = profile.get();
        params.limit = tnode.limit;
        std::shared_ptr<Scanner> scanner =
                OlapScanner::create_shared(olap_scan_local_state.get(), std::move(params));
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners,
            tnode.limit, scan_dependency, &scan_operator->_shared_scan_limit, nullptr, nullptr, 0,
            false, parallel_tasks);
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();

    // Both schedulers resubmit through schedule_scan_task(); an exhausted LIMIT must not reach it.
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    // The BE_TEST threshold of zero treats even an idle pool as busy and admits only one task.
    // Allow both tasks to enter I/O before the peer exhausts the LIMIT.
    scanner_context->_min_scan_concurrency_of_scan_scheduler = parallel_tasks;
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, schedule_scan_task(testing::_, testing::_, testing::_)).Times(0);
    scanner_context->_scanner_scheduler = scheduler.get();

    std::shared_ptr<ScanTask> task_a;
    std::shared_ptr<ScanTask> task_b;
    {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        task_a = scanner_context->try_get_next_scan_task(transfer_lock);
        task_b = scanner_context->try_get_next_scan_task(transfer_lock);
    }
    ASSERT_NE(task_a, nullptr);
    ASSERT_NE(task_b, nullptr);
    // A peer exhausts the LIMIT while B is still in I/O. A can finish its range (EOS)
    // or return an empty non-EOS block after observing the exhausted LIMIT.
    scan_operator->_shared_scan_limit.store(0);
    task_a->cached_block = Block::create_unique();
    task_a->set_state(first_result);
    scanner_context->push_completed_scan_task(task_a);

    // Even EOS must skip schedule_scan_task(nullptr). Only B should wake the consumer.
    Block block;
    bool eos = false;
    Status st = scanner_context->get_block_from_queue(state.get(), &block, &eos, 0);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(eos);
    EXPECT_EQ(block.rows(), 0);
    {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        EXPECT_FALSE(scanner_context->done());
        EXPECT_EQ(scanner_context->_num_finished_scanners,
                  first_result == ScanTask::State::EOS ? 1 : 0);
        EXPECT_EQ(scanner_context->_in_flight_tasks_num, 1);
        EXPECT_TRUE(scanner_context->_pending_tasks.empty());
        EXPECT_FALSE(scan_dependency->ready());
    }

    // B drains with no more rows to add. Nothing is in flight anymore, so the context finishes
    // without ever running A again.
    task_b->cached_block = Block::create_unique();
    task_b->set_state(ScanTask::State::COMPLETED);
    scanner_context->push_completed_scan_task(task_b);
    EXPECT_TRUE(scan_dependency->ready());
    st = scanner_context->get_block_from_queue(state.get(), &block, &eos, 0);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(eos);
    {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        EXPECT_TRUE(scanner_context->_is_finished);
        EXPECT_EQ(scanner_context->_in_flight_tasks_num, 0);
        EXPECT_TRUE(scanner_context->_pending_tasks.empty());
        EXPECT_TRUE(scan_dependency->ready());
    }
}

TEST_F(ScannerContextTest, thread_pool_admission_refreshes_adaptive_limit) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    const int64_t query_mem_limit = 1024LL * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));
    // 200MB budget with 100MB estimated blocks: max_count = 2, so instance 1 gets exactly one
    // adaptive slot. ins_idx = 1 keeps _available_pickup_scanner_count() away from the
    // arbitrator-driven limit adjustment, which would overwrite this deterministic setup.
    limiter->update_open_tasks_count(1);
    limiter->update_mem_limit(200LL * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(100LL * 1024 * 1024);

    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, arbitrator, limiter, 1, true, parallel_tasks);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;

    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    ASSERT_TRUE(scanner_context->_enable_adaptive_scanners);
    ASSERT_LT(1, scanner_context->_max_scan_concurrency);
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, 0);

    // Admission refreshes the adaptive limit. Nothing is progressing yet, so the first scanner is
    // admitted regardless, but expected_scanners must no longer stay at its initial zero.
    auto first_task = scanner_context->try_get_next_scan_task(transfer_lock);
    ASSERT_NE(first_task, nullptr);
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, 1);

    // One task is in flight and the refreshed adaptive limit is one: admission must refuse the
    // next scanner even though _max_scan_concurrency would still allow it.
    EXPECT_FALSE(scanner_context->can_admit_scan_task(transfer_lock));
    EXPECT_EQ(scanner_context->try_get_next_scan_task(transfer_lock), nullptr);
}

TEST_F(ScannerContextTest, thread_pool_admission_keeps_zero_adaptive_allocation) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    const int64_t query_mem_limit = 1024LL * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));
    // 100MB budget with 100MB estimated blocks: max_count = 1 for two instances, so instance 1
    // is legitimately allocated zero scanners by the node-wide budget.
    limiter->update_open_tasks_count(1);
    limiter->update_mem_limit(100LL * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(100LL * 1024 * 1024);

    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, arbitrator, limiter, 1, true, parallel_tasks);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;

    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    ASSERT_LT(1, scanner_context->_max_scan_concurrency);

    // Nothing is progressing, so one scanner is admitted even though the refreshed allocation
    // is zero.
    auto first_task = scanner_context->try_get_next_scan_task(transfer_lock);
    ASSERT_NE(first_task, nullptr);
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, 0);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 1);

    // Zero is the real ceiling: with one task in flight nothing else may be admitted, matching
    // the single progress task the TaskExecutor margin keeps. It must not fall back to
    // _max_scan_concurrency.
    EXPECT_FALSE(scanner_context->can_admit_scan_task(transfer_lock));
    EXPECT_EQ(scanner_context->try_get_next_scan_task(transfer_lock), nullptr);
}

TEST_F(ScannerContextTest, thread_pool_admission_follows_memory_ceiling) {
    const int parallel_tasks = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 6; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    const int64_t query_mem_limit = 1024LL * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));
    // 1GB budget with 1MB estimated blocks: 1024 scanners across four instances, far more than the
    // four this Context may run. ins_idx = 1 keeps _available_pickup_scanner_count() away from the
    // arbitrator-driven limit adjustment, which would overwrite the budgets set below.
    limiter->update_open_tasks_count(1);
    limiter->update_mem_limit(1024LL * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(1024LL * 1024);

    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, arbitrator, limiter, 1, true, parallel_tasks);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    scanner_context->_min_scan_concurrency = 1;

    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    ASSERT_EQ(scanner_context->_max_scan_concurrency, parallel_tasks);

    // Memory allows more than the minimum, so admission runs up to _max_scan_concurrency instead
    // of stopping at the single scanner the minimum asks for.
    for (int i = 0; i < parallel_tasks; ++i) {
        ASSERT_NE(scanner_context->try_get_next_scan_task(transfer_lock), nullptr) << i;
    }
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, parallel_tasks);
    EXPECT_FALSE(scanner_context->can_admit_scan_task(transfer_lock));

    // A smaller budget lowers the ceiling at the next refresh: 8MB / 1MB = 8 scanners, two per
    // instance. With two of the four still in flight, nothing more is admitted.
    limiter->update_mem_limit(8LL * 1024 * 1024);
    scanner_context->_adaptive_processor->adjust_scanners_last_timestamp = 0;
    scanner_context->_in_flight_tasks_num = 2;
    EXPECT_EQ(scanner_context->try_get_next_scan_task(transfer_lock), nullptr);
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, 2);

    // The ceiling grows back with the budget.
    limiter->update_mem_limit(1024LL * 1024 * 1024);
    scanner_context->_adaptive_processor->adjust_scanners_last_timestamp = 0;
    EXPECT_NE(scanner_context->try_get_next_scan_task(transfer_lock), nullptr);
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, parallel_tasks);
}

TEST_F(ScannerContextTest, adaptive_margin_takes_memory_ceiling) {
    const int parallel_tasks = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 6; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    const int64_t query_mem_limit = 1024LL * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));
    // Same budget as above: memory allows far more scanners than _max_scan_concurrency.
    limiter->update_open_tasks_count(1);
    limiter->update_mem_limit(1024LL * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(1024LL * 1024);

    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, arbitrator, limiter, 1, true, parallel_tasks);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    scanner_context->_min_scan_concurrency = 1;

    std::mutex transfer_mutex;
    std::unique_lock<std::mutex> transfer_lock(transfer_mutex);
    std::shared_mutex scheduler_mutex;
    std::unique_lock<std::shared_mutex> scheduler_lock(scheduler_mutex);

    // The scheduler has slack and memory allows four scanners, so the TaskExecutor path submits
    // the whole ceiling at once rather than the single scanner the minimum asks for.
    EXPECT_EQ(scanner_context->_get_margin(transfer_lock, scheduler_lock), parallel_tasks);
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, parallel_tasks);
    // _pull_next_scan_task() stops at the same ceiling.
    EXPECT_NE(scanner_context->_pull_next_scan_task(nullptr, parallel_tasks - 1), nullptr);
    EXPECT_EQ(scanner_context->_pull_next_scan_task(nullptr, parallel_tasks), nullptr);
}

TEST_F(ScannerContextTest, task_executor_keeps_zero_adaptive_allocation) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    const int64_t query_mem_limit = 1024LL * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));
    // 1GB budget with 1MB estimated blocks: instance 1 may run both scanners this Context allows.
    // ins_idx = 1 keeps _available_pickup_scanner_count() away from the arbitrator-driven limit
    // adjustment, which would overwrite the budgets set below.
    limiter->update_open_tasks_count(1);
    limiter->update_mem_limit(1024LL * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(1024LL * 1024);

    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, arbitrator, limiter, 1, true, parallel_tasks);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    scanner_context->_min_scan_concurrency = 1;

    std::mutex transfer_mutex;
    std::unique_lock<std::mutex> transfer_lock(transfer_mutex);
    std::shared_mutex scheduler_mutex;
    std::unique_lock<std::shared_mutex> scheduler_lock(scheduler_mutex);

    // Memory allows both scanners, and the TaskExecutor path starts both.
    ASSERT_TRUE(scanner_context->schedule_scan_task(nullptr, transfer_lock, scheduler_lock).ok());
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, parallel_tasks);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, parallel_tasks);

    // Larger blocks leave room for one scanner in the whole node: it goes to instance 0, and this
    // instance is allocated none.
    limiter->update_mem_limit(1024LL * 1024);
    scanner_context->_adaptive_processor->adjust_scanners_last_timestamp = 0;

    // The operator consumes one scanner's block while the other scanner is still in flight. The
    // margin still asks for a task, but zero is the ceiling: the consumed scanner goes back to
    // pending instead of being resubmitted.
    scanner_context->_in_flight_tasks_num = 1;
    const size_t pending_tasks = scanner_context->_pending_tasks.size();
    auto consumed_task = std::make_shared<ScanTask>(scanners.back());
    ASSERT_TRUE(
            scanner_context->schedule_scan_task(consumed_task, transfer_lock, scheduler_lock).ok());
    EXPECT_EQ(scanner_context->_adaptive_processor->expected_scanners, 0);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 1);
    EXPECT_EQ(scanner_context->_pending_tasks.size(), pending_tasks + 1);

    // With nothing occupied, one scanner still runs so the scan keeps moving.
    scanner_context->_in_flight_tasks_num = 0;
    ASSERT_TRUE(scanner_context->schedule_scan_task(nullptr, transfer_lock, scheduler_lock).ok());
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 1);
}

TEST_F(ScannerContextTest, thread_pool_admission_uses_context_limit_when_pool_saturated) {
    const int parallel_tasks = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    // A single-worker pool whose worker is parked: active + queued == 1, i.e. the pool has no
    // slack once the scheduler-wide budget is 1.
    ThreadPoolSimplifiedScanScheduler scheduler("saturated_pool_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 4, 1).ok());
    CountDownLatch task_started(1);
    CountDownLatch release_task(1);
    Defer cleanup = [&] {
        release_task.count_down();
        scheduler.stop();
    };
    ASSERT_TRUE(scheduler
                        .submit_scan_task(SimplifiedScanTask(
                                [&] {
                                    task_started.count_down();
                                    release_task.wait();
                                    return true;
                                },
                                nullptr, nullptr))
                        .ok());
    ASSERT_TRUE(task_started.wait_for(std::chrono::seconds(5)));
    ASSERT_EQ(scheduler.get_active_threads(), 1);
    ASSERT_EQ(scheduler.get_queue_size(), 0);

    // Keep one extra scanner pending so reaching the limit is distinct from running out of work.
    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < parallel_tasks + 1; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }
    std::vector<std::shared_ptr<ScannerContext>> contexts;
    for (int i = 0; i < 2; ++i) {
        auto scanner_context = ScannerContext::create_shared(
                state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
                scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
        scanner_context->_scanner_scheduler = &scheduler;
        scanner_context->_min_scan_concurrency = 1;
        contexts.push_back(scanner_context);
    }

    for (const auto& scanner_context : contexts) {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        ASSERT_EQ(scanner_context->_max_scan_concurrency, parallel_tasks);

        scanner_context->_min_scan_concurrency_of_scan_scheduler = 1;
        auto first = scanner_context->try_get_next_scan_task(transfer_lock);
        ASSERT_NE(first, nullptr);
        first->cached_block = Block::create_unique();
        first->set_state(ScanTask::State::COMPLETED);
        transfer_lock.unlock();
        scanner_context->push_completed_scan_task(first);
        transfer_lock.lock();

        // The buffered result occupies one slot. Pool load must not cap this Context at one.
        for (int i = 1; i < parallel_tasks; ++i) {
            ASSERT_NE(scanner_context->try_get_next_scan_task(transfer_lock), nullptr);
        }
        ASSERT_EQ(scanner_context->_pending_tasks.size(), 1);
        EXPECT_EQ(scanner_context->_in_flight_tasks_num, parallel_tasks - 1);
        EXPECT_FALSE(scanner_context->can_admit_scan_task(transfer_lock));
        EXPECT_EQ(scanner_context->try_get_next_scan_task(transfer_lock), nullptr);
    }
}

TEST_F(ScannerContextTest, debug_string_reports_distinguishable_fields) {
    const int parallel_tasks = 3;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));
    std::list<std::shared_ptr<ScannerDelegate>> scanners {
            std::make_shared<ScannerDelegate>(scanner)};
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, 7,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    // Every value is distinct so a misplaced placeholder is visible in the output.
    scanner_context->_in_flight_tasks_num = 2;
    scanner_context->_is_context_queued = true;
    scanner_context->_num_finished_scanners = 5;

    const std::string debug = scanner_context->debug_string();
    EXPECT_NE(debug.find("limit: 7, _in_flight_tasks_num: 2, "
                         "_is_context_queued: true, _num_finished_scanners: 5, "
                         "_max_scan_concurrency: 3, expected_scanners: -1,"),
              std::string::npos)
            << debug;
}

TEST_F(ScannerContextTest, debug_string_after_scan_operator_destroyed) {
    auto task_exec_ctx = std::make_shared<TaskExecutionContext>();
    state->set_task_execution_context(task_exec_ctx);
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs, 1,
                                                             TQueryCacheParam {});
    auto local_state = OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    auto scanner_context = ScannerContext::create_shared(
            state.get(), local_state.get(), output_tuple_desc, false,
            std::list<std::shared_ptr<ScannerDelegate>> {}, -1, scan_dependency,
            &scan_operator->_shared_scan_limit, nullptr, nullptr, 0, false, 1);

    // A queued task can retain the context after the fragment releases the scan operator.
    local_state.reset();
    scan_operator.reset();
    task_exec_ctx.reset();
    EXPECT_FALSE(scanner_context->debug_string().empty());
    ASSERT_EQ(scanner_context->task_exec_ctx(), nullptr);
    // A failed context lock logs diagnostics before returning without touching the scan task.
    EXPECT_TRUE(scan_scheduler->submit(scanner_context, nullptr).ok());
}

TEST_F(ScannerContextTest, adaptive_cleanup_after_scan_operator_destroyed) {
    const auto query_id = state->get_query_ctx()->query_id();
    const int64_t query_mem_limit = 1024 * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, 1, false, query_mem_limit);
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs, 1,
                                                             TQueryCacheParam {});
    auto local_state = OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    auto scanner_context = ScannerContext::create_shared(
            state.get(), local_state.get(), output_tuple_desc, false,
            std::list<std::shared_ptr<ScannerDelegate>> {}, -1, scan_dependency,
            &scan_operator->_shared_scan_limit, arbitrator, limiter, 0, true, 1);
    limiter->update_open_tasks_count(1);
    arbitrator->register_scan_node();
    limiter->update_arb_mem_bytes(DEFAULT_SCANNER_MEM_BYTES);

    // Enable the destructor's diagnostic path, and restore the module's previous log level.
    const int old_vlog_level = google::SetVLOGLevel("scanner_context", 7);
    Defer restore_vlog([&] { google::SetVLOGLevel("scanner_context", old_vlog_level); });
    local_state.reset();
    scan_operator.reset();
    scanner_context.reset();

    EXPECT_EQ(limiter->update_open_tasks_count(0), 0);
    EXPECT_EQ(limiter->get_arb_scanner_mem_bytes(), 0);
    EXPECT_EQ(arbitrator->total_mem_bytes.load(), 0);
}

TEST_F(ScannerContextTest, thread_pool_submit_failure_policy) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 2; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    // One worker, zero queue capacity, worker occupied: every submit_func() is rejected.
    ThreadPoolSimplifiedScanScheduler scheduler("submit_failure_policy_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 0, 1).ok());
    CountDownLatch task_started(1);
    CountDownLatch release_task(1);
    Defer cleanup = [&] {
        release_task.count_down();
        scheduler.stop();
    };
    ASSERT_TRUE(scheduler
                        .submit_scan_task(SimplifiedScanTask(
                                [&] {
                                    task_started.count_down();
                                    release_task.wait();
                                    return true;
                                },
                                nullptr, nullptr))
                        .ok());
    ASSERT_TRUE(task_started.wait_for(std::chrono::seconds(5)));
    scanner_context->_scanner_scheduler = &scheduler;

    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    ASSERT_FALSE(scanner_context->_pending_tasks.empty());

    // Context submission is fail-fast regardless of other progress. Retrying here would couple
    // the scanner scheduler to ThreadPool's internal rejection/retention behavior.
    Status surfaced = scheduler.schedule_scan_task(scanner_context, nullptr, transfer_lock);
    EXPECT_TRUE(surfaced.is<ErrorCode::TOO_MANY_TASKS>()) << surfaced.to_string();
    EXPECT_TRUE(scanner_context->done());
    EXPECT_FALSE(scanner_context->_process_status.ok());
    EXPECT_TRUE(scan_dependency->ready());
    // The marker is set before submit_func(). This rejected runnable was not retained, but the
    // terminal Context no longer needs the marker cleared or another submission attempted.
    EXPECT_TRUE(scanner_context->is_context_queued(transfer_lock));
}

TEST_F(ScannerContextTest, run_context_publishes_admission_failure) {
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("ThreadPoolSimplifiedScanScheduler._run_context.inject_failure");
    Defer cleanup_debug_point = [&] {
        DebugPoints::instance()->remove(
                "ThreadPoolSimplifiedScanScheduler._run_context.inject_failure");
    };

    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 2; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }
    // The worker's task_exec_ctx() must resolve, otherwise _run_context() exits before admission.
    // HasTaskExecutionCtx snapshots the weak_ptr at construction, so set it before create_shared.
    auto task_execution_context = std::make_shared<TaskExecutionContext>();
    state->set_task_execution_context(task_execution_context);
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    ThreadPoolSimplifiedScanScheduler scheduler("run_context_failure_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 1, 1).ok());
    Defer cleanup = [&] { scheduler.stop(); };
    scanner_context->_scanner_scheduler = &scheduler;

    {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        ASSERT_TRUE(scheduler.schedule_scan_task(scanner_context, nullptr, transfer_lock).ok());
        ASSERT_TRUE(scanner_context->is_context_queued(transfer_lock));
    }

    // The worker admits a scanner and hits the injected exception. It must publish the failure
    // as a completed task instead of terminating the process or leaking the in-flight slot.
    bool published = false;
    for (int i = 0; i < 10000; ++i) {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        if (!scanner_context->_completed_tasks.empty()) {
            published = true;
            break;
        }
        transfer_lock.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(published);

    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    ASSERT_EQ(scanner_context->_completed_tasks.size(), 1);
    EXPECT_FALSE(scanner_context->_completed_tasks.front()->status_ok());
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 0);
    EXPECT_FALSE(scanner_context->is_context_queued(transfer_lock));
}

// Exercise the worker -> dependency -> consumer cycle with more scanners than slots.
class ScannerPoolTest : public ScannerContextTest {
protected:
    static constexpr int scanner_count = 6;
    static constexpr int blocks_per_scanner = 8;
    static constexpr auto timeout = std::chrono::seconds(5);

    void SetUp() override {
        ScannerContextTest::SetUp();
        TQueryOptions options;
        options.__set_parallel_instance(2);
        options.__set_min_scanners_concurrency(1);
        options.__set_max_scanners_concurrency(4);
        options.__set_max_column_reader_num(3);
        state->set_query_options(options);
        state->set_task_execution_context(task_ctx);
        op = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs, 2,
                                                 TQueryCacheParam {});
        op->_should_run_serial = false;
        local = OlapScanLocalState::create_unique(state.get(), op.get());
        local->_parent = op.get();
        local->_max_scan_concurrency = max_concurrency_counter.get();
        local->_min_scan_concurrency = min_concurrency_counter.get();
        for (int i = 0; i < scanner_count; ++i) {
            std::shared_ptr<Scanner> scanner = std::make_shared<ChainMockScanner>(
                    state.get(), local.get(), profile.get(), blocks_per_scanner, &running, &peak,
                    &overlap);
            scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
        }
        // Instance 1 shares the budget but does not overwrite it with instance 0's adjustment.
        const auto id = state->get_query_ctx()->query_id();
        auto arb = MemShareArbitrator::create_shared(id, budget, 1.0);
        arb->register_scan_node();
        limiter = MemLimiter::create_shared(id, 2, false, budget);
        // BE_TEST takes the initial maximum as an argument. Use the same query options as BE.
        ctx = ScannerContext::create_shared(
                state.get(), local.get(), output_tuple_desc, false, scanners, -1, scan_dependency,
                &shared_limit, arb, limiter, 1, true, local->max_scanners_concurrency(state.get()));
        ctx->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
        ctx->_scanner_memory_used_counter = scanner_memory_used_counter.get();
        ctx->_scanner_scheduler = &scheduler;
        ctx->_min_scan_concurrency_of_scan_scheduler = 1;
        ASSERT_EQ(ctx->_max_scan_concurrency, 4);
        ASSERT_EQ(ctx->_min_scan_concurrency, 1);
    }

    // Only consume on a dependency notification. Polling get_block_from_queue() would mask a
    // missing wakeup. A timed-out registration can outlive the wait, so it owns its latch.
    testing::AssertionResult consume() {
        auto ready = std::make_shared<CountDownLatch>(1);
        if (scan_dependency->is_blocked([ready] { ready->count_down(); }) &&
            !ready->wait_for(timeout)) {
            return testing::AssertionFailure() << "No scan dependency notification";
        }
        Block block;
        auto st = ctx->get_block_from_queue(state.get(), &block, &eos, 0);
        if (!st.ok()) {
            return testing::AssertionFailure() << st.to_string();
        }
        rows += block.rows();
        std::unique_lock lock(ctx->transfer_lock());
        const int active = ctx->_in_flight_tasks_num.load();
        EXPECT_GE(active, 0);
        const auto occupied = active + ctx->_completed_tasks.size();
        EXPECT_LE(occupied, 3);
        EXPECT_EQ(occupied + ctx->_pending_tasks.size() + ctx->_num_finished_scanners,
                  scanner_count);
        EXPECT_TRUE(eos || occupied > 0 || ctx->is_context_queued(lock));
        return testing::AssertionResult(!HasFailure());
    }

    testing::AssertionResult check_buffered(int expected, size_t buffered) {
        if (!scheduler._scan_thread_pool->wait_for(timeout)) {
            return testing::AssertionFailure() << "Scanner pool did not become idle";
        }
        std::unique_lock lock(ctx->transfer_lock());
        EXPECT_EQ(ctx->_adaptive_processor->expected_scanners, expected);
        EXPECT_EQ(ctx->_completed_tasks.size(), buffered);
        EXPECT_EQ(ctx->_in_flight_tasks_num, 0);
        EXPECT_FALSE(ctx->is_context_queued(lock));
        EXPECT_TRUE(scan_dependency->ready());
        return testing::AssertionResult(!HasFailure());
    }

    // Inspect a stable queue with all workers parked or the pool idle.
    testing::AssertionResult check_queue_state(size_t buffered, bool queued) {
        std::unique_lock lock(ctx->transfer_lock());
        EXPECT_EQ(scheduler.get_queue_size(), queued ? 1 : 0);
        EXPECT_EQ(ctx->is_context_queued(lock), queued);
        EXPECT_EQ(ctx->_completed_tasks.size(), buffered);
        EXPECT_EQ(ctx->_in_flight_tasks_num, 0);
        return testing::AssertionResult(!HasFailure());
    }

    void change_budget(int64_t bytes) {
        std::unique_lock lock(ctx->transfer_lock());
        limiter->update_mem_limit(bytes);
        // Force the next admission to refresh without sleeping for the adjustment interval.
        ctx->_adaptive_processor->adjust_scanners_last_timestamp = 0;
    }

    void drain() {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!eos) {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline);
            ASSERT_TRUE(consume());
        }
        EXPECT_EQ(rows, scanner_count * blocks_per_scanner);
        EXPECT_LE(peak.load(), 3);
        EXPECT_TRUE(scan_dependency->ready());
        std::unique_lock lock(ctx->transfer_lock());
        EXPECT_EQ(ctx->_num_finished_scanners, scanner_count);
        EXPECT_FALSE(ctx->is_context_queued(lock));
    }

    testing::AssertionResult consume_and_check(int expected, size_t buffered) {
        auto result = consume();
        return result ? check_buffered(expected, buffered) : result;
    }

    Status submit_contenders(int workers, CountDownLatch& parked, CountDownLatch& start,
                             CountDownLatch& submitted, CountDownLatch& release) {
        for (int i = 0; i < workers; ++i) {
            auto st = scheduler._scan_thread_pool->submit_func([&] {
                parked.count_down();
                ASSERT_TRUE(start.wait_for(timeout));
                {
                    std::unique_lock lock(ctx->transfer_lock());
                    EXPECT_TRUE(scheduler.schedule_scan_task(ctx, nullptr, lock).ok());
                }
                submitted.count_down();
                EXPECT_TRUE(release.wait_for(timeout));
            });
            RETURN_IF_ERROR(st);
        }
        return Status::OK();
    }

    static constexpr int64_t budget = 1024LL * 1024 * 1024;
    std::shared_ptr<TaskExecutionContext> task_ctx = std::make_shared<TaskExecutionContext>();
    std::unique_ptr<OlapScanOperatorX> op;
    std::unique_ptr<OlapScanLocalState> local;
    std::atomic<int> running {0};
    std::atomic<int> peak {0};
    CountDownLatch overlap {0};
    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    std::shared_ptr<MemLimiter> limiter;
    ThreadPoolSimplifiedScanScheduler scheduler {"scanner_pool_test", cgroup_cpu_ctl};
    std::shared_ptr<ScannerContext> ctx;
    bool eos = false;
    int64_t rows = 0;
};

TEST_F(ScannerPoolTest, adaptive_slots_drain_and_recover_on_a_busy_pool) {
    ASSERT_TRUE(scheduler.start(4, 4, 16, 1).ok());
    Defer cleanup = [&] { scheduler.stop(); };
    ASSERT_TRUE(ctx->init().ok());
    ASSERT_EQ(ctx->_max_scan_concurrency, 3); // Three readers for the single output column.

    ASSERT_TRUE(check_buffered(3, 3));
    // One slot across two instances leaves instance 1 with zero. Drain both residual blocks
    // before allowing exactly one progress task, then grow back to the reader cap.
    change_budget(1);
    ASSERT_TRUE(consume_and_check(0, 2));
    ASSERT_TRUE(consume_and_check(0, 1));
    ASSERT_TRUE(consume_and_check(0, 1));
    change_budget(budget);
    ASSERT_TRUE(consume_and_check(3, 3));

    ASSERT_NO_FATAL_FAILURE(drain());
}

TEST_F(ScannerPoolTest, concurrent_submissions_share_the_last_slot) {
    constexpr int workers = 4;
    ASSERT_TRUE(scheduler.start(workers, workers, 16, 1).ok());
    CountDownLatch start(1);
    CountDownLatch parked(workers);
    CountDownLatch submitted(workers);
    CountDownLatch release(1);
    Defer cleanup = [&] {
        start.count_down();
        release.count_down();
        scheduler.stop();
    };
    ASSERT_TRUE(ctx->init().ok());
    ASSERT_TRUE(check_buffered(3, 3));

    // Race scheduling attempts against consumption of one block. Keep every worker occupied
    // until the queue has been inspected, so a duplicate submission cannot escape detection.
    auto st = submit_contenders(workers, parked, start, submitted, release);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(parked.wait_for(timeout));
    start.count_down();
    ASSERT_TRUE(consume());
    ASSERT_TRUE(submitted.wait_for(timeout));
    ASSERT_TRUE(check_queue_state(2, true));
    release.count_down();
    ASSERT_TRUE(check_buffered(3, 3));
    std::unique_lock lock(ctx->transfer_lock());
    EXPECT_EQ(ctx->_pending_tasks.size(), scanner_count - 3);
}

TEST_F(ScannerPoolTest, rejected_successor_releases_slot_and_wakes_consumer) {
    // The first runnable fits. Its successor cannot queue while the only worker is busy.
    ASSERT_TRUE(scheduler.start(1, 1, 0, 1).ok());
    Defer cleanup = [&] { scheduler.stop(); };
    auto ready = std::make_shared<CountDownLatch>(1);
    ASSERT_TRUE(scan_dependency->is_blocked([ready] { ready->count_down(); }));
    ASSERT_TRUE(ctx->init().ok());
    ASSERT_TRUE(ready->wait_for(timeout));
    ASSERT_TRUE(scheduler._scan_thread_pool->wait_for(timeout));
    Block block;
    auto st = ctx->get_block_from_queue(state.get(), &block, &eos, 0);
    EXPECT_TRUE(st.is<ErrorCode::TOO_MANY_TASKS>()) << st.to_string();
    EXPECT_TRUE(ctx->done());
    EXPECT_EQ(peak.load(), 0);
    std::unique_lock lock(ctx->transfer_lock());
    EXPECT_EQ(ctx->_in_flight_tasks_num, 0);
    ASSERT_EQ(ctx->_completed_tasks.size(), 1);
    EXPECT_TRUE(ctx->_completed_tasks.front()->get_status().is<ErrorCode::TOO_MANY_TASKS>());
}

TEST_F(ScannerPoolTest, stop_before_pickup_does_not_restart_pending_work) {
    ASSERT_TRUE(scheduler.start(1, 1, 1, 1).ok());
    CountDownLatch started(1);
    CountDownLatch release(1);
    Defer cleanup = [&] {
        release.count_down();
        scheduler.stop();
    };
    auto st = scheduler._scan_thread_pool->submit_func([&] {
        started.count_down();
        EXPECT_TRUE(release.wait_for(timeout));
    });
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(started.wait_for(timeout));
    ASSERT_TRUE(ctx->init().ok());
    ASSERT_TRUE(check_queue_state(0, true));
    ctx->stop_scanners(state.get());
    EXPECT_TRUE(scan_dependency->ready());
    release.count_down();
    ASSERT_TRUE(scheduler._scan_thread_pool->wait_for(timeout));
    EXPECT_TRUE(ctx->done());
    EXPECT_EQ(peak.load(), 0);
    ASSERT_TRUE(check_queue_state(0, false));
    std::unique_lock lock(ctx->transfer_lock());
    EXPECT_EQ(ctx->_pending_tasks.size(), scanner_count);
}

TEST_F(ScannerContextTest, thread_pool_context_chain_runs_all_scanners) {
    const int parallel_tasks = 2;
    const int scanner_count = 3;
    const int blocks_per_scanner = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    olap_scan_local_state->_parent = scan_operator.get();
    olap_scan_local_state->_max_scan_concurrency = max_concurrency_counter.get();
    olap_scan_local_state->_min_scan_concurrency = min_concurrency_counter.get();
    scan_operator->_should_run_serial = false;
    TQueryOptions query_options;
    query_options.__set_max_column_reader_num(0);
    state->set_query_options(query_options);

    std::atomic<int> running {0};
    std::atomic<int> peak_running {0};
    CountDownLatch overlap(1);
    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < scanner_count; ++i) {
        std::shared_ptr<Scanner> scanner = std::make_shared<ChainMockScanner>(
                state.get(), olap_scan_local_state.get(), profile.get(), blocks_per_scanner,
                &running, &peak_running, &overlap);
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    // The worker's task_exec_ctx() must resolve, otherwise _run_context() exits before admission.
    auto task_execution_context = std::make_shared<TaskExecutionContext>();
    state->set_task_execution_context(task_execution_context);
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
    scanner_context->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();

    // Two workers so the successor runnable can overlap with the executing scanner.
    ThreadPoolSimplifiedScanScheduler scheduler("context_chain_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(2, 2, 16, 1).ok());
    Defer cleanup = [&] { scheduler.stop(); };
    scanner_context->_scanner_scheduler = &scheduler;
    ASSERT_EQ(scanner_context->_max_scan_concurrency, parallel_tasks);

    // init() performs the bootstrap submission of the first Context runnable.
    ASSERT_TRUE(scanner_context->init().ok());

    int64_t rows = 0;
    bool eos = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (!eos) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline) << scanner_context->debug_string();
        // One Context submission represents all pending scanners, so the pool never holds more
        // than one runnable for this Context.
        EXPECT_LE(scheduler.get_queue_size(), 1);
        Block block;
        Status st = scanner_context->get_block_from_queue(state.get(), &block, &eos, 0);
        ASSERT_TRUE(st.ok()) << st.to_string();
        rows += block.rows();
        if (!eos && block.rows() == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    // Every consumed non-EOS scanner was re-admitted until it reported EOS.
    EXPECT_EQ(rows, scanner_count * blocks_per_scanner);
    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    EXPECT_EQ(scanner_context->_num_finished_scanners, scanner_count);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 0);
    EXPECT_TRUE(scanner_context->_pending_tasks.empty());
    EXPECT_FALSE(scanner_context->is_context_queued(transfer_lock));
    EXPECT_TRUE(scanner_context->_process_status.ok());
    // The successor runnable ramped concurrency to the per-Context limit, and never beyond it.
    EXPECT_EQ(peak_running.load(), parallel_tasks);
}

TEST_F(ScannerContextTest, thread_pool_one_worker_retries_without_dropping_scanners_or_rows) {
    const int parallel_tasks = 2;
    const int scanner_count = 3;
    const int blocks_per_scanner = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    olap_scan_local_state->_parent = scan_operator.get();
    olap_scan_local_state->_max_scan_concurrency = max_concurrency_counter.get();
    olap_scan_local_state->_min_scan_concurrency = min_concurrency_counter.get();
    scan_operator->_should_run_serial = false;
    TQueryOptions query_options;
    query_options.__set_max_column_reader_num(0);
    state->set_query_options(query_options);

    std::atomic<int> running {0};
    std::atomic<int> peak_running {0};
    CountDownLatch overlap(0);
    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < scanner_count; ++i) {
        std::shared_ptr<Scanner> scanner = std::make_shared<ChainMockScanner>(
                state.get(), olap_scan_local_state.get(), profile.get(), blocks_per_scanner,
                &running, &peak_running, &overlap, 2);
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    // The worker's task_exec_ctx() must resolve, otherwise _run_context() exits before admission.
    auto task_execution_context = std::make_shared<TaskExecutionContext>();
    state->set_task_execution_context(task_execution_context);
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
    scanner_context->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();

    // A busy reader must give back the sole worker so a different scanner can make progress.
    ThreadPoolSimplifiedScanScheduler scheduler("cooperative_retry_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 16, 1).ok());
    Defer cleanup = [&] { scheduler.stop(); };
    scanner_context->_scanner_scheduler = &scheduler;
    // Keep task admission independent of the sole worker's currently active count.
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    ASSERT_EQ(scanner_context->_max_scan_concurrency, parallel_tasks);

    // init() performs the bootstrap submission of the first Context runnable.
    ASSERT_TRUE(scanner_context->init().ok());

    int64_t rows = 0;
    bool eos = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (!eos) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline) << scanner_context->debug_string();
        // One Context submission represents all pending scanners, so the pool never holds more
        // than one runnable for this Context.
        EXPECT_LE(scheduler.get_queue_size(), 1);
        Block block;
        Status st = scanner_context->get_block_from_queue(state.get(), &block, &eos, 0);
        ASSERT_TRUE(st.ok()) << st.to_string();
        rows += block.rows();
        if (!eos && block.rows() == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    // Every consumed non-EOS scanner was re-admitted until it reported EOS.
    EXPECT_EQ(rows, scanner_count * blocks_per_scanner);
    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    EXPECT_EQ(scanner_context->_num_finished_scanners, scanner_count);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 0);
    EXPECT_TRUE(scanner_context->_pending_tasks.empty());
    EXPECT_FALSE(scanner_context->is_context_queued(transfer_lock));
    EXPECT_TRUE(scanner_context->_process_status.ok());
    EXPECT_EQ(peak_running.load(), 1);
}

TEST_F(ScannerContextTest,
       thread_pool_resource_waiters_do_not_starve_holder_after_admission_shrinks) {
    const int parallel_tasks = 5;
    const int scanner_count = 5;
    const int blocks_per_scanner = 1;
    LeaseMockScanner::Lease lease;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    olap_scan_local_state->_parent = scan_operator.get();
    olap_scan_local_state->_max_scan_concurrency = max_concurrency_counter.get();
    olap_scan_local_state->_min_scan_concurrency = min_concurrency_counter.get();
    scan_operator->_should_run_serial = false;
    TQueryOptions query_options;
    query_options.__set_max_column_reader_num(0);
    state->set_query_options(query_options);

    std::atomic<int> running {0};
    std::atomic<int> peak_running {0};
    CountDownLatch overlap(0);
    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < scanner_count; ++i) {
        std::shared_ptr<Scanner> scanner = std::make_shared<LeaseMockScanner>(
                state.get(), olap_scan_local_state.get(), profile.get(), &running, &peak_running,
                &overlap, &lease);
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    // The worker's task_exec_ctx() must resolve, otherwise _run_context() exits before admission.
    auto task_execution_context = std::make_shared<TaskExecutionContext>();
    state->set_task_execution_context(task_execution_context);
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
    scanner_context->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();

    // A busy reader must give back the sole worker so a different scanner can make progress.
    ThreadPoolSimplifiedScanScheduler scheduler("cooperative_retry_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 16, 1).ok());
    Defer cleanup = [&] { scheduler.stop(); };
    scanner_context->_scanner_scheduler = &scheduler;
    // Keep task admission independent of the sole worker's currently active count.
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    ASSERT_EQ(scanner_context->_max_scan_concurrency, parallel_tasks);

    // init() performs the bootstrap submission of the first Context runnable.
    ASSERT_TRUE(scanner_context->init().ok());

    // Queue [holder, waiter, waiter, waiter, waiter] before consuming any result.
    const auto queued_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (true) {
        std::unique_lock<std::mutex> lock(scanner_context->transfer_lock());
        if (scanner_context->_completed_tasks.size() == scanner_count) {
            // BE_TEST disables low-memory mode; apply its identical five-to-four admission cap.
            scanner_context->_max_scan_concurrency = 4;
            break;
        }
        ASSERT_LT(std::chrono::steady_clock::now(), queued_deadline);
        lock.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    int64_t rows = 0;
    bool eos = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!eos) {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline) << scanner_context->debug_string();
        // One Context submission represents all pending scanners, so the pool never holds more
        // than one runnable for this Context.
        EXPECT_LE(scheduler.get_queue_size(), 1);
        Block block;
        Status st = scanner_context->get_block_from_queue(state.get(), &block, &eos, 0);
        ASSERT_TRUE(st.ok()) << st.to_string();
        rows += block.rows();
        if (!eos && block.rows() == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    // Every consumed non-EOS scanner was re-admitted until it reported EOS.
    EXPECT_EQ(rows, scanner_count * blocks_per_scanner);
    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    EXPECT_EQ(scanner_context->_num_finished_scanners, scanner_count);
    EXPECT_EQ(scanner_context->_in_flight_tasks_num, 0);
    EXPECT_TRUE(scanner_context->_pending_tasks.empty());
    EXPECT_FALSE(scanner_context->is_context_queued(transfer_lock));
    EXPECT_TRUE(scanner_context->_process_status.ok());
    EXPECT_EQ(peak_running.load(), 1);
}

TEST_F(ScannerContextTest, thread_pool_context_runnable_is_deduplicated) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 3; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
    scanner_context->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();

    // One worker, parked, with queue capacity: a submitted Context runnable stays observable in
    // the queue instead of being executed or rejected.
    ThreadPoolSimplifiedScanScheduler scheduler("context_dedup_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 4, 1).ok());
    CountDownLatch task_started(1);
    CountDownLatch release_task(1);
    Defer cleanup = [&] {
        release_task.count_down();
        scheduler.stop();
    };
    ASSERT_TRUE(scheduler
                        .submit_scan_task(SimplifiedScanTask(
                                [&] {
                                    task_started.count_down();
                                    release_task.wait();
                                    return true;
                                },
                                nullptr, nullptr))
                        .ok());
    ASSERT_TRUE(task_started.wait_for(std::chrono::seconds(5)));
    scanner_context->_scanner_scheduler = &scheduler;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;

    auto completed_task = std::make_shared<ScanTask>(scanners.front());
    {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        ASSERT_TRUE(scheduler.schedule_scan_task(scanner_context, nullptr, transfer_lock).ok());
        EXPECT_TRUE(scanner_context->is_context_queued(transfer_lock));
        EXPECT_EQ(scheduler.get_queue_size(), 1);

        // A second scheduling attempt while a runnable is queued must not add another runnable.
        ASSERT_TRUE(scheduler.schedule_scan_task(scanner_context, nullptr, transfer_lock).ok());
        EXPECT_TRUE(scanner_context->is_context_queued(transfer_lock));
        EXPECT_EQ(scheduler.get_queue_size(), 1);

        // Publish a completed non-EOS result so the operator can consume it below.
        completed_task->set_state(ScanTask::State::IN_FLIGHT);
        completed_task->cached_block = Block::create_unique();
        completed_task->set_state(ScanTask::State::COMPLETED);
        scanner_context->_completed_tasks.push_back(completed_task);
        scanner_context->_in_flight_tasks_num = 1;
    }

    // Consuming a non-EOS result returns the scanner to the admission queue. The queued runnable
    // will see it, so no additional runnable is submitted.
    Block block;
    bool eos = false;
    Status st = scanner_context->get_block_from_queue(state.get(), &block, &eos, 0);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(eos);
    {
        std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
        EXPECT_EQ(completed_task->_state, ScanTask::State::PENDING);
        EXPECT_EQ(completed_task->cached_block, nullptr);
        ASSERT_FALSE(scanner_context->_pending_tasks.empty());
        EXPECT_EQ(scanner_context->_pending_tasks.back(), completed_task);
        EXPECT_TRUE(scanner_context->is_context_queued(transfer_lock));
        EXPECT_EQ(scheduler.get_queue_size(), 1);
        // Cancel the query before the parked worker runs the queued runnable, so it exits without
        // touching the OlapScanner that has no tablet behind it.
        scanner_context->_should_stop = true;
    }
}

TEST_F(ScannerContextTest, thread_pool_stopped_scheduler_fails_context) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});
    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = -1;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();
    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners {
            std::make_shared<ScannerDelegate>(scanner)};
    auto scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, -1,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    ThreadPoolSimplifiedScanScheduler scheduler("stopped_scheduler_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 1, 1).ok());
    scheduler.stop();
    scanner_context->_scanner_scheduler = &scheduler;

    std::unique_lock<std::mutex> transfer_lock(scanner_context->transfer_lock());
    ASSERT_FALSE(scanner_context->_pending_tasks.empty());
    Status surfaced = scheduler.schedule_scan_task(scanner_context, nullptr, transfer_lock);
    EXPECT_TRUE(surfaced.is<ErrorCode::INTERNAL_ERROR>()) << surfaced.to_string();
    // The Context is terminal and the operator is woken to observe the failure. No runnable was
    // submitted, so the marker stays clear.
    EXPECT_TRUE(scanner_context->done());
    EXPECT_FALSE(scanner_context->_process_status.ok());
    EXPECT_TRUE(scan_dependency->ready());
    EXPECT_FALSE(scanner_context->is_context_queued(transfer_lock));
}

TEST_F(ScannerContextTest, task_executor_defers_resource_waiter_behind_pending_holder) {
    auto op = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs, 1,
                                                  TQueryCacheParam {});
    auto local = OlapScanLocalState::create_unique(state.get(), op.get());
    OlapScanner::Params params;
    params.state = state.get();
    params.profile = profile.get();
    params.limit = -1;
    std::shared_ptr<Scanner> scanner = OlapScanner::create_shared(local.get(), std::move(params));
    auto delegate = std::make_shared<ScannerDelegate>(scanner);
    std::list<std::shared_ptr<ScannerDelegate>> scanners {delegate, delegate};
    auto ctx = ScannerContext::create_shared(state.get(), local.get(), output_tuple_desc, false,
                                             scanners, -1, scan_dependency, &shared_limit, nullptr,
                                             nullptr, 0, false, 1);
    MockSimplifiedScanScheduler scheduler(cgroup_cpu_ctl);
    EXPECT_CALL(scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));
    ctx->_scanner_scheduler = &scheduler;
    ctx->_min_scan_concurrency = 1;
    ctx->_max_scan_concurrency = 1;
    ctx->_min_scan_concurrency_of_scan_scheduler = 20;
    // Stop at admission: no worker is attached to this state in this unit test.
    state->set_task_execution_context(nullptr);
    auto holder = std::make_shared<ScanTask>(delegate);
    auto waiter = std::make_shared<ScanTask>(delegate);
    waiter->resource_wait = true;
    std::unique_lock<std::mutex> lock(ctx->transfer_lock());
    ctx->_pending_tasks.clear();
    ctx->push_pending_scan_task(holder, lock);
    std::shared_mutex scheduler_mutex;
    std::unique_lock<std::shared_mutex> scheduler_lock(scheduler_mutex);
    ASSERT_TRUE(ctx->schedule_scan_task(waiter, lock, scheduler_lock).ok());
    ASSERT_EQ(ctx->_pending_tasks.size(), 1);
    EXPECT_EQ(ctx->_pending_tasks.back(), waiter);
    EXPECT_EQ(ctx->_in_flight_tasks_num, 1);
}

TEST_F(ScannerContextTest, schedule_scan_task) {
    const int parallel_tasks = 4;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 15; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    std::mutex transfer_mutex;
    std::unique_lock<std::mutex> transfer_lock(transfer_mutex);
    std::shared_mutex scheduler_mutex;
    std::unique_lock<std::shared_mutex> scheduler_lock(scheduler_mutex);
    std::shared_ptr<CgroupCpuCtl> cgroup_cpu_ctl = std::make_shared<CgroupV2CpuCtl>(1);

    // Scan resource is enough.
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, get_active_threads()).WillRepeatedly(testing::Return(0));
    EXPECT_CALL(*scheduler, get_queue_size()).WillRepeatedly(testing::Return(0));

    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_max_scan_concurrency = 1;
    scanner_context->_max_scan_concurrency = 1;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;

    Status st = scanner_context->schedule_scan_task(nullptr, transfer_lock, scheduler_lock);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(scanner_context->_in_flight_tasks_num, 1);

    scanner_context->_max_scan_concurrency = 10;
    scanner_context->_max_scan_concurrency = 1;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    st = scanner_context->schedule_scan_task(nullptr, transfer_lock, scheduler_lock);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(scanner_context->_in_flight_tasks_num, scanner_context->_max_scan_concurrency);

    scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    scanner_context->_scanner_scheduler = scheduler.get();

    scanner_context->_max_scan_concurrency = 100;
    scanner_context->_min_scan_concurrency = 1;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    int margin = scanner_context->_get_margin(transfer_lock, scheduler_lock);
    ASSERT_EQ(margin, scanner_context->_min_scan_concurrency_of_scan_scheduler);
    st = scanner_context->schedule_scan_task(nullptr, transfer_lock, scheduler_lock);
    ASSERT_TRUE(st.ok());
    // 15 since we have 15 scanners.
    ASSERT_EQ(scanner_context->_in_flight_tasks_num, 15);

    scanners = std::list<std::shared_ptr<ScannerDelegate>>();
    for (int i = 0; i < 1; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    scanner_context->_scanner_scheduler = scheduler.get();

    scanner_context->_max_scan_concurrency = 1;
    scanner_context->_min_scan_concurrency = 1;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    st = scanner_context->schedule_scan_task(nullptr, transfer_lock, scheduler_lock);
    auto scan_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
    st = scanner_context->schedule_scan_task(scan_task, transfer_lock, scheduler_lock);
    // current scan task is added back.
    ASSERT_EQ(scanner_context->_pending_tasks.size(), 1);
    ASSERT_EQ(scanner_context->_in_flight_tasks_num, 1);

    scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    scanner_context->_scanner_scheduler = scheduler.get();

    scanner_context->_max_scan_concurrency = 1;
    scanner_context->_min_scan_concurrency = 1;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 20;
    st = scanner_context->schedule_scan_task(nullptr, transfer_lock, scheduler_lock);
    scan_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
    scan_task->cached_block = Block::create_unique();
    // Illigeal situation.
    // If current scan task has cached block, it should not be called with this methods.
    EXPECT_ANY_THROW(std::ignore = scanner_context->schedule_scan_task(scan_task, transfer_lock,
                                                                       scheduler_lock));
}

TEST_F(ScannerContextTest, scan_queue_mem_limit) {
    state->_query_options.__set_scan_queue_mem_limit(100);
    ASSERT_EQ(state->scan_queue_mem_limit(), 100);

    state->_query_options.__isset.scan_queue_mem_limit = false;
    state->_query_options.__set_mem_limit(200);
    ASSERT_EQ(state->scan_queue_mem_limit(), 200 / 20);

    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    olap_scan_local_state->_max_scan_concurrency = max_concurrency_counter.get();
    olap_scan_local_state->_min_scan_concurrency = min_concurrency_counter.get();

    olap_scan_local_state->_parent = scan_operator.get();

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);

    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, schedule_scan_task(testing::_, testing::_, testing::_))
            .WillRepeatedly(testing::Return(Status::OK()));
    scanner_context->_scanner_scheduler = scheduler.get();
    // max_scan_concurrency that we calculate will be 10 / 1 = 10;
    scanner_context->_min_scan_concurrency_of_scan_scheduler = 10;

    std::ignore = scanner_context->init();
    ASSERT_EQ(scanner_context->_max_bytes_in_queue, (1024 * 1024 * 10) * (1 / 300 + 1));
}

TEST_F(ScannerContextTest, get_free_block) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
    scanner_context->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
    scanner_context->_newly_create_free_blocks_num->set(int64_t(0));
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();
    scanner_context->_scanner_memory_used_counter->set(int64_t(0));
    BlockUPtr block = scanner_context->get_free_block(/*force=*/true);
    ASSERT_NE(block, nullptr);
    ASSERT_TRUE(scanner_context->_newly_create_free_blocks_num->value() == 1);

    scanner_context->_max_bytes_in_queue = 200;
    // no free block
    // force is false, _block_memory_usage < _max_bytes_in_queue
    block = scanner_context->get_free_block(/*force=*/false);
    ASSERT_NE(block, nullptr);
    ASSERT_TRUE(scanner_context->_newly_create_free_blocks_num->value() == 2);

    std::unique_ptr<MockBlock> return_block = std::make_unique<MockBlock>();
    EXPECT_CALL(*return_block, allocated_bytes()).WillRepeatedly(testing::Return(100));
    EXPECT_CALL(*return_block, mem_reuse()).WillRepeatedly(testing::Return(true));
    scanner_context->_free_blocks.enqueue(std::move(return_block));
    // get free block from queue
    block = scanner_context->get_free_block(/*force=*/false);
    ASSERT_NE(block, nullptr);
    ASSERT_EQ(scanner_context->_block_memory_usage, -100);
    ASSERT_EQ(scanner_context->_scanner_memory_used_counter->value(), -100);
}

TEST_F(ScannerContextTest, return_free_block) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
    scanner_context->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();
    scanner_context->_max_bytes_in_queue = 200;
    scanner_context->_block_memory_usage = 0;

    std::unique_ptr<MockBlock> return_block = std::make_unique<MockBlock>();
    EXPECT_CALL(*return_block, allocated_bytes()).WillRepeatedly(testing::Return(100));
    EXPECT_CALL(*return_block, mem_reuse()).WillRepeatedly(testing::Return(true));
    EXPECT_CALL(*return_block, clear_column_data(testing::_)).WillRepeatedly(testing::Return());

    scanner_context->return_free_block(std::move(return_block));
    ASSERT_EQ(scanner_context->_block_memory_usage, 100);
    ASSERT_EQ(scanner_context->_scanner_memory_used_counter->value(), 100);
    // free_block queue is stabilized, so size_approx is accurate.
    ASSERT_EQ(scanner_context->_free_blocks.size_approx(), 1);
}

TEST_F(ScannerContextTest, get_block_from_queue) {
    const int parallel_tasks = 1;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>(); // empty

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 11; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
    shared_limit.store(limit);
    scanner_context->_newly_create_free_blocks_num = newly_create_free_blocks_num.get();
    scanner_context->_scanner_memory_used_counter = scanner_memory_used_counter.get();
    scanner_context->_max_bytes_in_queue = 200;
    scanner_context->_block_memory_usage = 0;

    std::unique_ptr<MockBlock> return_block = std::make_unique<MockBlock>();
    EXPECT_CALL(*return_block, allocated_bytes()).WillRepeatedly(testing::Return(100));
    EXPECT_CALL(*return_block, mem_reuse()).WillRepeatedly(testing::Return(true));
    EXPECT_CALL(*return_block, clear_column_data(testing::_)).WillRepeatedly(testing::Return());

    std::unique_ptr<MockRuntimeStateLocal> mock_runtime_state =
            std::make_unique<MockRuntimeStateLocal>();
    EXPECT_CALL(*mock_runtime_state, is_cancelled()).WillOnce(testing::Return(true));
    EXPECT_CALL(*mock_runtime_state, cancel_reason())
            .WillOnce(testing::Return(Status::Cancelled("TestCancelMsg")));
    bool eos = false;
    Status st = scanner_context->get_block_from_queue(mock_runtime_state.get(), return_block.get(),
                                                      &eos, 0);
    EXPECT_TRUE(!st.ok());
    EXPECT_EQ(st.msg(), "TestCancelMsg");

    EXPECT_CALL(*mock_runtime_state, is_cancelled()).WillRepeatedly(testing::Return(false));

    scanner_context->_process_status = Status::InternalError("TestCancel");
    st = scanner_context->get_block_from_queue(mock_runtime_state.get(), return_block.get(), &eos,
                                               0);
    EXPECT_TRUE(!st.ok());
    EXPECT_TRUE(st.msg() == "TestCancel");

    scanner_context->_process_status = Status::OK();
    scanner_context->_is_finished = false;
    scanner_context->_should_stop = false;
    auto scan_task = std::make_shared<ScanTask>(std::make_shared<ScannerDelegate>(scanner));
    scan_task->_state = ScanTask::State::IN_FLIGHT;
    scan_task->set_state(ScanTask::State::EOS);
    scanner_context->_completed_tasks.push_back(scan_task);
    std::unique_ptr<MockSimplifiedScanScheduler> scheduler =
            std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, schedule_scan_task(testing::_, testing::_, testing::_))
            .WillOnce(testing::Return(Status::OK()));
    scanner_context->_scanner_scheduler = scheduler.get();
    scanner_context->_num_finished_scanners = 0;
    EXPECT_CALL(*return_block, mem_reuse()).WillRepeatedly(testing::Return(false));
    st = scanner_context->get_block_from_queue(mock_runtime_state.get(), return_block.get(), &eos,
                                               0);
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(scanner_context->_num_finished_scanners, 1);
}

TEST_F(ScannerContextTest, shared_source_eof_retires_only_unopened_scanners) {
    class ExhaustedScanner final : public ChainMockScanner {
    public:
        using ChainMockScanner::ChainMockScanner;
        bool can_skip_open() const override { return true; }
    };
    auto op = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs, 1,
                                                  TQueryCacheParam {});
    auto local = OlapScanLocalState::create_unique(state.get(), op.get());
    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        ScannerSPtr scanner = std::make_shared<ExhaustedScanner>(
                state.get(), local.get(), profile.get(), 0, nullptr, nullptr, nullptr);
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }
    auto ctx = ScannerContext::create_shared(state.get(), local.get(), output_tuple_desc, false,
                                             scanners, -1, scan_dependency, &shared_limit, nullptr,
                                             nullptr, 0, false, 1);
    // The bottom of the stack owns a reader from an earlier turn.
    scanners.front()->_scanner->set_opened();
    auto scheduler = std::make_unique<MockSimplifiedScanScheduler>(cgroup_cpu_ctl);
    EXPECT_CALL(*scheduler, schedule_scan_task(testing::_, testing::_, testing::_))
            .WillOnce(testing::Return(Status::OK()));
    ctx->_scanner_scheduler = scheduler.get();
    auto done = ctx->_pending_tasks.back();
    ctx->_pending_tasks.pop_back();
    done->set_state(ScanTask::State::IN_FLIGHT);
    done->set_state(ScanTask::State::EOS);
    ctx->_completed_tasks.push_back(done);
    ctx->_in_flight_tasks_num = 0;

    MockRuntimeStateLocal runtime;
    EXPECT_CALL(runtime, is_cancelled()).WillRepeatedly(testing::Return(false));
    Block block;
    bool eos = false;
    ASSERT_TRUE(ctx->get_block_from_queue(&runtime, &block, &eos, 0).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(4, ctx->_num_finished_scanners);
    ASSERT_EQ(1, ctx->_pending_tasks.size());
    auto yielded = ctx->_pending_tasks.back();
    EXPECT_EQ(scanners.front(), yielded->scanner.lock());
    ctx->_pending_tasks.pop_back();
    yielded->set_state(ScanTask::State::IN_FLIGHT);
    yielded->set_state(ScanTask::State::EOS);
    ctx->_completed_tasks.push_back(yielded);
    ASSERT_TRUE(ctx->get_block_from_queue(&runtime, &block, &eos, 0).ok());
    EXPECT_TRUE(eos);
    EXPECT_TRUE(ctx->_pending_tasks.empty());
    EXPECT_EQ(5, ctx->_num_finished_scanners);
    EXPECT_EQ(0, ctx->_in_flight_tasks_num);
}

TEST_F(ScannerContextTest, terminal_eos_skips_context_submission) {
    ThreadPoolSimplifiedScanScheduler scheduler("terminal_eos_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 0, 1).ok());
    CountDownLatch task_started(1);
    CountDownLatch release_task(1);
    Defer cleanup = [&] {
        release_task.count_down();
        scheduler.stop();
    };
    ASSERT_TRUE(scheduler
                        .submit_scan_task(SimplifiedScanTask(
                                [&] {
                                    task_started.count_down();
                                    release_task.wait();
                                    return true;
                                },
                                nullptr, nullptr))
                        .ok());
    ASSERT_TRUE(task_started.wait_for(std::chrono::seconds(5)));
    ASSERT_EQ(scheduler.get_active_threads(), 1);

    auto verify_terminal_context = [&](int scanner_count, int64_t remaining_limit) {
        const int parallel_tasks = 1;
        auto scan_operator = std::make_unique<OlapScanOperatorX>(
                obj_pool.get(), tnode, 0, *descs, parallel_tasks, TQueryCacheParam {});
        auto olap_scan_local_state =
                OlapScanLocalState::create_unique(state.get(), scan_operator.get());

        OlapScanner::Params scanner_params;
        scanner_params.state = state.get();
        scanner_params.profile = profile.get();
        scanner_params.limit = 100;
        scanner_params.key_ranges = std::vector<OlapScanRange*>();
        std::shared_ptr<Scanner> scanner =
                OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

        std::list<std::shared_ptr<ScannerDelegate>> scanners;
        for (int i = 0; i < scanner_count; ++i) {
            scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
        }
        auto scanner_context = ScannerContext::create_shared(
                state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, 100,
                scan_dependency, &shared_limit, nullptr, nullptr, 0, false, parallel_tasks);
        scanner_context->_scanner_scheduler = &scheduler;

        scanner_context->_pending_tasks = std::deque<std::shared_ptr<ScanTask>>();
        auto scanner_iter = scanners.begin();
        auto eos_task = std::make_shared<ScanTask>(*scanner_iter++);
        eos_task->set_state(ScanTask::State::IN_FLIGHT);
        eos_task->set_state(ScanTask::State::EOS);
        scanner_context->_completed_tasks.push_back(eos_task);
        while (scanner_iter != scanners.end()) {
            scanner_context->_pending_tasks.push_back(std::make_shared<ScanTask>(*scanner_iter++));
        }
        scanner_context->_in_flight_tasks_num = 0;
        shared_limit.store(remaining_limit);

        MockRuntimeStateLocal mock_runtime_state;
        EXPECT_CALL(mock_runtime_state, is_cancelled()).WillRepeatedly(testing::Return(false));
        Block block;
        bool eos = false;
        Status status = scanner_context->get_block_from_queue(&mock_runtime_state, &block, &eos, 0);

        EXPECT_TRUE(status.ok()) << status.to_string();
        EXPECT_TRUE(eos);
        EXPECT_EQ(scheduler.get_queue_size(), 0);
    };

    // All scanners completed: no runnable is needed even if the pool cannot accept one.
    verify_terminal_context(1, 100);
    // Shared LIMIT completed the Context while another scanner is pending. Check terminal state
    // before rescheduling so the full pool cannot turn successful EOS into TOO_MANY_TASKS.
    verify_terminal_context(2, 0);
}

/**
    MemShareArbitrator Tests (5 tests)
  - scanner_mem_share_arbitrator_basic: Tests initialization, query_id, memory limits, and initial state
  - scanner_mem_share_arbitrator_register_scan_node: Tests registering scan nodes and default memory allocation (64MB)
  - scanner_mem_share_arbitrator_update_mem_bytes: Tests updating memory bytes and handling zero values
  - scanner_mem_share_arbitrator_proportional_sharing: Tests proportional memory distribution across multiple contexts
  - scanner_mem_share_arbitrator_zero_ratio: Tests edge case with zero scan ratio

  MemLimiter Tests (9 tests)

  - scanner_mem_limiter_basic: Tests initialization and default values
  - scanner_mem_limiter_reestimated_block_mem_bytes: Tests averaging algorithm for block memory estimation
  - scanner_mem_limiter_reestimated_zero_value: Tests that zero values are properly ignored
  - scanner_mem_limiter_available_scanner_count: Tests scanner count calculation based on memory limits
  - scanner_mem_limiter_serial_scan: Tests serial scan mode behavior
  - scanner_mem_limiter_update_running_tasks_count: Tests atomic counter updates
  - scanner_mem_limiter_update_open_tasks_count: Tests context count tracking
  - scanner_mem_limiter_update_arb_mem_bytes: Tests memory capping at query limit
  - scanner_mem_limiter_available_count_distribution: Tests fair distribution across parallel instances

  ScannerContext with Memory Control Tests (4 tests)
  - scanner_context_with_adaptive_memory: Tests integration with arbitrator and limiter
  - scanner_context_adjust_scan_mem_limit: Tests dynamic memory limit adjustment
  - scanner_context_reestimated_block_mem_bytes: Tests block memory re-estimation propagation
  - scanner_context_update_peak_running_scanner: Tests peak scanner tracking with memory control

  Total: 18 new test cases

  All tests follow the existing patterns in the codebase and cover:
  - Normal operation scenarios
  - Edge cases (zero values, limits, etc.)
  - Integration between components
  - Atomic operations and thread safety
  - Memory distribution algorithms
*/
// ==================== MemShareArbitrator Tests ====================
TEST_F(ScannerContextTest, scanner_mem_share_arbitrator_basic) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    double max_scan_ratio = 0.3;

    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, max_scan_ratio);

    ASSERT_EQ(arbitrator->query_id.hi, 1);
    ASSERT_EQ(arbitrator->query_id.lo, 2);
    ASSERT_EQ(arbitrator->query_mem_limit, query_mem_limit);
    ASSERT_EQ(arbitrator->mem_limit, static_cast<int64_t>(query_mem_limit * max_scan_ratio));
    ASSERT_EQ(arbitrator->total_mem_bytes.load(), 0);
}

TEST_F(ScannerContextTest, scanner_mem_share_arbitrator_register_scan_node) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    double max_scan_ratio = 0.3;

    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, max_scan_ratio);

    arbitrator->register_scan_node();
    ASSERT_EQ(arbitrator->total_mem_bytes.load(), 64 * 1024 * 1024);

    arbitrator->register_scan_node();
    ASSERT_EQ(arbitrator->total_mem_bytes.load(), 128 * 1024 * 1024);
}

TEST_F(ScannerContextTest, scanner_mem_share_arbitrator_update_mem_bytes) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    double max_scan_ratio = 0.3;

    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, max_scan_ratio);

    int64_t new_limit = arbitrator->update_mem_bytes(0, 100 * 1024 * 1024);
    ASSERT_EQ(arbitrator->total_mem_bytes.load(), 100 * 1024 * 1024);
    ASSERT_GT(new_limit, 0);

    new_limit = arbitrator->update_mem_bytes(100 * 1024 * 1024, 0);
    ASSERT_EQ(new_limit, 0);
    ASSERT_EQ(arbitrator->total_mem_bytes.load(), 0);
}

TEST_F(ScannerContextTest, scanner_mem_share_arbitrator_proportional_sharing) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    double max_scan_ratio = 0.5;

    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, max_scan_ratio);

    int64_t limit1 = arbitrator->update_mem_bytes(0, 200 * 1024 * 1024);
    int64_t limit2 = arbitrator->update_mem_bytes(0, 300 * 1024 * 1024);

    ASSERT_LT(limit2, limit1);
    ASSERT_EQ(arbitrator->total_mem_bytes.load(), 500 * 1024 * 1024);
}

TEST_F(ScannerContextTest, scanner_mem_share_arbitrator_zero_ratio) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    double max_scan_ratio = 0.0;

    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, max_scan_ratio);

    ASSERT_GE(arbitrator->mem_limit, 1);
}

// ==================== MemLimiter Tests ====================
TEST_F(ScannerContextTest, scanner_mem_limiter_basic) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    ASSERT_EQ(limiter->get_estimated_block_mem_bytes(), 0);
    ASSERT_EQ(limiter->get_arb_scanner_mem_bytes(), 0);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_reestimated_block_mem_bytes) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    limiter->reestimated_block_mem_bytes(100 * 1024 * 1024);
    ASSERT_EQ(limiter->get_estimated_block_mem_bytes(), 100 * 1024 * 1024);

    limiter->reestimated_block_mem_bytes(200 * 1024 * 1024);
    ASSERT_EQ(limiter->get_estimated_block_mem_bytes(), 150 * 1024 * 1024);

    limiter->reestimated_block_mem_bytes(300 * 1024 * 1024);
    ASSERT_EQ(limiter->get_estimated_block_mem_bytes(), 200 * 1024 * 1024);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_reestimated_zero_value) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    limiter->reestimated_block_mem_bytes(100 * 1024 * 1024);
    ASSERT_EQ(limiter->get_estimated_block_mem_bytes(), 100 * 1024 * 1024);

    limiter->reestimated_block_mem_bytes(0);
    ASSERT_EQ(limiter->get_estimated_block_mem_bytes(), 100 * 1024 * 1024);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_available_scanner_count) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    limiter->update_mem_limit(400 * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(100 * 1024 * 1024);

    int count = limiter->available_scanner_count(0);
    ASSERT_GE(count, 1);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_serial_scan) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = true;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    limiter->update_mem_limit(400 * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(100 * 1024 * 1024);

    int count = limiter->available_scanner_count(0);
    ASSERT_GE(count, 1);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_update_running_tasks_count) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    ASSERT_EQ(limiter->update_running_tasks_count(5), 5);
    ASSERT_EQ(limiter->update_running_tasks_count(-2), 3);
    ASSERT_EQ(limiter->update_running_tasks_count(1), 4);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_update_open_tasks_count) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    ASSERT_EQ(limiter->update_open_tasks_count(1), 0);
    ASSERT_EQ(limiter->update_open_tasks_count(1), 1);
    ASSERT_EQ(limiter->update_open_tasks_count(-1), 2);
    ASSERT_EQ(limiter->update_open_tasks_count(-1), 1);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_update_arb_mem_bytes) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 4;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    limiter->update_arb_mem_bytes(100 * 1024 * 1024);
    ASSERT_EQ(limiter->get_arb_scanner_mem_bytes(), 100 * 1024 * 1024);

    limiter->update_arb_mem_bytes(1024 * 1024 * 1024);
    ASSERT_EQ(limiter->get_arb_scanner_mem_bytes(), mem_limit);
}

TEST_F(ScannerContextTest, scanner_mem_limiter_available_count_distribution) {
    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    int64_t parallelism = 3;
    bool serial_scan = false;
    int64_t mem_limit = 512 * 1024 * 1024;

    auto limiter = MemLimiter::create_shared(query_id, parallelism, serial_scan, mem_limit);

    limiter->update_mem_limit(500 * 1024 * 1024);
    limiter->reestimated_block_mem_bytes(100 * 1024 * 1024);

    int count0 = limiter->available_scanner_count(0);
    int count1 = limiter->available_scanner_count(1);
    int count2 = limiter->available_scanner_count(2);

    ASSERT_GE(count0, 1);
    ASSERT_GE(count1, 1);
    ASSERT_GE(count2, 1);
}

// ==================== ScannerContext with Memory Control Tests ====================
TEST_F(ScannerContextTest, scanner_context_with_adaptive_memory) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, arbitrator, limiter, 0, true, parallel_tasks);

    limiter->update_open_tasks_count(1);
    ASSERT_TRUE(scanner_context->_enable_adaptive_scanners);
    ASSERT_NE(scanner_context->_mem_share_arb, nullptr);
    ASSERT_NE(scanner_context->_scanner_mem_limiter, nullptr);
}

TEST_F(ScannerContextTest, scanner_context_adjust_scan_mem_limit) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, arbitrator, limiter, 0, true, parallel_tasks);

    int64_t old_mem = 100 * 1024 * 1024;
    int64_t new_mem = 200 * 1024 * 1024;
    scanner_context->_adjust_scan_mem_limit(old_mem, new_mem);

    limiter->update_open_tasks_count(1);
    ASSERT_GT(arbitrator->total_mem_bytes.load(), 0);
}

TEST_F(ScannerContextTest, scanner_context_reestimated_block_mem_bytes) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, arbitrator, limiter, 0, true, parallel_tasks);

    scanner_context->reestimated_block_mem_bytes(150 * 1024 * 1024);
    ASSERT_GT(limiter->get_estimated_block_mem_bytes(), 0);
    limiter->update_open_tasks_count(1);
}

TEST_F(ScannerContextTest, scanner_context_update_peak_running_scanner) {
    const int parallel_tasks = 2;
    auto scan_operator = std::make_unique<OlapScanOperatorX>(obj_pool.get(), tnode, 0, *descs,
                                                             parallel_tasks, TQueryCacheParam {});

    auto olap_scan_local_state =
            OlapScanLocalState::create_unique(state.get(), scan_operator.get());
    olap_scan_local_state->_parent = scan_operator.get();

    const int64_t limit = 100;

    OlapScanner::Params scanner_params;
    scanner_params.state = state.get();
    scanner_params.profile = profile.get();
    scanner_params.limit = limit;
    scanner_params.key_ranges = std::vector<OlapScanRange*>();

    std::shared_ptr<Scanner> scanner =
            OlapScanner::create_shared(olap_scan_local_state.get(), std::move(scanner_params));

    std::list<std::shared_ptr<ScannerDelegate>> scanners;
    for (int i = 0; i < 5; ++i) {
        scanners.push_back(std::make_shared<ScannerDelegate>(scanner));
    }

    TUniqueId query_id = state->get_query_ctx()->query_id();
    int64_t query_mem_limit = 1024 * 1024 * 1024;
    auto arbitrator = MemShareArbitrator::create_shared(query_id, query_mem_limit, 0.3);
    auto limiter = MemLimiter::create_shared(query_id, parallel_tasks, false,
                                             static_cast<int64_t>(query_mem_limit * 0.3));

    std::shared_ptr<ScannerContext> scanner_context = ScannerContext::create_shared(
            state.get(), olap_scan_local_state.get(), output_tuple_desc, false, scanners, limit,
            scan_dependency, &shared_limit, arbitrator, limiter, 0, true, parallel_tasks);

    scanner_context->update_peak_running_scanner(3);
    ASSERT_EQ(limiter->update_running_tasks_count(0), 3);
    limiter->update_open_tasks_count(1);
}

} // namespace doris
