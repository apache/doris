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

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <thread>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/object_pool.h"
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column_complex.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/string_buffer.hpp"
#include "core/value/quantile_state.h"
#include "cpp/sync_point.h"
#include "exprs/aggregate/aggregate_function_min_max.h"
#include "exprs/aggregate/aggregate_function_percentile.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_state_union.h"
#include "load/delta_writer/delta_writer_context.h"
#include "load/memtable/memtable.h"
#include "load/memtable/memtable_flush_executor.h"
#include "load/memtable/memtable_memory_limiter.h"
#include "load/memtable/memtable_writer.h"
#include "runtime/descriptors.h"
#include "runtime/memory/global_memory_arbitrator.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/resource_context.h"
#include "storage/olap_common.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/mem_info.h"
#include "util/tdigest.h"

namespace doris {

DORIS_TEST_CONFIG(MemTableQuantileStateTest, SharedRowsAndMergedDigestUseTaskLimiter) {
    config::mem_tracker_consume_min_size_bytes = 1;
    config::crash_in_memory_tracker_inaccurate = true;
}

static Status insert_shared_quantiles(const TupleDescriptor& tuple, MemTable& table,
                                      MemTable& sibling, bool separate_batches = false) {
    Block input;
    for (const auto* slot : tuple.slots()) {
        input.insert(ColumnWithTypeAndName(slot->get_empty_mutable_column(), slot->type(),
                                           slot->col_name()));
    }
    {
        auto columns = input.mutate_columns_scoped();
        columns.mutable_columns()[0]->insert_many_defaults(2);
        auto& values = assert_cast<ColumnQuantileState&>(*columns.mutable_columns()[1]);
        QuantileState state;
        for (int i = 0; i < 4096; ++i) {
            state.add_value(i);
        }
        values.get_data().assign(2, state);
    }
    TabletAddRowsPayload rows;
    rows.row_idxs = {0};
    RETURN_IF_ERROR(sibling.insert(&input, rows));
    if (separate_batches) {
        RETURN_IF_ERROR(table.insert(&input, rows));
        rows.row_idxs = {1};
    } else {
        rows.row_idxs = {0, 1};
    }
    RETURN_IF_ERROR(table.insert(&input, rows));
    const auto& source = assert_cast<const ColumnQuantileState&>(*input.get_by_position(1).column);
    for (auto* writer : {&table, &sibling}) {
        const auto& retained = assert_cast<const ColumnQuantileState&>(
                *writer->_input_mutable_block.get_column_by_position(1));
        EXPECT_EQ(source.get_element(0)._tdigest_ptr, retained.get_element(0)._tdigest_ptr);
    }
    EXPECT_EQ(5, source.get_element(0)._tdigest_ptr.use_count());
    return Status::OK();
}

static void check_merged_quantile(MemTable& table, MemTable& sibling, MemTrackerLimiter& load) {
    const auto before_merge = load.consumption();
    ASSERT_GT(before_merge, 0);
    table.shrink_memtable_by_agg();
    // The input is still held by the sibling. The duplicate key created a new digest.
    EXPECT_GT(load.consumption(), before_merge);
    const auto& merged = assert_cast<const ColumnQuantileState&>(
            *table._input_mutable_block.get_column_by_position(1));
    const auto& original = assert_cast<const ColumnQuantileState&>(
            *sibling._input_mutable_block.get_column_by_position(1));
    EXPECT_NE(merged.get_element(0)._tdigest_ptr, original.get_element(0)._tdigest_ptr);
    EXPECT_EQ(load.write_tracker()->consumption(),
              table.mem_tracker()->consumption() + sibling.mem_tracker()->consumption());
}

struct SharedQuantileFixture {
    std::shared_ptr<MemTrackerLimiter> load;
    std::shared_ptr<ResourceContext> resource;
    ObjectPool pool;
    const TupleDescriptor* tuple = nullptr;
    std::unique_ptr<MemTable> table;
    std::unique_ptr<MemTable> sibling;
};

static void init_quantile_tables(const std::string& label, SharedQuantileFixture& fx,
                                 KeysType model = AGG_KEYS, bool projected = false) {
    fx.load = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, label);
    fx.resource = ResourceContext::create_shared();
    fx.resource->memory_context()->set_mem_tracker(fx.load);
    TabletSchemaPB pb;
    pb.set_keys_type(model);
    testutil::add_column_pb(&pb, 0, "k", "INT", true, false);
    if (projected) {
        testutil::add_column_pb(&pb, 2, "omitted", "INT", false, false);
    }
    auto* q = pb.add_column();
    q->set_unique_id(1);
    q->set_name("q");
    q->set_type("QUANTILE_STATE");
    q->set_is_key(false);
    q->set_is_nullable(false);
    q->set_length(16);
    q->set_aggregation(model == AGG_KEYS ? "QUANTILE_UNION" : "NONE");
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(pb);
    auto desc = testutil::create_descriptor_table(
            {{.type = TYPE_INT, .column_name = "k", .nullable = false},
             {.type = TYPE_QUANTILE_STATE, .column_name = "q", .nullable = false}});
    DescriptorTbl* tbl = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&fx.pool, desc, &tbl).ok());
    auto* tuple = tbl->get_tuple_descriptor(0);
    fx.table = std::make_unique<MemTable>(1, schema, &tuple->slots(), tuple, model == UNIQUE_KEYS,
                                          nullptr, fx.resource, false);
    fx.sibling = std::make_unique<MemTable>(2, schema, &tuple->slots(), tuple, model == UNIQUE_KEYS,
                                            nullptr, fx.resource, false);
    fx.tuple = tuple;
}

static void init_shared_quantile_fixture(const std::string& label, SharedQuantileFixture& fx) {
    ASSERT_NO_FATAL_FAILURE(init_quantile_tables(label, fx));
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fx.load);
    ASSERT_TRUE(insert_shared_quantiles(*fx.tuple, *fx.table, *fx.sibling).ok());
}

static void flush_shared_quantiles(SharedQuantileFixture& fx, bool sibling_first) {
    if (sibling_first) {
        fx.table.swap(fx.sibling);
    }
    const auto first_tracker = fx.table->mem_tracker();
    std::thread flush([&] {
        SCOPED_ATTACH_TASK(fx.resource);
        fx.table.reset();
        EXPECT_EQ(0, first_tracker->consumption());
        EXPECT_GT(fx.load->consumption(), 0);
        fx.sibling.reset();
    });
    flush.join();
}

static void check_shared_quantile_release(bool sibling_first) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_shared_quantile_fixture("quantile-load", fx));
    const auto tracker = fx.table->mem_tracker();
    const auto sibling_tracker = fx.sibling->mem_tracker();
    ASSERT_NO_FATAL_FAILURE(check_merged_quantile(*fx.table, *fx.sibling, *fx.load));
    flush_shared_quantiles(fx, sibling_first);
    EXPECT_EQ(0, tracker->consumption());
    EXPECT_EQ(0, sibling_tracker->consumption());
    EXPECT_EQ(0, fx.load->write_tracker()->consumption());
    EXPECT_EQ(0, fx.load->consumption());
}

TEST(MemTableQuantileStateTest, SharedRowsAndMergedDigestUseTaskLimiter) {
    ASSERT_NO_FATAL_FAILURE(check_shared_quantile_release(true));
    ASSERT_NO_FATAL_FAILURE(check_shared_quantile_release(false));
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest, LoadAndFlushSampleDetachedDigestOnce) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(MemTableQuantileStateTest, LoadAndFlushSampleDetachedDigestOnce) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_shared_quantile_fixture("quantile-sampling", fx));
    const auto shared = fx.load->consumption();
    fx.table->shrink_memtable_by_agg();
    const auto detached = fx.load->consumption() - shared;
    ASSERT_GT(detached, 0);
    const auto write = fx.table->mem_tracker()->consumption();

    auto writer = std::make_shared<MemTableWriter>(WriteRequest {});
    writer->_is_init = true;
    writer->_mem_table = std::move(fx.table);
    MemTableMemoryLimiter limiter;
    ASSERT_TRUE(limiter.init(1LL << 30).ok());
    limiter.register_writer(writer);
    auto check_sample = [&] {
        limiter.refresh_mem_tracker();
        EXPECT_EQ(write + detached, limiter.mem_usage());
        EXPECT_EQ(write, limiter.write_memory_usage());
        // V1 adds this sample to the LOAD balance, which also includes the shared input.
        EXPECT_EQ(shared + write + detached, fx.load->consumption() + limiter.write_memory_usage());
    };
    check_sample();
    EXPECT_EQ(write + detached, limiter._active_mem_usage);
    auto frozen = std::move(writer->_mem_table);
    frozen->update_mem_type(MemType::WRITE_FINISHED);
    writer->_freezed_mem_tables.emplace_back(frozen);
    check_sample();
    EXPECT_EQ(write + detached, limiter._queue_mem_usage);
    frozen->update_mem_type(MemType::FLUSH);
    check_sample();
    EXPECT_EQ(write + detached, limiter._flush_mem_usage);
    frozen.reset();
    limiter.refresh_mem_tracker();
    EXPECT_EQ(0, limiter.write_memory_usage());
    EXPECT_EQ(0, limiter.mem_usage());
    EXPECT_EQ(shared, fx.load->consumption());
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest, DistinctInputsTriggerFlushAfterBatchRelease) {
    config::mem_tracker_consume_min_size_bytes = 1;
    config::enable_adaptive_write_buffer_size = false;
}

TEST(MemTableQuantileStateTest, DistinctInputsTriggerFlushAfterBatchRelease) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_quantile_tables("quantile-inputs", fx));
    auto& table = *fx.table;
    for (int batch = 0; batch < 2; ++batch) {
        const auto before = fx.load->consumption();
        {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fx.load);
            Block input;
            auto keys = ColumnInt32::create();
            auto values = ColumnQuantileState::create();
            // First batch: two aliases per digest. Second: four independent digests.
            const int copies = batch == 0 ? 2 : 1;
            for (int i = 0; i < 4; i += copies) {
                QuantileState value;
                for (int j = 0; j < 4096; ++j) {
                    value.add_value(j + i);
                }
                for (int row = i; row < i + copies; ++row) {
                    keys->insert_value(4 * batch + row);
                    values->insert_value(value);
                }
            }
            input.insert({std::move(keys), fx.tuple->slots()[0]->type(), "k"});
            input.insert({std::move(values), fx.tuple->slots()[1]->type(), "q"});
            TabletAddRowsPayload rows;
            rows.row_idxs = {0, 1, 2, 3};
            ASSERT_TRUE(table.insert(&input, rows).ok());
            // The current batch is still pinned outside the table.
            EXPECT_EQ(before, table.task_memory_usage());
        }
        const auto bytes = fx.load->consumption();
        ASSERT_GT(bytes, before);
        // The table now owns every reference to the digests, without any shrink.
        EXPECT_EQ(bytes, table.task_memory_usage());
        const auto total = table.write_memory_usage() + bytes;
        test::set_config(config::write_buffer_size, total + 1);
        EXPECT_FALSE(table.need_flush());
        test::set_config(config::write_buffer_size, total);
        EXPECT_TRUE(table.need_flush());
    }
    table.shrink_memtable_by_agg();
    EXPECT_EQ(8, table._row_in_blocks->size());
    EXPECT_EQ(fx.load->consumption(), table.task_memory_usage());
    fx.table.reset();
    fx.sibling.reset();
    EXPECT_EQ(0, fx.load->consumption());
    EXPECT_EQ(0, fx.load->write_tracker()->consumption());
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest, LastTableCountsAliasesAcrossBatchesOnce) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(MemTableQuantileStateTest, LastTableCountsAliasesAcrossBatchesOnce) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_quantile_tables("quantile-aliases", fx));
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fx.load);
        ASSERT_TRUE(insert_shared_quantiles(*fx.tuple, *fx.table, *fx.sibling,
                                            /*separate_batches=*/true)
                            .ok());
    }
    EXPECT_EQ(0, fx.table->task_memory_usage());
    EXPECT_EQ(0, fx.sibling->task_memory_usage());
    fx.sibling.reset();
    ASSERT_GT(fx.load->consumption(), 0);
    EXPECT_EQ(fx.load->consumption(), fx.table->task_memory_usage());
    fx.table.reset();
    EXPECT_EQ(0, fx.load->consumption());
    EXPECT_EQ(0, fx.load->write_tracker()->consumption());
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest, NativeValuesInNonAggregateTables) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(MemTableQuantileStateTest, NativeValuesInNonAggregateTables) {
    for (auto model : {DUP_KEYS, UNIQUE_KEYS}) {
        SharedQuantileFixture fx;
        ASSERT_NO_FATAL_FAILURE(
                init_quantile_tables("native-values", fx, model, model == UNIQUE_KEYS));
        {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fx.load);
            ASSERT_TRUE(insert_shared_quantiles(*fx.tuple, *fx.table, *fx.sibling).ok());
        }
        EXPECT_EQ(0, fx.table->task_memory_usage());
        fx.sibling.reset();
        ASSERT_GT(fx.load->consumption(), 0);
        EXPECT_EQ(fx.load->consumption(), fx.table->task_memory_usage());
    }
}

static Block make_quantile_input(const TupleDescriptor& tuple, int key, int samples,
                                 float compression) {
    Block input;
    auto keys = ColumnInt32::create();
    keys->insert_value(key);
    auto values = ColumnQuantileState::create();
    auto& value = values->get_data().emplace_back(compression);
    for (int j = 0; j < samples; ++j) {
        value.add_value(key + j);
    }
    input.insert({std::move(keys), tuple.slots()[0]->type(), "k"});
    input.insert({std::move(values), tuple.slots()[1]->type(), "q"});
    return input;
}

TEST(MemTableQuantileStateTest, SharedChecksScaleWithAppendedRows) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_quantile_tables("rollup", fx));
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    size_t checks = 0;
    sync->set_call_back(
            "MemTable::quantile_ownership_check", [&](auto&&) { ++checks; }, &guard);
    sync->enable_processing();
    Defer disable {[&] { sync->disable_processing(); }};
    constexpr size_t batches = 64;
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fx.load);
    for (int i = 0; i < batches; ++i) {
        auto input = make_quantile_input(*fx.tuple, i, 33, 32);
        TabletAddRowsPayload rows;
        rows.row_idxs = {0};
        for (auto* table : {fx.table.get(), fx.sibling.get()}) {
            ASSERT_TRUE(table->insert(&input, rows).ok());
            const auto usage = table->append_memory_usage();
            EXPECT_EQ(table->write_memory_usage(), usage);
            EXPECT_FALSE(table->need_agg(usage));
            EXPECT_FALSE(table->need_flush(usage));
        }
    }
    EXPECT_GE(checks, batches);
    EXPECT_LE(checks, 6 * batches);
    fx.sibling.reset();
    EXPECT_GT(fx.table->task_memory_usage(), 0);
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest, SiblingFlushChangesCapacity) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(MemTableQuantileStateTest, SiblingFlushChangesCapacity) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_shared_quantile_fixture("sibling-read", fx));
    const auto before = fx.load->consumption();
    {
        std::unique_ptr<Block> flush;
        ASSERT_TRUE(fx.sibling->to_block(&flush).ok());
        const auto& values =
                assert_cast<const ColumnQuantileState&>(*flush->get_by_position(1).column);
        EXPECT_GT(values.get_element(0).get_serialized_size(), 0);
        EXPECT_EQ(0, fx.table->task_memory_usage());
    }
    fx.sibling.reset();
    EXPECT_GT(fx.load->consumption(), before);
    const auto grown = fx.load->consumption();
    EXPECT_EQ(grown, fx.table->task_memory_usage());
    // A new batch promotes the old holder into the writer's bounded estimate.
    auto next = make_quantile_input(*fx.tuple, 1, 1, 2048);
    TabletAddRowsPayload rows;
    rows.row_idxs = {0};
    ASSERT_TRUE(fx.table->insert(&next, rows).ok());
    EXPECT_EQ(fx.table->write_memory_usage() + grown, fx.table->append_memory_usage());
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest, FinalFoldReplacesFlushSample) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(MemTableQuantileStateTest, FinalFoldReplacesFlushSample) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_quantile_tables("fold", fx));
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fx.load);
        TabletAddRowsPayload rows;
        rows.row_idxs = {0};
        // Release each batch before the next insert so the old sample contains
        // folded-in exclusive bytes, not just weak references to input rows.
        for (int i = 0; i < 24; ++i) {
            auto input = make_quantile_input(*fx.tuple, 0, 4096, 2048);
            ASSERT_TRUE(fx.table->insert(&input, rows).ok());
        }
    }
    const auto before = fx.table->append_memory_usage() - fx.table->write_memory_usage();
    auto writer = std::make_shared<MemTableWriter>(WriteRequest {});
    writer->_is_init = true;
    std::shared_ptr<MemTable> table = std::move(fx.table);
    table->update_mem_type(MemType::FLUSH);
    writer->_freezed_mem_tables.emplace_back(table);
    MemTableMemoryLimiter limiter;
    ASSERT_TRUE(limiter.init(1LL << 30).ok());
    limiter.register_writer(writer);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fx.load->write_tracker());
    SCOPED_CONSUME_MEM_TRACKER(table->mem_tracker());
    std::unique_ptr<Block> result;
    ASSERT_TRUE(table->to_block(&result).ok());
    ASSERT_EQ(1, result->rows());
    const auto& value = assert_cast<const ColumnQuantileState&>(*result->get_by_position(1).column)
                                .get_element(0);
    const auto live = value.digest_memory().bytes;
    ASSERT_GT(live, 0);
    ASSERT_GT(before, live);
    limiter.refresh_mem_tracker();
    EXPECT_EQ(table->write_memory_usage() + live, limiter._flush_mem_usage);
    EXPECT_EQ(live, table->task_memory_usage());
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest, DetachedDigestTriggersFlush) {
    config::mem_tracker_consume_min_size_bytes = 1;
    config::enable_adaptive_write_buffer_size = false;
}

TEST(MemTableQuantileStateTest, DetachedDigestTriggersFlush) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_shared_quantile_fixture("quantile-flush", fx));
    const int64_t shared = fx.load->consumption();
    ASSERT_GT(shared, 0);
    // Two input rows and a sibling table still share the same task-owned input.
    EXPECT_EQ(fx.table->mem_tracker()->consumption(), fx.table->memory_usage());
    EXPECT_EQ(fx.sibling->mem_tracker()->consumption(), fx.sibling->memory_usage());
    fx.table->shrink_memtable_by_agg();
    const int64_t detached = fx.load->consumption() - shared;
    ASSERT_GT(detached, 0);
    // The result column and the reinitialized accumulator reference the same new digest.
    const int64_t total = fx.table->mem_tracker()->consumption() + detached;
    EXPECT_EQ(total, fx.table->memory_usage());
    // Detaching leaves the original input reclaimable by the sibling alone.
    const auto& original = assert_cast<const ColumnQuantileState&>(
            *fx.sibling->_input_mutable_block.get_column_by_position(1));
    ASSERT_EQ(1, original.get_element(0)._tdigest_ptr.use_count());
    EXPECT_EQ(fx.sibling->mem_tracker()->consumption() + shared, fx.sibling->memory_usage());
    test::set_config(config::write_buffer_size, total + 1);
    EXPECT_FALSE(fx.table->need_flush());
    test::set_config(config::write_buffer_size, total);
    EXPECT_TRUE(fx.table->need_flush());

    // Grow the same group again. Only its replacement, not both generations, is live.
    Block input;
    auto keys = ColumnInt32::create();
    keys->insert_default();
    auto values = ColumnQuantileState::create();
    values->get_data().emplace_back().add_value(4096);
    auto& retained = fx.table->_input_mutable_block;
    input.insert({std::move(keys), retained.get_datatype_by_position(0), "k"});
    input.insert({std::move(values), retained.get_datatype_by_position(1), "q"});
    TabletAddRowsPayload rows;
    rows.row_idxs = {0};
    ASSERT_TRUE(fx.table->insert(&input, rows).ok());
    fx.table->shrink_memtable_by_agg();
    EXPECT_EQ(fx.table->mem_tracker()->consumption() + fx.load->consumption() - shared,
              fx.table->memory_usage());
    flush_shared_quantiles(fx, false);
    EXPECT_EQ(0, fx.load->consumption());
}

DORIS_TEST_CONFIG(MemTableQuantileStateTest,
                  ShrinkAggUsesAdoptedTaskReservationUnderProcessPressure) {
    config::mem_tracker_consume_min_size_bytes = 1;
    config::crash_in_memory_tracker_inaccurate = true;
    config::thread_wait_gc_max_milliseconds = 0;
}

static void run_reserved_shrink_under_pressure(SharedQuantileFixture& fx, int64_t reservation_bytes,
                                               Status* agg_status, int64_t* remaining_reserved,
                                               int64_t* consumption_with_reservation,
                                               int64_t* consumption_after_release) {
    ReservedMemoryToken token;
    Status reserve_status;
    std::thread producer([&] {
        SCOPED_ATTACH_TASK(fx.resource);
        reserve_status = thread_context()->thread_mem_tracker_mgr->try_reserve(reservation_bytes);
        if (reserve_status.ok()) {
            token = thread_context()->thread_mem_tracker_mgr->take_reserved_memory();
        }
    });
    producer.join();
    ASSERT_TRUE(reserve_status.ok()) << reserve_status.to_string();
    ASSERT_EQ(reservation_bytes, token.bytes());

    const int64_t saved_mem_limit = MemInfo::mem_limit();
    const int64_t saved_soft_limit = MemInfo::soft_mem_limit();
    std::thread writer([&] {
        SCOPED_ATTACH_TASK(fx.resource);
        auto* mgr = thread_context()->thread_mem_tracker_mgr.get();
        mgr->adopt_reserved_memory(std::move(token));
        Defer release_reserved {[&] { mgr->shrink_reserved(); }};
        Defer restore_limits {[&] {
            MemInfo::set_mem_limit_for_test(saved_mem_limit);
            MemInfo::set_soft_mem_limit_for_test(saved_soft_limit);
        }};
        // Leave enough process headroom for small write_tracker metadata, while forcing
        // the 32 KiB+ native TDigest COW allocation to rely on the adopted reservation.
        const int64_t tight_limit = GlobalMemoryArbitrator::process_memory_usage() + 16 * 1024;
        MemInfo::set_mem_limit_for_test(tight_limit);
        MemInfo::set_soft_mem_limit_for_test(tight_limit);

        ASSIGN_STATUS_IF_CATCH_EXCEPTION(fx.table->shrink_memtable_by_agg(), *agg_status);
        *remaining_reserved = mgr->reserved_mem();
        *consumption_with_reservation = fx.load->consumption();
        mgr->shrink_reserved();
        *consumption_after_release = fx.load->consumption();
    });
    writer.join();
}

TEST(MemTableQuantileStateTest, ShrinkAggUsesAdoptedTaskReservationUnderProcessPressure) {
    SharedQuantileFixture fx;
    ASSERT_NO_FATAL_FAILURE(init_shared_quantile_fixture("quantile-load-reserved", fx));

    constexpr int64_t kReservationBytes = 256 * 1024;
    const int64_t before_shrink = fx.load->consumption();
    Status agg_status;
    int64_t remaining_reserved = -1;
    int64_t consumption_with_reservation = -1;
    int64_t consumption_after_release = -1;
    ASSERT_NO_FATAL_FAILURE(run_reserved_shrink_under_pressure(
            fx, kReservationBytes, &agg_status, &remaining_reserved, &consumption_with_reservation,
            &consumption_after_release));

    {
        Defer cleanup_tables {[&] {
            std::thread cleanup([&] {
                SCOPED_ATTACH_TASK(fx.resource);
                fx.table.reset();
                fx.sibling.reset();
            });
            cleanup.join();
        }};

        ASSERT_TRUE(agg_status.ok()) << agg_status.to_string();
        EXPECT_GT(remaining_reserved, 0);
        EXPECT_LT(remaining_reserved, kReservationBytes);
        // Consuming from the adopted reservation must not double-count against load->consumption().
        EXPECT_EQ(before_shrink + kReservationBytes, consumption_with_reservation);
        EXPECT_GT(consumption_after_release, before_shrink);
        EXPECT_EQ(
                fx.load->write_tracker()->consumption(),
                fx.table->mem_tracker()->consumption() + fx.sibling->mem_tracker()->consumption());

        const auto& merged = assert_cast<const ColumnQuantileState&>(
                *fx.table->_input_mutable_block.get_column_by_position(1));
        const auto& original = assert_cast<const ColumnQuantileState&>(
                *fx.sibling->_input_mutable_block.get_column_by_position(1));
        EXPECT_NE(merged.get_element(0)._tdigest_ptr, original.get_element(0)._tdigest_ptr);
        EXPECT_EQ(4095, merged.get_element(0).get_value_by_percentile(1.0));
    }
    EXPECT_EQ(0, fx.load->reserved_consumption());
    EXPECT_EQ(0, fx.load->write_tracker()->consumption());
    EXPECT_EQ(0, fx.load->consumption());
}

class MemTableMemoryTrackingTest : public testing::TestWithParam<bool> {
protected:
    void SetUp() override {
        _thread_context = std::make_unique<ScopedInitThreadContext>();
        auto resource_ctx = ResourceContext::create_shared();
        resource_ctx->memory_context()->set_mem_tracker(MemTrackerLimiter::create_shared(
                MemTrackerLimiter::Type::LOAD, "MemTableMemoryTrackingTest"));

        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(UNIQUE_KEYS);
        testutil::add_column_pb(&schema_pb, 0, "k1", "INT", true, false);
        testutil::add_column_pb(&schema_pb, 1, "k2", "INT", true, false);
        testutil::add_column_pb(&schema_pb, 2, "v", "STRING", false, false)
                ->set_aggregation("REPLACE");
        schema_pb.add_cluster_key_uids(1);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(schema_pb);

        auto tdesc = testutil::create_descriptor_table(
                {{.type = TYPE_INT, .column_name = "k1", .nullable = false},
                 {.type = TYPE_INT, .column_name = "k2", .nullable = false},
                 {.type = TYPE_STRING, .column_name = "v", .nullable = false}});
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_TRUE(DescriptorTbl::create(&_pool, tdesc, &desc_tbl).ok());
        auto* tuple_desc = desc_tbl->get_tuple_descriptor(0);
        _memtable = std::make_unique<MemTable>(1, schema, &tuple_desc->slots(), tuple_desc, true,
                                               nullptr, resource_ctx, GetParam());
        for (const auto* slot : tuple_desc->slots()) {
            _input.insert(ColumnWithTypeAndName(slot->get_empty_mutable_column(), slot->type(),
                                                slot->col_name()));
        }
        auto columns = _input.mutate_columns_scoped();
        for (uint32_t i = 0; i < NUM_ROWS; ++i) {
            int32_t k1 = i;
            int32_t k2 = NUM_ROWS - i;
            columns.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&k1), 0);
            columns.mutable_columns()[1]->insert_data(reinterpret_cast<const char*>(&k2), 0);
            auto value = std::string(64, 'v') + std::to_string(i);
            columns.mutable_columns()[2]->insert_data(value.data(), value.size());
            _rows.row_idxs.push_back(i);
            if (GetParam()) {
                _rows.allocated_lsns.push_back(1000 + i);
            }
        }
    }

    void TearDown() override {
        auto tracker = _memtable->mem_tracker();
        auto write_tracker =
                _memtable->resource_ctx()->memory_context()->mem_tracker()->write_tracker();
        // Memtables can be destroyed by a flush worker instead of the inserting thread.
        std::thread destroyer([memtable = std::move(_memtable)]() mutable { memtable.reset(); });
        destroyer.join();
        EXPECT_EQ(tracker->consumption(), 0);
        EXPECT_TRUE(write_tracker->_address_sanitizers.empty());
        EXPECT_TRUE(write_tracker->_error_address_sanitizers.empty());
    }

    void check_sorted_output(const IColumn& primary_key, const IColumn& cluster_key) {
        for (uint32_t i = 0; i < NUM_ROWS; ++i) {
            EXPECT_EQ(primary_key.get_int(i), NUM_ROWS - 1 - i);
            EXPECT_EQ(cluster_key.get_int(i), i + 1);
            if (GetParam()) {
                EXPECT_EQ((*_memtable->_output_allocated_lsns)[i], 1000 + NUM_ROWS - 1 - i);
            }
        }
    }

    static constexpr uint32_t NUM_ROWS = 1024;
    std::unique_ptr<ScopedInitThreadContext> _thread_context;
    ObjectPool _pool;
    Block _input;
    TabletAddRowsPayload _rows;
    std::unique_ptr<MemTable> _memtable;
};

DORIS_TEST_SUITE_CONFIG(MemTableMemoryTrackingTest) {
    config::crash_in_memory_tracker_inaccurate = true;
    config::enable_address_sanitizers_with_stack_trace = true;
}

TEST_P(MemTableMemoryTrackingTest, BatchedAllocationDiagnostics) {
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
    auto write_tracker =
            _memtable->resource_ctx()->memory_context()->mem_tracker()->write_tracker();
    size_t stack_trace_bytes = 0;
    for (const auto& [address, allocation] : write_tracker->_address_sanitizers) {
        stack_trace_bytes += allocation.stack_trace.capacity();
    }
    RecordProperty("allocation_records", write_tracker->_address_sanitizers.size());
    RecordProperty("stack_trace_bytes", stack_trace_bytes);
    // cloud_p0 records an address and a stack trace for every Doris allocation.
    // Row storage must use a bounded number of allocations for a batch of 1024 rows.
    EXPECT_LT(write_tracker->_address_sanitizers.size(), 32);
}

TEST_P(MemTableMemoryTrackingTest, InsertAndReleaseRows) {
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
    const auto num_rows = _memtable->_row_in_blocks->size();
    ASSERT_EQ(num_rows, 2 * NUM_ROWS);
    const auto column_and_reference_bytes =
            _memtable->_input_mutable_block.allocated_bytes() +
            _memtable->_row_in_blocks->capacity() * sizeof(std::shared_ptr<RowInBlock>);
    // Do not assume a standard library's control block layout or allocator size class.
    EXPECT_GT(_memtable->memory_usage(),
              column_and_reference_bytes + num_rows * sizeof(RowInBlock));

    test::set_config(config::enable_adaptive_write_buffer_size, false);
    test::set_config(config::write_buffer_size,
                     column_and_reference_bytes + num_rows * sizeof(RowInBlock));
    EXPECT_TRUE(_memtable->need_flush());

    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
            _memtable->resource_ctx()->memory_context()->mem_tracker()->write_tracker());
    SCOPED_CONSUME_MEM_TRACKER(_memtable->mem_tracker());
    auto retained_row = _memtable->_row_in_blocks->front();
    std::weak_ptr<RowInBlock> weak_row = retained_row;
    const auto before_clear = _memtable->memory_usage();
    _memtable->_row_in_blocks->clear();
    const auto after_clear = _memtable->memory_usage();
    // The retained row keeps the first batch alive; the second batch is released.
    EXPECT_GT(before_clear - after_clear, NUM_ROWS * sizeof(RowInBlock));
    EXPECT_FALSE(_memtable->need_flush());
    EXPECT_EQ(retained_row->_row_pos, 0);
    EXPECT_EQ(retained_row->_allocated_lsn, GetParam() ? 1000 : 0);
    retained_row.reset();
    EXPECT_TRUE(weak_row.expired());
    // allocate_shared keeps the batch and control block allocation until the
    // final weak reference disappears.
    EXPECT_EQ(_memtable->memory_usage(), after_clear);
    weak_row.reset();
    EXPECT_GT(after_clear - _memtable->memory_usage(), NUM_ROWS * sizeof(RowInBlock));
}

TEST_P(MemTableMemoryTrackingTest, ClusterKeySortMemory) {
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
            _memtable->resource_ctx()->memory_context()->mem_tracker()->write_tracker());
    SCOPED_CONSUME_MEM_TRACKER(_memtable->mem_tracker());
    auto input = _memtable->_input_mutable_block.to_block();
    ASSERT_TRUE(_memtable->_put_into_output(input).ok());
    const auto before_sort = _memtable->memory_usage();
    auto sort_tracker = std::make_shared<MemTracker>();
    {
        SCOPED_CONSUME_MEM_TRACKER(sort_tracker);
        ASSERT_TRUE(_memtable->_sort_by_cluster_keys().ok());
    }
    // All row objects coexist during sorting, in addition to the reference array.
    EXPECT_GT(sort_tracker->peak_consumption(),
              NUM_ROWS * (sizeof(RowInBlock) + sizeof(std::shared_ptr<RowInBlock>)));
    EXPECT_EQ(_memtable->memory_usage(), before_sort);
    EXPECT_EQ(sort_tracker->consumption(), 0);
    check_sorted_output(*_memtable->_output_mutable_block.get_column_by_position(0),
                        *_memtable->_output_mutable_block.get_column_by_position(1));
    // A schema mismatch returns after allocating the temporary rows. Their memory must
    // still be released, together with the block that could not be sorted.
    const auto output_bytes = _memtable->_output_mutable_block.allocated_bytes();
    _memtable->_tablet_schema->_cluster_key_uids = {999};
    auto status = _memtable->_sort_by_cluster_keys();
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(_memtable->memory_usage(), before_sort - output_bytes);
}

TEST_P(MemTableMemoryTrackingTest, AggregateAndFlush) {
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
    for (int round = 0; round < 4; ++round) {
        {
            auto columns = _input.mutate_columns_scoped();
            auto& value_column = columns.mutable_columns()[2];
            value_column->clear();
            for (uint32_t i = 0; i < NUM_ROWS; ++i) {
                auto value = std::string(64, 'a' + round) + std::to_string(i);
                value_column->insert_data(value.data(), value.size());
            }
        }
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
                _memtable->resource_ctx()->memory_context()->mem_tracker()->write_tracker());
        SCOPED_CONSUME_MEM_TRACKER(_memtable->mem_tracker());
        std::weak_ptr<RowInBlock> previous_batch = _memtable->_row_in_blocks->front();
        ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
        std::weak_ptr<RowInBlock> inserted_batch = _memtable->_row_in_blocks->back();
        _memtable->shrink_memtable_by_agg();
        EXPECT_EQ(_memtable->_row_in_blocks->size(), NUM_ROWS);
        // Surviving rows must not pin batches containing merged-away rows.
        EXPECT_TRUE(previous_batch.expired());
        EXPECT_TRUE(inserted_batch.expired());
    }
    // Leave duplicate rows for the final aggregation during flush as well.
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());

    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
            _memtable->resource_ctx()->memory_context()->mem_tracker()->write_tracker());
    SCOPED_CONSUME_MEM_TRACKER(_memtable->mem_tracker());
    std::unique_ptr<Block> output;
    ASSERT_TRUE(_memtable->to_block(&output).ok());
    ASSERT_EQ(output->rows(), NUM_ROWS);
    check_sorted_output(*output->get_by_position(0).column, *output->get_by_position(1).column);
    for (uint32_t i = 0; i < NUM_ROWS; ++i) {
        EXPECT_EQ(output->get_by_position(2).column->get_data_at(i).to_string(),
                  std::string(64, 'd') + std::to_string(NUM_ROWS - 1 - i));
    }
    _memtable->_is_flush_success = true;
}

TEST_P(MemTableMemoryTrackingTest, SingleRowBatches) {
    _rows.row_idxs.resize(1);
    if (GetParam()) {
        _rows.allocated_lsns.resize(1);
    }
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
    ASSERT_TRUE(_memtable->insert(&_input, _rows).ok());
    _memtable->shrink_memtable_by_agg();
    ASSERT_EQ(_memtable->_row_in_blocks->size(), 1);

    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(
            _memtable->resource_ctx()->memory_context()->mem_tracker()->write_tracker());
    SCOPED_CONSUME_MEM_TRACKER(_memtable->mem_tracker());
    std::unique_ptr<Block> output;
    ASSERT_TRUE(_memtable->to_block(&output).ok());
    ASSERT_EQ(output->rows(), 1);
    EXPECT_EQ(output->get_by_position(0).column->get_int(0), 0);
    EXPECT_EQ(output->get_by_position(1).column->get_int(0), NUM_ROWS);
    EXPECT_EQ(output->get_by_position(2).column->get_data_at(0).to_string(),
              std::string(64, 'v') + "0");
    if (GetParam()) {
        EXPECT_EQ((*_memtable->_output_allocated_lsns)[0], 1000);
    }
    _memtable->_is_flush_success = true;
}

INSTANTIATE_TEST_SUITE_P(WithAndWithoutLsn, MemTableMemoryTrackingTest, testing::Bool());

TEST(MemTableMemoryTrackingAuxTest, TieMemoryTracking) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = std::make_shared<MemTracker>();
    SCOPED_CONSUME_MEM_TRACKER(tracker);
    {
        Tie empty(10, 10);
        EXPECT_EQ(tracker->consumption(), 0);
        Tie tie(10, 1034);
        EXPECT_GE(tracker->consumption(), 1024);
        EXPECT_EQ(tie[10], 1);
        EXPECT_EQ(tie[1033], 1);
    }
    EXPECT_EQ(tracker->consumption(), 0);
}

namespace {

template <bool fail_create, bool fail_add, bool fail_result = false>
struct TestStringMinData : AggregateFunctionMinData<SingleValueDataString> {
    using Base = AggregateFunctionMinData<SingleValueDataString>;
    using Base::change_if_better;

    static inline int created = 0;
    static inline int destroyed = 0;
    static inline int added = 0;

    TestStringMinData() {
        if constexpr (fail_create) {
            throw Exception(ErrorCode::MEM_ALLOC_FAILED, "injected aggregate constructor failure");
        }
        ++created;
    }

    ~TestStringMinData() { ++destroyed; }

    void change_if_better(const IColumn& column, size_t row_num, Arena& arena) {
        ++added;
        if constexpr (fail_add) {
            const auto old_probability = config::mem_alloc_fault_probability;
            Defer restore {[&]() {
                test::set_config(config::mem_alloc_fault_probability, old_probability);
            }};
            test::set_config(config::mem_alloc_fault_probability, 1.0);
            // Exercise the native MIN state's allocation of its owning string buffer.
            Base::change_if_better(column, row_num, arena);
        } else {
            Base::change_if_better(column, row_num, arena);
        }
    }

    void insert_result_into(IColumn& to) const {
        if constexpr (fail_result) {
            throw Exception(ErrorCode::INTERNAL_ERROR, "injected aggregate result failure");
        }
        Base::insert_result_into(to);
    }

    static void reset_counts() { created = destroyed = added = 0; }
};

} // namespace

class MemTableWriterFailureTest : public testing::Test {
protected:
    void SetUp() override { _thread_context = std::make_unique<ScopedInitThreadContext>(); }

    void TearDown() override {
        DebugPoints::instance()->remove("MemTable.insert.row_batch_allocation");
        DebugPoints::instance()->remove("MemTable.aggregate.row_batch_allocation");
        _writer.reset();
    }

    void init_writer(KeysType keys_type) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(keys_type);
        testutil::add_column_pb(&schema_pb, 0, "k", "INT", true, false);
        auto* value = testutil::add_column_pb(&schema_pb, 1, "v", "INT", false, false);
        if (keys_type == AGG_KEYS) {
            value->set_aggregation("SUM");
        }
        auto tdesc = testutil::create_descriptor_table(
                {{.type = TYPE_INT, .column_name = "k", .nullable = false},
                 {.type = TYPE_INT, .column_name = "v", .nullable = false}});
        init_writer(schema_pb, tdesc);
        auto columns = _input.mutate_columns_scoped();
        for (int32_t key : {2, 1, 1}) {
            int32_t value = 10;
            columns.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key), 0);
            columns.mutable_columns()[1]->insert_data(reinterpret_cast<const char*>(&value), 0);
        }
        _rows.row_idxs = {0, 1, 2};
    }

    void init_writer(const TabletSchemaPB& schema_pb, const TDescriptorTable& tdesc) {
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(schema_pb);
        DescriptorTbl* desc_tbl = nullptr;
        ASSERT_TRUE(DescriptorTbl::create(&_pool, tdesc, &desc_tbl).ok());
        auto* tuple_desc = desc_tbl->get_tuple_descriptor(0);
        WriteRequest req;
        req.tablet_id = 1;
        req.tuple_desc = tuple_desc;
        req.slots = &tuple_desc->slots();
        _writer = std::make_unique<MemTableWriter>(req);
        _writer->_tablet_schema = schema;
        _writer->_resource_ctx = ResourceContext::create_shared();
        _writer->_resource_ctx->memory_context()->set_mem_tracker(MemTrackerLimiter::create_shared(
                MemTrackerLimiter::Type::LOAD, "MemTableWriterFailureTest"));
        _writer->_reset_mem_table();
        // Only empty replacement memtables reach this token, so no pool or rowset is needed.
        _writer->_flush_token = FlushToken::create_shared(nullptr, nullptr);
        _writer->_is_init = true;
        for (const auto* slot : tuple_desc->slots()) {
            _input.insert(ColumnWithTypeAndName(slot->get_empty_mutable_column(), slot->type(),
                                                slot->col_name()));
        }
    }

    void check_insert_failure_state(MemTable* memtable, size_t column_bytes, size_t row_capacity) {
        EXPECT_EQ(memtable->_input_mutable_block.rows(), 4);
        // The appended columns and reference vector both fit their existing capacity.
        EXPECT_EQ(memtable->_input_mutable_block.allocated_bytes(), column_bytes);
        EXPECT_EQ(memtable->_row_in_blocks->size(), 3);
        EXPECT_EQ(memtable->_row_in_blocks->capacity(), row_capacity);
    }

    void check_repack_failure_state(MemTable* memtable) {
        EXPECT_EQ(memtable->_input_mutable_block.rows(), 2);
        EXPECT_EQ(memtable->_row_in_blocks->size(), 4);
        EXPECT_TRUE(memtable->_row_in_blocks->front()->has_init_agg());
    }

    void check_pressure_flush() {
        EXPECT_TRUE(_writer->_mem_table->empty());
        EXPECT_TRUE(_writer->_freezed_mem_tables.empty());
        // A pressure flush after the failed write must only see the empty replacement.
        EXPECT_TRUE(_writer->flush_async().ok());
        EXPECT_EQ(_writer->_flush_token->get_stats().flush_submit_count.load(), 0);
        EXPECT_EQ(_writer->_flush_token->get_stats().flush_finish_count.load(), 0);
    }

    void init_string_writer() {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(AGG_KEYS);
        testutil::add_column_pb(&schema_pb, 0, "k", "INT", true, false);
        testutil::add_column_pb(&schema_pb, 1, "v1", "STRING", false, false)
                ->set_aggregation("MIN");
        testutil::add_column_pb(&schema_pb, 2, "v2", "STRING", false, false)
                ->set_aggregation("MIN");
        auto tdesc = testutil::create_descriptor_table(
                {{.type = TYPE_INT, .column_name = "k", .nullable = false},
                 {.type = TYPE_STRING, .column_name = "v1", .nullable = false},
                 {.type = TYPE_STRING, .column_name = "v2", .nullable = false}});
        init_writer(schema_pb, tdesc);
        auto columns = _input.mutate_columns_scoped();
        int32_t key = 1;
        columns.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key), 0);
        const std::string value(1024, 'v');
        columns.mutable_columns()[1]->insert_data(value.data(), value.size());
        columns.mutable_columns()[2]->insert_data(value.data(), value.size());
        _rows.row_idxs = {0};
    }

    template <typename Data>
    void replace_string_min(int cid) {
        Data::reset_counts();
        auto function = std::make_shared<AggregateFunctionsSingleValue<Data>>(
                DataTypes {_input.get_by_position(cid).type});
        const auto& original = _writer->_mem_table->_agg_functions[cid];
        ASSERT_EQ(function->size_of_data(), original->size_of_data());
        ASSERT_EQ(function->align_of_data(), original->align_of_data());
        _writer->_mem_table->_agg_functions[cid] = std::move(function);
    }

    void check_aggregate_failure() {
        std::weak_ptr<MemTable> failed_memtable = _writer->_mem_table;
        auto tracker = _writer->_mem_table->mem_tracker();
        // An ordinary add-block worker enters write() without allocation exception handling.
        ASSERT_EQ(enable_thread_catch_bad_alloc, 0);
        test::set_config(config::enable_shrink_memory, true);
        test::set_config(config::write_buffer_size_for_agg, 0);
        Status status;
        ASSERT_NO_THROW(status = _writer->write(&_input, _rows));
        EXPECT_EQ(status.code(), ErrorCode::MEM_LIMIT_EXCEEDED);
        EXPECT_EQ(enable_thread_catch_bad_alloc, 0);
        ASSERT_TRUE(failed_memtable.expired());
        EXPECT_EQ(tracker->consumption(), 0);
        check_pressure_flush();
    }

    void check_failed_write(const std::string& point, bool during_insert, int error_code) {
        std::weak_ptr<MemTable> failed_memtable = _writer->_mem_table;
        auto tracker = _writer->_mem_table->mem_tracker();
        const auto column_bytes = _writer->_mem_table->_input_mutable_block.allocated_bytes();
        const auto row_capacity = _writer->_mem_table->_row_in_blocks->capacity();
        bool reached_allocation = false;
        std::function<void(MemTable*)> fail_allocation = [&](MemTable* memtable) {
            reached_allocation = true;
            if (during_insert) {
                check_insert_failure_state(memtable, column_bytes, row_capacity);
            } else {
                check_repack_failure_state(memtable);
            }
            throw Exception(error_code, "injected row allocation failure");
        };
        DebugPoints::instance()->add_with_callback(point, fail_allocation);
        _rows.row_idxs.resize(1);
        Status status;
        ASSERT_NO_THROW(status = _writer->write(&_input, _rows));
        EXPECT_TRUE(reached_allocation);
        EXPECT_EQ(status.code(), error_code == ErrorCode::MEM_ALLOC_FAILED
                                         ? ErrorCode::MEM_LIMIT_EXCEEDED
                                         : error_code);
        ASSERT_TRUE(failed_memtable.expired());
        EXPECT_EQ(tracker->consumption(), 0);
        check_pressure_flush();
    }

    std::unique_ptr<ScopedInitThreadContext> _thread_context;
    ObjectPool _pool;
    Block _input;
    TabletAddRowsPayload _rows;
    std::unique_ptr<MemTableWriter> _writer;
};

static void declare_mem_table_writer_failure_test_config() {
    config::enable_debug_points = true;
    config::enable_shrink_memory = false;
    config::enable_adaptive_write_buffer_size = false;
    config::write_buffer_size = std::numeric_limits<int64_t>::max();
}

DORIS_TEST_SUITE_CONFIG(MemTableWriterFailureTest) {
    declare_mem_table_writer_failure_test_config();
}

DORIS_TEST_SUITE_CONFIG(MemTableWriterAllocationFailureTest) {
    declare_mem_table_writer_failure_test_config();
}

class MemTableWriterAllocationFailureTest : public MemTableWriterFailureTest,
                                            public testing::WithParamInterface<int> {};

TEST_P(MemTableWriterAllocationFailureTest, InsertFailureDiscardsMemTableBeforePressureFlush) {
    init_writer(DUP_KEYS);
    ASSERT_TRUE(_writer->write(&_input, _rows).ok());
    check_failed_write("MemTable.insert.row_batch_allocation", true, GetParam());
}

TEST_P(MemTableWriterAllocationFailureTest, RepackFailureDiscardsMemTableBeforePressureFlush) {
    init_writer(AGG_KEYS);
    ASSERT_TRUE(_writer->write(&_input, _rows).ok());
    test::set_config(config::enable_shrink_memory, true);
    test::set_config(config::write_buffer_size_for_agg, 0);
    check_failed_write("MemTable.aggregate.row_batch_allocation", false, GetParam());
}

INSTANTIATE_TEST_SUITE_P(MemoryAndOtherErrors, MemTableWriterAllocationFailureTest,
                         testing::Values(ErrorCode::MEM_ALLOC_FAILED, ErrorCode::INTERNAL_ERROR));

TEST_F(MemTableWriterFailureTest, FirstStringAddFailureDestroysAllConstructedStates) {
    using First = TestStringMinData<false, true>;
    using Second = TestStringMinData<false, false>;
    init_string_writer();
    ASSERT_TRUE(_writer->write(&_input, _rows).ok());
    replace_string_min<First>(1);
    replace_string_min<Second>(2);
    check_aggregate_failure();
    EXPECT_EQ(First::created, 1);
    EXPECT_EQ(First::destroyed, 1);
    EXPECT_EQ(First::added, 1);
    EXPECT_EQ(Second::created, 1);
    EXPECT_EQ(Second::destroyed, 1);
    EXPECT_EQ(Second::added, 0);
}

TEST_F(MemTableWriterFailureTest, SecondStateCreateFailureDestroysOnlyCompletedPrefix) {
    using First = TestStringMinData<false, false>;
    using Second = TestStringMinData<true, false>;
    init_string_writer();
    ASSERT_TRUE(_writer->write(&_input, _rows).ok());
    replace_string_min<First>(1);
    replace_string_min<Second>(2);
    check_aggregate_failure();
    EXPECT_EQ(First::created, 1);
    EXPECT_EQ(First::destroyed, 1);
    EXPECT_EQ(First::added, 0);
    EXPECT_EQ(Second::created, 0);
    EXPECT_EQ(Second::destroyed, 0);
    EXPECT_EQ(Second::added, 0);
}

TEST_F(MemTableWriterFailureTest, LaterResultFailureLeavesAllStatesForRowCleanup) {
    using First = TestStringMinData<false, false>;
    using Second = TestStringMinData<false, false, true>;
    init_string_writer();
    {
        auto columns = _input.mutate_columns_scoped();
        int32_t key = 1;
        const std::string value(1024, 'v');
        columns.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key), 0);
        columns.mutable_columns()[1]->insert_data(value.data(), value.size());
        columns.mutable_columns()[2]->insert_data(value.data(), value.size());
    }
    _rows.row_idxs = {0, 1};
    ASSERT_TRUE(_writer->write(&_input, _rows).ok());
    replace_string_min<First>(1);
    replace_string_min<Second>(2);

    std::unique_ptr<Block> output;
    Status status = _writer->_mem_table->to_block(&output);
    EXPECT_EQ(status.code(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(First::destroyed, 0);
    EXPECT_EQ(Second::destroyed, 0);
    _writer->_mem_table.reset();
    EXPECT_EQ(First::created, 1);
    EXPECT_EQ(First::destroyed, 1);
    EXPECT_EQ(Second::created, 1);
    EXPECT_EQ(Second::destroyed, 1);
}

namespace memtable_tdigest_test {

std::string serialize_percentile_approx_partial(double start_value, size_t count, double quantile) {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto fn = AggregateFunctionSimpleFactory::instance().get(
            "percentile_approx", {double_type, double_type}, double_type, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
    DCHECK(fn != nullptr);
    fn->set_version(BeExecVersionManager::get_newest_version());

    auto values = ColumnFloat64::create();
    auto quantiles = ColumnFloat64::create();
    for (size_t i = 0; i < count; ++i) {
        values->insert_value(start_value + static_cast<double>(i));
        quantiles->insert_value(quantile);
    }
    const IColumn* cols[] = {values.get(), quantiles.get()};
    Arena arena;
    AggregateFunctionGuard state(fn.get());
    fn->add_batch_single_place(count, state.data(), cols, arena);
    auto out = ColumnString::create();
    fn->serialize_without_key_to_column(state.data(), *out);
    return out->get_data_at(0).to_string();
}

double read_serialized_percentile_approx(StringRef serialized) {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto fn = AggregateFunctionSimpleFactory::instance().get(
            "percentile_approx", {double_type, double_type}, double_type, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
    DCHECK(fn != nullptr);
    fn->set_version(BeExecVersionManager::get_newest_version());

    Arena arena;
    AggregateFunctionGuard state(fn.get());
    VectorBufferReader reader(serialized);
    fn->deserialize(state.data(), reader, arena);
    auto res_col = ColumnFloat64::create();
    fn->insert_result_into(state.data(), *res_col);
    return res_col->get_element(0);
}

void build_agg_state_schema(TabletSchemaPB* schema_pb, const std::string& function) {
    const bool quantile = function == "quantile_union";
    schema_pb->set_keys_type(AGG_KEYS);
    testutil::add_column_pb(schema_pb, 0, "k", "INT", true, false);
    ColumnPB* agg_col = schema_pb->add_column();
    agg_col->set_unique_id(1);
    agg_col->set_name("v");
    agg_col->set_type("AGG_STATE");
    agg_col->set_is_key(false);
    agg_col->set_is_nullable(false);
    agg_col->set_aggregation(function);
    agg_col->set_length(1);
    agg_col->set_index_length(0);
    agg_col->set_result_is_nullable(false);
    DataTypeFactory::instance()
            .create_data_type(quantile ? TYPE_QUANTILE_STATE : TYPE_DOUBLE, false)
            ->to_protobuf(agg_col->mutable_agg_state_result_type());
    agg_col->set_be_exec_version(BeExecVersionManager::get_newest_version());
    for (int i = 0; i < (quantile ? 1 : 2); ++i) {
        auto* arg = agg_col->add_children_columns();
        arg->set_unique_id(2 + i);
        arg->set_name("arg" + std::to_string(i));
        arg->set_type(quantile ? "QUANTILE_STATE" : "DOUBLE");
        arg->set_is_key(false);
        arg->set_is_nullable(false);
        arg->set_aggregation("NONE");
        arg->set_length(quantile ? 16 : 8);
    }
}

// Wraps AggregateStateUnion to enable fault injection specifically on the N-th add()
// so the first row populates a live TDigest and a later duplicate merge fails
// inside TDigest allocation rather than in earlier MemTable scratch vectors.
class FaultOnNthUnionAdd final : public AggregateStateUnion {
public:
    FaultOnNthUnionAdd(AggregateFunctionPtr nested, const DataTypes& args, DataTypePtr ret,
                       int fail_on_call)
            : AggregateStateUnion(std::move(nested), args, std::move(ret)),
              _fail_on_call(fail_on_call) {}

    void add(AggregateDataPtr __restrict place, const IColumn** columns, ssize_t row_num,
             Arena& arena) const override {
        ++_add_calls;
        if (_add_calls == _fail_on_call) {
            const auto old_prob = config::mem_alloc_fault_probability;
            Defer restore_prob {
                    [&] { test::set_config(config::mem_alloc_fault_probability, old_prob); }};
            test::set_config(config::mem_alloc_fault_probability, 1.0);
            AggregateStateUnion::add(place, columns, row_num, arena);
            return;
        }
        AggregateStateUnion::add(place, columns, row_num, arena);
    }

    int add_calls() const { return _add_calls; }

private:
    int _fail_on_call = 0;
    mutable int _add_calls = 0;
};

} // namespace memtable_tdigest_test

class MemTableAggStatePercentileTrackingTest : public testing::Test {
protected:
    void SetUp() override { _thread_context = std::make_unique<ScopedInitThreadContext>(); }

    struct MemTableBundle {
        std::shared_ptr<ResourceContext> resource_ctx;
        std::shared_ptr<MemTrackerLimiter> write_tracker;
        std::shared_ptr<MemTracker> mem_tracker;
        std::unique_ptr<MemTable> memtable;
        Block input;
    };

    MemTableBundle create_memtable(const std::string& label, const std::vector<int32_t>& keys,
                                   const std::vector<std::string>& partials,
                                   const std::string& function = "percentile_approx") {
        MemTableBundle bundle;
        bundle.resource_ctx = ResourceContext::create_shared();
        bundle.resource_ctx->memory_context()->set_mem_tracker(
                MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, label));
        bundle.write_tracker =
                bundle.resource_ctx->memory_context()->mem_tracker()->write_tracker();

        TabletSchemaPB schema_pb;
        memtable_tdigest_test::build_agg_state_schema(&schema_pb, function);
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(schema_pb);
        auto agg_state_type = DataTypeFactory::instance().create_data_type(schema->column(1));

        auto tdesc = testutil::create_descriptor_table(
                {{.type = TYPE_INT, .column_name = "k", .nullable = false},
                 {.type = TYPE_STRING, .column_name = "v", .nullable = false}});
        DescriptorTbl* desc_tbl = nullptr;
        EXPECT_TRUE(DescriptorTbl::create(&_pool, tdesc, &desc_tbl).ok());
        auto* tuple_desc = desc_tbl->get_tuple_descriptor(0);
        tuple_desc->slots()[1]->_type = agg_state_type;

        bundle.memtable = std::make_unique<MemTable>(1, schema, &tuple_desc->slots(), tuple_desc,
                                                     false, nullptr, bundle.resource_ctx, false);
        bundle.mem_tracker = bundle.memtable->mem_tracker();

        for (const auto* slot : tuple_desc->slots()) {
            bundle.input.insert(ColumnWithTypeAndName(slot->get_empty_mutable_column(),
                                                      slot->type(), slot->col_name()));
        }
        {
            auto cols = bundle.input.mutate_columns_scoped();
            for (size_t i = 0; i < keys.size(); ++i) {
                cols.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&keys[i]), 0);
                cols.mutable_columns()[1]->insert_data(partials[i].data(), partials[i].size());
            }
        }
        return bundle;
    }

    static void destroy_on_worker_thread(std::unique_ptr<MemTable> memtable) {
        std::thread worker([mt = std::move(memtable)]() mutable { mt.reset(); });
        worker.join();
    }

    static std::vector<std::string> make_three_partials(size_t samples_per_partial) {
        return {
                memtable_tdigest_test::serialize_percentile_approx_partial(0.0, samples_per_partial,
                                                                           0.5),
                memtable_tdigest_test::serialize_percentile_approx_partial(
                        static_cast<double>(samples_per_partial), samples_per_partial, 0.5),
                memtable_tdigest_test::serialize_percentile_approx_partial(
                        static_cast<double>(2 * samples_per_partial), samples_per_partial, 0.5),
        };
    }

    static void destroy_and_assert_clean(MemTableBundle& bundle) {
        destroy_on_worker_thread(std::move(bundle.memtable));
        EXPECT_EQ(bundle.mem_tracker->consumption(), 0);
        EXPECT_TRUE(bundle.write_tracker->_address_sanitizers.empty());
        EXPECT_TRUE(bundle.write_tracker->_error_address_sanitizers.empty());
    }

    int64_t measure_unique_key_usage(const std::vector<std::string>& partials,
                                     const TabletAddRowsPayload& rows) {
        auto bundle = create_memtable("MemTableAggStateUnique", {1, 2, 3}, partials);
        EXPECT_TRUE(bundle.memtable->insert(&bundle.input, rows).ok());
        bundle.memtable->shrink_memtable_by_agg();
        EXPECT_EQ(bundle.memtable->_row_in_blocks->size(), 3);
        EXPECT_FALSE(bundle.memtable->_row_in_blocks->front()->has_init_agg());
        const int64_t usage = bundle.memtable->memory_usage();
        destroy_and_assert_clean(bundle);
        return usage;
    }

    std::unique_ptr<ScopedInitThreadContext> _thread_context;
    ObjectPool _pool;
};

DORIS_TEST_SUITE_CONFIG(MemTableAggStatePercentileTrackingTest) {
    config::crash_in_memory_tracker_inaccurate = true;
    config::enable_address_sanitizers_with_stack_trace = true;
}

TEST_F(MemTableAggStatePercentileTrackingTest, SerializedQuantileUnionStaysOnWriteTracker) {
    auto partial = [](double sample) {
        QuantileState state;
        for (int i = 0; i < 4096; ++i) {
            state.add_value(sample);
        }
        auto encoded = ColumnString::create();
        VectorBufferWriter writer(*encoded);
        DataTypeQuantileState::serialize_as_stream(state, writer);
        writer.commit();
        return encoded->get_data_at(0).to_string();
    };
    auto bundle = create_memtable("serialized-quantile", {7, 7}, {partial(1), partial(3)},
                                  "quantile_union");
    auto& table = *bundle.memtable;
    ASSERT_EQ(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_QUANTILE_UNION,
              table._tablet_schema->column(1).aggregation());
    TabletAddRowsPayload rows;
    rows.row_idxs = {0, 1};
    ASSERT_TRUE(table.insert(&bundle.input, rows).ok());
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    int merges = 0;
    sync->set_call_back(
            "QuantileState::merge:source_locked",
            [&](auto&&) {
                ++merges;
                EXPECT_EQ(bundle.write_tracker.get(),
                          thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker());
                EXPECT_EQ(0, bundle.resource_ctx->memory_context()->mem_tracker()->consumption());
            },
            &guard);
    sync->enable_processing();
    Defer disable {[&] { sync->disable_processing(); }};
    table.shrink_memtable_by_agg();
    EXPECT_EQ(1, merges);
    EXPECT_EQ(0, table.task_memory_usage());
    ASSERT_EQ(1, table._row_in_blocks->size());
    EXPECT_EQ(bundle.mem_tracker->consumption(), table.memory_usage());
    const auto& result =
            assert_cast<const ColumnString&>(*table._input_mutable_block.get_column_by_position(1));
    VectorBufferReader reader(result.get_data_at(0));
    QuantileState merged;
    DataTypeQuantileState::deserialize_as_stream(merged, reader);
    EXPECT_DOUBLE_EQ(1, merged.get_value_by_percentile(0));
    EXPECT_DOUBLE_EQ(3, merged.get_value_by_percentile(1));
    destroy_and_assert_clean(bundle);
}

TEST_F(MemTableAggStatePercentileTrackingTest, DuplicateKeyAggTracksDigestBuffersAndFlushes) {
    constexpr size_t kSamplesPerPartial = 512;
    const auto partials = make_three_partials(kSamplesPerPartial);
    TabletAddRowsPayload rows;
    rows.row_idxs = {0, 1, 2};

    const int64_t unique_usage = measure_unique_key_usage(partials, rows);

    auto dup_bundle = create_memtable("MemTableAggStateDuplicate", {7, 7, 7}, partials);
    ASSERT_TRUE(dup_bundle.memtable->insert(&dup_bundle.input, rows).ok());
    dup_bundle.memtable->shrink_memtable_by_agg();
    ASSERT_EQ(dup_bundle.memtable->_row_in_blocks->size(), 1);
    auto* row = dup_bundle.memtable->_row_in_blocks->front().get();
    ASSERT_TRUE(row->has_init_agg());

    const auto& state = *reinterpret_cast<const PercentileApproxState*>(row->agg_places(1));
    ASSERT_NE(state.digest, nullptr);
    ASSERT_NE(state.digest->unprocessed().data(), nullptr);
    EXPECT_TRUE(dup_bundle.write_tracker->_address_sanitizers.contains(
            const_cast<Centroid*>(state.digest->unprocessed().data())));
    EXPECT_GT(dup_bundle.memtable->memory_usage(), unique_usage);
    EXPECT_GE(dup_bundle.memtable->memory_usage(),
              static_cast<int64_t>(dup_bundle.memtable->_input_mutable_block.allocated_bytes() +
                                   state.digest->unprocessed().capacity() * sizeof(Centroid)));

    Status flush_st;
    std::string merged_serialized;
    std::thread flusher([&]() {
        SCOPED_ATTACH_TASK(dup_bundle.resource_ctx);
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(dup_bundle.write_tracker);
        SCOPED_CONSUME_MEM_TRACKER(dup_bundle.mem_tracker);
        std::unique_ptr<Block> output;
        flush_st = dup_bundle.memtable->to_block(&output);
        if (flush_st.ok() && output != nullptr && output->rows() == 1) {
            merged_serialized = output->get_by_position(1).column->get_data_at(0).to_string();
            dup_bundle.memtable->_is_flush_success = true;
        }
        output.reset();
    });
    flusher.join();
    ASSERT_TRUE(flush_st.ok()) << flush_st;
    ASSERT_FALSE(merged_serialized.empty());
    EXPECT_NEAR(memtable_tdigest_test::read_serialized_percentile_approx(
                        StringRef(merged_serialized.data(), merged_serialized.size())),
                static_cast<double>(3 * kSamplesPerPartial - 1) / 2.0, 2.0);

    destroy_and_assert_clean(dup_bundle);
}

TEST_F(MemTableAggStatePercentileTrackingTest, CancelWithLiveDigestCleansUpOnWorkerThread) {
    constexpr size_t kSamplesPerPartial = 512;
    const auto partials = make_three_partials(kSamplesPerPartial);
    TabletAddRowsPayload rows;
    rows.row_idxs = {0, 1, 2};

    auto cancel_bundle = create_memtable("MemTableAggStateCancel", {9, 9, 9}, partials);
    ASSERT_TRUE(cancel_bundle.memtable->insert(&cancel_bundle.input, rows).ok());
    cancel_bundle.memtable->shrink_memtable_by_agg();
    ASSERT_TRUE(cancel_bundle.memtable->_row_in_blocks->front()->has_init_agg());
    destroy_and_assert_clean(cancel_bundle);
}

TEST_F(MemTableAggStatePercentileTrackingTest, AllocationFailureMidMergeCleansUpOnWorkerThread) {
    constexpr size_t kSamplesPerPartial = 512;
    const auto partials = make_three_partials(kSamplesPerPartial);
    TabletAddRowsPayload rows;
    rows.row_idxs = {0, 1, 2};

    auto fail_bundle = create_memtable("MemTableAggStateFail", {11, 11, 11}, partials);
    ASSERT_TRUE(fail_bundle.memtable->insert(&fail_bundle.input, rows).ok());
    auto orig_union =
            std::dynamic_pointer_cast<AggregateStateUnion>(fail_bundle.memtable->_agg_functions[1]);
    ASSERT_NE(orig_union, nullptr);
    auto fault_union = std::make_shared<memtable_tdigest_test::FaultOnNthUnionAdd>(
            orig_union->_function, orig_union->get_argument_types(), orig_union->get_return_type(),
            /*fail_on_call=*/2);
    fail_bundle.memtable->_agg_functions[1] = fault_union;

    Status fail_st;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(fail_bundle.write_tracker);
        SCOPED_CONSUME_MEM_TRACKER(fail_bundle.mem_tracker);
        std::unique_ptr<Block> output;
        fail_st = fail_bundle.memtable->to_block(&output);
    }
    EXPECT_EQ(fault_union->add_calls(), 2);
    EXPECT_EQ(fail_st.code(), ErrorCode::MEM_LIMIT_EXCEEDED);
    destroy_and_assert_clean(fail_bundle);
}

} // namespace doris
