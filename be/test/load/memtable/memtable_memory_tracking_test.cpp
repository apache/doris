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

#include <gtest/gtest.h>

#include <functional>
#include <limits>
#include <string>
#include <thread>
#include <utility>

#include "common/config.h"
#include "core/column/column_complex.h"
#include "core/column/column_string.h"
#include "core/value/quantile_state.h"
#include "exprs/aggregate/aggregate_function_min_max.h"
#include "load/delta_writer/delta_writer_context.h"
#include "load/memtable/memtable.h"
#include "load/memtable/memtable_flush_executor.h"
#include "load/memtable/memtable_writer.h"
#include "runtime/workload_management/resource_context.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/tdigest.h"

namespace doris {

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

DORIS_TEST_SUITE_CONFIG(QuantileMemTableTest) {
    config::crash_in_memory_tracker_inaccurate = true;
    config::enable_address_sanitizers_with_stack_trace = true;
}

static void verify_quantile_destinations(const QuantileState& source,
                                         std::unique_ptr<MemTable> first,
                                         std::unique_ptr<MemTable> second,
                                         const std::shared_ptr<MemTrackerLimiter>& load) {
    const auto cell = [](MemTable& table, size_t row) -> const QuantileState& {
        return assert_cast<const ColumnQuantileState&>(
                       *table._input_mutable_block.get_column_by_position(1))
                .get_element(row);
    };
    EXPECT_NE(source._tdigest_ptr, cell(*first, 0)._tdigest_ptr);
    EXPECT_EQ(cell(*first, 0)._tdigest_ptr, cell(*first, 1)._tdigest_ptr);
    EXPECT_NE(cell(*first, 0)._tdigest_ptr, cell(*second, 0)._tdigest_ptr);
    auto tracker = first->mem_tracker();
    EXPECT_GE(tracker->consumption(), 4096 * sizeof(Centroid));
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load->write_tracker());
        SCOPED_CONSUME_MEM_TRACKER(tracker);
        EXPECT_GT(cell(*first, 0).get_serialized_size(), 0);
    }
    std::thread destroyer([table = std::move(first)]() mutable { table.reset(); });
    destroyer.join();
    EXPECT_EQ(0, tracker->consumption());
    // Compressing either input before this union changes the median to 4094.5.
    QuantileState merged = cell(*second, 0);
    QuantileState singleton;
    singleton.add_value(4095);
    merged.merge(singleton);
    EXPECT_DOUBLE_EQ(4095, merged.get_value_by_percentile(0.5));
    second.reset();
    EXPECT_TRUE(load->write_tracker()->_address_sanitizers.empty());
    EXPECT_TRUE(load->write_tracker()->_error_address_sanitizers.empty());
}

static auto quantile_memtable_schema() {
    TabletSchemaPB pb;
    pb.set_keys_type(DUP_KEYS);
    testutil::add_column_pb(&pb, 0, "k", "INT", true, false);
    TabletColumn value(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                       FieldType::OLAP_FIELD_TYPE_QUANTILE_STATE, false, 1, 16);
    value.set_name("q");
    value.to_schema_pb(pb.add_column());
    auto tdesc = testutil::create_descriptor_table(
            {{.type = TYPE_INT, .column_name = "k", .nullable = false},
             {.type = TYPE_QUANTILE_STATE, .column_name = "q", .nullable = false}});
    return std::make_pair(std::move(pb), std::move(tdesc));
}

TEST(QuantileMemTableTest, SharesOnlyWithinOneDestinationBatch) {
    ScopedInitThreadContext context;
    auto resource = ResourceContext::create_shared();
    auto load = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, "quantile load");
    resource->memory_context()->set_mem_tracker(load);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);

    auto [pb, tdesc] = quantile_memtable_schema();
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(pb);
    ObjectPool pool;
    DescriptorTbl* desc = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, tdesc, &desc).ok());
    auto* tuple = desc->get_tuple_descriptor(0);
    Block input;
    for (const auto* slot : tuple->slots()) {
        input.insert({slot->get_empty_mutable_column(), slot->type(), slot->col_name()});
    }
    QuantileState source(2048);
    for (int i = 0; i < 4096; ++i) {
        source.add_value(i * 2);
    }
    ASSERT_TRUE(source._tdigest_ptr);
    TabletAddRowsPayload rows;
    {
        auto columns = input.mutate_columns_scoped();
        for (int32_t key = 0; key < 2; ++key) {
            columns.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key), 0);
            assert_cast<ColumnQuantileState&>(*columns.mutable_columns()[1]).insert_value(source);
            rows.row_idxs.push_back(key);
        }
    }
    auto make_table = [&](int id) {
        return std::make_unique<MemTable>(id, schema, &tuple->slots(), tuple, false, nullptr,
                                          resource);
    };
    auto first = make_table(1);
    auto second = make_table(2);
    ASSERT_TRUE(first->insert(&input, rows).ok());
    ASSERT_TRUE(second->insert(&input, rows).ok());
    verify_quantile_destinations(source, std::move(first), std::move(second), load);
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

    void init_string_writer(size_t value_size = 1024) {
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
        const std::string value(value_size, 'v');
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

TEST_F(MemTableWriterFailureTest, DigestCopyFailureDiscardsTableWithoutTruncatingColumns) {
    auto [pb, tdesc] = quantile_memtable_schema();
    ASSERT_NO_FATAL_FAILURE(init_writer(pb, tdesc));
    QuantileState source(2048);
    for (int i = 0; i < 4096; ++i) {
        source.add_value(i);
    }
    {
        auto columns = _input.mutate_columns_scoped();
        int32_t key = 1;
        columns.mutable_columns()[0]->insert_data(reinterpret_cast<const char*>(&key), 0);
        assert_cast<ColumnQuantileState&>(*columns.mutable_columns()[1]).insert_value(source);
    }
    _rows.row_idxs = {0};
    ASSERT_TRUE(_writer->write(&_input, _rows).ok());
    auto failed = _writer->_mem_table;
    auto tracker = failed->mem_tracker();
    auto write = failed->resource_ctx()->memory_context()->mem_tracker()->write_tracker();
    const auto refs = source._tdigest_ptr.use_count();
    // The columns fit a second row but copying 4096 pending samples exceeds the budget.
    const auto limit = write->limit();
    write->set_limit(write->consumption() + 16 * 1024);
    auto st = _writer->write(&_input, _rows);
    write->set_limit(limit);
    ASSERT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, st.code()) << st;
    EXPECT_NE(failed, _writer->_mem_table);
    // No column gets truncated on the way to discard. A pop_back on an unrelated
    // shredded VARIANT would materialize it while handling the allocation failure.
    EXPECT_EQ(2, failed->_input_mutable_block.rows());
    EXPECT_EQ(2, failed->_input_mutable_block.get_column_by_position(1)->size());
    EXPECT_EQ(refs + 1, source._tdigest_ptr.use_count());
    failed.reset();
    EXPECT_EQ(refs, source._tdigest_ptr.use_count());
    EXPECT_EQ(0, tracker->consumption());
    check_pressure_flush();
}

TEST_F(MemTableWriterFailureTest, PartialStringAppendDiscardsTableWithoutTruncatingColumns) {
    ASSERT_NO_FATAL_FAILURE(init_string_writer(3072));
    ASSERT_TRUE(_writer->write(&_input, _rows).ok());
    auto failed = _writer->_mem_table;
    auto tracker = failed->mem_tracker();
    auto write = failed->resource_ctx()->memory_context()->mem_tracker()->write_tracker();
    const auto& strings = assert_cast<const ColumnString&>(
            *failed->_input_mutable_block.get_column_by_position(1));
    // A second append fits the offsets but must grow the chars buffer.
    const size_t bytes = strings.get_chars().size();
    ASSERT_LT(strings.get_chars().capacity(), 2 * bytes);
    ASSERT_GE(strings.get_offsets().capacity(), 2 * strings.size());
    const auto limit = write->limit();
    write->set_limit(write->consumption() + 1);
    auto st = _writer->write(&_input, _rows);
    write->set_limit(limit);
    ASSERT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, st.code()) << st;
    EXPECT_NE(failed, _writer->_mem_table);
    EXPECT_EQ(2, strings.get_offsets().size());
    EXPECT_EQ(bytes, strings.get_chars().size());
    failed.reset();
    EXPECT_EQ(0, tracker->consumption());
    check_pressure_flush();
}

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

} // namespace doris
