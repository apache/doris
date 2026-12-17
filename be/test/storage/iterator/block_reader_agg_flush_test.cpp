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

// Verifies that BlockReader's aggregation buffer flush triggered by
// `_stored_row_ref.size() == batch_max_rows()` (block_reader.cpp:639) does not
// corrupt the final aggregated value when a single agg group spans multiple
// flush windows. Drives `_append_agg_data` / `_update_agg_data` directly.

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "storage/iterator/block_reader.h"
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

#include <gtest/gtest.h>

#include <memory>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_number.h"
#include "core/string_buffer.hpp"
#include "exprs/aggregate/aggregate_function_percentile.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_state_union.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"

namespace doris {

namespace {

// Builds a 2-column source block: key (Int64, all set to `key_value`) and value
// (Int64, set to 1..n_rows). The value column is what we aggregate over.
std::unique_ptr<Block> make_source_block(size_t n_rows, int64_t key_value) {
    auto block = Block::create_unique();
    auto key_type = std::make_shared<DataTypeInt64>();
    auto val_type = std::make_shared<DataTypeInt64>();

    auto key_col = ColumnInt64::create();
    auto val_col = ColumnInt64::create();
    for (size_t i = 0; i < n_rows; ++i) {
        key_col->insert_value(key_value);
        val_col->insert_value(static_cast<int64_t>(i + 1));
    }
    block->insert({std::move(key_col), key_type, "k"});
    block->insert({std::move(val_col), val_type, "v"});
    return block;
}

// Mirror BlockReader::_init_agg_state's _stored_data_columns sizing: cloned
// struct of the source block, pre-filled with `n_rows` default rows so that
// non-variable-length agg columns can be written via replace_column_data.
MutableColumns make_stored_columns(const Block& src_block, size_t n_rows) {
    auto block = src_block.create_same_struct_block(n_rows);
    return std::move(*block).mutate_columns();
}

MutableColumns make_target_columns() {
    MutableColumns cols;
    cols.push_back(ColumnInt64::create()); // key (untouched in this test)
    cols.push_back(ColumnInt64::create()); // agg result column
    return cols;
}

// Configure `reader` as if it had completed init() for an AGG_KEYS table with
// schema {key: Int64, value: Int64} and SUM aggregation over `value`.
void configure_reader_for_int64_sum(BlockReader& reader, const Block& src_block,
                                    size_t batch_max_rows) {
    reader._reader_context.batch_size = batch_max_rows;
    // Adaptive disabled so batch_max_rows() == _reader_context.batch_size.
    test::set_config(config::enable_adaptive_batch_size, false);

    // Column layout: [0]=key, [1]=agg value. Output layout matches input.
    reader._agg_columns_idx = {1};

    reader._stored_data_columns = make_stored_columns(src_block, batch_max_rows);
    reader._stored_has_null_tag.assign(reader._stored_data_columns.size(), false);
    reader._stored_has_variable_length_tag.assign(reader._stored_data_columns.size(), false);

    auto fn = AggregateFunctionSimpleFactory::instance().get(
            "sum", {std::make_shared<DataTypeInt64>()}, std::make_shared<DataTypeInt64>(),
            /*result_nullable=*/false, BeExecVersionManager::get_newest_version(),
            {.column_names = {}});
    ASSERT_TRUE(fn != nullptr);

    auto* place = new char[fn->size_of_data()];
    fn->create(place);
    reader._agg_functions.push_back(fn);
    reader._agg_places.push_back(place);
    // Destructor (BlockReader::~BlockReader) cleans up _agg_places.
}

int64_t read_int64(const IColumn& col, size_t row) {
    return assert_cast<const ColumnInt64&>(col).get_data()[row];
}

} // namespace

class BlockReaderAggFlushTest : public testing::Test {
protected:
};

// Sanity baseline: a single group whose size is below batch_max_rows triggers
// no mid-group flush. Verifies the test fixture itself is wired correctly.
TEST_F(BlockReaderAggFlushTest, NoMidGroupFlushAggregatesCorrectly) {
    constexpr size_t kBatchMaxRows = 16;
    constexpr size_t kRows = 5; // < batch_max_rows, only is_last flush fires

    BlockReader reader;
    auto src_block = make_source_block(kRows, /*key_value=*/42);
    configure_reader_for_int64_sum(reader, *src_block, kBatchMaxRows);

    auto target_columns = make_target_columns();

    for (size_t i = 0; i < kRows; ++i) {
        reader._next_row.block = std::shared_ptr<Block>(src_block.get(), [](Block*) {});
        reader._next_row.row_pos = static_cast<int>(i);
        reader._next_row.is_same = (i > 0);
        reader._append_agg_data(target_columns);
    }

    // is_last flush at i=4 already drained _stored_row_ref into the aggregator
    // without finalizing (because _last_agg_data_counter > 0).
    EXPECT_EQ(reader._stored_row_ref.size(), 0);
    EXPECT_EQ(reader._last_agg_data_counter, 0);

    // Mimic `_agg_key_next_block` end-of-group close.
    reader._agg_data_counters.push_back(reader._last_agg_data_counter);
    reader._last_agg_data_counter = 0;
    reader._update_agg_data(target_columns);

    ASSERT_EQ(target_columns[1]->size(), 1);
    EXPECT_EQ(read_int64(*target_columns[1], 0), 1 + 2 + 3 + 4 + 5);
}

// The interesting case: a single group of 10 rows with batch_max_rows=4 forces
// `_stored_row_ref.size() == batch_max_rows()` to fire mid-group at i=3 and
// i=7, plus an `is_last` flush at i=9. Final close must still emit the full
// sum 1..10 = 55.
TEST_F(BlockReaderAggFlushTest, PeriodicFlushPreservesAggregateAcrossWindows) {
    constexpr size_t kBatchMaxRows = 4;
    constexpr size_t kRows = 10;

    BlockReader reader;
    auto src_block = make_source_block(kRows, /*key_value=*/7);
    configure_reader_for_int64_sum(reader, *src_block, kBatchMaxRows);

    auto target_columns = make_target_columns();

    int flush_count = 0;
    int prev_size = 0;
    for (size_t i = 0; i < kRows; ++i) {
        reader._next_row.block = std::shared_ptr<Block>(src_block.get(), [](Block*) {});
        reader._next_row.row_pos = static_cast<int>(i);
        reader._next_row.is_same = (i > 0);
        reader._append_agg_data(target_columns);

        // A flush happens whenever _stored_row_ref shrinks (it's pushed to
        // first, then potentially cleared by _update_agg_data).
        int cur_size = static_cast<int>(reader._stored_row_ref.size());
        if (cur_size < prev_size + 1) {
            ++flush_count;
        }
        prev_size = cur_size;
    }

    // Expected flushes: at i=3 (size==4), i=7 (size==4), i=9 (is_last). The
    // final aggregated state must remain consistent across all three.
    EXPECT_GE(flush_count, 3) << "expected at least 3 mid/last flushes";
    EXPECT_EQ(reader._stored_row_ref.size(), 0);
    EXPECT_EQ(reader._last_agg_data_counter, 0);

    // Mimic `_agg_key_next_block` end-of-group close.
    reader._agg_data_counters.push_back(reader._last_agg_data_counter);
    reader._last_agg_data_counter = 0;
    reader._update_agg_data(target_columns);

    ASSERT_EQ(target_columns[1]->size(), 1);
    int64_t expected = 0;
    for (int64_t v = 1; v <= static_cast<int64_t>(kRows); ++v) {
        expected += v;
    }
    EXPECT_EQ(read_int64(*target_columns[1], 0), expected); // 55
}

// Stress: a single group long enough to trigger many full periodic flushes,
// followed by a group end. Catches off-by-one bugs in chunked aggregation.
TEST_F(BlockReaderAggFlushTest, PeriodicFlushManyWindowsSingleGroup) {
    constexpr size_t kBatchMaxRows = 4;
    constexpr size_t kRows = 100; // 25 full windows

    BlockReader reader;
    auto src_block = make_source_block(kRows, /*key_value=*/3);
    configure_reader_for_int64_sum(reader, *src_block, kBatchMaxRows);

    auto target_columns = make_target_columns();
    for (size_t i = 0; i < kRows; ++i) {
        reader._next_row.block = std::shared_ptr<Block>(src_block.get(), [](Block*) {});
        reader._next_row.row_pos = static_cast<int>(i);
        reader._next_row.is_same = (i > 0);
        reader._append_agg_data(target_columns);
    }
    reader._agg_data_counters.push_back(reader._last_agg_data_counter);
    reader._last_agg_data_counter = 0;
    reader._update_agg_data(target_columns);

    ASSERT_EQ(target_columns[1]->size(), 1);
    int64_t expected = static_cast<int64_t>(kRows) * (kRows + 1) / 2; // 5050
    EXPECT_EQ(read_int64(*target_columns[1], 0), expected);
}

namespace block_reader_tdigest_test {

AggregateFunctionPtr make_percentile_approx_union_fn(DataTypePtr* agg_state_type_out) {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nested = AggregateFunctionSimpleFactory::instance().get(
            "percentile_approx", {double_type, double_type}, double_type, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
    DCHECK(nested != nullptr);
    nested->set_version(BeExecVersionManager::get_newest_version());
    auto state_type = std::make_shared<DataTypeAggState>(
            DataTypes {double_type, double_type}, false, "percentile_approx",
            BeExecVersionManager::get_newest_version(), double_type);
    if (agg_state_type_out != nullptr) {
        *agg_state_type_out = state_type;
    }
    return AggregateStateUnion::create(nested, {state_type}, state_type);
}

std::string serialize_partial(double start_value, size_t count) {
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
        quantiles->insert_value(0.5);
    }
    const IColumn* cols[] = {values.get(), quantiles.get()};
    Arena arena;
    AggregateFunctionGuard guard(fn.get());
    fn->add_batch_single_place(count, guard.data(), cols, arena);
    auto out = ColumnString::create();
    fn->serialize_without_key_to_column(guard.data(), *out);
    return out->get_data_at(0).to_string();
}

double finalize_serialized_state(StringRef serialized) {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto fn = AggregateFunctionSimpleFactory::instance().get(
            "percentile_approx", {double_type, double_type}, double_type, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
    DCHECK(fn != nullptr);
    fn->set_version(BeExecVersionManager::get_newest_version());

    Arena arena;
    AggregateFunctionGuard guard(fn.get());
    VectorBufferReader reader(serialized);
    fn->deserialize(guard.data(), reader, arena);
    auto res = ColumnFloat64::create();
    fn->insert_result_into(guard.data(), *res);
    return res->get_element(0);
}

std::unique_ptr<Block> make_agg_state_source_block(const DataTypePtr& agg_state_type, size_t n_rows,
                                                   size_t samples_per_row, int64_t key_value) {
    auto block = Block::create_unique();
    auto key_col = ColumnInt64::create();
    auto val_col = ColumnString::create();
    for (size_t i = 0; i < n_rows; ++i) {
        key_col->insert_value(key_value);
        const std::string bytes =
                serialize_partial(static_cast<double>(i * samples_per_row), samples_per_row);
        val_col->insert_data(bytes.data(), bytes.size());
    }
    block->insert({std::move(key_col), std::make_shared<DataTypeInt64>(), "k"});
    block->insert({std::move(val_col), agg_state_type, "v"});
    return block;
}

} // namespace block_reader_tdigest_test

class BlockReaderAggStatePercentileTrackingTest : public testing::Test {
protected:
    static void configure_reader(BlockReader& reader, const AggregateFunctionPtr& union_fn,
                                 const Block& src_block, size_t batch_max_rows) {
        reader._reader_context.batch_size = batch_max_rows;
        reader._agg_columns_idx = {1};
        reader._stored_data_columns = make_stored_columns(src_block, batch_max_rows);
        reader._stored_has_null_tag.assign(reader._stored_data_columns.size(), false);
        reader._stored_has_variable_length_tag = {false, true};
        auto* place = new char[union_fn->size_of_data()];
        union_fn->create(place);
        reader._agg_functions.push_back(union_fn);
        reader._agg_places.push_back(place);
    }

    static MutableColumns make_agg_state_target_columns() {
        MutableColumns cols;
        cols.emplace_back(ColumnInt64::create());
        cols.emplace_back(ColumnString::create());
        return cols;
    }

    static void assert_live_digest_tracked(const BlockReader& reader,
                                           const std::shared_ptr<MemTrackerLimiter>& tracker) {
        const auto& live_state =
                *reinterpret_cast<const PercentileApproxState*>(reader._agg_places[0]);
        ASSERT_NE(live_state.digest, nullptr);
        ASSERT_NE(live_state.digest->unprocessed().data(), nullptr);
        EXPECT_TRUE(tracker->_address_sanitizers.contains(
                const_cast<Centroid*>(live_state.digest->unprocessed().data())));
    }

    static void assert_tracker_clean(const std::shared_ptr<MemTrackerLimiter>& tracker) {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_EQ(tracker->consumption(), 0);
        EXPECT_TRUE(tracker->_address_sanitizers.empty());
        EXPECT_TRUE(tracker->_error_address_sanitizers.empty());
    }
};

DORIS_TEST_SUITE_CONFIG(BlockReaderAggStatePercentileTrackingTest) {
    config::crash_in_memory_tracker_inaccurate = true;
}

TEST_F(BlockReaderAggStatePercentileTrackingTest,
       CompactionTrackerTracksDigestAcrossPeriodicFlushAndClose) {
    SCOPED_INIT_THREAD_CONTEXT();
    constexpr size_t kBatchMaxRows = 4;
    constexpr size_t kRows = 10;
    constexpr size_t kSamplesPerRow = 128;

    DataTypePtr agg_state_type;
    auto union_fn = block_reader_tdigest_test::make_percentile_approx_union_fn(&agg_state_type);
    ASSERT_NE(union_fn, nullptr);
    auto src_block = block_reader_tdigest_test::make_agg_state_source_block(
            agg_state_type, kRows, kSamplesPerRow, /*key_value=*/7);

    auto compaction_tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::COMPACTION, "BlockReaderPercentileApproxCompaction");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(compaction_tracker);
    test::set_config(config::enable_adaptive_batch_size, false);

    std::string final_state_bytes;
    {
        BlockReader reader;
        configure_reader(reader, union_fn, *src_block, kBatchMaxRows);
        auto target_columns = make_agg_state_target_columns();

        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        const int64_t baseline = compaction_tracker->consumption();

        for (size_t i = 0; i < kRows; ++i) {
            reader._next_row.block = std::shared_ptr<Block>(src_block.get(), [](Block*) {});
            reader._next_row.row_pos = static_cast<int>(i);
            reader._next_row.is_same = (i > 0);
            reader._append_agg_data(target_columns);
        }

        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_GT(compaction_tracker->consumption(), baseline);
        assert_live_digest_tracked(reader, compaction_tracker);

        reader._agg_data_counters.push_back(reader._last_agg_data_counter);
        reader._last_agg_data_counter = 0;
        reader._update_agg_data(target_columns);
        ASSERT_EQ(target_columns[1]->size(), 1);
        final_state_bytes = target_columns[1]->get_data_at(0).to_string();
    }
    assert_tracker_clean(compaction_tracker);
    EXPECT_NEAR(block_reader_tdigest_test::finalize_serialized_state(
                        StringRef(final_state_bytes.data(), final_state_bytes.size())),
                static_cast<double>(kRows * kSamplesPerRow - 1) / 2.0, 2.0);
}

TEST_F(BlockReaderAggStatePercentileTrackingTest, CompactionTrackerCleansUpDigestOnEarlyExit) {
    SCOPED_INIT_THREAD_CONTEXT();
    constexpr size_t kBatchMaxRows = 4;
    constexpr size_t kRows = 10;
    constexpr size_t kSamplesPerRow = 128;

    DataTypePtr agg_state_type;
    auto union_fn = block_reader_tdigest_test::make_percentile_approx_union_fn(&agg_state_type);
    ASSERT_NE(union_fn, nullptr);
    auto src_block = block_reader_tdigest_test::make_agg_state_source_block(
            agg_state_type, kRows, kSamplesPerRow, /*key_value=*/7);

    auto compaction_tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::COMPACTION, "BlockReaderPercentileApproxEarlyExit");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(compaction_tracker);
    test::set_config(config::enable_adaptive_batch_size, false);

    {
        BlockReader reader;
        configure_reader(reader, union_fn, *src_block, kBatchMaxRows);
        auto target_columns = make_agg_state_target_columns();

        for (size_t i = 0; i < kBatchMaxRows + 1; ++i) {
            reader._next_row.block = std::shared_ptr<Block>(src_block.get(), [](Block*) {});
            reader._next_row.row_pos = static_cast<int>(i);
            reader._next_row.is_same = (i > 0);
            reader._append_agg_data(target_columns);
        }
        assert_live_digest_tracked(reader, compaction_tracker);
    }
    assert_tracker_clean(compaction_tracker);
}

} // namespace doris
