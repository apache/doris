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

#include "storage/iterator/vertical_block_reader.h"

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/arena.h"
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
#include "storage/rowset/rowset_meta.h"
#include "testutil/test_config.h"

namespace doris {

class VerticalBlockReaderTestAccessor {
public:
    static void append_grouped_iterator_init_flags(const RowsetMeta& rowset_meta,
                                                   std::pair<int64_t, int64_t> segment_offsets,
                                                   size_t added_iterators,
                                                   std::vector<bool>* iterator_init_flags) {
        VerticalBlockReader::_append_grouped_iterator_init_flags(
                rowset_meta, segment_offsets, added_iterators, iterator_init_flags);
    }

    static std::vector<bool> grouped_iterator_init_flags(
            const RowsetMeta& rowset_meta, std::pair<int64_t, int64_t> segment_offsets,
            size_t added_iterators) {
        std::vector<bool> iterator_init_flags;
        append_grouped_iterator_init_flags(rowset_meta, segment_offsets, added_iterators,
                                           &iterator_init_flags);
        return iterator_init_flags;
    }
};

TEST(VerticalBlockReaderTest, GroupedIteratorInitFlagsForWholeRowset) {
    RowsetMeta rowset_meta;
    rowset_meta.set_num_segments(5);
    rowset_meta.set_segment_group_sizes({2, 2, 1});

    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {0, 0}, 5),
              std::vector<bool>({true, false, true, false, true}));
}

TEST(VerticalBlockReaderTest, GroupedIteratorInitFlagsForSegmentRange) {
    RowsetMeta rowset_meta;
    rowset_meta.set_num_segments(8);
    rowset_meta.set_segment_group_sizes({3, 2, 3});

    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {0, 3}, 3),
              std::vector<bool>({true, false, false}));
    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {1, 3}, 2),
              std::vector<bool>({true, false}));
    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {1, 2}, 1),
              std::vector<bool>({true}));
    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {1, 4}, 3),
              std::vector<bool>({true, false, true}));
    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {3, 5}, 2),
              std::vector<bool>({true, false}));
    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {4, 7}, 3),
              std::vector<bool>({true, true, false}));
    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {5, 8}, 3),
              std::vector<bool>({true, false, false}));
    EXPECT_EQ(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {7, 8}, 1),
              std::vector<bool>({true}));
}

TEST(VerticalBlockReaderTest, GroupedIteratorInitFlagsAppendToExistingFlags) {
    RowsetMeta rowset_meta;
    rowset_meta.set_num_segments(5);
    rowset_meta.set_segment_group_sizes({2, 2, 1});
    std::vector<bool> iterator_init_flags {false, true};

    VerticalBlockReaderTestAccessor::append_grouped_iterator_init_flags(rowset_meta, {1, 4}, 3,
                                                                        &iterator_init_flags);
    EXPECT_EQ(iterator_init_flags, std::vector<bool>({false, true, true, true, false}));

    VerticalBlockReaderTestAccessor::append_grouped_iterator_init_flags(rowset_meta, {4, 5}, 1,
                                                                        &iterator_init_flags);
    EXPECT_EQ(iterator_init_flags, std::vector<bool>({false, true, true, true, false, true}));
}

TEST(VerticalBlockReaderTest, GroupedIteratorInitFlagsRejectInvalidInput) {
    RowsetMeta rowset_meta;
    rowset_meta.set_num_segments(5);
    rowset_meta.set_segment_group_sizes({2, 2, 1});

    RowsetMetaPB invalid_group_layout_pb;
    invalid_group_layout_pb.set_rowset_id(1);
    invalid_group_layout_pb.set_num_segments(5);
    invalid_group_layout_pb.add_segment_group_sizes(2);
    invalid_group_layout_pb.add_segment_group_sizes(2);
    RowsetMeta invalid_group_layout;
    ASSERT_TRUE(invalid_group_layout.init_from_pb(invalid_group_layout_pb));

#ifndef NDEBUG
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
            {
                static_cast<void>(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(
                        rowset_meta, {1, 4}, 2));
            },
            "Check failed");
    EXPECT_DEATH(
            {
                static_cast<void>(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(
                        rowset_meta, {0, 6}, 6));
            },
            "Check failed");
    EXPECT_DEATH(
            {
                static_cast<void>(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(
                        invalid_group_layout, {0, 0}, 5));
            },
            "Check failed");
#else
    EXPECT_ANY_THROW(static_cast<void>(
            VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {1, 4}, 2)));
    EXPECT_ANY_THROW(static_cast<void>(
            VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(rowset_meta, {0, 6}, 6)));
    EXPECT_ANY_THROW(static_cast<void>(VerticalBlockReaderTestAccessor::grouped_iterator_init_flags(
            invalid_group_layout, {0, 0}, 5)));
#endif
}

namespace vertical_block_reader_tdigest_test {

AggregateFunctionPtr make_percentile_approx_union_fn() {
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nested = AggregateFunctionSimpleFactory::instance().get(
            "percentile_approx", {double_type, double_type}, double_type, false,
            BeExecVersionManager::get_newest_version(), {.column_names = {}});
    DCHECK(nested != nullptr);
    nested->set_version(BeExecVersionManager::get_newest_version());
    auto state_type = std::make_shared<DataTypeAggState>(
            DataTypes {double_type, double_type}, false, "percentile_approx",
            BeExecVersionManager::get_newest_version(), double_type);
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

} // namespace vertical_block_reader_tdigest_test

class VerticalBlockReaderAggStatePercentileTrackingTest : public testing::Test {
protected:
    static void init_reader(VerticalBlockReader& reader, const AggregateFunctionPtr& union_fn) {
        auto* place = new char[union_fn->size_of_data()];
        union_fn->create(place);
        reader._agg_functions.push_back(union_fn);
        reader._agg_places.push_back(place);
        reader._stored_data_columns.emplace_back(ColumnString::create());
        reader._stored_has_null_tag.push_back(false);
    }

    static void assert_live_digest_tracked(const VerticalBlockReader& reader,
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

DORIS_TEST_SUITE_CONFIG(VerticalBlockReaderAggStatePercentileTrackingTest) {
    config::crash_in_memory_tracker_inaccurate = true;
}

TEST_F(VerticalBlockReaderAggStatePercentileTrackingTest,
       CompactionTrackerTracksCrossBatchGroupAndClose) {
    SCOPED_INIT_THREAD_CONTEXT();
    constexpr size_t kSamplesPerRow = 128;
    const std::string p0 =
            vertical_block_reader_tdigest_test::serialize_partial(0.0, kSamplesPerRow);
    const std::string p1 = vertical_block_reader_tdigest_test::serialize_partial(
            static_cast<double>(kSamplesPerRow), kSamplesPerRow);
    const std::string p2 = vertical_block_reader_tdigest_test::serialize_partial(
            static_cast<double>(2 * kSamplesPerRow), kSamplesPerRow);
    const std::string p3 = vertical_block_reader_tdigest_test::serialize_partial(
            static_cast<double>(3 * kSamplesPerRow), kSamplesPerRow);

    auto union_fn = vertical_block_reader_tdigest_test::make_percentile_approx_union_fn();
    ASSERT_NE(union_fn, nullptr);

    auto compaction_tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::COMPACTION, "VerticalBlockReaderPercentileApproxCompaction");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(compaction_tracker);

    std::string merged_bytes;
    {
        VerticalBlockReader reader(nullptr);
        init_reader(reader, union_fn);
        MutableColumns target_columns;
        target_columns.emplace_back(ColumnString::create());

        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        const int64_t baseline = compaction_tracker->consumption();

        reader._stored_data_columns[0]->insert_data(p0.data(), p0.size());
        reader._stored_data_columns[0]->insert_data(p1.data(), p1.size());
        reader._update_agg_value(target_columns, 0, 1, /*is_close=*/false);

        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_GT(compaction_tracker->consumption(), baseline);
        assert_live_digest_tracked(reader, compaction_tracker);

        reader._stored_data_columns[0]->clear();
        reader._stored_data_columns[0]->insert_data(p2.data(), p2.size());
        reader._stored_data_columns[0]->insert_data(p3.data(), p3.size());
        reader._update_agg_value(target_columns, 0, 1, /*is_close=*/true);

        ASSERT_EQ(target_columns[0]->size(), 1);
        merged_bytes = target_columns[0]->get_data_at(0).to_string();
    }
    assert_tracker_clean(compaction_tracker);
    EXPECT_NEAR(vertical_block_reader_tdigest_test::finalize_serialized_state(
                        StringRef(merged_bytes.data(), merged_bytes.size())),
                static_cast<double>(4 * kSamplesPerRow - 1) / 2.0, 2.0);
}

TEST_F(VerticalBlockReaderAggStatePercentileTrackingTest,
       CompactionTrackerCleansUpDigestOnEarlyExit) {
    SCOPED_INIT_THREAD_CONTEXT();
    constexpr size_t kSamplesPerRow = 128;
    const std::string p0 =
            vertical_block_reader_tdigest_test::serialize_partial(0.0, kSamplesPerRow);
    const std::string p1 = vertical_block_reader_tdigest_test::serialize_partial(
            static_cast<double>(kSamplesPerRow), kSamplesPerRow);

    auto union_fn = vertical_block_reader_tdigest_test::make_percentile_approx_union_fn();
    ASSERT_NE(union_fn, nullptr);

    auto compaction_tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::COMPACTION, "VerticalBlockReaderPercentileApproxEarlyExit");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(compaction_tracker);

    {
        VerticalBlockReader reader(nullptr);
        init_reader(reader, union_fn);
        MutableColumns target_columns;
        target_columns.emplace_back(ColumnString::create());

        reader._stored_data_columns[0]->insert_data(p0.data(), p0.size());
        reader._stored_data_columns[0]->insert_data(p1.data(), p1.size());
        reader._update_agg_value(target_columns, 0, 1, /*is_close=*/false);
        assert_live_digest_tracked(reader, compaction_tracker);
    }
    assert_tracker_clean(compaction_tracker);
}

} // namespace doris
