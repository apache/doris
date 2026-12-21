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

#include "common/config.h"
#include "core/column/column_string.h"
#include "core/string_ref.h"
#include "exprs/aggregate/aggregate_function_percentile.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "storage/rowset/rowset_meta.h"
#include "testutil/percentile_approx.h"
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
    const std::string p0 = testutil::serialize_percentile_approx_partial(0.0, kSamplesPerRow);
    const std::string p1 = testutil::serialize_percentile_approx_partial(
            static_cast<double>(kSamplesPerRow), kSamplesPerRow);
    const std::string p2 = testutil::serialize_percentile_approx_partial(
            static_cast<double>(2 * kSamplesPerRow), kSamplesPerRow);
    const std::string p3 = testutil::serialize_percentile_approx_partial(
            static_cast<double>(3 * kSamplesPerRow), kSamplesPerRow);

    auto union_fn = testutil::make_percentile_approx_union();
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
    EXPECT_NEAR(testutil::read_serialized_percentile_approx(
                        StringRef(merged_bytes.data(), merged_bytes.size())),
                static_cast<double>(4 * kSamplesPerRow - 1) / 2.0, 2.0);
}

TEST_F(VerticalBlockReaderAggStatePercentileTrackingTest,
       CompactionTrackerCleansUpDigestOnEarlyExit) {
    SCOPED_INIT_THREAD_CONTEXT();
    constexpr size_t kSamplesPerRow = 128;
    const std::string p0 = testutil::serialize_percentile_approx_partial(0.0, kSamplesPerRow);
    const std::string p1 = testutil::serialize_percentile_approx_partial(
            static_cast<double>(kSamplesPerRow), kSamplesPerRow);

    auto union_fn = testutil::make_percentile_approx_union();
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
