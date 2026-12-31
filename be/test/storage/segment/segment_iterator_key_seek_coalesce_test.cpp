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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "cpp/sync_point.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/runtime_state.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/comparison_predicate.h"
#include "storage/row_cursor.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/schema.h"
#include "storage/segment/adaptive_row_selection.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/scoped_temp_dir.h"
#include "util/defer_op.h"
#include "util/uid_util.h"

namespace doris::segment_v2 {

class SegmentIteratorKeySeekCoalesceTest : public testing::Test {
protected:
    Status build_segment(int num_rows = 4096) {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_sort_type(SortType::LEXICAL);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(128);
        pb.set_next_column_unique_id(2);
        auto* key = pb.add_column();
        key->set_unique_id(0);
        key->set_name("k");
        key->set_type("INT");
        key->set_is_key(true);
        key->set_is_nullable(false);
        key->set_length(4);
        key->set_index_length(4);
        auto* value = pb.add_column();
        value->set_unique_id(1);
        value->set_name("id");
        value->set_type("INT");
        value->set_is_key(false);
        value->set_is_nullable(false);
        value->set_length(4);
        value->set_aggregation("NONE");

        _schema = std::make_shared<TabletSchema>();
        _schema->init_from_pb(pb);
        _schema->set_storage_page_size(4096);

        auto fs = io::global_local_filesystem();
        auto path = (_dir.path() / "coalesce.dat").string();
        io::FileWriterPtr file;
        RETURN_IF_ERROR(fs->create_file(path, &file));
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 128;
        TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options,
                                         nullptr);
        RETURN_IF_ERROR(writer.init());

        RowCursor row;
        RETURN_IF_ERROR(row.init_scan_key(
                _schema, {Field(PrimitiveType::TYPE_NULL), Field(PrimitiveType::TYPE_NULL)}));
        for (int rid = 0; rid < num_rows; ++rid) {
            // Even integers 0, 2, 4, ... leave odd integers between keys to exercise empty seeks.
            row.mutable_field(0) = Field::create_field<TYPE_INT>(rid * 2);
            row.mutable_field(1) = Field::create_field<TYPE_INT>(rid);
            RETURN_IF_ERROR(writer.append_row(row));
        }
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        RETURN_IF_ERROR(writer.finalize_columns(&index_size));
        RETURN_IF_ERROR(writer.finalize_footer(&file_size));
        RETURN_IF_ERROR(file->close());

        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        return Segment::open(fs, path, 100, 0, ids.next_id(), _schema, io::FileReaderOptions {},
                             &_segment);
    }

    Status init_key(RowCursor& key, int val) {
        return key.init_scan_key(_schema, {Field::create_field<TYPE_INT>(val)});
    }

    Status scan(StorageReadOptions& options, std::vector<int32_t>& ids) {
        options.runtime_state = &_state;
        options.use_page_cache = false;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        auto read_schema = std::make_shared<ReadSchema>(_schema->columns());
        std::unique_ptr<RowwiseIterator> iter;
        RETURN_IF_ERROR(_segment->new_iterator(read_schema, options, &iter));
        Block block = read_schema->create_read_block();
        while (true) {
            block.clear_column_data();
            auto st = iter->next_batch(&block);
            if (st.is<ErrorCode::END_OF_FILE>()) {
                break;
            }
            RETURN_IF_ERROR(st);
            const auto& id_col = assert_cast<const ColumnInt32&>(*block.get_by_position(1).column);
            for (size_t i = 0; i < block.rows(); ++i) {
                ids.push_back(id_col.get_element(i));
            }
        }
        return Status::OK();
    }

    test::ScopedTempDirectory _dir {"SegmentIteratorKeySeekCoalesceTest"};
    TabletSchemaSPtr _schema;
    std::shared_ptr<Segment> _segment;
    RuntimeState _state;
};

TEST_F(SegmentIteratorKeySeekCoalesceTest, DeferredIntReadsRespectKeyHolesAndPredicateRows) {
    ASSERT_TRUE(build_segment().ok());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    options.block_row_max = 2048;
    // The first batch crosses pages and misses two rows, one from the key ranges
    // and one from a residual predicate. The next batch is contiguous.
    RowCursor left, right;
    ASSERT_TRUE(init_key(left, 2 * 512).ok());
    ASSERT_TRUE(init_key(right, 2 * 514).ok());
    options.key_ranges.emplace_back(nullptr, true, &left, true);
    options.key_ranges.emplace_back(&right, true, nullptr, true);
    options.column_predicates = {
            std::make_shared<ComparisonPredicateBase<TYPE_INT, PredicateType::NE>>(
                    0, "k", Field::create_field<TYPE_INT>(2 * 1500))};

    auto block_predicate = AndBlockColumnPredicate::create_shared();
    block_predicate->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(options.column_predicates.front()));
    options.col_id_to_predicates.emplace(0, std::move(block_predicate));

    auto* sync_point = SyncPoint::get_instance();
    const bool was_enabled = sync_point->get_enable();
    sync_point->enable_processing();
    Defer restore_processing {[sync_point, was_enabled] {
        if (!was_enabled) {
            sync_point->disable_processing();
        }
    }};
    using Mode = AdaptiveRowSelection::Mode;
    std::vector<Mode> modes;
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "SegmentIterator::deferred_read",
            [&](auto&& args) { modes.push_back(try_any_cast<Mode>(args[0])); }, &guard);

    std::vector<int32_t> rows;
    auto status = scan(options, rows);
    ASSERT_TRUE(status.ok()) << status;
    std::vector<int32_t> expected;
    for (int i = 0; i < 4096; ++i) {
        if (i != 513 && i != 1500) {
            expected.push_back(i);
        }
    }
    EXPECT_EQ(rows, expected);
    EXPECT_EQ(modes, (std::vector<Mode> {Mode::RANGE_FILTER, Mode::RANGE}));
}

TEST_F(SegmentIteratorKeySeekCoalesceTest, CoalescesAdjacentOrderedSeeksIntoSingleInterval) {
    ASSERT_TRUE(build_segment().ok());
    constexpr int first = 1024;
    constexpr int count = 512;
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    std::vector<RowCursor> points(count);
    for (int i = 0; i < count; ++i) {
        ASSERT_TRUE(init_key(points[i], (first + i) * 2).ok());
        options.key_ranges.emplace_back(&points[i], true, &points[i], true);
    }

    auto* sync_point = SyncPoint::get_instance();
    const bool was_enabled = sync_point->get_enable();
    sync_point->enable_processing();
    Defer restore_processing {[sync_point, was_enabled] {
        if (!was_enabled) {
            sync_point->disable_processing();
        }
    }};
    size_t intervals = 0;
    size_t capacity = 0;
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "SegmentIterator::key_seek_ranges",
            [&](auto&& args) {
                intervals = try_any_cast<size_t>(args[0]);
                capacity = try_any_cast<size_t>(args[1]);
            },
            &guard);

    std::vector<int32_t> rows;
    std::vector<int32_t> expected(count);
    std::iota(expected.begin(), expected.end(), first);
    ASSERT_TRUE(scan(options, rows).ok());
    EXPECT_EQ(intervals, 1);
    EXPECT_LT(capacity, points.size());
    EXPECT_EQ(rows, expected);
    EXPECT_EQ(stats.rows_key_range_filtered, 4096 - count);
}

TEST_F(SegmentIteratorKeySeekCoalesceTest, UnionsDisjointUnorderedOverlappingAndEmptySeeks) {
    ASSERT_TRUE(build_segment().ok());
    constexpr int first = 1024;
    constexpr int last = 2048;
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    std::vector<RowCursor> points((last - first) / 2);
    for (int i = static_cast<int>(points.size()) - 1; i >= 0; --i) {
        ASSERT_TRUE(init_key(points[i], (first + 2 * i) * 2).ok());
        options.key_ranges.emplace_back(&points[i], true, &points[i], true);
    }
    // Reverse-ordered alternating points, a duplicate, a bridging half-open interval,
    // an empty half-open interval, and a point seek landing between existing keys.
    RowCursor lower;
    RowCursor upper;
    RowCursor missing;
    ASSERT_TRUE(init_key(lower, (first + 1) * 2).ok());
    ASSERT_TRUE(init_key(upper, (first + 4) * 2).ok());
    ASSERT_TRUE(init_key(missing, (first + 1) * 2 + 1).ok());
    options.key_ranges.emplace_back(&points.front(), true, &points.front(), true);
    options.key_ranges.emplace_back(&lower, true, &upper, false);
    options.key_ranges.emplace_back(&upper, true, &upper, false);
    options.key_ranges.emplace_back(&missing, true, &missing, true);

    std::vector<int32_t> expected;
    for (int id = first; id < last; ++id) {
        if (id < first + 4 || id % 2 == 0) {
            expected.push_back(id);
        }
    }
    std::vector<int32_t> rows;
    ASSERT_TRUE(scan(options, rows).ok());
    EXPECT_EQ(rows, expected);
    EXPECT_EQ(stats.rows_key_range_filtered, 4096 - static_cast<int64_t>(expected.size()));
}

TEST_F(SegmentIteratorKeySeekCoalesceTest, SingleRangeAndAllEmptySeeks) {
    ASSERT_TRUE(build_segment().ok());

    // Single range control
    {
        OlapReaderStatistics stats;
        StorageReadOptions options(stats);
        RowCursor lo;
        RowCursor hi;
        ASSERT_TRUE(init_key(lo, 1024 * 2).ok());
        ASSERT_TRUE(init_key(hi, 2048 * 2).ok());
        options.key_ranges.emplace_back(&lo, true, &hi, false);
        std::vector<int32_t> rows;
        std::vector<int32_t> expected(1024);
        std::iota(expected.begin(), expected.end(), 1024);
        ASSERT_TRUE(scan(options, rows).ok());
        EXPECT_EQ(rows, expected);
        EXPECT_EQ(stats.rows_key_range_filtered, 4096 - 1024);
    }

    // All empty seeks yield 0 rows and filter all 4096 rows
    {
        OlapReaderStatistics stats;
        StorageReadOptions options(stats);
        RowCursor missing1;
        RowCursor missing2;
        ASSERT_TRUE(init_key(missing1, 1001).ok());
        ASSERT_TRUE(init_key(missing2, 2001).ok());
        options.key_ranges.emplace_back(&missing1, true, &missing1, true);
        options.key_ranges.emplace_back(&missing2, true, &missing2, true);
        std::vector<int32_t> rows;
        ASSERT_TRUE(scan(options, rows).ok());
        EXPECT_TRUE(rows.empty());
        EXPECT_EQ(stats.rows_key_range_filtered, 4096);
    }
}

} // namespace doris::segment_v2
