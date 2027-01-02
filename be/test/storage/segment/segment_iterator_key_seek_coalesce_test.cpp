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

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <span>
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
#include "storage/key_range.h"
#include "storage/olap_common.h"
#include "storage/olap_tuple.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/schema.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/scoped_temp_dir.h"
#include "util/defer_op.h"
#include "util/uid_util.h"

namespace doris::segment_v2 {

class SegmentIteratorKeySeekCoalesceTest : public testing::Test {
protected:
    Status build_segment(int num_rows = 4096, KeysType keys_type = DUP_KEYS,
                         bool enable_mow = false) {
        TabletSchemaPB pb;
        pb.set_keys_type(keys_type);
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

        _segment.reset();
        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        const RowsetId rowset_id = ids.next_id();
        auto fs = io::global_local_filesystem();
        auto path = (_dir.path() / ("coalesce_" + rowset_id.to_string() + ".dat")).string();
        io::FileWriterPtr file;
        RETURN_IF_ERROR(fs->create_file(path, &file));
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 128;
        options.enable_unique_key_merge_on_write = enable_mow;
        TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options,
                                         nullptr);
        RETURN_IF_ERROR(writer.init());

        OlapTuple row({Field(PrimitiveType::TYPE_NULL), Field(PrimitiveType::TYPE_NULL)});
        for (int rid = 0; rid < num_rows; ++rid) {
            // Even integers 0, 2, 4, ... leave odd integers between keys to exercise empty seeks.
            row.get_field(0) = Field::create_field<TYPE_INT>(rid * 2);
            row.get_field(1) = Field::create_field<TYPE_INT>(rid);
            RETURN_IF_ERROR(writer.append_row(row));
        }
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        RETURN_IF_ERROR(writer.finalize_columns(&index_size));
        RETURN_IF_ERROR(writer.finalize_footer(&file_size));
        RETURN_IF_ERROR(file->close());

        return Segment::open(fs, path, 100, 0, rowset_id, _schema, io::FileReaderOptions {},
                             &_segment);
    }

    static OlapTuple make_key(int val) { return OlapTuple({Field::create_field<TYPE_INT>(val)}); }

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

TEST_F(SegmentIteratorKeySeekCoalesceTest, CoalescesAdjacentOrderedSeeksIntoSingleInterval) {
    ASSERT_TRUE(build_segment().ok());
    constexpr int first = 1024;
    constexpr int count = 512;
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    std::vector<KeyRange> ranges;
    ranges.reserve(count);
    for (int i = 0; i < count; ++i) {
        OlapTuple point = make_key((first + i) * 2);
        KeyRange range;
        range.lower = point;
        range.upper = std::move(point);
        range.include_lower = true;
        range.include_upper = true;
        ranges.push_back(std::move(range));
    }
    options.key_ranges = ranges;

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
    EXPECT_LT(capacity, ranges.size());
    EXPECT_EQ(rows, expected);
    EXPECT_EQ(stats.rows_key_range_filtered, 4096 - count);
}

TEST_F(SegmentIteratorKeySeekCoalesceTest, UnionsDisjointUnorderedOverlappingAndEmptySeeks) {
    ASSERT_TRUE(build_segment().ok());
    constexpr int first = 1024;
    constexpr int last = 2048;
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    const int num_points = (last - first) / 2;
    std::vector<KeyRange> ranges;
    ranges.reserve(num_points + 4);
    OlapTuple dup_point;
    for (int i = num_points - 1; i >= 0; --i) {
        OlapTuple point = make_key((first + 2 * i) * 2);
        if (i == 0) {
            dup_point = point;
        }
        KeyRange range;
        range.lower = point;
        range.upper = std::move(point);
        range.include_lower = true;
        range.include_upper = true;
        ranges.push_back(std::move(range));
    }
    // Reverse-ordered alternating points, a duplicate, a bridging half-open interval,
    // an empty half-open interval, and a point seek landing between existing keys.
    OlapTuple lower = make_key((first + 1) * 2);
    OlapTuple upper = make_key((first + 4) * 2);
    OlapTuple missing = make_key((first + 1) * 2 + 1);
    auto push_range = [&](OlapTuple lo, bool inc_lo, OlapTuple hi, bool inc_hi) {
        KeyRange range;
        range.lower = std::move(lo);
        range.upper = std::move(hi);
        range.include_lower = inc_lo;
        range.include_upper = inc_hi;
        ranges.push_back(std::move(range));
    };
    push_range(dup_point, true, std::move(dup_point), true);
    push_range(std::move(lower), true, upper, false);
    push_range(upper, true, std::move(upper), false);
    push_range(missing, true, std::move(missing), true);
    options.key_ranges = ranges;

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
        KeyRange range;
        range.lower = make_key(1024 * 2);
        range.upper = make_key(2048 * 2);
        range.include_lower = true;
        range.include_upper = false;
        options.key_ranges = std::span<const KeyRange>(&range, 1);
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
        std::array<KeyRange, 2> ranges;
        ranges[0].lower = make_key(1001);
        ranges[0].upper = ranges[0].lower;
        ranges[0].include_lower = true;
        ranges[0].include_upper = true;
        ranges[1].lower = make_key(2001);
        ranges[1].upper = ranges[1].lower;
        ranges[1].include_lower = true;
        ranges[1].include_upper = true;
        options.key_ranges = ranges;
        std::vector<int32_t> rows;
        ASSERT_TRUE(scan(options, rows).ok());
        EXPECT_TRUE(rows.empty());
        EXPECT_EQ(stats.rows_key_range_filtered, 4096);
    }
}

TEST_F(SegmentIteratorKeySeekCoalesceTest, UnboundedRanges) {
    for (bool is_mow : {false, true}) {
        SCOPED_TRACE(is_mow ? "UNIQUE_KEYS MoW PK index" : "DUP_KEYS short-key index");
        ASSERT_TRUE(build_segment(4096, is_mow ? UNIQUE_KEYS : DUP_KEYS, is_mow).ok());
        // Open-ended (-inf, 4] U [4093*2, +inf) selects [0, 1, 2, 4093, 4094, 4095].
        OlapReaderStatistics stats;
        StorageReadOptions options(stats);
        options.enable_unique_key_merge_on_write = is_mow;
        std::array<KeyRange, 2> ranges;
        ranges[0].upper = make_key(4);
        ranges[0].include_upper = true;
        ranges[1].lower = make_key(4093 * 2);
        ranges[1].include_lower = true;
        options.key_ranges = ranges;
        std::vector<int32_t> rows;
        ASSERT_TRUE(scan(options, rows).ok());
        if (is_mow) {
            EXPECT_NE(_segment->get_primary_key_index(), nullptr);
        }
        EXPECT_EQ(rows, (std::vector<int32_t> {0, 1, 2, 4093, 4094, 4095}));
    }
}

} // namespace doris::segment_v2
