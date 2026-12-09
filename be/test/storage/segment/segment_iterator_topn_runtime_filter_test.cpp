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

#include <algorithm>
#include <functional>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "cloud/config.h"
#include "common/config.h"
#include "common/consts.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/value/variant/variant_canonical.h"
#include "exec/common/variant_util.h"
#include "exec/pipeline/thrift_builder.h"
#include "exprs/score_runtime.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/cache/cached_remote_file_reader.h"
#include "io/cache/file_cache_common.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_predicate.h"
#include "runtime/thread_context.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/comparison_predicate.h"
#include "storage/predicate/null_predicate.h"
#include "storage/row_cursor.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_iterator.h"
#include "storage/segment/segment_prefetcher.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/segment/variant/binary_column_extract_iterator.h"
#include "storage/segment/variant/hierarchical_data_iterator.h"
#include "storage/tablet/tablet_schema_helper.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/variant_util.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

namespace doris::segment_v2 {
namespace {
constexpr auto kTestDir = "./ut_dir/topn_runtime_ranges";
constexpr int kRows = 131072;
constexpr int kBound = kRows / 2 - 1;
constexpr auto kDenseSelectorTestDir = "./ut_dir/dense_selector_integration";
constexpr int kDenseSelectorRows = 128;
constexpr int kDenseSelectorBlockRows = 32;
constexpr int kDenseSelectorLimit = 10;

struct ScanResult {
    std::vector<int32_t> ids;
    int64_t raw_rows = 0;
    int64_t pages = 0;
    int64_t range_filtered = 0;
};

class CountingNotNullPredicate final : public ColumnPredicate {
public:
    CountingNotNullPredicate(uint32_t column_id, std::string column_name)
            : ColumnPredicate(column_id, std::move(column_name), PrimitiveType::TYPE_INT) {}

    PredicateType type() const override { return PredicateType::IS_NOT_NULL; }

    std::shared_ptr<ColumnPredicate> clone(uint32_t column_id) const override {
        return std::make_shared<CountingNotNullPredicate>(column_id, _col_name);
    }

    int evaluate_calls() const { return _evaluate_calls; }

private:
    uint16_t _evaluate_inner(const IColumn& column, uint16_t* sel, uint16_t size) const override {
        ++_evaluate_calls;
        const auto* nullable = check_and_get_column<ColumnNullable>(column);
        if (nullable == nullptr || !nullable->has_null()) {
            return size;
        }
        uint16_t new_size = 0;
        for (uint16_t i = 0; i < size; ++i) {
            if (!nullable->is_null_at(sel[i])) {
                sel[new_size++] = sel[i];
            }
        }
        return new_size;
    }

    mutable int _evaluate_calls = 0;
};
} // namespace

class SegmentIteratorTopNRuntimeFilterTest : public testing::Test {
protected:
    void SetUp() override { set_up_segment(false); }

    void set_up_segment(bool with_nullable_value) {
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->delete_directory(kTestDir).ok());
        ASSERT_TRUE(fs->create_directory(kTestDir).ok());
        _tablet_schema = std::make_shared<TabletSchema>();
        _tablet_schema->append_column(*create_int_key(0, false));
        if (with_nullable_value) {
            _tablet_schema->append_column(*create_int_value(
                    1, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, true));
        }
        _tablet_schema->set_storage_page_size(4096);
        _schema = std::make_shared<ReadSchema>(
                std::vector<TabletColumnPtr> {_tablet_schema->columns()[0]});
        _slot._id = 0;
        _slot._col_name = _tablet_schema->column(0).name();
        _slot._type = std::make_shared<DataTypeInt32>();
        ASSERT_NO_FATAL_FAILURE(write_segment(with_nullable_value));
    }

    void TearDown() override {
        _reader.reset();
        _segment.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    void write_segment(bool with_nullable_value) {
        const auto path = std::string(kTestDir) + "/segment_7.dat";
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file;
        ASSERT_TRUE(fs->create_file(path, &file).ok());
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 1024;
        TestVerticalSegmentWriter writer(file.get(), 7, _tablet_schema, nullptr, nullptr, options,
                                         nullptr);
        ASSERT_TRUE(writer.init().ok());
        RowCursor row;
        std::vector<Field> fields(_tablet_schema->num_columns());
        fields[0] = Field::create_field<TYPE_INT>(0);
        ASSERT_TRUE(row.init_scan_key(_tablet_schema, std::move(fields)).ok());
        for (int rid = 0; rid < kRows; ++rid) {
            row.mutable_field(0) = Field::create_field<TYPE_INT>(rid);
            if (with_nullable_value && rid > 0) {
                row.mutable_field(1) = Field::create_field<TYPE_INT>(rid);
            }
            ASSERT_TRUE(writer.append_row(row).ok());
        }
        uint64_t index_size = 0;
        uint64_t file_size = 0;
        ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
        ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
        ASSERT_TRUE(file->close().ok());
        ASSERT_TRUE(Segment::open(fs, path, 100, 7, RowsetId {.version = 1}, _tablet_schema,
                                  io::FileReaderOptions {}, &_segment)
                            .ok());
    }

    void start(bool reverse = false, const Field& initial = Field(), bool with_hole = false,
               int batch_rows = 1024) {
        _reader.reset();
        _stats = OlapReaderStatistics {};
        auto target = TRuntimeFilterDescBuilder::get_default_expr();
        target.nodes[0].__set_type(create_type_desc(TYPE_INT));
        TTopnFilterDesc desc;
        desc.__set_source_node_id(10);
        desc.__set_is_asc(!reverse);
        desc.__set_null_first(false);
        desc.__set_target_node_id_to_target_expr({{20, target}});
        _predicate = std::make_unique<RuntimePredicate>(desc);
        ASSERT_TRUE(_predicate->init_target(20, {{0, &_slot}}, 0).ok());
        if (!initial.is_null()) {
            ASSERT_TRUE(_predicate->update(initial).ok());
        }
        StorageReadOptions options(_stats);
        options.runtime_state = &_state;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        options.block_row_max = batch_rows;
        options.read_orderby_key_reverse = reverse;
        if (with_hole) {
            options.row_ranges.add({0, 2048});
            options.row_ranges.add({4096, kRows});
        }
        options.column_predicates = {_predicate->get_predicate(20)};
        auto block_predicate = AndBlockColumnPredicate::create_shared();
        block_predicate->add_column_predicate(
                SingleColumnBlockPredicate::create_unique(options.column_predicates.front()));
        options.col_id_to_predicates.emplace(0, std::move(block_predicate));
        ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());
        _block = _schema->create_read_block();
    }

    Status read(std::vector<int32_t>* ids) {
        _block.clear_column_data();
        RETURN_IF_ERROR(_reader->next_batch(&_block));
        const auto& column = assert_cast<const ColumnInt32&>(*_block.get_by_position(0).column);
        ids->insert(ids->end(), column.get_data().begin(), column.get_data().end());
        return Status::OK();
    }

    void drain(std::vector<int32_t>* ids) {
        while (true) {
            const auto status = read(ids);
            if (status.is<ErrorCode::END_OF_FILE>()) {
                return;
            }
            ASSERT_TRUE(status.ok()) << status;
        }
    }

    void late_scan(bool reverse, bool dynamic, ScanResult* result, int batch_rows = 1024) {
        ASSERT_NO_FATAL_FAILURE(start(reverse, Field(), false, batch_rows));
        ASSERT_TRUE(read(&result->ids).ok());
        ASSERT_EQ(batch_rows, result->ids.size());
        auto* iterator = assert_cast<SegmentIterator*>(_reader.get());
        if (!dynamic) {
            // Preserve the old behavior as a control: current row predicates still update.
            iterator->_topn_runtime_filters.clear();
        }
        ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(reverse ? kBound + 1 : kBound))
                            .ok());
        ASSERT_NO_FATAL_FAILURE(drain(&result->ids));
        result->raw_rows = _stats.raw_rows_read;
        result->pages = _stats.total_pages_num;
        result->range_filtered = _stats.rows_stats_rp_filtered;
    }

    void expect_same_scan_result(const ScanResult& baseline, const ScanResult& dynamic) {
        EXPECT_EQ(dynamic.ids, baseline.ids);
        EXPECT_EQ(kRows / 2, dynamic.ids.size());
        EXPECT_EQ(kRows, baseline.raw_rows);
        EXPECT_LT(dynamic.raw_rows, baseline.raw_rows);
        EXPECT_LT(dynamic.pages, baseline.pages);
        EXPECT_EQ(kRows - dynamic.raw_rows, dynamic.range_filtered);
        const std::set<int32_t> unique(dynamic.ids.begin(), dynamic.ids.end());
        EXPECT_EQ(unique.size(), dynamic.ids.size());
    }

    void check_late_scan(bool reverse) {
        ScanResult baseline;
        ScanResult dynamic;
        ASSERT_NO_FATAL_FAILURE(late_scan(reverse, false, &baseline));
        ASSERT_NO_FATAL_FAILURE(late_scan(reverse, true, &dynamic));
        expect_same_scan_result(baseline, dynamic);
        RecordProperty(reverse ? "reverse_raw_rows" : "forward_raw_rows",
                       std::to_string(dynamic.raw_rows));
        RecordProperty(reverse ? "reverse_pages" : "forward_pages", std::to_string(dynamic.pages));
        RecordProperty("baseline_raw_rows", std::to_string(baseline.raw_rows));
        RecordProperty("baseline_pages", std::to_string(baseline.pages));
    }

    TabletSchemaSPtr _tablet_schema;
    ReadSchemaSPtr _schema;
    std::shared_ptr<Segment> _segment;
    std::unique_ptr<RowwiseIterator> _reader;
    std::unique_ptr<RuntimePredicate> _predicate;
    SlotDescriptor _slot;
    OlapReaderStatistics _stats;
    MockRuntimeState _state;
    Block _block;
};

TEST_F(SegmentIteratorTopNRuntimeFilterTest, LateArrivalSkipsPagesAndMatchesRowFiltering) {
    ASSERT_NO_FATAL_FAILURE(check_late_scan(false));
    ASSERT_NO_FATAL_FAILURE(check_late_scan(true));
}

TEST_F(SegmentIteratorTopNRuntimeFilterTest, RebuildingRefreshesCachedBitmapCardinality) {
    for (const bool reverse : {false, true}) {
        SCOPED_TRACE(reverse);
        ASSERT_NO_FATAL_FAILURE(start(reverse));
        std::vector<int32_t> ids;
        ASSERT_TRUE(read(&ids).ok());
        const auto consumed = ids.size();
        auto* iterator = assert_cast<SegmentIterator*>(_reader.get());
        EXPECT_EQ(kRows, iterator->_row_bitmap_cardinality);

        ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(reverse ? kBound + 1 : kBound))
                            .ok());
        ASSERT_TRUE(iterator->_update_topn_runtime_filter_ranges().ok());
        EXPECT_EQ(kRows / 2 - consumed, iterator->_row_bitmap_cardinality);
        EXPECT_EQ(iterator->_row_bitmap.cardinality(), iterator->_row_bitmap_cardinality);
        ASSERT_TRUE(read(&ids).ok());
        EXPECT_EQ(2 * consumed, ids.size());
    }
}

TEST_F(SegmentIteratorTopNRuntimeFilterTest, RebuildingInsideAPageKeepsOnlyItsUnreadRows) {
    for (const bool reverse : {false, true}) {
        ScanResult result;
        ASSERT_NO_FATAL_FAILURE(late_scan(reverse, true, &result, 127));
        const std::set<int32_t> unique(result.ids.begin(), result.ids.end());
        EXPECT_EQ(kRows / 2, result.ids.size());
        EXPECT_EQ(unique.size(), result.ids.size());
        EXPECT_EQ(reverse ? kBound + 1 : 0, *unique.begin());
        EXPECT_EQ(reverse ? kRows - 1 : kBound, *unique.rbegin());
    }
}

TEST_F(SegmentIteratorTopNRuntimeFilterTest, TighteningWaitsUntilRawRowThresholdIsExceeded) {
    ASSERT_NO_FATAL_FAILURE(start(false, Field::create_field<TYPE_INT>(kRows)));
    std::vector<int32_t> ids;
    for (int batch = 0; batch < 40; ++batch) {
        ASSERT_TRUE(read(&ids).ok());
    }
    ASSERT_EQ(40960, _stats.raw_rows_read);
    ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(kBound)).ok());
    ASSERT_TRUE(read(&ids).ok());
    EXPECT_EQ(0, _stats.rows_stats_rp_filtered);
    ASSERT_TRUE(read(&ids).ok());
    EXPECT_GT(_stats.rows_stats_rp_filtered, 0);
    ASSERT_NO_FATAL_FAILURE(drain(&ids));
    EXPECT_EQ(kRows / 2, ids.size());
    EXPECT_EQ(std::set<int32_t>(ids.begin(), ids.end()).size(), ids.size());
}

TEST_F(SegmentIteratorTopNRuntimeFilterTest, UpdatesAtEofDoNotRewindOrCountConsumedRows) {
    ScanResult result;
    ASSERT_NO_FATAL_FAILURE(late_scan(false, true, &result));
    const auto before = _stats.rows_stats_rp_filtered;
    ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(1)).ok());
    auto* iterator = assert_cast<SegmentIterator*>(_reader.get());
    ASSERT_TRUE(iterator->_update_topn_runtime_filter_ranges().ok());
    EXPECT_EQ(before, _stats.rows_stats_rp_filtered);
    EXPECT_EQ(kRows / 2, result.ids.size());
}

TEST_F(SegmentIteratorTopNRuntimeFilterTest, RebuildingPreservesHolesFromInitialRestrictions) {
    ASSERT_NO_FATAL_FAILURE(start(false, Field(), true));
    std::vector<int32_t> ids;
    ASSERT_TRUE(read(&ids).ok());
    ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(8191)).ok());
    ASSERT_NO_FATAL_FAILURE(drain(&ids));
    EXPECT_EQ(6144, ids.size());
    EXPECT_EQ(std::set<int32_t>(ids.begin(), ids.end()).size(), ids.size());
    EXPECT_TRUE(std::ranges::all_of(
            ids, [](int id) { return (id < 2048 || id >= 4096) && id <= 8191; }));
}

TEST_F(SegmentIteratorTopNRuntimeFilterTest, SnapshotKeepsItsBoundAfterPublicationOfANewerVersion) {
    ASSERT_NO_FATAL_FAILURE(start(false, Field::create_field<TYPE_INT>(100)));
    auto shared = std::dynamic_pointer_cast<SharedPredicate>(_predicate->get_predicate(20));
    ASSERT_NE(nullptr, shared);
    const auto snapshot = shared->snapshot();
    ASSERT_EQ(1, snapshot.version);
    ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(100)).ok());
    ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(200)).ok());
    EXPECT_EQ(1, shared->version());
    ASSERT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(50)).ok());
    EXPECT_EQ(2, shared->version());
    ZoneMap zone_map;
    zone_map.has_not_null = true;
    zone_map.min_value = Field::create_field<TYPE_INT>(75);
    zone_map.max_value = zone_map.min_value;
    EXPECT_TRUE(snapshot.predicate->evaluate_and(zone_map));
    EXPECT_FALSE(shared->evaluate_and(zone_map));
}

TEST_F(SegmentIteratorTopNRuntimeFilterTest, ConcurrentSnapshotsPairEachVersionWithItsBound) {
    ASSERT_NO_FATAL_FAILURE(start(false, Field::create_field<TYPE_INT>(kRows)));
    auto shared = std::dynamic_pointer_cast<SharedPredicate>(_predicate->get_predicate(20));
    ASSERT_NE(nullptr, shared);
    std::jthread writer([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        for (int i = 1; i <= 1000; ++i) {
            EXPECT_TRUE(_predicate->update(Field::create_field<TYPE_INT>(kRows - i)).ok());
        }
    });
    for (int i = 0; i < 1000; ++i) {
        const auto snapshot = shared->snapshot();
        const int boundary = kRows - static_cast<int>(snapshot.version - 1);
        ZoneMap zone_map;
        zone_map.has_not_null = true;
        zone_map.min_value = Field::create_field<TYPE_INT>(boundary);
        zone_map.max_value = zone_map.min_value;
        EXPECT_TRUE(snapshot.predicate->evaluate_and(zone_map));
        zone_map.min_value = Field::create_field<TYPE_INT>(boundary + 1);
        zone_map.max_value = zone_map.min_value;
        EXPECT_FALSE(snapshot.predicate->evaluate_and(zone_map));
    }
    writer.join();
    EXPECT_EQ(1001, shared->version());
}

class SegmentIteratorLegacyPrefetchTest : public SegmentIteratorTopNRuntimeFilterTest {
protected:
    static constexpr size_t kCacheBlockSize = 4096;
    static constexpr int kPrefetchWindow = 3;

    void SetUp() override { set_up_segment(true); }

    void check_limit_scan(io::BlockFileCache& cache, const io::UInt128Wrapper& cache_key,
                          bool filtered) {
        StorageReadOptions options(_stats);
        options.runtime_state = &_state;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        options.io_ctx.bypass_peer_read = true;
        options.use_page_cache = false;
        ASSERT_TRUE(_segment->_create_column_meta_once(&_stats, &options.io_ctx).ok());
        std::shared_ptr<ColumnReader> column;
        ASSERT_TRUE(_segment->get_column_reader_for_pruning(
                                    _tablet_schema->column(filtered ? 1 : 0), options, &column)
                            .ok());

        // End the first batch one row into the second cache block. The three-block initial
        // window is allowed, but there is no later batch that could use the fourth block.
        SegmentPrefetcher layout({kPrefetchWindow, kCacheBlockSize});
        ASSERT_TRUE(layout.init(column, options).ok());
        layout.build_all_data_blocks();
        const auto& data_blocks = layout._block_sequence;
        ASSERT_GT(data_blocks.size(), kPrefetchWindow);
        const size_t extra_offset = data_blocks[kPrefetchWindow].block_id * kCacheBlockSize;
        ASSERT_FALSE(cache.get_blocks_by_key(cache_key).contains(extra_offset));
        const size_t rows_through_second_block = data_blocks[1].first_rowid + 1;
        options.read_limit = rows_through_second_block;
        options.block_row_max = cast_set<uint32_t>(rows_through_second_block + 1);
        options.preferred_block_size_bytes = 0;
        if (filtered) {
            _schema = std::make_shared<ReadSchema>(_tablet_schema->columns());
            options.column_predicates = {
                    ComparisonPredicateBase<TYPE_INT, PredicateType::GT>::create_shared(
                            0, "c0", Field::create_field<TYPE_INT>(0)),
                    NullPredicate::create_shared(1, "c1", false, TYPE_INT)};
            --options.read_limit;
            --options.block_row_max;
        }

        ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());
        ASSERT_NO_FATAL_FAILURE(check_limited_rows(options.read_limit, filtered));

        ExecEnv::GetInstance()->segment_prefetch_thread_pool()->wait();
        const auto cached = cache.get_blocks_by_key(cache_key);
        for (size_t i = 0; i < kPrefetchWindow; ++i) {
            EXPECT_TRUE(cached.contains(data_blocks[i].block_id * kCacheBlockSize));
        }
        EXPECT_FALSE(cached.contains(extra_offset)) << "unused block offset " << extra_offset;
    }

    void check_limited_rows(size_t read_limit, bool filtered) {
        _block = _schema->create_read_block();
        std::vector<int32_t> ids;
        ASSERT_TRUE(read(&ids).ok());
        std::vector<int32_t> expected(read_limit);
        std::iota(expected.begin(), expected.end(), filtered ? 1 : 0);
        EXPECT_EQ(ids, expected);
        if (filtered) {
            const auto& column =
                    assert_cast<const ColumnNullable&>(*_block.get_by_position(1).column);
            const auto& values = assert_cast<const ColumnInt32&>(column.get_nested_column());
            EXPECT_FALSE(column.has_null());
            EXPECT_TRUE(std::ranges::equal(values.get_data(), expected));
            EXPECT_EQ(_stats.rows_vec_cond_filtered, 1);
        }
        const auto& scan = assert_cast<const SegmentIterator&>(*_reader);
        EXPECT_FALSE(scan._column_iterators[0]->supports_sequential_read_for_rowids());
        EXPECT_TRUE(read(&ids).is<ErrorCode::END_OF_FILE>());
        EXPECT_EQ(_stats.raw_rows_read, read_limit + filtered);
    }

    void with_cached_segment(
            const std::function<void(io::BlockFileCache&, const io::UInt128Wrapper&)>& run);

    void run_limit_scan(bool filtered) {
        with_cached_segment([&](auto& cache, const auto& cache_key) {
            ASSERT_NO_FATAL_FAILURE(check_limit_scan(cache, cache_key, filtered));
        });
    }
};

void SegmentIteratorLegacyPrefetchTest::with_cached_segment(
        const std::function<void(io::BlockFileCache&, const io::UInt128Wrapper&)>& run) {
    auto* env = ExecEnv::GetInstance();
    io::FileCacheFactory factory;
    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("segment_prefetch_test")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&pool)
                        .ok());

    const auto old_cloud_id = config::cloud_unique_id;
    const auto old_enable_prefetch = config::enable_query_segment_file_cache_prefetch;
    const auto old_prefetch_blocks = config::query_segment_file_cache_prefetch_block_size;
    const auto old_block_size = config::file_cache_each_block_size;
    auto* old_factory = env->file_cache_factory();
    pool.swap(env->_segment_prefetch_thread_pool);
    Defer restore {[&] {
        env->segment_prefetch_thread_pool()->wait();
        _reader.reset();
        _segment.reset();
        pool.swap(env->_segment_prefetch_thread_pool);
        env->set_file_cache_factory(old_factory);
        config::cloud_unique_id = old_cloud_id;
        config::enable_query_segment_file_cache_prefetch = old_enable_prefetch;
        config::query_segment_file_cache_prefetch_block_size = old_prefetch_blocks;
        config::file_cache_each_block_size = old_block_size;
    }};
    config::cloud_unique_id = "SegmentIteratorLegacyPrefetchTest";
    config::enable_query_segment_file_cache_prefetch = true;
    config::query_segment_file_cache_prefetch_block_size = kPrefetchWindow - 1;
    config::file_cache_each_block_size = kCacheBlockSize;

    auto settings = io::get_file_cache_settings(4 * 1024 * 1024, 0);
    settings.storage = "memory";
    ASSERT_TRUE(factory.create_file_cache("memory", settings).ok());
    env->set_file_cache_factory(&factory);
    io::FileReaderOptions reader_options;
    reader_options.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    reader_options.cache_write_mode = io::CacheWriteMode::SYNC_WRITE;
    reader_options.is_doris_table = true;
    reader_options.tablet_id = 100;
    _segment->_file_reader =
            std::make_shared<io::CachedRemoteFileReader>(_segment->file_reader(), reader_options);
    const auto cache_key =
            io::BlockFileCache::hash(_segment->file_reader()->path().filename().native());
    ASSERT_NO_FATAL_FAILURE(run(*factory.get_by_path(cache_key), cache_key));
}

TEST_F(SegmentIteratorLegacyPrefetchTest, LimitKeepsInitialPrefetchWindow) {
    ASSERT_NO_FATAL_FAILURE(run_limit_scan(false));
}

TEST_F(SegmentIteratorLegacyPrefetchTest, FilteredLimitKeepsInitialPrefetchWindow) {
    auto query_options = _state.query_options();
    query_options.__set_enable_profile(true);
    _state.set_query_options(query_options);
    ASSERT_NO_FATAL_FAILURE(run_limit_scan(true));

    // Each predicate column seeks once before reading the continuous first batch.
    EXPECT_EQ(_stats.predicate_column_read_seek_num, 2);
    EXPECT_GT(_stats.predicate_column_read_seek_ns, 0);
    EXPECT_EQ(_stats.block_lazy_read_seek_num, 0);
}

// The fixture intentionally exercises cache setup, score filtering, and ordinal-index state.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(SegmentIteratorLegacyPrefetchTest, ScoreFilterRejectingAllRowsSkipsOrdinalIndex) {
    ASSERT_NO_FATAL_FAILURE(with_cached_segment([&](auto&, const auto&) {
        StorageReadOptions options(_stats);
        options.runtime_state = &_state;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        options.io_ctx.bypass_peer_read = true;
        options.use_page_cache = false;
        options.score_runtime = ScoreRuntime::create_shared(nullptr, false, 0);
        options.score_runtime->_dest_column_idx = 1;
        // With no MATCH scores, every row scores zero and is rejected by the threshold.
        options.score_runtime->set_score_range_info(TExprOpcode::GT, 0);

        auto score = std::make_shared<TabletColumn>();
        score->set_name(std::string(BeConsts::VIRTUAL_COLUMN_PREFIX) + "score");
        score->set_unique_id(2);
        score->set_type(FieldType::OLAP_FIELD_TYPE_FLOAT);
        score->set_is_nullable(true);
        _schema = std::make_shared<ReadSchema>(
                std::vector<TabletColumnPtr> {_tablet_schema->columns()[1], score});

        ASSERT_TRUE(_segment->_create_column_meta_once(&_stats, &options.io_ctx).ok());
        std::shared_ptr<ColumnReader> value_reader;
        ASSERT_TRUE(_segment->get_column_reader_for_pruning(_tablet_schema->column(1), options,
                                                            &value_reader)
                            .ok());
        const auto& ordinal_index = value_reader->_ordinal_index;
        ASSERT_NE(ordinal_index, nullptr);
        ASSERT_NE(ordinal_index->_meta_pb, nullptr);
        ASSERT_FALSE(ordinal_index->_meta_pb->root_page().is_root_data_page());

        ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());
        auto block = _schema->create_read_block();
        EXPECT_TRUE(_reader->next_batch(&block).is<ErrorCode::END_OF_FILE>());
        EXPECT_EQ(block.rows(), 0);
        EXPECT_EQ(ordinal_index->num_data_pages(), 0);
    }));
}

class SegmentIteratorDenseSelectorIntegrationTest : public testing::Test {
protected:
    void SetUp() override {
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->delete_directory(kDenseSelectorTestDir).ok());
        ASSERT_TRUE(fs->create_directory(kDenseSelectorTestDir).ok());
        _tablet_schema = std::make_shared<TabletSchema>();
        _tablet_schema->append_column(*create_int_key(0, false));
        _tablet_schema->append_column(
                *create_int_value(1, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, true));
        _tablet_schema->append_column(*create_int_key(2, false));
        _tablet_schema->set_storage_page_size(4096);
        _schema = std::make_shared<ReadSchema>(_tablet_schema->columns());
        ASSERT_NO_FATAL_FAILURE(write_segment());
    }

    void TearDown() override {
        _reader.reset();
        _segment.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kDenseSelectorTestDir).ok());
    }

    void write_segment() {
        const auto path = std::string(kDenseSelectorTestDir) + "/segment.dat";
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file;
        ASSERT_TRUE(fs->create_file(path, &file).ok());
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = kDenseSelectorBlockRows;
        TestVerticalSegmentWriter writer(file.get(), 7, _tablet_schema, nullptr, nullptr, options,
                                         nullptr);
        ASSERT_TRUE(writer.init().ok());
        RowCursor row;
        std::vector<Field> fields(_tablet_schema->num_columns(), Field(PrimitiveType::TYPE_NULL));
        ASSERT_TRUE(row.init_scan_key(_tablet_schema, std::move(fields)).ok());
        for (int rid = 0; rid < kDenseSelectorRows; ++rid) {
            row.mutable_field(0) = Field::create_field<TYPE_INT>(rid);
            if (rid % 8 == 0) {
                row.mutable_field(1) = Field();
            } else {
                row.mutable_field(1) = Field::create_field<TYPE_INT>(rid * 10);
            }
            row.mutable_field(2) = Field::create_field<TYPE_INT>(rid + 1000);
            ASSERT_TRUE(writer.append_row(row).ok());
        }
        uint64_t index_size = 0;
        uint64_t file_size = 0;
        ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
        ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
        ASSERT_TRUE(file->close().ok());
        ASSERT_TRUE(Segment::open(fs, path, 100, 7, RowsetId {.version = 1}, _tablet_schema,
                                  io::FileReaderOptions {}, &_segment)
                            .ok());
    }

    void write_variant_segment(const std::vector<std::string>& json_rows, int max_subcolumns,
                               TabletSchemaSPtr& schema, std::shared_ptr<Segment>& segment) {
        schema = std::make_shared<TabletSchema>();
        schema->append_column(*create_int_key(0, false));
        TabletColumn variant;
        variant.set_unique_id(1);
        variant.set_name("v");
        variant.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
        variant.set_is_nullable(false);
        variant.set_aggregation_method(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE);
        variant.set_variant_max_subcolumns_count(max_subcolumns);
        schema->append_column(variant);

        auto data = schema->create_storage_block();
        auto& ids = assert_cast<ColumnInt32&>(*data.get_by_position(0).column->assert_mutable());
        for (size_t row = 0; row < json_rows.size(); ++row) {
            ids.insert_value(cast_set<int32_t>(row));
        }
        auto& values =
                assert_cast<ColumnVariantV2&>(*data.get_by_position(1).column->assert_mutable());
        VariantUtil::insert_json_rows(values, json_rows);

        const auto path = std::string(kDenseSelectorTestDir) + "/variant.dat";
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file;
        ASSERT_TRUE(fs->create_file(path, &file).ok());
        RowsetWriterContext writer_context;
        writer_context.tablet_schema = schema;
        writer_context.write_type = DataWriteType::TYPE_DIRECT;
        VerticalSegmentWriterOptions writer_options;
        writer_options.num_rows_per_block = kDenseSelectorBlockRows;
        writer_options.rowset_ctx = &writer_context;
        VerticalSegmentWriter writer(file.get(), 8, schema, nullptr, nullptr, writer_options,
                                     nullptr);
        ASSERT_TRUE(writer.init().ok());
        ASSERT_TRUE(writer.append_block(&data, 0, data.rows()).ok());
        uint64_t index_size = 0;
        uint64_t file_size = 0;
        ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
        ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
        ASSERT_TRUE(file->close().ok());
        ASSERT_TRUE(Segment::open(fs, path, 100, 8, RowsetId {.version = 1}, schema,
                                  io::FileReaderOptions {}, &segment)
                            .ok());
    }

    void read_middle_variant_rows(const std::shared_ptr<Segment>& segment,
                                  const ReadSchemaSPtr& read_schema, Block& block) {
        StorageReadOptions options(_stats);
        options.runtime_state = &_state;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        options.use_page_cache = false;
        options.block_row_max = kDenseSelectorBlockRows;
        options.column_predicates = {
                ComparisonPredicateBase<TYPE_INT, PredicateType::GT>::create_shared(
                        0, "c0", Field::create_field<TYPE_INT>(0)),
                ComparisonPredicateBase<TYPE_INT, PredicateType::LT>::create_shared(
                        0, "c0", Field::create_field<TYPE_INT>(4))};
        ASSERT_TRUE(segment->new_iterator(read_schema, options, &_reader).ok());
        const auto status = _reader->next_batch(&block);
        ASSERT_TRUE(status.ok()) << status;
        const auto& ids = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
        EXPECT_EQ((std::vector<int32_t>(ids.get_data().begin(), ids.get_data().end())),
                  (std::vector<int32_t> {1, 2, 3}));
    }

    void write_variant_array_segment(TabletSchemaSPtr& schema, std::shared_ptr<Segment>& segment) {
        write_variant_segment({R"({"a":["before"]})", R"({"a":[]})", R"({"a":[]})", R"({"a":[]})",
                               R"({"a":["after"]})"},
                              8, schema, segment);
    }

    void check_fragmented_deferred_predicate_seeks(bool enable_profile) {
        SCOPED_TRACE(enable_profile);
        _reader.reset();
        _stats = OlapReaderStatistics {};
        auto query_options = _state.query_options();
        query_options.__set_enable_profile(enable_profile);
        _state.set_query_options(query_options);
        StorageReadOptions options(_stats);
        options.runtime_state = &_state;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        options.block_row_max = 8;
        auto deferred = NullPredicate::create_shared(1, "c1", false, TYPE_INT);
        options.column_predicates = {
                ComparisonPredicateBase<TYPE_INT, PredicateType::NE>::create_shared(
                        0, "c0", Field::create_field<TYPE_INT>(3)),
                deferred};
        ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());

        auto block = _schema->create_read_block();
        ASSERT_TRUE(_reader->next_batch(&block).ok());
        const auto& scan = assert_cast<const SegmentIterator&>(*_reader);
        ASSERT_EQ(scan._dense_short_circuit_predicates.size(), 1);
        EXPECT_EQ(scan._dense_short_circuit_predicates.front(), deferred);
        EXPECT_EQ(_stats.rows_vec_cond_filtered, 1);
        EXPECT_EQ(deferred->_predicate_input_rows_counter->value(), 7);
        const std::vector<int32_t> expected_ids {1, 2, 4, 5, 6, 7};
        const auto& ids = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
        const auto& values = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        EXPECT_TRUE(std::ranges::equal(ids.get_data(), expected_ids));
        EXPECT_FALSE(values.has_null());
        EXPECT_TRUE(std::ranges::equal(
                assert_cast<const ColumnInt32&>(values.get_nested_column()).get_data(),
                expected_ids, [](int32_t value, int32_t id) { return value == id * 10; }));

        // The selected rowids are fragmented but all fit on the same predicate page.
        EXPECT_EQ(_stats.predicate_column_read_seek_num, 1);
        EXPECT_EQ(_stats.block_lazy_read_seek_num, 1);
        EXPECT_EQ(_stats.block_lazy_read_seek_ns > 0, enable_profile);
    }

    TabletSchemaSPtr _tablet_schema;
    ReadSchemaSPtr _schema;
    std::shared_ptr<Segment> _segment;
    std::unique_ptr<RowwiseIterator> _reader;
    OlapReaderStatistics _stats;
    MockRuntimeState _state;
};

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, DenseSelectorSurvivesReverseLimit) {
    StorageReadOptions options(_stats);
    options.runtime_state = &_state;
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    options.block_row_max = kDenseSelectorBlockRows;
    options.read_orderby_key_reverse = true;
    options.read_limit = kDenseSelectorLimit;
    options.column_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::NE>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(105)),
            NullPredicate::create_shared(1, "c1", false, TYPE_INT)};
    auto block_predicate = AndBlockColumnPredicate::create_shared();
    block_predicate->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(options.column_predicates.front()));
    options.col_id_to_predicates.emplace(0, std::move(block_predicate));
    ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());

    auto block = _schema->create_read_block();
    ASSERT_TRUE(_reader->next_batch(&block).ok());
    ASSERT_EQ(block.rows(), kDenseSelectorLimit);

    const auto& c0 = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
    const auto& nullable_c1 = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& c1 = assert_cast<const ColumnInt32&>(nullable_c1.get_nested_column());
    const auto& c2 = assert_cast<const ColumnInt32&>(*block.get_by_position(2).column);
    const std::vector<int32_t> expected_ids {127, 126, 125, 124, 123, 122, 121, 119, 118, 117};
    ASSERT_EQ(c0.size(), expected_ids.size());
    for (size_t i = 0; i < expected_ids.size(); ++i) {
        const int32_t id = expected_ids[i];
        EXPECT_EQ(c0.get_data()[i], id);
        ASSERT_FALSE(nullable_c1.is_null_at(i));
        EXPECT_EQ(c1.get_data()[i], id * 10);
        EXPECT_EQ(c2.get_data()[i], id + 1000);
    }
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, FragmentedDeferredPredicateCountsSeeks) {
    _schema = std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {
            _tablet_schema->columns()[0], _tablet_schema->columns()[1]});

    ASSERT_NO_FATAL_FAILURE(check_fragmented_deferred_predicate_seeks(false));
    ASSERT_NO_FATAL_FAILURE(check_fragmented_deferred_predicate_seeks(true));
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, DenseShortCircuitSurvivesDeleteFiltering) {
    StorageReadOptions options(_stats);
    options.runtime_state = &_state;
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    options.block_row_max = kDenseSelectorBlockRows;
    options.column_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::NE>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(5)),
            NullPredicate::create_shared(1, "c1", false, TYPE_INT)};
    auto block_predicate = AndBlockColumnPredicate::create_shared();
    block_predicate->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(options.column_predicates.front()));
    options.col_id_to_predicates.emplace(0, std::move(block_predicate));
    options.delete_condition_predicates->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(
                    ComparisonPredicateBase<TYPE_INT, PredicateType::NE>::create_shared(
                            2, "c2", Field::create_field<TYPE_INT>(1003))));
    ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());

    auto block = _schema->create_read_block();
    std::vector<int32_t> actual_ids;
    while (true) {
        const auto status = _reader->next_batch(&block);
        if (status.is<ErrorCode::END_OF_FILE>()) {
            break;
        }
        ASSERT_TRUE(status.ok()) << status;
        const auto& c0 = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
        const auto& nullable_c1 =
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& c1 = assert_cast<const ColumnInt32&>(nullable_c1.get_nested_column());
        const auto& c2 = assert_cast<const ColumnInt32&>(*block.get_by_position(2).column);
        ASSERT_EQ(c0.size(), nullable_c1.size());
        ASSERT_EQ(c0.size(), c2.size());
        for (size_t i = 0; i < c0.size(); ++i) {
            const int32_t id = c0.get_data()[i];
            actual_ids.push_back(id);
            EXPECT_FALSE(nullable_c1.is_null_at(i));
            EXPECT_EQ(c1.get_data()[i], id * 10);
            EXPECT_EQ(c2.get_data()[i], id + 1000);
        }
    }

    // The vectorized exclusion (5), DELETE exclusion (3), and NULLs all make holes in
    // the first batch. Missing survivors anywhere in the scan must fail the test.
    std::vector<int32_t> expected_ids;
    for (int32_t id = 0; id < kDenseSelectorRows; ++id) {
        if (id % 8 != 0 && id != 3 && id != 5) {
            expected_ids.push_back(id);
        }
    }
    EXPECT_EQ(actual_ids, expected_ids);
    EXPECT_EQ(_stats.rows_vec_cond_filtered, 1);
    EXPECT_EQ(_stats.rows_vec_del_cond_filtered, 1);
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, ShortCircuitOrderWithDeleteColumn) {
    StorageReadOptions options(_stats);
    options.runtime_state = &_state;
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    options.block_row_max = kDenseSelectorBlockRows;
    auto predicate_on_delete_column = NullPredicate::create_shared(2, "c2", false, TYPE_INT);
    options.column_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::LT>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(10)),
            NullPredicate::create_shared(1, "c1", false, TYPE_INT), predicate_on_delete_column};
    options.delete_condition_predicates->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(
                    ComparisonPredicateBase<TYPE_INT, PredicateType::NE>::create_shared(
                            2, "c2", Field::create_field<TYPE_INT>(-1))));
    ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());

    auto block = _schema->create_read_block();
    ASSERT_TRUE(_reader->next_batch(&block).ok());
    // The vectorized predicate keeps IDs 0..9. The leading NULL check eliminates IDs 0 and 8
    // before the predicate on the first-read DELETE column sees the selector.
    ASSERT_EQ(block.rows(), 8);
    EXPECT_EQ(predicate_on_delete_column->_predicate_input_rows_counter->value(), 8);
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, DenseSelectorAcrossDeleteBatches) {
    StorageReadOptions options(_stats);
    options.runtime_state = &_state;
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    options.block_row_max = kDenseSelectorBlockRows;
    options.column_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::NE>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(37)),
            NullPredicate::create_shared(1, "c1", false, TYPE_INT)};
    options.delete_condition_predicates->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(
                    ComparisonPredicateBase<TYPE_INT, PredicateType::NE>::create_shared(
                            2, "c2", Field::create_field<TYPE_INT>(1045))));
    ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());
    auto& iterator = assert_cast<SegmentIterator&>(*_reader);
    auto block = _schema->create_read_block();

    auto check_batch = [&](int32_t first_id, size_t expected_rows) {
        ASSERT_TRUE(_reader->next_batch(&block).ok());
        ASSERT_EQ(block.rows(), expected_rows);
        const auto& ids = assert_cast<const ColumnInt32&>(*block.get_by_position(0).column);
        const auto& nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& values = assert_cast<const ColumnInt32&>(nullable.get_nested_column());
        size_t row = 0;
        for (int32_t id = first_id; id < first_id + kDenseSelectorBlockRows; ++id) {
            if (id % 8 == 0 || id == 37 || id == 45) {
                continue;
            }
            EXPECT_EQ(ids.get_data()[row], id);
            EXPECT_FALSE(nullable.is_null_at(row));
            EXPECT_EQ(values.get_data()[row], id * 10);
            ++row;
        }
        EXPECT_EQ(row, block.rows());
    };

    ASSERT_NO_FATAL_FAILURE(check_batch(0, 28));
    EXPECT_EQ(_stats.rows_vec_del_cond_filtered, 0);
    const auto* selector_storage = iterator._pre_delete_sel_rowid_idx.data();
    ASSERT_FALSE(iterator._pre_delete_sel_rowid_idx.empty());
    ASSERT_NO_FATAL_FAILURE(check_batch(32, 26));
    EXPECT_EQ(_stats.rows_vec_del_cond_filtered, 1);
    EXPECT_EQ(iterator._pre_delete_sel_rowid_idx.data(), selector_storage);
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, EmptyBatchAdvancesRuntimeFilterSamplingViaScan) {
    StorageReadOptions options(_stats);
    options.runtime_state = &_state;
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    options.block_row_max = kDenseSelectorBlockRows;

    auto vec_pred = ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
            0, "c0", Field::create_field<TYPE_INT>(-1));
    auto rf_pred = NullPredicate::create_shared(1, "c1", false, TYPE_INT);
    rf_pred->attach_profile_counter(
            7, std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            RuntimeFilterSelectivity());
    rf_pred->_rf_selectivity.set_sampling_frequency(3);

    auto deferred_pred = NullPredicate::create_shared(2, "c2", false, TYPE_INT);
    options.column_predicates = {vec_pred, rf_pred, deferred_pred};
    ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());

    auto block = _schema->create_read_block();
    ASSERT_TRUE(_reader->next_batch(&block).ok());
    ASSERT_EQ(block.rows(), 0);
    EXPECT_EQ(rf_pred->_rf_selectivity._judge_counter, 1);
    const auto& scan = assert_cast<const SegmentIterator&>(*_reader);
    EXPECT_EQ(scan._dense_short_circuit_predicates,
              (std::vector<std::shared_ptr<ColumnPredicate>> {deferred_pred}));
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, DenseShortCircuitStopsAtEmptySelection) {
    StorageReadOptions options(_stats);
    options.runtime_state = &_state;
    options.io_ctx.reader_type = ReaderType::READER_QUERY;
    options.block_row_max = kDenseSelectorBlockRows;

    auto is_null = NullPredicate::create_shared(1, "c1", true, TYPE_INT);
    auto is_not_null = std::make_shared<CountingNotNullPredicate>(2, "c2");
    options.column_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::GT>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(0)),
            ComparisonPredicateBase<TYPE_INT, PredicateType::LT>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(8)),
            is_null, is_not_null};
    ASSERT_TRUE(_segment->new_iterator(_schema, options, &_reader).ok());

    auto block = _schema->create_read_block();
    ASSERT_TRUE(_reader->next_batch(&block).ok());
    EXPECT_EQ(block.rows(), 0);
    // IDs 1–7 all have a non-NULL c1, so the first deferred predicate exhausts the selector.
    EXPECT_EQ(is_null->_predicate_input_rows_counter->value(), 7);
    EXPECT_EQ(is_not_null->_predicate_input_rows_counter->value(), 0);
    EXPECT_EQ(is_not_null->evaluate_calls(), 0);
    EXPECT_EQ(_stats.rows_short_circuit_cond_filtered, 7);
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, DeferredVariantArraySkipsEmptyItemRange) {
    TabletSchemaSPtr schema;
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(write_variant_array_segment(schema, segment));

    auto leaf = std::make_shared<TabletColumn>(variant_util::get_column_by_type(
            make_nullable(schema->column(1).get_vec_type()), "v.a",
            variant_util::ExtraInfo {.parent_unique_id = 1, .path_info = PathInData("v.a")}));
    auto array_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeString>())));
    auto read_schema = std::make_shared<ReadSchema>(
            std::vector<TabletColumnPtr> {schema->columns()[0], leaf},
            std::vector<DataTypePtr> {schema->column(0).get_vec_type(), array_type});
    auto block = read_schema->create_read_block();
    ASSERT_NO_FATAL_FAILURE(read_middle_variant_rows(segment, read_schema, block));

    ASSERT_EQ(block.rows(), 3);

    auto& iterator = assert_cast<SegmentIterator&>(*_reader);
    auto* array = dynamic_cast<ArrayFileColumnIterator*>(iterator._column_iterators[1].get());
    ASSERT_NE(array, nullptr);
    auto* items = dynamic_cast<FileColumnIterator*>(array->_item_iterator.get());
    ASSERT_NE(items, nullptr);
    EXPECT_FALSE(static_cast<bool>(*items->get_current_page()));
    const auto& nullable = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    const auto& arrays = assert_cast<const ColumnArray&>(nullable.get_nested_column());
    for (size_t row = 0; row < block.rows(); ++row) {
        EXPECT_FALSE(nullable.is_null_at(row));
        EXPECT_EQ(arrays.size_at(row), 0);
    }
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, DeferredVariantRootSkipsEmptyArrayItems) {
    TabletSchemaSPtr schema;
    std::shared_ptr<Segment> segment;
    ASSERT_NO_FATAL_FAILURE(write_variant_array_segment(schema, segment));
    auto read_schema = std::make_shared<ReadSchema>(schema->columns());
    auto block = read_schema->create_read_block();
    ASSERT_NO_FATAL_FAILURE(read_middle_variant_rows(segment, read_schema, block));

    auto& iterator = assert_cast<SegmentIterator&>(*_reader);
    auto* root = dynamic_cast<HierarchicalDataIterator*>(iterator._column_iterators[1].get());
    ASSERT_NE(root, nullptr);
    const auto* stream = root->_substream_reader.find_leaf(PathInData("a"));
    ASSERT_NE(stream, nullptr);
    auto* array = dynamic_cast<ArrayFileColumnIterator*>(stream->data.iterator.get());
    ASSERT_NE(array, nullptr);
    auto* items = dynamic_cast<FileColumnIterator*>(array->_item_iterator.get());
    ASSERT_NE(items, nullptr);
    EXPECT_FALSE(static_cast<bool>(*items->get_current_page()));

    const auto& actual = assert_cast<const ColumnVariantV2&>(*block.get_by_position(1).column);
    auto expected = ColumnVariantV2::create();
    // The hierarchical assembler omits empty materialized ARRAY subcolumns.
    VariantUtil::insert_json_rows(*expected, {"{}"});
    ASSERT_EQ(actual.size(), 3);
    for (size_t row = 0; row < actual.size(); ++row) {
        EXPECT_TRUE(canonical_equals(actual.get_value_ref(row), expected->get_value_ref(0)));
    }
}

TEST_F(SegmentIteratorDenseSelectorIntegrationTest, DeferredSparseVariantSkipsEmptyMapEntries) {
    TabletSchemaSPtr schema;
    std::shared_ptr<Segment> segment;
    // The frequent "keep" path uses the single materialized slot. The "a" cells leave
    // the selected MAP rows empty while populating the same key/value streams elsewhere.
    ASSERT_NO_FATAL_FAILURE(
            write_variant_segment({R"({"keep":0,"a":"before"})", R"({"keep":1})", R"({"keep":2})",
                                   R"({"keep":3})", R"({"keep":4,"a":"after"})"},
                                  1, schema, segment));
    auto leaf = std::make_shared<TabletColumn>(variant_util::get_column_by_type(
            make_nullable(schema->column(1).get_vec_type()), "v.a",
            variant_util::ExtraInfo {.parent_unique_id = 1, .path_info = PathInData("v.a")}));
    auto read_schema =
            std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {schema->columns()[0], leaf});
    auto block = read_schema->create_read_block();
    ASSERT_NO_FATAL_FAILURE(read_middle_variant_rows(segment, read_schema, block));

    auto& iterator = assert_cast<SegmentIterator&>(*_reader);
    auto* sparse = dynamic_cast<BinaryColumnExtractIterator*>(iterator._column_iterators[1].get());
    ASSERT_NE(sparse, nullptr);
    auto* map = dynamic_cast<MapFileColumnIterator*>(
            sparse->_sparse_column_cache->binary_column_iterator.get());
    ASSERT_NE(map, nullptr);
    auto* keys = dynamic_cast<FileColumnIterator*>(map->_key_iterator.get());
    auto* values = dynamic_cast<FileColumnIterator*>(map->_val_iterator.get());
    ASSERT_NE(keys, nullptr);
    ASSERT_NE(values, nullptr);
    EXPECT_FALSE(static_cast<bool>(*keys->get_current_page()));
    EXPECT_FALSE(static_cast<bool>(*values->get_current_page()));

    const auto& actual = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
    ASSERT_EQ(actual.size(), 3);
    for (size_t row = 0; row < actual.size(); ++row) {
        EXPECT_TRUE(actual.is_null_at(row));
    }
}

} // namespace doris::segment_v2
