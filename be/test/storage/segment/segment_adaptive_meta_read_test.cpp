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

#include <gen_cpp/segment_v2.pb.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <barrier>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "common/check.h"
#include "common/config.h"
#include "core/block/adaptive_block_size_predictor.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "core/field.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/thread_context.h"
#include "storage/field_type.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/schema.h"
#include "storage/segment/column_meta_accessor.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/column_reader_cache.h"
#include "storage/segment/empty_segment_iterator.h"
#include "storage/segment/mock/mock_segment.h"
#include "storage/segment/segment_iterator.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/tablet/tablet_schema_helper.h"
#include "testutil/test_config.h"
#include "util/json/path_in_data.h"
#include "util/slice.h"

namespace doris::segment_v2 {
namespace {

class CountingMetaFileReader final : public io::FileReader {
public:
    explicit CountingMetaFileReader(std::string data) : _data(std::move(data)) {}

    Status close() override { return Status::OK(); }
    const io::Path& path() const override { return _delegate ? _delegate->path() : _path; }
    size_t size() const override { return _delegate ? _delegate->size() : _data.size(); }
    bool closed() const override { return false; }
    int64_t mtime() const override { return 0; }

    explicit CountingMetaFileReader(io::FileReaderSPtr delegate) : _delegate(std::move(delegate)) {}

    std::vector<std::pair<size_t, size_t>> reads() const {
        std::lock_guard lock(_mutex);
        return _reads;
    }
    void clear_reads() {
        std::lock_guard lock(_mutex);
        _reads.clear();
    }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* ctx) override {
        {
            std::lock_guard lock(_mutex);
            _reads.emplace_back(offset, result.size);
        }
        if (_delegate) {
            return _delegate->read_at(offset, result, bytes_read, ctx);
        }
        DORIS_CHECK(offset <= _data.size());
        DORIS_CHECK(result.size <= _data.size() - offset);
        std::memcpy(result.data, _data.data() + offset, result.size);
        *bytes_read = result.size;
        return Status::OK();
    }

private:
    const io::Path _path {"adaptive-meta-read"};
    const std::string _data;
    io::FileReaderSPtr _delegate;
    mutable std::mutex _mutex;
    std::vector<std::pair<size_t, size_t>> _reads;
};

class SegmentAdaptiveMetaReadTest : public testing::Test {
protected:
    void check_initialization(bool adaptive_enabled, bool external) {
        constexpr int kColumns = 1024;
        constexpr uint64_t kRegionStart = 128;
        test::set_config(config::enable_adaptive_batch_size, adaptive_enabled);

        SegmentFooterPB footer;
        footer.set_version(external ? SEGMENT_FOOTER_VERSION_V3_EXT_COL_META
                                    : SEGMENT_FOOTER_VERSION_V2_BASELINE);
        footer.set_num_rows(100);
        std::string file_data(kRegionStart, 'x');
        if (external) {
            footer.set_col_meta_region_start(kRegionStart);
        }
        for (int uid = 0; uid < kColumns; ++uid) {
            ColumnMetaPB meta;
            meta.set_column_id(uid);
            meta.set_unique_id(uid);
            meta.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_INT));
            meta.set_length(4);
            meta.set_raw_data_bytes(400);
            if (external) {
                std::string bytes;
                ASSERT_TRUE(meta.SerializeToString(&bytes));
                auto* entry = footer.add_column_meta_entries();
                entry->set_unique_id(uid);
                entry->set_length(bytes.size());
                file_data.append(bytes);
            } else {
                footer.add_columns()->CopyFrom(meta);
            }
        }
        const size_t region_bytes = file_data.size() - kRegionStart;
        auto reader = std::make_shared<CountingMetaFileReader>(std::move(file_data));
        MockSegment segment;
        segment.set_file_reader_for_test(reader);
        segment._num_rows = footer.num_rows();
        OlapReaderStatistics stats;
        ASSERT_TRUE(segment._create_column_meta(footer).ok());

        std::cout << "external=" << external << " adaptive=" << adaptive_enabled
                  << " columns=" << kColumns << " region_bytes=" << region_bytes
                  << " init_reads=" << reader->reads().size() << std::endl;
        for (const auto& [offset, bytes] : reader->reads()) {
            std::cout << "init_read offset=" << offset << " bytes=" << bytes << std::endl;
        }
        // Segment::new_iterator calls this initialization before any zonemap pruning.
        // A 1024-column V3 segment should not be read before a predicate requests a column.
        EXPECT_TRUE(reader->reads().empty()) << "metadata initialization eagerly reads all columns";

        reader->clear_reads();
        ColumnMetaPB selected;
        ASSERT_TRUE(segment._column_meta_accessor
                            ->get_column_meta_by_uid(footer, 1, &selected, &stats, nullptr)
                            .ok());
        EXPECT_EQ(selected.unique_id(), 1);
        EXPECT_EQ(selected.raw_data_bytes(), 400);
        ASSERT_EQ(reader->reads().size(), external ? 1 : 0);
        if (external) {
            const auto [offset, bytes] = reader->reads().front();
            std::cout << "selected_read offset=" << offset << " bytes=" << bytes << std::endl;
            EXPECT_LT(bytes, region_bytes);
        }
    }

    static constexpr uint32_t kRows = 8192;

    static ColumnMetaPB int_meta(int uid, uint64_t raw_bytes = 0) {
        ColumnMetaPB meta;
        meta.set_column_id(uid);
        meta.set_unique_id(uid);
        meta.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_INT));
        meta.set_length(4);
        meta.set_encoding(PLAIN_ENCODING);
        meta.set_compression(NO_COMPRESSION);
        meta.set_num_rows(kRows);
        meta.set_raw_data_bytes(raw_bytes);
        auto* ordinal = meta.add_indexes();
        ordinal->set_type(ORDINAL_INDEX);
        ordinal->mutable_ordinal_index()->mutable_root_page()->set_is_root_data_page(true);
        return meta;
    }

    // Real PBs/accessor/cache/readers; only the footer source and absent data pages are mocked.
    // These fixtures may initialize iterators, but must not read data with next_batch().
    void synthetic_segment(std::vector<ColumnMetaPB> metas, bool external = true,
                           uint32_t rows = kRows) {
        _footer = std::make_shared<SegmentFooterPB>();
        _footer->set_num_rows(rows);
        _footer->set_version(external ? SEGMENT_FOOTER_VERSION_V3_EXT_COL_META
                                      : SEGMENT_FOOTER_VERSION_V2_BASELINE);
        _tablet = std::make_shared<TabletSchema>();
        std::string bytes(128, 'x');
        if (external) {
            _footer->set_col_meta_region_start(bytes.size());
        }
        _ranges.clear();
        for (const auto& meta : metas) {
            auto col = create_int_value(meta.unique_id(),
                                        FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, false);
            col->set_type(static_cast<FieldType>(meta.type()));
            _tablet->append_column(*col);
            if (external) {
                std::string serialized;
                ASSERT_TRUE(meta.SerializeToString(&serialized));
                _ranges.emplace_back(bytes.size(), serialized.size());
                auto* entry = _footer->add_column_meta_entries();
                entry->set_unique_id(meta.unique_id());
                entry->set_length(serialized.size());
                bytes += serialized;
            } else {
                _footer->add_columns()->CopyFrom(meta);
            }
        }
        _counter = std::make_shared<CountingMetaFileReader>(std::move(bytes));
        auto segment = std::make_shared<testing::NiceMock<MockSegment>>(_tablet);
        segment->set_file_reader_for_test(_counter);
        segment->_num_rows = rows;
        ON_CALL(*segment, num_rows()).WillByDefault(testing::Return(rows));
        ON_CALL(*segment, _get_segment_footer(testing::_, testing::_, testing::_))
                .WillByDefault([footer = _footer](std::shared_ptr<SegmentFooterPB>& out,
                                                  OlapReaderStatistics*, const io::IOContext*) {
                    out = footer;
                    return Status::OK();
                });
        _segment = segment;
    }

    ReadSchemaSPtr projection(std::initializer_list<int> ordinals) {
        std::vector<TabletColumnPtr> columns;
        for (auto cid : ordinals) {
            columns.push_back(_tablet->columns()[cid]);
        }
        return std::make_shared<ReadSchema>(std::move(columns));
    }

    std::unique_ptr<SegmentIterator> init_scan(ReadSchemaSPtr schema, StorageReadOptions& opts) {
        auto iter = std::make_unique<SegmentIterator>(_segment, std::move(schema), opts);
        auto status = iter->init(opts);
        EXPECT_TRUE(status.ok()) << status;
        return iter;
    }

    void expect_prediction(ReadSchemaSPtr schema, size_t expected) {
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.block_row_max = kRows;
        opts.preferred_block_size_bytes = 65536;
        auto iter = init_scan(std::move(schema), opts);
        ASSERT_NE(iter->_block_size_predictor, nullptr);
        EXPECT_EQ(expected, iter->_block_size_predictor->predict_next_rows());
    }

    std::shared_ptr<SegmentFooterPB> _footer;
    TabletSchemaSPtr _tablet;
    std::shared_ptr<Segment> _segment;
    std::shared_ptr<CountingMetaFileReader> _counter;
    std::vector<std::pair<size_t, size_t>> _ranges;
};

DORIS_TEST_SUITE_CONFIG(SegmentAdaptiveMetaReadTest) {
    config::enable_adaptive_batch_size = true;
    config::max_segment_partial_column_cache_size = 100;
}

TEST_F(SegmentAdaptiveMetaReadTest, V3AdaptiveInitializationDoesNotReadAllColumns) {
    check_initialization(true, true);
}

TEST_F(SegmentAdaptiveMetaReadTest, V3DisabledInitializationDoesNotReadAllColumns) {
    check_initialization(false, true);
}

TEST_F(SegmentAdaptiveMetaReadTest, V2InitializationDoesNotIssueExternalReads) {
    check_initialization(true, false);
}

TEST_F(SegmentAdaptiveMetaReadTest, SegmentZonemapPrunesBeforeUnneededMetadata) {
    std::vector<ColumnMetaPB> metas;
    for (int uid = 0; uid < 1024; ++uid) {
        metas.push_back(int_meta(uid, 4 * kRows));
    }
    auto* index = metas[1].add_indexes();
    index->set_type(ZONE_MAP_INDEX);
    auto* zone = index->mutable_zone_map_index()->mutable_segment_zone_map();
    zone->set_min("1");
    zone->set_max("10");
    zone->set_has_null(false);
    zone->set_has_not_null(true);
    ASSERT_NO_FATAL_FAILURE(synthetic_segment(std::move(metas)));
    auto schema = projection({1, 900});
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    auto pred = create_comparison_predicate<PredicateType::GE>(
            0, schema->column(0)->name(), schema->data_type(0), Field::create_field<TYPE_INT>(20),
            false);
    auto block_pred = AndBlockColumnPredicate::create_shared();
    block_pred->add_column_predicate(SingleColumnBlockPredicate::create_unique(pred));
    opts.col_id_to_predicates.emplace(0, std::move(block_pred));
    std::unique_ptr<RowwiseIterator> iter;
    ASSERT_TRUE(_segment->new_iterator(schema, opts, &iter).ok());
    EXPECT_NE(dynamic_cast<EmptySegmentIterator*>(iter.get()), nullptr);
    EXPECT_EQ(stats.filtered_segment_number, 1);
    EXPECT_EQ(stats.rows_stats_filtered, kRows);
    EXPECT_EQ(_counter->reads(), (std::vector {_ranges[1]}));
}

TEST_F(SegmentAdaptiveMetaReadTest, PhysicalHintsFollowProjectionAndCache) {
    for (bool external : {false, true}) {
        SCOPED_TRACE(external);
        ASSERT_NO_FATAL_FAILURE(
                synthetic_segment({int_meta(0, 1024ULL * kRows), int_meta(1, 2048ULL * kRows),
                                   int_meta(2, 1ULL << 40)},
                                  external));
        ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({0}), 64));
        EXPECT_EQ(_counter->reads(), (external ? std::vector {_ranges[0]}
                                               : std::vector<std::pair<size_t, size_t>> {}));
        _counter->clear_reads();
        ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({0}), 64));
        EXPECT_TRUE(_counter->reads().empty());
        ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({1}), 32));
        EXPECT_EQ(_counter->reads(), (external ? std::vector {_ranges[1]}
                                               : std::vector<std::pair<size_t, size_t>> {}));
        ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({0, 1}), 21));
        ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({2}), 1));
    }
}

TEST_F(SegmentAdaptiveMetaReadTest, AdaptiveHintsRespectSkipIndexIterators) {
    ASSERT_NO_FATAL_FAILURE(synthetic_segment({int_meta(0, 1024ULL * kRows)}));
    for (bool skip_index_iterators : {false, true}) {
        SCOPED_TRACE(skip_index_iterators);
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.block_row_max = kRows;
        opts.preferred_block_size_bytes = 65536;
        opts.skip_index_iterators = skip_index_iterators;
        auto iter = init_scan(projection({0}), opts);
        ASSERT_NE(iter->_column_iterators[0], nullptr);
        EXPECT_EQ(iter->_index_query_context == nullptr, skip_index_iterators);
        ASSERT_NE(iter->_block_size_predictor, nullptr);
        EXPECT_EQ(iter->_block_size_predictor->predict_next_rows(), 64);
    }
}

TEST_F(SegmentAdaptiveMetaReadTest, MissingHintsDefaultsAndDeleteSuffix) {
    auto missing = int_meta(1);
    missing.clear_raw_data_bytes();
    ASSERT_NO_FATAL_FAILURE(
            synthetic_segment({int_meta(0, 1024ULL * kRows), missing, int_meta(2, 1ULL << 40)}));
    auto added =
            create_int_value(3, FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, false, "7");
    _tablet->append_column(*added);
    ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({1}), 4096));
    ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({3}), 4096));
    ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({0, 1, 3}), 64));
    auto schema = projection({0});
    schema->append_dropped_columns({_tablet->column(2)});
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    opts.block_row_max = kRows;
    opts.preferred_block_size_bytes = 65536;
    auto pred = create_comparison_predicate<PredicateType::GE>(
            1, schema->column(1)->name(), schema->data_type(1), Field::create_field<TYPE_INT>(0),
            false);
    opts.delete_condition_predicates->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(pred));
    auto iter = init_scan(schema, opts);
    ASSERT_NE(iter->_column_iterators[1], nullptr);
    ASSERT_NE(iter->_block_size_predictor, nullptr);
    EXPECT_EQ(iter->_block_size_predictor->predict_next_rows(), 64);
}

// The probe replaces the first prediction only when the segment cannot tell the row width.
TEST_F(SegmentAdaptiveMetaReadTest, ProbeRowsCapFirstPredictionWithoutFullSize) {
    auto variant = int_meta(3, 1536ULL * kRows);
    variant.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_VARIANT));
    auto missing = int_meta(0);
    missing.clear_raw_data_bytes();
    // Column 0 has no size, column 1 is narrow, column 2 has 1 KB per row. Column 4 has only NULLs,
    // so its recorded size is 0.
    ASSERT_NO_FATAL_FAILURE(
            synthetic_segment({missing, int_meta(1, 8ULL * kRows), int_meta(2, 1024ULL * kRows),
                               variant, int_meta(4, 0)}));
    // Column 5 is a path extracted from a VARIANT, which has no size of its own.
    TabletColumn path(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                      FieldType::OLAP_FIELD_TYPE_STRING, true);
    path.set_name("v.a");
    path.set_unique_id(-1);
    path.set_parent_unique_id(100);
    path.set_path_info(PathInData("v.a"));
    _tablet->append_column(path);

    // The columns, the first prediction, and the prediction after a narrow first block. The rows after
    // a small first block end where the first block would have ended without the probe.
    const std::vector<std::tuple<ReadSchemaSPtr, size_t, size_t>> cases {
            {projection({0}), 32, 4064},    {projection({1}), 4096, kRows},
            {projection({2}), 64, kRows},   {projection({3}), 32, 10},
            {projection({4}), 4096, kRows}, {projection({1, 3}), 32, 10},
            {projection({1, 5}), 32, 4064}, {projection({2, 3}), 25, kRows},
            {projection({2, 5}), 32, 32},
    };
    Block narrow;
    narrow.insert({ColumnInt32::create(32, 0), std::make_shared<DataTypeInt32>(), "narrow"});
    for (size_t i = 0; i < cases.size(); ++i) {
        SCOPED_TRACE(i);
        const auto& [schema, first_rows, next_rows] = cases[i];
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.block_row_max = kRows;
        opts.preferred_block_size_bytes = 65536;
        opts.adaptive_probe_rows = 32;
        auto iter = init_scan(schema, opts);
        ASSERT_NE(iter->_block_size_predictor, nullptr);
        EXPECT_EQ(iter->_block_size_predictor->predict_next_rows(), first_rows);
        iter->_block_size_predictor->update(narrow);
        EXPECT_EQ(iter->_block_size_predictor->predict_next_rows(), next_rows);
        // A second narrow block replaces the recorded size.
        iter->_block_size_predictor->update(narrow);
        EXPECT_EQ(iter->_block_size_predictor->predict_next_rows(), kRows);
    }
}

TEST_F(SegmentAdaptiveMetaReadTest, DisabledAndEmptySegments) {
    ASSERT_NO_FATAL_FAILURE(synthetic_segment({int_meta(0, 1024ULL * kRows)}));
    for (bool enabled : {false, true}) {
        test::set_config(config::enable_adaptive_batch_size, enabled);
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.block_row_max = kRows;
        opts.preferred_block_size_bytes = enabled ? 0 : 65536;
        auto iter = init_scan(projection({0}), opts);
        EXPECT_EQ(iter->_block_size_predictor, nullptr);
        EXPECT_EQ(iter->_opts.block_row_max, kRows);
    }
    test::set_config(config::enable_adaptive_batch_size, true);
    ASSERT_NO_FATAL_FAILURE(synthetic_segment({int_meta(0)}, true, 0));
    ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({0}), 4096));
    EXPECT_TRUE(_counter->reads().empty());
}

TEST_F(SegmentAdaptiveMetaReadTest, ExplicitTraversalStillVisitsAllColumns) {
    ASSERT_NO_FATAL_FAILURE(synthetic_segment({int_meta(0, 1), int_meta(1, 2), int_meta(2, 3)}));
    std::vector<int> uids;
    ASSERT_TRUE(_segment->traverse_column_meta_pbs(
                                [&](const ColumnMetaPB& meta) { uids.push_back(meta.unique_id()); })
                        .ok());
    EXPECT_EQ(uids, (std::vector<int> {0, 1, 2}));
    EXPECT_EQ(_counter->reads(),
              (std::vector<std::pair<size_t, size_t>> {{128, _counter->size() - 128}}));
}

TEST_F(SegmentAdaptiveMetaReadTest, ConcurrentProjectionsKeepIndependentHints) {
    ASSERT_NO_FATAL_FAILURE(
            synthetic_segment({int_meta(0, 1024ULL * kRows), int_meta(1, 2048ULL * kRows)}));
    // Preinitialize the shared accessor/cache, not the readers. Different UIDs miss concurrently.
    OlapReaderStatistics stats;
    ASSERT_TRUE(_segment->_create_column_meta_once(&stats, nullptr).ok());
    auto a = projection({0});
    auto b = projection({1});
    std::barrier start(2);
    std::vector<std::thread> threads;
    for (int i = 0; i < 2; ++i) {
        threads.emplace_back([&, i] {
            SCOPED_INIT_THREAD_CONTEXT();
            start.arrive_and_wait();
            for (int repeat = 0; repeat < 16; ++repeat) {
                expect_prediction(i == 0 ? a : b, i == 0 ? 64 : 32);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    auto reads = _counter->reads();
    std::sort(reads.begin(), reads.end());
    EXPECT_EQ(reads, _ranges);
}

TEST_F(SegmentAdaptiveMetaReadTest, ComplexReaderUsesOuterBytesOnly) {
    auto meta = int_meta(0, 1024ULL * kRows);
    meta.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_ARRAY));
    meta.clear_indexes();
    meta.add_children_columns()->CopyFrom(int_meta(10, 1ULL << 40));
    auto* offsets = meta.add_children_columns();
    offsets->CopyFrom(int_meta(11, 1ULL << 40));
    offsets->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT));
    offsets->set_length(8);
    offsets->set_encoding(BIT_SHUFFLE);
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), 1024ULL * kRows);
    meta.clear_unique_id();
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), std::nullopt);
}

TEST_F(SegmentAdaptiveMetaReadTest, PhysicalReaderUidBoundaries) {
    constexpr uint64_t kRawBytes = 1ULL << 40;
    auto meta = int_meta(0, kRawBytes);
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), kRawBytes);

    meta.set_unique_id(UINT32_MAX - 1);
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), kRawBytes);

    meta.set_unique_id(UINT32_MAX);
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), std::nullopt);

    meta.clear_unique_id();
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), std::nullopt);

    meta.set_unique_id(0);
    meta.set_raw_data_bytes(0);
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), 0);

    meta.clear_raw_data_bytes();
    ASSERT_TRUE(ColumnReader::create({}, meta, kRows, nullptr, &reader).ok());
    EXPECT_EQ(reader->raw_data_bytes(), std::nullopt);
}

TEST_F(SegmentAdaptiveMetaReadTest, VariantRootHintAndDynamicPaths) {
    for (bool external : {false, true}) {
        auto root = int_meta(0, 1024ULL * kRows);
        root.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_VARIANT));
        ASSERT_NO_FATAL_FAILURE(synthetic_segment({root, int_meta(1, 2048ULL * kRows)}, external));
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        std::shared_ptr<VariantColumnReader> reader;
        ASSERT_TRUE(_segment->get_variant_root_reader(_tablet->column(0), opts, &reader).ok());
        EXPECT_EQ(reader->raw_data_bytes(), root.raw_data_bytes());
        EXPECT_EQ(reader->_root_column_reader->raw_data_bytes(), root.raw_data_bytes());
        ColumnIteratorUPtr iter;
        std::optional<uint64_t> hint = 99;
        ASSERT_TRUE(_segment->new_column_iterator(_tablet->column(0), &iter, &opts, nullptr, &hint)
                            .ok());
        EXPECT_EQ(hint, root.raw_data_bytes());
        TabletColumn physical = _tablet->column(1);
        physical.set_parent_unique_id(0);
        physical.set_path_info(PathInData("v.i"));
        ASSERT_TRUE(_segment->new_column_iterator(physical, &iter, &opts, nullptr, &hint).ok());
        EXPECT_EQ(hint, 2048ULL * kRows);
        for (const auto* path : {"a", "b"}) {
            TabletColumn dynamic = _tablet->column(0);
            dynamic.set_unique_id(-1);
            dynamic.set_parent_unique_id(0);
            dynamic.set_is_nullable(true);
            dynamic.set_path_info(PathInData(std::string("v.") + path));
            const auto status =
                    _segment->new_column_iterator(dynamic, &iter, &opts, nullptr, &hint);
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(hint, std::nullopt);
        }
    }
}

TEST_F(SegmentAdaptiveMetaReadTest, SyntheticSystemValuesDoNotReadPhysicalMetadata) {
    auto meta = int_meta(0, 1024ULL * kRows);
    meta.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_BIGINT));
    meta.set_length(8);
    ASSERT_NO_FATAL_FAILURE(synthetic_segment({meta}));
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    opts.version = Version(7, 7);
    opts.commit_tso = TsoRange(100, 100);
    for (const auto& name : {VERSION_COL, COMMIT_TSO_COL}) {
        TabletColumn column = _tablet->column(0);
        column.set_name(name);
        ColumnIteratorUPtr iter;
        std::optional<uint64_t> hint = 99;
        ASSERT_TRUE(_segment->new_column_iterator(column, &iter, &opts, nullptr, &hint).ok());
        EXPECT_EQ(hint, std::nullopt);
        EXPECT_TRUE(_counter->reads().empty());
        ColumnIteratorOptions iter_opts;
        iter_opts.stats = &stats;
        ASSERT_TRUE(iter->init(iter_opts).ok());
        auto data = DataTypeFactory::instance().create_data_type(column, false)->create_column();
        size_t n = 2;
        bool has_null = false;
        ASSERT_TRUE(iter->next_batch(&n, data, &has_null).ok());
        ASSERT_EQ(data->size(), 2);
        EXPECT_EQ(data->get_int(0), column.name() == VERSION_COL ? 7 : 100);
        EXPECT_EQ(data->get_int(1), column.name() == VERSION_COL ? 7 : 100);
    }
    // Range rowsets must still use the physical VERSION column and keep its positive hint.
    TabletColumn version = _tablet->column(0);
    version.set_name(VERSION_COL);
    opts.version = Version(6, 7);
    ColumnIteratorUPtr iter;
    std::optional<uint64_t> hint;
    ASSERT_TRUE(_segment->new_column_iterator(version, &iter, &opts, nullptr, &hint).ok());
    EXPECT_EQ(hint, meta.raw_data_bytes());
    EXPECT_EQ(_counter->reads(), (std::vector {_ranges[0]}));
}

TEST_F(SegmentAdaptiveMetaReadTest, InvalidRequestedMetadataStillFails) {
    auto invalid = int_meta(1, 1024ULL * kRows);
    invalid.clear_indexes();
    ASSERT_NO_FATAL_FAILURE(synthetic_segment({int_meta(0, 1024ULL * kRows), invalid}));
    ASSERT_NO_FATAL_FAILURE(expect_prediction(projection({0}), 64));
    OlapReaderStatistics stats;
    StorageReadOptions opts(stats);
    ColumnIteratorUPtr iter;
    std::optional<uint64_t> hint = 99;
    const auto status =
            _segment->new_column_iterator(_tablet->column(1), &iter, &opts, nullptr, &hint);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(hint, 99);
}

class SegmentAdaptiveDiskReadTest : public SegmentAdaptiveMetaReadTest {
protected:
    void SetUp() override {
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->delete_directory(kDir).ok());
        ASSERT_TRUE(fs->create_directory(kDir).ok());
        _tablet = std::make_shared<TabletSchema>();
        _tablet->append_column(*create_int_key(0, false));
        for (int uid = 1; uid <= 3; ++uid) {
            auto col = create_string_key(uid, false);
            col->set_is_key(false);
            _tablet->append_column(*col);
        }
        _tablet->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);
        const std::string path = std::string(kDir) + "/segment_7.dat";
        io::FileWriterPtr file;
        ASSERT_TRUE(fs->create_file(path, &file).ok());
        TestVerticalSegmentWriter writer(file.get(), 7, _tablet, nullptr, nullptr, {}, nullptr);
        ASSERT_TRUE(writer.init().ok());
        RowCursor row;
        ASSERT_TRUE(row.init_scan_key(_tablet, {Field::create_field<TYPE_INT>(0),
                                                Field::create_field<TYPE_STRING>(std::string()),
                                                Field::create_field<TYPE_STRING>(std::string()),
                                                Field::create_field<TYPE_STRING>(std::string())})
                            .ok());
        for (uint32_t rid = 0; rid < kRows; ++rid) {
            row.mutable_field(0) = Field::create_field<TYPE_INT>(rid);
            for (int cid = 1; cid <= 3; ++cid) {
                row.mutable_field(cid) = Field::create_field<TYPE_STRING>(payload(rid, cid));
            }
            ASSERT_TRUE(writer.append_row(row).ok());
        }
        uint64_t index_size = 0;
        uint64_t file_size = 0;
        ASSERT_TRUE(writer.finalize_columns(&index_size).ok());
        ASSERT_TRUE(writer.finalize_footer(&file_size).ok());
        ASSERT_TRUE(file->close().ok());
        ASSERT_TRUE(Segment::open(fs, path, 100, 7, RowsetId {.version = 1}, _tablet,
                                  io::FileReaderOptions {}, &_segment)
                            .ok());
        ASSERT_TRUE(_segment->_get_segment_footer(_footer, nullptr, nullptr).ok());
        _meta.clear();
        ColumnMetaAccessor accessor;
        ASSERT_TRUE(accessor.init(*_footer, _segment->_file_reader).ok());
        ASSERT_TRUE(
                accessor.traverse_metas(*_footer,
                                        [&](const ColumnMetaPB& meta) { _meta.push_back(meta); })
                        .ok());
        _ranges.clear();
        size_t offset = _footer->col_meta_region_start();
        for (const auto& entry : _footer->column_meta_entries()) {
            _ranges.emplace_back(offset, entry.length());
            offset += entry.length();
        }
        _counter = std::make_shared<CountingMetaFileReader>(_segment->_file_reader);
        _segment->_file_reader = _counter;
    }

    void TearDown() override {
        _segment.reset();
        _counter.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kDir).ok());
    }

    static std::string payload(uint32_t rid, int cid) {
        return std::string(1024 * cid, static_cast<char>('a' + rid % 26)) + std::to_string(rid);
    }

    std::vector<std::pair<size_t, size_t>> meta_reads() {
        std::vector<std::pair<size_t, size_t>> result;
        size_t end = _ranges.back().first + _ranges.back().second;
        for (auto range : _counter->reads()) {
            if (range.first < end && range.first + range.second > _ranges.front().first) {
                result.push_back(range);
            }
        }
        return result;
    }

    void scan(std::initializer_list<int> cids) {
        auto schema = projection(cids);
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.block_row_max = kRows;
        opts.preferred_block_size_bytes = 65536;
        opts.io_ctx.reader_type = ReaderType::READER_QUERY;
        std::unique_ptr<RowwiseIterator> iter;
        ASSERT_TRUE(_segment->new_iterator(schema, opts, &iter).ok());
        auto* segment_iter = dynamic_cast<SegmentIterator*>(iter.get());
        ASSERT_NE(segment_iter, nullptr);
        ASSERT_NE(segment_iter->_block_size_predictor, nullptr);
        uint64_t bytes = 0;
        for (int cid : cids) {
            bytes += _meta[cid].raw_data_bytes();
        }
        const size_t first_rows = static_cast<size_t>(65536.0 / (bytes / double(kRows)));
        EXPECT_EQ(first_rows, segment_iter->_block_size_predictor->predict_next_rows());
        uint32_t rid = 0;
        auto block = schema->create_read_block();
        while (true) {
            block.clear_column_data();
            auto status = iter->next_batch(&block);
            ASSERT_TRUE(status.ok() || status.is<ErrorCode::END_OF_FILE>()) << status;
            if (rid == 0) {
                EXPECT_EQ(block.rows(), first_rows);
            }
            for (size_t row = 0; row < block.rows(); ++row, ++rid) {
                size_t pos = 0;
                for (int cid : cids) {
                    const auto& column = block.get_by_position(pos++).column;
                    if (cid == 0) {
                        EXPECT_EQ(column->get_int(row), rid);
                    } else {
                        EXPECT_EQ(column->get_data_at(row).to_string(), payload(rid, cid));
                    }
                }
            }
            if (status.is<ErrorCode::END_OF_FILE>()) {
                break;
            }
        }
        EXPECT_EQ(rid, kRows);
    }

    static constexpr auto kDir = "./ut_dir/adaptive_segment_metadata";
    std::vector<ColumnMetaPB> _meta;
};

DORIS_TEST_SUITE_CONFIG(SegmentAdaptiveDiskReadTest) {
    config::enable_adaptive_batch_size = true;
    config::max_segment_partial_column_cache_size = 100;
}

TEST_F(SegmentAdaptiveDiskReadTest, ColdWarmAndDifferentProjectionPreserveFirstBatchAndData) {
    ASSERT_NO_FATAL_FAILURE(scan({0, 1}));
    EXPECT_EQ(meta_reads(), (std::vector {_ranges[0], _ranges[1]}));
    _counter->clear_reads();
    ASSERT_NO_FATAL_FAILURE(scan({0, 1}));
    EXPECT_TRUE(meta_reads().empty());
    _counter->clear_reads();
    ASSERT_NO_FATAL_FAILURE(scan({0, 2}));
    EXPECT_EQ(meta_reads(), (std::vector {_ranges[2]}));
    _counter->clear_reads();
    ASSERT_NO_FATAL_FAILURE(scan({0, 1, 2, 3}));
    EXPECT_EQ(meta_reads(), (std::vector {_ranges[3]}));
}

TEST_F(SegmentAdaptiveDiskReadTest, ConcurrentProjectionsPreserveFirstBatchAndData) {
    std::barrier start(2);
    std::thread first([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        start.arrive_and_wait();
        scan({0, 1});
    });
    std::thread second([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        start.arrive_and_wait();
        scan({0, 2});
    });
    first.join();
    second.join();
    // Concurrent misses of uid=0 need not be single-flight. No other column is requested.
    const auto reads = meta_reads();
    EXPECT_FALSE(reads.empty());
    for (const auto& range : reads) {
        EXPECT_NE(std::find(_ranges.begin(), _ranges.begin() + 3, range), _ranges.begin() + 3);
    }
}

} // namespace
} // namespace doris::segment_v2
