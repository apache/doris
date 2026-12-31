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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "exprs/vectorized_fn_call.h"
#include "io/fs/local_file_system.h"
#include "storage/index/ann/ann_range_search_runtime.h"
#include "storage/index/ann/ann_topn_runtime.h"
#include "storage/index/ann/faiss_ann_index.h"
#include "storage/index/ann/vector_search_utils.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/inverted/clucene/lucene_ann_store.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_iterator.h"
#include "storage/segment/virtual_column_iterator.h"

namespace doris::segment_v2 {

using vector_search_utils::MockIndexFileReader;

class AnnIndexLoadTest : public VectorSearchTest, public testing::WithParamInterface<int> {
protected:
    void SetUp() override {
        VectorSearchTest::SetUp();
        _meta._index_id = 1;
        _meta._properties = {{"index_type", "hnsw"}, {"metric_type", "l2_distance"}, {"dim", "4"}};
        _file_reader = std::make_shared<MockIndexFileReader>();
        _reader = std::make_shared<AnnIndexReader>(&_meta, _file_reader, 10);
    }

    void expect_open_failure() {
        EXPECT_CALL(*_file_reader, init(testing::_, testing::_))
                .WillOnce(testing::Return(Status::OK()));
        EXPECT_CALL(*_file_reader, open_ann_source(testing::_, testing::_))
                .WillOnce([this](const TabletIndex*,
                                 const io::IOContext*) -> Result<std::unique_ptr<AnnIndexSource>> {
                    return ResultError(Status(GetParam(), "injected ANN open failure"));
                });
    }

    int expected_code() const {
        return GetParam() == ErrorCode::INVERTED_INDEX_SNII_NOT_FOUND
                       ? ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND
                       : GetParam();
    }

    void check_range_load_status(int load_code) {
        std::vector<std::unique_ptr<IndexIterator>> index_iterators(1);
        index_iterators[0] = std::make_unique<AnnIndexIterator>(_reader);
        std::vector<std::unique_ptr<ColumnIterator>> column_iterators;
        AnnRangeSearchRuntime runtime;
        runtime.is_ann_range_search = true;
        runtime.dim = 4;
        runtime.metric_type = AnnIndexMetric::L2;
        runtime.user_params.ann_index_max_distance_computations = 0;
        roaring::Roaring candidates;
        candidates.addRange(0, 10);
        const auto original_candidates = candidates;
        AnnIndexStats stats;
        AnnRangeSearchEvaluationResult result;
        VectorizedFnCall expr;
        const std::vector<ColumnId> idx_to_cid {0};
        auto status =
                expr.evaluate_ann_range_search(runtime, index_iterators, idx_to_cid,
                                               column_iterators, 10, candidates, stats, result);
        const bool missing = load_code == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND;
        EXPECT_EQ(status.code(), missing ? ErrorCode::OK : load_code);
        EXPECT_FALSE(result.executed);
        EXPECT_EQ(stats.fall_back_brute_force_cnt, missing ? 1 : 0);
        EXPECT_EQ(candidates, original_candidates);
    }

    void check_topn_load_status(int load_code) {
        auto schema = std::make_shared<TabletSchema>();
        auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
        segment->_num_rows = 10;
        TabletColumn vector_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                   FieldType::OLAP_FIELD_TYPE_ARRAY);
        vector_column.set_name("embedding");
        TabletColumn element_column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                    FieldType::OLAP_FIELD_TYPE_FLOAT);
        vector_column.add_sub_column(element_column);
        schema->append_column(vector_column);
        auto read_schema = std::make_shared<Schema>(schema->columns(), std::vector<ColumnId> {0});
        OlapReaderStatistics stats;
        SegmentIterator iter(segment, read_schema);
        iter._opts.stats = &stats;
        iter._index_iterators.resize(1);
        iter._index_iterators[0] = std::make_unique<AnnIndexIterator>(_reader);
        iter._need_read_data_indices[0] = false;
        iter._row_bitmap.addRange(0, 10);
        const auto original_candidates = iter._row_bitmap;

        VExprContextSPtr order_ctx;
        ASSERT_TRUE(VExpr::create_expr_tree(read_from_json<TExpr>(_distance_function_call_thrift),
                                            order_ctx)
                            .ok());
        iter._ann_topn_runtime = std::make_shared<AnnTopNRuntime>(true, 5, order_ctx);
        iter._ann_topn_runtime->_src_column_idx = 0;
        iter._ann_topn_runtime->_metric_type = AnnIndexMetric::L2;
        iter._ann_topn_runtime->_user_params.ann_index_max_distance_computations = 0;
        // Model prepare()'s non-empty query so the test reaches index loading, not NULL fallback.
        iter._ann_topn_runtime->_query_array = ColumnFloat32::create(4, 0.0f);

        auto status = iter._apply_ann_topn_predicate();
        const bool missing = load_code == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND;
        EXPECT_EQ(status.code(), missing ? ErrorCode::OK : load_code);
        EXPECT_EQ(iter._need_read_data_indices[0], missing);
        EXPECT_EQ(stats.ann_fall_back_brute_force_cnt, missing ? 1 : 0);
        EXPECT_EQ(iter._row_bitmap, original_candidates);
    }

    TabletIndex _meta;
    std::shared_ptr<MockIndexFileReader> _file_reader;
    std::shared_ptr<AnnIndexReader> _reader;
};

TEST_P(AnnIndexLoadTest, OpenStatusReachesIterator) {
    expect_open_failure();
    AnnIndexIterator iterator(_reader);
    auto status = iterator.load_index();
    EXPECT_EQ(status.code(), expected_code());
    EXPECT_THAT(status.msg(), testing::HasSubstr("injected ANN open failure"));
    // A repeated load returns the stored failure instead of reporting success with a partial index.
    EXPECT_EQ(iterator.load_index().code(), expected_code());
    EXPECT_EQ(_reader->_vector_index, nullptr);
    const int health_code = expected_code() == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND
                                    ? ErrorCode::OK
                                    : expected_code();
    EXPECT_EQ(_reader->healthy_status().code(), health_code);
    ColumnReader owner;
    owner._index_readers.emplace(_meta.index_id(), _reader);
    EXPECT_EQ(owner.healthy_status().code(), health_code);
    EXPECT_TRUE(owner._healthy_status.status().ok());
}

TEST_P(AnnIndexLoadTest, InitStatusIsPreserved) {
    EXPECT_CALL(*_file_reader, init(testing::_, testing::_))
            .WillOnce(testing::Return(Status(GetParam(), "injected ANN init failure")));
    EXPECT_CALL(*_file_reader, open_ann_source(testing::_, testing::_)).Times(0);
    AnnIndexIterator iterator(_reader);
    auto status = iterator.load_index();
    EXPECT_EQ(status.code(), GetParam());
    EXPECT_EQ(status.msg(), "injected ANN init failure");
    EXPECT_EQ(_reader->healthy_status().code(),
              GetParam() == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND ? ErrorCode::OK : GetParam());
}

TEST_P(AnnIndexLoadTest, RangeFallsBackOnlyForMissingIndex) {
    expect_open_failure();
    check_range_load_status(expected_code());
}

TEST_P(AnnIndexLoadTest, TopNFallsBackOnlyForMissingIndex) {
    expect_open_failure();
    check_topn_load_status(expected_code());
}

// An injected BYPASS still propagates; a real empty container now returns FILE_NOT_FOUND.
INSTANTIATE_TEST_SUITE_P(LoadErrors, AnnIndexLoadTest,
                         testing::Values(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND,
                                         ErrorCode::INVERTED_INDEX_SNII_NOT_FOUND,
                                         ErrorCode::IO_ERROR, ErrorCode::MEM_LIMIT_EXCEEDED,
                                         ErrorCode::INVERTED_INDEX_FILE_CORRUPTED,
                                         ErrorCode::INVERTED_INDEX_CLUCENE_ERROR,
                                         ErrorCode::INVERTED_INDEX_BYPASS, ErrorCode::NOT_FOUND));

TEST_F(AnnIndexLoadTest, EmptyV2ContainerFallsBackToScan) {
    auto fs = io::global_local_filesystem();
    const std::string directory = "./ut_dir/ann_empty_container";
    ASSERT_TRUE(fs->delete_directory(directory).ok());
    ASSERT_TRUE(fs->create_directory(directory).ok());
    const std::string prefix = directory + "/segment_0";
    const auto path = InvertedIndexDescriptor::get_index_file_path_v2(prefix);
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(fs->create_file(path, &file_writer).ok());
    {
        // A skipped ANN build leaves no logical indexes in the real V2 writer.
        IndexFileWriter writer(fs, prefix, "empty_ann", 0, InvertedIndexStorageFormatPB::V2,
                               std::move(file_writer), false);
        ASSERT_TRUE(writer.begin_close().ok());
        ASSERT_TRUE(writer.finish_close().ok());
    }
    int64_t size = -1;
    ASSERT_TRUE(fs->file_size(path, &size).ok());
    ASSERT_EQ(size, 0);

    _reader = std::make_shared<AnnIndexReader>(
            &_meta, std::make_shared<IndexFileReader>(fs, prefix, InvertedIndexStorageFormatPB::V2),
            10);
    check_range_load_status(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(_reader->healthy_status().ok());
    _reader = std::make_shared<AnnIndexReader>(
            &_meta, std::make_shared<IndexFileReader>(fs, prefix, InvertedIndexStorageFormatPB::V2),
            10);
    check_topn_load_status(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(_reader->healthy_status().ok());
    ASSERT_TRUE(fs->delete_directory(directory).ok());
}

TEST_F(AnnIndexLoadTest, NullReaderIsNotMissingIndex) {
    AnnIndexIterator iterator(nullptr);
    EXPECT_TRUE(iterator.load_index().is<ErrorCode::INDEX_INVALID_PARAMETERS>());
}

TEST_F(AnnIndexLoadTest, MissingInternalFaissFileIsNotMissingIndex) {
    for (const auto* type : {"hnsw", "ivf", "ivf_on_disk"}) {
        SCOPED_TRACE(type);
        _meta._properties["index_type"] = type;
        auto reader = std::make_shared<AnnIndexReader>(&_meta, _file_reader, 0);
        EXPECT_CALL(*_file_reader, init(testing::_, testing::_))
                .WillOnce(testing::Return(Status::OK()));
        EXPECT_CALL(*_file_reader, open_ann_source(testing::_, testing::_))
                .WillOnce([this](const TabletIndex*,
                                 const io::IOContext*) -> Result<std::unique_ptr<AnnIndexSource>> {
                    // The logical index opens successfully, but its directory lacks ann.faiss.
                    lucene::store::Directory* directory = _ram_dir.get();
                    return std::make_unique<LuceneAnnSource>(
                            std::shared_ptr<lucene::store::Directory>(
                                    new DorisCompoundReader(directory->openInput("index_file"),
                                                            EntriesType {}),
                                    DirectoryDeleter {}));
                });
        auto status = reader->load_index(nullptr);
        EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>()) << status;
        EXPECT_TRUE(reader->healthy_status().is<ErrorCode::INVERTED_INDEX_CLUCENE_ERROR>());
    }
}

TEST_F(AnnIndexLoadTest, SparseTopNRanksOnlyIndexedCandidates) {
    TQueryOptions query_options;
    RuntimeState state(query_options, TQueryGlobals());
    for (const auto* type : {"hnsw", "ivf", "ivf_on_disk"}) {
        for (bool l2 : {true, false}) {
            for (bool all_empty : {false, true}) {
                SCOPED_TRACE(fmt::format("type={} l2={} all_empty={}", type, l2, all_empty));
                _meta._properties["index_type"] = type;
                _meta._properties["metric_type"] = l2 ? "l2_distance" : "inner_product";
                // Distinct files must not share an IVF list-cache key across fixture iterations.
                ++_meta._index_id;
                FaissBuildParameter build;
                build.dim = 4;
                build.max_degree = 128;
                build.ivf_nlist = 1;
                build.index_type =
                        std::string(type) == "hnsw"  ? FaissBuildParameter::IndexType::HNSW
                        : std::string(type) == "ivf" ? FaissBuildParameter::IndexType::IVF
                                                     : FaissBuildParameter::IndexType::IVF_ON_DISK;
                build.metric_type = l2 ? FaissBuildParameter::MetricType::L2
                                       : FaissBuildParameter::MetricType::IP;
                FaissVectorIndex writer;
                writer.build(build);
                std::vector<float> vectors;
                std::vector<Int64> labels;
                if (!all_empty) {
                    for (int i = 0; i < 64; ++i) {
                        vectors.insert(vectors.end(), {static_cast<float>(i), 0, 0, 0});
                        labels.push_back(3 * i + 1);
                    }
                    ASSERT_TRUE(writer.train(labels.size(), vectors.data()).ok());
                }
                ASSERT_TRUE(writer.add_with_ids(labels.size(), vectors.data(), labels.data()).ok());
                auto directory = std::make_shared<lucene::store::RAMDirectory>();
                ASSERT_TRUE(vector_search_utils::save_to_directory(&writer, directory, 193).ok());
                auto file_reader = std::make_shared<MockIndexFileReader>();
                EXPECT_CALL(*file_reader, init(testing::_, testing::_))
                        .WillOnce(testing::Return(Status::OK()));
                EXPECT_CALL(*file_reader, open_ann_source(testing::_, testing::_))
                        .WillOnce([directory](const TabletIndex*, const io::IOContext*)
                                          -> Result<std::unique_ptr<AnnIndexSource>> {
                            return std::make_unique<LuceneAnnSource>(directory);
                        });
                auto reader = std::make_shared<AnnIndexReader>(&_meta, file_reader, 193);
                // Keep empty rows, delete only empty placeholders, or delete an indexed row too.
                // ANN ranks only indexed vectors below the candidate count. At or above that
                // count, scalar fallback must retain every surviving row, including empty ones.
                for (int delete_mode : {0, 1, 2}) {
                    // The three deletion patterns leave 193, 64 and 192 candidates respectively.
                    const int candidate_count =
                            delete_mode == 1 ? 64 : (delete_mode == 2 ? 192 : 193);
                    for (int limit : {1, 63, 64, 65, 191, 192, 193, 1000}) {
                        SCOPED_TRACE(fmt::format("delete_mode={} limit={}", delete_mode, limit));
                        auto schema = std::make_shared<TabletSchema>();
                        auto segment = std::make_shared<Segment>(0, RowsetId(), schema,
                                                                 InvertedIndexFileInfo());
                        segment->_num_rows = 193;
                        TabletColumn vector_column(
                                FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                FieldType::OLAP_FIELD_TYPE_ARRAY);
                        vector_column.set_name("embedding");
                        TabletColumn element_column(
                                FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                FieldType::OLAP_FIELD_TYPE_FLOAT);
                        vector_column.add_sub_column(element_column);
                        schema->append_column(vector_column);
                        TabletColumn distance_column(
                                FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                FieldType::OLAP_FIELD_TYPE_FLOAT);
                        distance_column.set_name("distance");
                        schema->append_column(distance_column);
                        auto read_schema = std::make_shared<Schema>(schema->columns(),
                                                                    std::vector<ColumnId> {0, 1});
                        OlapReaderStatistics stats;
                        SegmentIterator iter(segment, read_schema);
                        iter._opts.stats = &stats;
                        iter._opts.runtime_state = &state;
                        iter._index_iterators.resize(1);
                        iter._index_iterators[0] = std::make_unique<AnnIndexIterator>(reader);
                        iter._need_read_data_indices[0] = false;
                        iter._column_iterators.resize(2);
                        auto distance_iter = std::make_unique<VirtualColumnIterator>();
                        auto* materialized = distance_iter.get();
                        iter._column_iterators[1] = std::move(distance_iter);
                        iter._row_bitmap.addRange(0, 193);
                        if (delete_mode == 1) {
                            for (uint32_t row = 0; row < 193; ++row) {
                                if (row % 3 != 1) {
                                    iter._row_bitmap.remove(row);
                                }
                            }
                        } else if (delete_mode == 2) {
                            iter._row_bitmap.remove(l2 ? 1 : 190);
                        }
                        const auto candidates = iter._row_bitmap;
                        ASSERT_EQ(candidates.cardinality(), candidate_count);
                        VExprContextSPtr order_ctx;
                        ASSERT_TRUE(VExpr::create_expr_tree(
                                            read_from_json<TExpr>(_distance_function_call_thrift),
                                            order_ctx)
                                            .ok());
                        auto runtime = std::make_shared<AnnTopNRuntime>(l2, limit, order_ctx);
                        runtime->_src_column_idx = 0;
                        runtime->_dest_column_idx = 1;
                        runtime->_metric_type = l2 ? AnnIndexMetric::L2 : AnnIndexMetric::IP;
                        runtime->_user_params.ann_index_max_distance_computations = 0;
                        runtime->_user_params.hnsw_ef_search = 256;
                        auto query = ColumnFloat32::create(4, 0.0f);
                        query->get_data()[0] = l2 ? 0.0f : 1.0f;
                        runtime->_query_array = std::move(query);
                        iter._ann_topn_runtime = std::move(runtime);

                        ASSERT_TRUE(iter._apply_ann_topn_predicate().ok());
                        // For example, k=64 falls back after deleting empty placeholders, but
                        // still uses ANN when all 193 rows remain. k=1000 always falls back.
                        if (limit >= candidate_count) {
                            EXPECT_EQ(stats.ann_fall_back_brute_force_cnt, 1);
                            EXPECT_EQ(stats.ann_index_topn_search_cnt, 0);
                            EXPECT_TRUE(iter._need_read_data_indices[0]);
                            EXPECT_EQ(iter._row_bitmap, candidates);
                            EXPECT_EQ(materialized->get_materialized_column()->size(), 0);
                            EXPECT_TRUE(materialized->get_row_id_to_idx().empty());
                            continue;
                        }

                        roaring::Roaring expected;
                        for (int i = 0;
                             i < 64 && expected.cardinality() < static_cast<size_t>(limit); ++i) {
                            const auto row = static_cast<uint32_t>(3 * (l2 ? i : 63 - i) + 1);
                            if (!all_empty && candidates.contains(row)) {
                                expected.add(row);
                            }
                        }
                        EXPECT_EQ(stats.ann_fall_back_brute_force_cnt, 0);
                        EXPECT_EQ(stats.ann_index_topn_search_cnt, 1);
                        EXPECT_FALSE(iter._need_read_data_indices[0]);
                        EXPECT_EQ(iter._row_bitmap, expected);
                        EXPECT_EQ(materialized->get_materialized_column()->size(),
                                  expected.cardinality());
                        for (auto row : expected) {
                            const auto& column = *materialized->get_materialized_column();
                            ASSERT_TRUE(is_column_nullable(column));
                            const auto* nullable = check_and_get_column<ColumnNullable>(column);
                            ASSERT_NE(nullable, nullptr);
                            const auto pos = materialized->get_row_id_to_idx().at(row);
                            EXPECT_FALSE(nullable->is_null_at(pos));
                            const auto& distances = assert_cast<const ColumnFloat32&>(
                                    nullable->get_nested_column());
                            EXPECT_FLOAT_EQ(distances.get_data()[pos],
                                            static_cast<float>((row - 1) / 3));
                        }
                    }
                }
            }
        }
    }
}

} // namespace doris::segment_v2
