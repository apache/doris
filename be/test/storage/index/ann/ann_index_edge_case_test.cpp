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

#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "runtime/runtime_state.h"
#include "storage/index/ann/ann_index_iterator.h"
#include "storage/index/ann/ann_index_reader.h"
#include "storage/index/ann/ann_index_writer.h"
#include "storage/index/ann/faiss_ann_index.h"
#include "storage/index/ann/vector_search_utils.h"
#include "testutil/mock/mock_query_context.h"

using namespace doris::vector_search_utils;

namespace doris {

TEST_F(VectorSearchTest, TestAnnIndexStatsInitialization) {
    doris::segment_v2::AnnIndexStats stats;

    // Test initial values
    EXPECT_EQ(stats.search_costs_ns.value(), 0);
    EXPECT_EQ(stats.load_index_costs_ns.value(), 0);
    EXPECT_EQ(stats.range_fallback_by_small_candidate_cnt, 0);
    EXPECT_EQ(stats.range_fallback_small_candidate_rows, 0);

    // Test setting values
    stats.search_costs_ns.set(1000L);
    stats.load_index_costs_ns.set(2000L);
    stats.range_fallback_by_small_candidate_cnt = 1;
    stats.range_fallback_small_candidate_rows = 3;

    EXPECT_EQ(stats.search_costs_ns.value(), 1000);
    EXPECT_EQ(stats.load_index_costs_ns.value(), 2000);
    EXPECT_EQ(stats.range_fallback_by_small_candidate_cnt, 1);
    EXPECT_EQ(stats.range_fallback_small_candidate_rows, 3);
}

TEST_F(VectorSearchTest, TestAnnIndexStatsCopyConstructor) {
    doris::segment_v2::AnnIndexStats original;
    original.search_costs_ns.set(1500L);
    original.load_index_costs_ns.set(2500L);
    original.range_fallback_by_small_candidate_cnt = 1;
    original.range_fallback_small_candidate_rows = 3;

    doris::segment_v2::AnnIndexStats copied(original);

    EXPECT_EQ(copied.search_costs_ns.value(), 1500);
    EXPECT_EQ(copied.load_index_costs_ns.value(), 2500);
    EXPECT_EQ(copied.range_fallback_by_small_candidate_cnt, 1);
    EXPECT_EQ(copied.range_fallback_small_candidate_rows, 3);
}

TEST_F(VectorSearchTest, TestAnnRangeSearchParamsToString) {
    doris::segment_v2::AnnRangeSearchParams params;
    params.is_le_or_lt = true;
    params.radius = 5.5f;

    auto roaring = std::make_shared<roaring::Roaring>();
    roaring->add(1);
    roaring->add(2);
    roaring->add(3);
    params.roaring = roaring.get();

    std::string result = params.to_string();

    EXPECT_TRUE(result.find("is_le_or_lt: true") != std::string::npos);
    EXPECT_TRUE(result.find("radius: 5.5") != std::string::npos);
    EXPECT_TRUE(result.find("input rows 3") != std::string::npos);
}

TEST_F(VectorSearchTest, TestAnnRangeSearchParamsWithNullRoaring) {
    auto roaring = std::make_unique<roaring::Roaring>();
    doris::segment_v2::AnnRangeSearchParams params;
    params.is_le_or_lt = false;
    params.radius = 10.0f;
    params.roaring = roaring.get(); // Assigning a null pointer

    std::string result = params.to_string();

    EXPECT_TRUE(result.find("is_le_or_lt: false") != std::string::npos);
    EXPECT_TRUE(result.find("radius: 10") != std::string::npos);
    EXPECT_TRUE(result.find("input rows 0") != std::string::npos);
}

TEST_F(VectorSearchTest, TestAnnTopNParamValidation) {
    // Test with zero limit
    const float query_data[] = {1.0f, 2.0f, 3.0f, 4.0f};
    roaring::Roaring bitmap;
    bitmap.add(1);

    doris::segment_v2::AnnTopNParam param = {
            .query_value = query_data,
            .query_value_size = 4,
            .limit = 0, // Zero limit
            ._user_params = doris::VectorSearchUserParams {},
            .roaring = &bitmap,
            .distance = nullptr,
            .row_ids = nullptr,
            .stats = std::make_unique<doris::segment_v2::AnnIndexStats>()};

    // The parameter should be valid even with zero limit
    EXPECT_EQ(param.limit, 0);
    EXPECT_EQ(param.query_value_size, 4);
    EXPECT_NE(param.query_value, nullptr);
}

TEST_F(VectorSearchTest, TestVectorSearchUserParamsDefaultValues) {
    doris::VectorSearchUserParams params;

    // Test default values
    EXPECT_EQ(params.hnsw_ef_search, 32);
    EXPECT_EQ(params.hnsw_check_relative_distance, true);
    EXPECT_EQ(params.hnsw_bounded_queue, true);
    EXPECT_EQ(params.ivf_nprobe, 32);
    EXPECT_EQ(params.ann_index_max_distance_computations, 2'048'000);
}

TEST_F(VectorSearchTest, TestVectorSearchUserParamsSmallCandidateFallback) {
    doris::VectorSearchUserParams params;
    EXPECT_TRUE(params.should_fallback_by_distance_budget(2666, 768));
    EXPECT_FALSE(params.should_fallback_by_distance_budget(2667, 768));
    EXPECT_TRUE(params.should_fallback_by_distance_budget(2000, 1024));
    EXPECT_FALSE(params.should_fallback_by_distance_budget(2000, 1025));

    params.ann_index_max_distance_computations = 9;
    EXPECT_TRUE(params.should_fallback_by_distance_budget(3, 3));
    EXPECT_FALSE(params.should_fallback_by_distance_budget(4, 3));
    EXPECT_FALSE(params.should_fallback_by_distance_budget(1, 10));
    EXPECT_FALSE(params.should_fallback_by_distance_budget(
            std::numeric_limits<size_t>::max() / 2 + 1, 2));

    params.ann_index_max_distance_computations = 0;
    EXPECT_FALSE(params.should_fallback_by_distance_budget(1, 1));
    EXPECT_FALSE(params.should_fallback_by_distance_budget(0, 1));
}

TEST_F(VectorSearchTest, TestVectorSearchUserParamsEquality) {
    doris::VectorSearchUserParams params1;
    params1.hnsw_ef_search = 100;
    params1.hnsw_check_relative_distance = false;
    params1.hnsw_bounded_queue = false;

    doris::VectorSearchUserParams params2;
    params2.hnsw_ef_search = 100;
    params2.hnsw_check_relative_distance = false;
    params2.hnsw_bounded_queue = false;

    EXPECT_EQ(params1, params2);

    // Test inequality
    params2.hnsw_ef_search = 50;
    EXPECT_NE(params1, params2);

    params2.hnsw_ef_search = 100;
    params2.ann_index_max_distance_computations = 0;
    EXPECT_NE(params1, params2);
}

TEST_F(VectorSearchTest, TestRuntimeStateVectorSearchUserParams) {
    TQueryOptions query_options;
    RuntimeState default_state(query_options, TQueryGlobals());
    EXPECT_EQ(default_state.get_vector_search_params().ann_index_max_distance_computations,
              2'048'000);

    query_options.__set_hnsw_ef_search(64);
    query_options.__set_hnsw_check_relative_distance(false);
    query_options.__set_hnsw_bounded_queue(false);
    query_options.__set_ivf_nprobe(8);
    query_options.__set_ann_index_max_distance_computations(0);

    auto query_ctx = MockQueryContext::create();
    TQueryGlobals query_globals;
    RuntimeState state(TUniqueId(), 0, query_options, query_globals, nullptr, query_ctx.get());
    auto params = state.get_vector_search_params();
    EXPECT_EQ(params.hnsw_ef_search, 64);
    EXPECT_EQ(params.hnsw_check_relative_distance, false);
    EXPECT_EQ(params.hnsw_bounded_queue, false);
    EXPECT_EQ(params.ivf_nprobe, 8);
    EXPECT_EQ(params.ann_index_max_distance_computations, 0);
}

TEST_F(VectorSearchTest, TestIndexSearchResultInitialization) {
    doris::segment_v2::IndexSearchResult result;

    // Test initial state
    EXPECT_EQ(result.roaring, nullptr);
    EXPECT_EQ(result.distances, nullptr);
    EXPECT_EQ(result.row_ids, nullptr);
}

TEST_F(VectorSearchTest, TestAnnRangeSearchResultInitialization) {
    doris::segment_v2::AnnRangeSearchResult result;

    // Test initial state
    EXPECT_EQ(result.roaring, nullptr);
    EXPECT_EQ(result.distance, nullptr);
    EXPECT_EQ(result.row_ids, nullptr);
}

TEST_F(VectorSearchTest, TestAnnIndexWriterWithEmptyProperties) {
    // Test writer with empty properties (should use defaults)
    std::map<std::string, std::string> empty_properties;

    auto tablet_index = std::make_unique<doris::TabletIndex>();
    tablet_index->_properties = empty_properties;
    tablet_index->_index_id = 1;

    auto mock_file_writer =
            std::make_unique<MockIndexFileWriter>(doris::io::global_local_filesystem());
    auto writer = std::make_unique<segment_v2::AnnIndexColumnWriter>(mock_file_writer.get(),
                                                                     tablet_index.get());

    auto fs_dir = std::make_shared<segment_v2::DorisFSDirectory>();
    EXPECT_CALL(*mock_file_writer, open(testing::_)).WillOnce(testing::Return(fs_dir));

    // Should not crash and should use default values
    Status status = writer->init();
    EXPECT_TRUE(status.ok());
}

TEST_F(VectorSearchTest, TestLargeVectorDimensions) {
    // Test with large vector dimensions
    std::map<std::string, std::string> properties;
    properties["index_type"] = "hnsw";
    properties["metric_type"] = "l2_distance";
    properties["dim"] = "1024"; // Large dimension
    properties["max_degree"] = "64";

    auto tablet_index = std::make_unique<doris::TabletIndex>();
    tablet_index->_properties = properties;
    tablet_index->_index_id = 1;

    auto mock_file_writer =
            std::make_unique<MockIndexFileWriter>(doris::io::global_local_filesystem());
    auto writer = std::make_unique<segment_v2::AnnIndexColumnWriter>(mock_file_writer.get(),
                                                                     tablet_index.get());

    auto fs_dir = std::make_shared<segment_v2::DorisFSDirectory>();
    EXPECT_CALL(*mock_file_writer, open(testing::_)).WillOnce(testing::Return(fs_dir));

    ASSERT_TRUE(writer->init().ok());

    // Test adding vectors with correct large dimension
    const size_t dim = 1024;
    const size_t num_rows = 2;
    std::vector<float> vectors(num_rows * dim);

    // Fill with test data
    for (size_t i = 0; i < vectors.size(); ++i) {
        vectors[i] = static_cast<float>(i % 100) / 100.0f;
    }

    std::vector<size_t> offsets = {0, dim, 2 * dim};

    Status status =
            writer->add_array_values(sizeof(float), vectors.data(), nullptr,
                                     reinterpret_cast<const uint8_t*>(offsets.data()), num_rows);
    EXPECT_TRUE(status.ok());
}

TEST_F(VectorSearchTest, TestEmptyRoaringBitmap) {
    // Test with empty roaring bitmap
    doris::segment_v2::AnnRangeSearchParams params;
    params.is_le_or_lt = true;
    params.radius = 5.0f;

    float query_data[] = {1.0f, 2.0f, 3.0f, 4.0f};
    params.query_value = query_data;

    roaring::Roaring empty_bitmap; // Empty bitmap
    params.roaring = &empty_bitmap;

    std::string result = params.to_string();

    EXPECT_TRUE(result.find("input rows 0") != std::string::npos);
}

TEST_F(VectorSearchTest, TestLargeRoaringBitmap) {
    // Test with large roaring bitmap
    doris::segment_v2::AnnRangeSearchParams params;
    params.is_le_or_lt = false;
    params.radius = 10.0f;

    float query_data[] = {1.0f, 2.0f, 3.0f, 4.0f};
    params.query_value = query_data;

    roaring::Roaring large_bitmap;
    // Add many elements
    for (uint32_t i = 0; i < 100000; ++i) {
        large_bitmap.add(i);
    }
    params.roaring = &large_bitmap;

    std::string result = params.to_string();

    EXPECT_TRUE(result.find("input rows 100000") != std::string::npos);
}

} // namespace doris
