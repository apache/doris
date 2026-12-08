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

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "storage/iterator/block_reader.h"
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

#include <gtest/gtest.h>

#include "common/config.h"
#include "core/column/column_vector.h"
#include "testutil/test_config.h"

namespace doris {

namespace {

constexpr size_t kMinPublicBlockBudgetBytes = 1048576; // 1MB

MutableColumns make_int64_columns(size_t rows) {
    MutableColumns columns;
    auto col = ColumnInt64::create();
    for (size_t i = 0; i < rows; ++i) {
        col->insert_value(cast_set<int64_t>(i));
    }
    columns.push_back(std::move(col));
    return columns;
}

} // namespace

class BlockReaderBatchMaxRowsTest : public testing::Test {
protected:
};

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, FallbackToBatchSizeWhenAdaptiveDisabled) {
    config::enable_adaptive_batch_size = false;
}

TEST_F(BlockReaderBatchMaxRowsTest, FallbackToBatchSizeWhenAdaptiveDisabled) {
    BlockReader reader;
    reader._reader_context.batch_size = 4096;

    EXPECT_EQ(reader.batch_max_rows(), 4096);
}

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, UseBatchSizeWhenAdaptiveEnabled) {
    config::enable_adaptive_batch_size = true;
}

TEST_F(BlockReaderBatchMaxRowsTest, UseBatchSizeWhenAdaptiveEnabled) {
    BlockReader reader;
    reader._reader_context.batch_size = 4096;
    reader._reader_context.preferred_block_size_bytes = 8388608; // byte budget must be active

    EXPECT_EQ(reader.batch_max_rows(), 4096);
}

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, BatchMaxRowsIgnoresByteBudget) {
    config::enable_adaptive_batch_size = true;
}

TEST_F(BlockReaderBatchMaxRowsTest, BatchMaxRowsIgnoresByteBudget) {
    BlockReader reader;
    reader._reader_context.batch_size = 1024;
    reader._reader_context.preferred_block_size_bytes = 8388608;

    EXPECT_EQ(reader.batch_max_rows(), 1024);
}

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, PreferredBlockSizeBytesWhenEnabled) {
    config::enable_adaptive_batch_size = true;
}

TEST_F(BlockReaderBatchMaxRowsTest, PreferredBlockSizeBytesWhenEnabled) {
    BlockReader reader;
    reader._reader_context.preferred_block_size_bytes = 8388608; // 8MB

    EXPECT_EQ(reader.preferred_block_size_bytes(), 8388608);
}

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, PreferredBlockSizeBytesWhenDisabled) {
    config::enable_adaptive_batch_size = false;
}

TEST_F(BlockReaderBatchMaxRowsTest, PreferredBlockSizeBytesWhenDisabled) {
    BlockReader reader;
    reader._reader_context.preferred_block_size_bytes = 8388608;

    EXPECT_EQ(reader.preferred_block_size_bytes(), 0);
}

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, ReachedByteBudgetReturnsFalseWhenDisabled) {
    config::enable_adaptive_batch_size = false;
}

TEST_F(BlockReaderBatchMaxRowsTest, ReachedByteBudgetReturnsFalseWhenDisabled) {
    BlockReader reader;
    reader._reader_context.preferred_block_size_bytes = kMinPublicBlockBudgetBytes;

    auto columns = make_int64_columns(200000); // ~1.6MB > 1MB min public budget

    EXPECT_FALSE(reader._reached_byte_budget(columns));
}

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, ReachedByteBudgetReturnsTrueWhenExceeded) {
    config::enable_adaptive_batch_size = true;
}

TEST_F(BlockReaderBatchMaxRowsTest, ReachedByteBudgetReturnsTrueWhenExceeded) {
    BlockReader reader;
    reader._reader_context.preferred_block_size_bytes = kMinPublicBlockBudgetBytes;

    auto columns = make_int64_columns(200000); // ~1.6MB >= 1MB min public budget

    EXPECT_TRUE(reader._reached_byte_budget(columns));
}

DORIS_TEST_CONFIG(BlockReaderBatchMaxRowsTest, ReachedByteBudgetReturnsFalseWhenUnderBudget) {
    config::enable_adaptive_batch_size = true;
}

TEST_F(BlockReaderBatchMaxRowsTest, ReachedByteBudgetReturnsFalseWhenUnderBudget) {
    BlockReader reader;
    reader._reader_context.preferred_block_size_bytes = kMinPublicBlockBudgetBytes;

    auto columns = make_int64_columns(10); // 80 bytes < 1MB min public budget

    EXPECT_FALSE(reader._reached_byte_budget(columns));
}

} // namespace doris
