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

#include "core/block/adaptive_block_size_predictor.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"

namespace doris {

// ── helper functions ──────────────────────────────────────────────────────────

// Build a Block with N rows, each containing a single Int32 column of the given value.
static Block make_int32_block(size_t rows, int32_t value = 42) {
    auto col = ColumnVector<TYPE_INT>::create();
    col->reserve(rows);
    for (size_t i = 0; i < rows; ++i) {
        col->insert_value(value);
    }
    Block block;
    block.insert({std::move(col), std::make_shared<DataTypeInt32>(), "c0"});
    return block;
}

// Build a Block with N rows where each row holds a string of |str_len| bytes.
static Block make_string_block(size_t rows, size_t str_len) {
    auto col = ColumnString::create();
    col->reserve(rows);
    std::string s(str_len, 'x');
    for (size_t i = 0; i < rows; ++i) {
        col->insert_data(s.data(), s.size());
    }
    Block block;
    block.insert({std::move(col), std::make_shared<DataTypeString>(), "c0"});
    return block;
}

// ── AdaptiveBlockSizePredictorTest ───────────────────────────────────────────

class AdaptiveBlockSizePredictorTest : public testing::Test {
protected:
    // 8 MB target
    static constexpr size_t kBlockBytes = 8 * 1024 * 1024;
    static constexpr size_t kMaxRows = 4096;
};

// ── Test 1: no history ────────────────────────────────────────────────────────
// Before any update, has_history == false and bytes_per_row == 0.
// After the first update, has_history == true and bytes_per_row == block.bytes()/rows.
TEST_F(AdaptiveBlockSizePredictorTest, NoHistoryReturnsMaxRows) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    // Initially no history.
    EXPECT_FALSE(pred.has_history_for_test());
    EXPECT_DOUBLE_EQ(pred.bytes_per_row_for_test(), 0.0);

    // After one update the first sample is stored directly (no EWMA blending).
    Block blk = make_int32_block(100);
    pred.update(blk);

    EXPECT_TRUE(pred.has_history_for_test());
    double expected_bpr = static_cast<double>(blk.bytes()) / 100.0;
    EXPECT_DOUBLE_EQ(pred.bytes_per_row_for_test(), expected_bpr);
}

// ── Test 2: EWMA convergence ──────────────────────────────────────────────────
// When every update delivers the same sample, the EWMA stays exactly at that
// value (0.9*v + 0.1*v == v for any v).
TEST_F(AdaptiveBlockSizePredictorTest, EwmaConvergence) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    // Compute expected bytes-per-row from an actual block so the test does not
    // hard-code internal column memory layout assumptions.
    Block probe = make_string_block(100, 100);
    double expected_bpr = static_cast<double>(probe.bytes()) / 100.0;

    // First update seeds the EWMA directly.
    pred.update(probe);
    EXPECT_DOUBLE_EQ(pred.bytes_per_row_for_test(), expected_bpr);

    // All subsequent updates carry the same sample → EWMA stays constant.
    for (int i = 1; i < 50; ++i) {
        Block blk = make_string_block(100, 100);
        pred.update(blk);
    }
    EXPECT_NEAR(pred.bytes_per_row_for_test(), expected_bpr, 0.01);
}

// ── Test 4: zero rows block is ignored ───────────────────────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, ZeroRowsBlockIgnored) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    // update() with an empty block must be a no-op.
    Block blk = make_int32_block(0);
    pred.update(blk);

    EXPECT_FALSE(pred.has_history_for_test());
    EXPECT_DOUBLE_EQ(pred.bytes_per_row_for_test(), 0.0);

    // A subsequent real update must still work normally.
    Block blk2 = make_int32_block(50);
    pred.update(blk2);
    EXPECT_TRUE(pred.has_history_for_test());
    double expected_bpr = static_cast<double>(blk2.bytes()) / 50.0;
    EXPECT_DOUBLE_EQ(pred.bytes_per_row_for_test(), expected_bpr);
}

// The first step of a split first batch grows while every row is filtered out, and stops at a limit.
TEST_F(AdaptiveBlockSizePredictorTest, FirstStepGrowsUntilRowsSurvive) {
    AdaptiveBlockSizePredictor split(kBlockBytes, 0.0, 4096, kMaxRows);
    split.split_first_batch(32);
    std::vector<size_t> predictions;
    for (int i = 0; i < 5; ++i) {
        predictions.push_back(split.predict_next_rows());
        split.skip_batch();
    }
    EXPECT_THAT(predictions, testing::ElementsAre(32, 64, 128, 256, 256));

    // The measured width decides after the first block with rows.
    split.update(make_string_block(256, 32 * 1024));
    const size_t predicted = split.predict_next_rows();
    EXPECT_LT(predicted, 256);
    split.skip_batch();
    EXPECT_EQ(split.predict_next_rows(), predicted);

    // A first batch that is not split does not change.
    AdaptiveBlockSizePredictor whole(kBlockBytes, 0.0, 4096, 8192);
    whole.skip_batch();
    EXPECT_EQ(whole.predict_next_rows(), 4096);
}

static constexpr size_t kFilteredRow = std::numeric_limits<size_t>::max();

// Reads strings of the given lengths, and returns the rows and the bytes of every batch.
static std::vector<std::pair<size_t, size_t>> read_batches(AdaptiveBlockSizePredictor& predictor,
                                                           const std::vector<size_t>& lengths) {
    std::vector<std::pair<size_t, size_t>> batches;
    for (size_t pos = 0; pos < lengths.size();) {
        const size_t rows = std::min(predictor.predict_next_rows(), lengths.size() - pos);
        auto column = ColumnString::create();
        for (size_t row = pos; row < pos + rows; ++row) {
            if (lengths[row] != kFilteredRow) {
                const std::string value(lengths[row], 'x');
                column->insert_data(value.data(), value.size());
            }
        }
        Block block;
        block.insert({std::move(column), std::make_shared<DataTypeString>(), "c0"});
        if (block.rows() > 0) {
            predictor.update(block);
        } else {
            predictor.skip_batch();
        }
        batches.emplace_back(rows, block.bytes());
        pos += rows;
    }
    return batches;
}

static std::vector<size_t> string_lengths(
        const std::vector<std::pair<size_t, size_t>>& rows_and_length) {
    std::vector<size_t> lengths;
    for (const auto& [rows, length] : rows_and_length) {
        lengths.insert(lengths.end(), rows, length);
    }
    return lengths;
}

// Splitting the first batch must not change much after it, whatever the first rows look like.
TEST_F(AdaptiveBlockSizePredictorTest, SplitFirstBatchCountsAsOneMeasurement) {
    constexpr size_t kTargetBytes = 64 * 1024;
    constexpr size_t kBatchRows = 992;
    auto read = [&](bool split, double recorded_width, const std::vector<size_t>& lengths) {
        AdaptiveBlockSizePredictor predictor(kTargetBytes, recorded_width, 4096, kBatchRows);
        if (split) {
            predictor.split_first_batch(32);
        }
        return read_batches(predictor, lengths);
    };
    auto max_bytes = [](const std::vector<std::pair<size_t, size_t>>& batches) {
        size_t bytes = 0;
        for (const auto& batch : batches) {
            bytes = std::max(bytes, batch.second);
        }
        return bytes;
    };

    {
        SCOPED_TRACE("wide first step, narrow rows behind it");
        const auto lengths = string_lengths({{32, 800}, {3000, 1}});
        EXPECT_LE(read(true, 0, lengths).size(), read(false, 0, lengths).size() + 3);
    }
    {
        SCOPED_TRACE("narrow first step, the metadata knows the wide rows behind it");
        const auto lengths = string_lengths({{80, 1}, {1000, 256}});
        const double recorded_width = 80.0 * 1 / 1080 + 1000.0 * 256 / 1080;
        EXPECT_LE(max_bytes(read(true, recorded_width, lengths)), 2 * kTargetBytes);
    }
    {
        SCOPED_TRACE("narrow rows, then wide rows within the first batch");
        const auto lengths = string_lengths({{500, 1}, {2500, 750}});
        EXPECT_LE(max_bytes(read(true, 0, lengths)), max_bytes(read(false, 0, lengths)) * 5 / 4);
    }
    {
        SCOPED_TRACE("the metadata already allows fewer rows than the first step");
        const auto lengths = string_lengths({{16, 1920}, {16, 1}, {968, 4000}});
        EXPECT_EQ(read(true, 3900, lengths), read(false, 3900, lengths));
    }
    {
        SCOPED_TRACE("filtered rows behind the first step belong to the first batch");
        const auto lengths =
                string_lengths({{1, 8000}, {2047, kFilteredRow}, {400, 1}, {1000, 8000}});
        EXPECT_LE(max_bytes(read(true, 0, lengths)), max_bytes(read(false, 0, lengths)) * 5 / 4);
    }
}

// ── Test 5: disabled when preferred_block_size_bytes == 0 ────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, DisabledWhenBlockSizeIsZero) {
    AdaptiveBlockSizePredictor pred(0, 0.0);

    Block blk = make_int32_block(1000);
    pred.update(blk);

    // update() still records history even when budget == 0.
    EXPECT_TRUE(pred.has_history_for_test());
    EXPECT_GT(pred.bytes_per_row_for_test(), 0.0);
}

// ── Test 6: config flag disables predictor ────────────────────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, ConfigDefaultEnabled) {
    EXPECT_TRUE(config::enable_adaptive_batch_size);
}

// ── predict_next_rows tests ──────────────────────────────────────────────────

// ── Test: _block_size_bytes == 0 returns block_size_rows ─────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictReturnsBlockSizeRowsWhenDisabled) {
    AdaptiveBlockSizePredictor pred(0, 0.0);

    EXPECT_EQ(pred.predict_next_rows(), pred.block_size_rows_for_test());

    // Even after update, still returns block_size_rows because block_size_bytes == 0.
    Block blk = make_int32_block(100);
    pred.update(blk);
    EXPECT_EQ(pred.predict_next_rows(), pred.block_size_rows_for_test());
}

// ── Test: no history, no metadata hint → probe_rows ────────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictNoHistoryNoHint) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    EXPECT_EQ(pred.predict_next_rows(), pred.probe_rows_for_test());
}

// ── Test: no history fallback is also bounded by the first-batch safety threshold
TEST_F(AdaptiveBlockSizePredictorTest, PredictNoHistoryNoHintUsesSafetyThreshold) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    EXPECT_EQ(pred.predict_next_rows(), pred.probe_rows_for_test());
}

// ── Test: no history, metadata hint computed successfully ────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictNoHistoryMetadataHint) {
    // Simulate: 1 column, 400000 raw bytes in a 1000-row segment.
    // bytes_per_row_hint = (400000 / 1000) * 1.2 = 480.0
    // predicted = 8MB / 480.0 = 17476
    double hint_bpr = (400000.0 / 1000.0) * 1.2; // 480.0
    AdaptiveBlockSizePredictor pred(kBlockBytes, hint_bpr);

    size_t result = pred.predict_next_rows();

    auto expected = static_cast<size_t>(static_cast<double>(kBlockBytes) / hint_bpr);
    // No history: probe_rows clamps the result.
    expected = std::min(expected, pred.probe_rows_for_test());
    EXPECT_EQ(result, expected);
}

// ── Test: no history metadata hint is bounded by the first-batch safety threshold
TEST_F(AdaptiveBlockSizePredictorTest, PredictNoHistoryMetadataHintUsesSafetyThreshold) {
    double hint_bpr = (400000.0 / 1000.0) * 1.2; // 480.0
    AdaptiveBlockSizePredictor pred(kBlockBytes, hint_bpr);

    EXPECT_EQ(pred.predict_next_rows(), pred.probe_rows_for_test());
}

// ── Test: no history, second call reuses same hint ───────────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictNoHistoryCachedHint) {
    double hint_bpr = (400000.0 / 1000.0) * 1.2;
    AdaptiveBlockSizePredictor pred(kBlockBytes, hint_bpr);

    size_t first = pred.predict_next_rows();
    size_t second = pred.predict_next_rows();

    EXPECT_EQ(first, second);
}

// ── Test: has history, uses EWMA bytes_per_row ──────────────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictWithHistory) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    // Inject history: 100 bytes per row.
    pred.set_has_history_for_test(true, 100.0);

    size_t result = pred.predict_next_rows();
    // predicted = 8MB / 100.0 = 83886, clamped to block_size_rows = 65535.
    EXPECT_EQ(result, pred.block_size_rows_for_test());
}

// ── Test: has history, predicted < block_size_rows (no clamping at upper bound) ────
TEST_F(AdaptiveBlockSizePredictorTest, PredictWithHistoryNoClamping) {
    // 8 KB target, not 8 MB, so predicted is small.
    AdaptiveBlockSizePredictor pred(8 * 1024, 0.0);

    // 100 bytes per row → predicted = 8192 / 100 = 81.
    pred.set_has_history_for_test(true, 100.0);

    size_t result = pred.predict_next_rows();
    EXPECT_EQ(result, 81U);
}

// ── Test: predicted > block_size_rows → clamped to block_size_rows ─────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictClampedToBlockSizeRows) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    // 1 byte/row → predicted = 8MB / 1 = 8388608 >> block_size_rows.
    pred.set_has_history_for_test(true, 1.0);

    EXPECT_EQ(pred.predict_next_rows(), pred.block_size_rows_for_test());
}

// ── Test: huge bytes_per_row → predicted < 1 → clamped to 1 ────────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictClampedToOne) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    // bytes_per_row so large that predicted rounds to 0.
    pred.set_has_history_for_test(true, static_cast<double>(kBlockBytes) * 10.0);

    EXPECT_EQ(pred.predict_next_rows(), 1U);
}

// ── Test: metadata hint with multiple columns ───────────────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, PredictNoHistoryMultiColumnMetadata) {
    // Simulate: 2 columns, uid=10 with 200000B, uid=20 with 600000B, 1000 rows.
    // total_bytes = 800000, hint_bpr = (800000/1000) * 1.2 = 960.0
    double hint_bpr = (800000.0 / 1000.0) * 1.2; // 960.0
    AdaptiveBlockSizePredictor pred(kBlockBytes, hint_bpr);

    size_t result = pred.predict_next_rows();
    auto expected = static_cast<size_t>(static_cast<double>(kBlockBytes) / hint_bpr);
    // No history: probe_rows clamps the result.
    expected = std::min(expected, pred.probe_rows_for_test());
    EXPECT_EQ(result, expected);
}

// ── Test: no hint (simulates empty segment with 0 rows) ─────────────────────
TEST_F(AdaptiveBlockSizePredictorTest, ConstructorHandlesNoHint) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    // No hint available → falls back to the default first-batch probe limit.
    EXPECT_EQ(pred.predict_next_rows(), pred.probe_rows_for_test());
}

TEST_F(AdaptiveBlockSizePredictorTest, PredictUsesCustomProbeRowsWithoutHint) {
    constexpr size_t custom_probe_rows = 128;
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0, custom_probe_rows);

    EXPECT_EQ(pred.probe_rows_for_test(), custom_probe_rows);
    EXPECT_EQ(pred.predict_next_rows(), custom_probe_rows);
}

TEST_F(AdaptiveBlockSizePredictorTest, PredictUsesCustomProbeRowsWithHint) {
    constexpr size_t custom_probe_rows = 128;
    double hint_bpr = 1.0;
    AdaptiveBlockSizePredictor pred(kBlockBytes, hint_bpr, custom_probe_rows);

    EXPECT_EQ(pred.predict_next_rows(), custom_probe_rows);
}

TEST_F(AdaptiveBlockSizePredictorTest, PredictProbeRowsZeroFallsBackToOne) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0, 0);

    EXPECT_EQ(pred.probe_rows_for_test(), 0U);
    EXPECT_EQ(pred.predict_next_rows(), 1U);
}

TEST_F(AdaptiveBlockSizePredictorTest, PredictProbeRowsOneWorks) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0, 1);

    EXPECT_EQ(pred.predict_next_rows(), 1U);
}

// ── batch_size tests ────────────────────────────────────────────────────────

TEST_F(AdaptiveBlockSizePredictorTest, DefaultBlockSizeRows) {
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0);

    EXPECT_EQ(pred.block_size_rows_for_test(),
              AdaptiveBlockSizePredictor::default_block_size_rows_for_test());
    EXPECT_EQ(pred.block_size_rows_for_test(), 65535U);
}

TEST_F(AdaptiveBlockSizePredictorTest, CustomBlockSizeRows) {
    constexpr size_t custom_rows = 1024;
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0, AdaptiveBlockSizePredictor::kDefaultProbeRows,
                                    custom_rows);

    EXPECT_EQ(pred.block_size_rows_for_test(), custom_rows);

    // With history: 1 byte/row → predicted = 8MB, clamped to custom_rows = 1024.
    pred.set_has_history_for_test(true, 1.0);
    EXPECT_EQ(pred.predict_next_rows(), custom_rows);
}

TEST_F(AdaptiveBlockSizePredictorTest, BlockSizeRowsClampsWithHistory) {
    constexpr size_t custom_rows = 500;
    AdaptiveBlockSizePredictor pred(kBlockBytes, 0.0, AdaptiveBlockSizePredictor::kDefaultProbeRows,
                                    custom_rows);

    // 100 bytes/row → predicted = 8MB/100 = 83886, clamped to custom_rows = 500.
    pred.set_has_history_for_test(true, 100.0);
    EXPECT_EQ(pred.predict_next_rows(), custom_rows);
}

TEST_F(AdaptiveBlockSizePredictorTest, BlockSizeRowsDoesNotAffectSmallPrediction) {
    constexpr size_t custom_rows = 10000;
    // 8 KB target, custom block_size_rows = 10000.
    AdaptiveBlockSizePredictor pred(8 * 1024, 0.0, AdaptiveBlockSizePredictor::kDefaultProbeRows,
                                    custom_rows);

    // 100 bytes/row → predicted = 8192/100 = 81 < custom_rows.
    pred.set_has_history_for_test(true, 100.0);
    EXPECT_EQ(pred.predict_next_rows(), 81U);
}

} // namespace doris
