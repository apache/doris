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

#include "core/value/quantile_state.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/data_type/primitive_type.h"
#include "cpp/sync_point.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"
#include "util/slice.h"
#include "util/tdigest.h"

namespace doris {

TEST(QuantileStateTest, SharedDigestWritesDoNotChangeSource) {
    QuantileState source;
    for (int i = 0; i < 4096; ++i) {
        source.add_value(10);
    }
    QuantileState copied = source;
    EXPECT_EQ(copied._tdigest_ptr, source._tdigest_ptr);
    copied.add_value(110);
    EXPECT_NE(copied._tdigest_ptr, source._tdigest_ptr);
    EXPECT_EQ(110, copied.get_value_by_percentile(1));
    EXPECT_EQ(10, source.get_value_by_percentile(1));

    QuantileState merged;
    merged.merge(source);
    merged.add_value(-10);
    EXPECT_EQ(-10, merged.get_value_by_percentile(0));
    EXPECT_EQ(10, source.get_value_by_percentile(0));
}

static QuantileState constant_state(double value, int count = 4096) {
    QuantileState state;
    for (int i = 0; i < count; ++i) {
        state.add_value(value);
    }
    return state;
}

TEST(QuantileStateTest, MergeDoesNotModifyDigestSourceForAnyTargetType) {
    for (int count : {0, 1, 2, 4096}) {
        auto source = constant_state(10);
        auto target = constant_state(-10, count);
        target.merge(source);
        EXPECT_EQ(count == 0 ? 10 : -10, target.get_value_by_percentile(0));
        EXPECT_EQ(10, target.get_value_by_percentile(1));
        target.add_value(110);
        EXPECT_EQ(110, target.get_value_by_percentile(1));
        EXPECT_EQ(10, source.get_value_by_percentile(0));
        EXPECT_EQ(10, source.get_value_by_percentile(1));
    }
}

TEST(QuantileStateTest, AssignmentAndExplicitMergeDetachOnlyOnce) {
    auto source = constant_state(10);
    QuantileState target;
    target = source;
    auto extra = constant_state(-10, 2);
    target.merge(extra);
    auto* detached = target._tdigest_ptr.get();
    EXPECT_NE(detached, source._tdigest_ptr.get());
    for (int i = 0; i < 100; ++i) {
        target.add_value(110);
        EXPECT_EQ(detached, target._tdigest_ptr.get());
    }
    EXPECT_EQ(-10, target.get_value_by_percentile(0));
    EXPECT_EQ(110, target.get_value_by_percentile(1));
    EXPECT_EQ(10, source.get_value_by_percentile(0));
    EXPECT_EQ(10, source.get_value_by_percentile(1));
}

TEST(QuantileStateTest, WindowReadsReuseDigestUntilResultIsCopied) {
    auto state = constant_state(10);
    auto* original = state._tdigest_ptr.get();
    for (int i = 11; i < 100; ++i) {
        state.add_value(i);
        EXPECT_EQ(i, state.get_value_by_percentile(1));
        EXPECT_EQ(original, state._tdigest_ptr.get());
    }
    auto saved_result = state;
    state.add_value(110);
    EXPECT_EQ(99, saved_result.get_value_by_percentile(1));
    EXPECT_EQ(110, state.get_value_by_percentile(1));
}

TEST(QuantileStateTest, WritesReuseDigestAfterLastCopyIsDestroyed) {
    auto state = constant_state(10);
    auto* original = state._tdigest_ptr.get();
    {
        auto copy = state;
        EXPECT_EQ(original, copy._tdigest_ptr.get());
    }
    state.add_value(110);
    EXPECT_EQ(original, state._tdigest_ptr.get());
    EXPECT_EQ(110, state.get_value_by_percentile(1));
}

TEST(QuantileStateTest, WritesReuseDigestAfterOtherCopyDetaches) {
    auto state = constant_state(10);
    auto* original = state._tdigest_ptr.get();
    auto copy = state;
    copy.add_value(110);
    state.add_value(-10);
    EXPECT_EQ(original, state._tdigest_ptr.get());
    EXPECT_EQ(10, state.get_value_by_percentile(1));
    EXPECT_EQ(110, copy.get_value_by_percentile(1));
    EXPECT_EQ(10, copy.get_value_by_percentile(0));
}

TEST(QuantileStateTest, SerializedSizeRemainsStableAcrossSharedQueries) {
    auto source = constant_state(10);
    auto copy = source;
    const auto size = source.get_serialized_size();
    EXPECT_EQ(10, copy.get_value_by_percentile(0.5));
    std::vector<uint8_t> bytes(size);
    ASSERT_EQ(size, source.serialize(bytes.data()));
    QuantileState restored(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size()));
    EXPECT_EQ(10, restored.get_value_by_percentile(0.5));
}

static long serialized_digest_weight(const QuantileState& state) {
    std::vector<uint8_t> bytes(state.get_serialized_size());
    state.serialize(bytes.data());
    TDigest digest(0);
    digest.unserialize(bytes.data() + sizeof(float) + sizeof(uint8_t));
    return digest.total_weight();
}

static void expect_digest_samples(const QuantileState& state, int count, double minimum,
                                  double maximum) {
    ASSERT_EQ(TDIGEST, state._type);
    EXPECT_EQ(count, serialized_digest_weight(state));
    EXPECT_EQ(minimum, state.get_value_by_percentile(0));
    EXPECT_EQ(maximum, state.get_value_by_percentile(1));
}

TEST(QuantileStateTest, AddValueRetainsSampleAtExplicitLimit) {
    for (float compression : {QUANTILE_STATE_COMPRESSION_DEFAULT, QUANTILE_STATE_COMPRESSION_MAX}) {
        for (double value : {-100.0, 100.0}) {
            QuantileState state(compression);
            for (int i = 0; i < QUANTILE_STATE_EXPLICIT_MAX_NUM - 1; ++i) {
                state.add_value(0);
            }
            ASSERT_EQ(EXPLICIT, state._type);
            EXPECT_EQ(QUANTILE_STATE_EXPLICIT_MAX_NUM - 1, state._explicit_data.size());
            state.add_value(0);
            ASSERT_EQ(EXPLICIT, state._type);
            EXPECT_EQ(QUANTILE_STATE_EXPLICIT_MAX_NUM, state._explicit_data.size());

            state.add_value(value);
            EXPECT_TRUE(state._explicit_data.empty());
            expect_digest_samples(state, QUANTILE_STATE_EXPLICIT_MAX_NUM + 1, std::min(0.0, value),
                                  std::max(0.0, value));

            state.add_value(0);
            expect_digest_samples(state, QUANTILE_STATE_EXPLICIT_MAX_NUM + 2, std::min(0.0, value),
                                  std::max(0.0, value));
        }
    }
}

TEST(QuantileStateTest, LowCompressionBoundaryAndDefault) {
    EXPECT_EQ(QUANTILE_STATE_COMPRESSION_DEFAULT, QuantileState()._compression);
    for (float compression : {32.0F, 32.5F, 127.0F, 128.0F, 128.5F, 256.0F, 2047.0F, 2047.5F,
                              2048.0F, 2048.5F, 10000.0F}) {
        QuantileState state(compression);
        const auto limit =
                std::min<size_t>(QUANTILE_STATE_EXPLICIT_MAX_NUM, static_cast<size_t>(compression));
        for (size_t i = 0; i < limit; ++i) {
            state.add_value(0);
        }
        ASSERT_EQ(EXPLICIT, state._type) << compression;
        state.add_value(100);
        ASSERT_EQ(TDIGEST, state._type) << compression;
        expect_digest_samples(state, limit + 1, 0, 100);
        EXPECT_EQ(0, state._explicit_data.capacity());
        EXPECT_EQ(compression, state._mutable_tdigest().compression());
        if (compression < QUANTILE_STATE_COMPRESSION_DEFAULT) {
            EXPECT_EQ(std::ceil(compression), state._mutable_tdigest().max_unprocessed());
        }
    }
}

static void expect_fractional_merge_result(const QuantileState& target, const QuantileState& source,
                                           float compression, size_t total_count, size_t limit) {
    auto result = target;
    result.merge(source);
    EXPECT_EQ(compression, result._compression);
    EXPECT_EQ(0, result.get_value_by_percentile(0));
    EXPECT_EQ(100, result.get_value_by_percentile(1));
    if (target._type == TDIGEST || source._type == TDIGEST || total_count > limit) {
        expect_digest_samples(result, total_count, 0, 100);
    } else {
        ASSERT_EQ(EXPLICIT, result._type);
        EXPECT_EQ(total_count, result._explicit_data.size());
    }
}

static void expect_fractional_merge_boundary(float compression, size_t left_count,
                                             size_t total_count, size_t limit) {
    QuantileState left(compression);
    QuantileState right(32);
    for (size_t i = 0; i < left_count; ++i) {
        left.add_value(0);
    }
    for (size_t i = left_count; i < total_count; ++i) {
        right.add_value(100);
    }
    expect_fractional_merge_result(left, right, compression, total_count, limit);
    expect_fractional_merge_result(right, left, compression, total_count, limit);
}

TEST(QuantileStateTest, FractionalCompressionMergeBoundary) {
    for (float compression : {32.5F, 128.5F, 2047.5F, 2048.5F, 10000.0F}) {
        const auto limit = std::min<size_t>(2048, static_cast<size_t>(compression));
        for (size_t left_count : {size_t(1), limit / 2, limit - 1}) {
            for (size_t total_count : {limit, limit + 1}) {
                expect_fractional_merge_boundary(compression, left_count, total_count, limit);
            }
        }
    }
}

static void expect_fractional_explicit_samples(const QuantileState& state, float compression,
                                               size_t count) {
    EXPECT_EQ(compression, state._compression);
    if (count <= static_cast<size_t>(compression)) {
        ASSERT_EQ(EXPLICIT, state._type);
        EXPECT_EQ(count, state._explicit_data.size());
    } else {
        expect_digest_samples(state, count, 0, count - 1);
        EXPECT_EQ(0, state._explicit_data.capacity());
    }
    EXPECT_EQ(0, state.get_value_by_percentile(0));
    EXPECT_EQ(count - 1, state.get_value_by_percentile(1));
}

static void expect_fractional_explicit_roundtrip(float compression, size_t count) {
    QuantileState legacy;
    for (size_t i = 0; i < count; ++i) {
        legacy.add_value(i);
    }
    std::vector<uint8_t> bytes(legacy.get_serialized_size());
    ASSERT_EQ(bytes.size(), legacy.serialize(bytes.data()));
    std::memcpy(bytes.data(), &compression, sizeof(compression));
    QuantileState restored;
    ASSERT_TRUE(restored.deserialize(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size())));
    expect_fractional_explicit_samples(restored, compression, count);
    bytes.resize(restored.get_serialized_size());
    ASSERT_EQ(bytes.size(), restored.serialize(bytes.data()));
    QuantileState roundtrip;
    ASSERT_TRUE(roundtrip.deserialize(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size())));
    expect_fractional_explicit_samples(roundtrip, compression, count);
}

TEST(QuantileStateTest, ReadFractionalExplicitBoundary) {
    for (float compression : {32.5F, 128.5F, 2047.5F}) {
        const auto limit = static_cast<size_t>(compression);
        for (size_t count : {limit, limit + 1}) {
            expect_fractional_explicit_roundtrip(compression, count);
        }
    }
}

static void expect_minimum_compression_roundtrip(int count) {
    QuantileState state(32);
    for (int i = 0; i < count; ++i) {
        state.add_value(i);
    }
    std::vector<uint8_t> bytes(state.get_serialized_size());
    ASSERT_EQ(bytes.size(), state.serialize(bytes.data()));
    const Slice slice(reinterpret_cast<char*>(bytes.data()), bytes.size());
    QuantileState restored;
    ASSERT_TRUE(restored.is_valid(slice));
    ASSERT_TRUE(restored.deserialize(slice));
    EXPECT_EQ(32, restored._compression);
    EXPECT_EQ(state._type, restored._type);
    if (count > 0) {
        EXPECT_EQ(0, restored.get_value_by_percentile(0));
        EXPECT_EQ(count - 1, restored.get_value_by_percentile(1));
    }
    const float invalid_compression = 31;
    std::memcpy(bytes.data(), &invalid_compression, sizeof(invalid_compression));
    QuantileState invalid;
    EXPECT_FALSE(invalid.is_valid(slice));
    EXPECT_FALSE(invalid.deserialize(slice));
}

TEST(QuantileStateTest, MinimumCompressionRoundtripAndValidation) {
    for (int count : {0, 1, 32, 33, 1440}) {
        expect_minimum_compression_roundtrip(count);
    }
}

TEST(QuantileStateTest, LowCompression1440SamplesRetainLessBuffer) {
    for (float compression : {32.0F, 128.0F}) {
        QuantileState low(compression);
        QuantileState normal;
        for (int i = 0; i < 1440; ++i) {
            low.add_value(i);
            normal.add_value(i);
        }
        ASSERT_EQ(TDIGEST, low._type);
        ASSERT_EQ(EXPLICIT, normal._type);
        const auto& digest = low._mutable_tdigest();
        const size_t retained_bytes =
                (digest._processed.capacity() + digest._unprocessed.capacity()) * sizeof(Centroid) +
                digest._cumulative.capacity() * sizeof(Weight);
        EXPECT_LT(retained_bytes, normal._explicit_data.capacity() * sizeof(double));
        EXPECT_EQ(0, low._explicit_data.capacity());
        expect_digest_samples(low, 1440, 0, 1439);
    }
}

static void expect_mixed_result_roundtrip(QuantileState result) {
    ASSERT_EQ(TDIGEST, result._type);
    EXPECT_EQ(2048, result._compression);
    EXPECT_EQ(2048, result._mutable_tdigest().compression());
    EXPECT_EQ(0, result._explicit_data.capacity());
    expect_digest_samples(result, 960, 0, 959);
    std::vector<uint8_t> bytes(result.get_serialized_size());
    ASSERT_EQ(bytes.size(), result.serialize(bytes.data()));
    QuantileState restored;
    ASSERT_TRUE(restored.deserialize(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size())));
    EXPECT_EQ(2048, restored._compression);
    restored.add_value(1000);
    expect_digest_samples(restored, 961, 0, 1000);
}

TEST(QuantileStateTest, LowCompressionMixedMergeAndRoundTrip) {
    QuantileState low(128);
    QuantileState high(2048);
    for (int i = 0; i < 480; ++i) {
        low.add_value(i);
        high.add_value(i + 480);
    }
    auto low_copy = low;
    auto low_first = low;
    low_first.merge(high);
    auto high_first = high;
    high_first.merge(low);
    expect_mixed_result_roundtrip(low_first);
    expect_mixed_result_roundtrip(high_first);
    EXPECT_EQ(480, serialized_digest_weight(low_copy));
    EXPECT_EQ(2048, high._compression);
}

TEST(QuantileStateTest, LowCompressionMergePreservesWeightedSourceExtrema) {
    for (double sign : {1.0, -1.0}) {
        QuantileState source(256);
        source.add_value(0);
        for (int i = 0; i <= 256; ++i) {
            source.add_value(sign * 100);
        }
        auto& digest = source._mutable_tdigest();
        digest.add(static_cast<float>(sign * 1), 1);
        digest.add(static_cast<float>(sign * 100), 100000);
        const double source_min = std::min(0.0, sign * 100);
        const double source_max = std::max(0.0, sign * 100);
        EXPECT_EQ(source_min, source.get_value_by_percentile(0));
        EXPECT_EQ(source_max, source.get_value_by_percentile(1));
        if (sign > 0) {
            EXPECT_GT(digest.processed().front().mean(), source_min);
        }

        QuantileState lower(128);
        lower.add_value(sign * 100);
        source.merge(lower);
        EXPECT_EQ(256, source._compression);
        EXPECT_EQ(256, source._mutable_tdigest().compression());
        expect_digest_samples(source, 100260, source_min, source_max);
        std::vector<uint8_t> bytes(source.get_serialized_size());
        ASSERT_EQ(bytes.size(), source.serialize(bytes.data()));
        QuantileState restored;
        ASSERT_TRUE(
                restored.deserialize(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size())));
        expect_digest_samples(restored, 100260, source_min, source_max);
    }
}

static void expect_digest_compression(QuantileState& state, float compression, int count,
                                      double sign) {
    EXPECT_EQ(compression, state._compression);
    EXPECT_EQ(compression, state._mutable_tdigest().compression());
    EXPECT_EQ(std::ceil(compression), state._mutable_tdigest().max_unprocessed());
    expect_digest_samples(state, count, std::min(0.0, sign * 100), std::max(0.0, sign * 100));
}

static void expect_raised_compression_rebuild(double sign) {
    QuantileState low(32);
    low.add_value(0);
    for (int i = 0; i < 32; ++i) {
        low.add_value(sign * 100);
    }
    auto& digest = low._mutable_tdigest();
    digest.add(static_cast<float>(sign), 1);
    digest.add(static_cast<float>(sign * 100), 100000);
    EXPECT_EQ(0, low.get_value_by_percentile(sign > 0 ? 0 : 1));
    // The endpoint must come from recorded extrema, not a weighted centroid's mean.
    if (sign > 0) {
        EXPECT_GT(digest.processed().front().mean(), 0);
    } else {
        EXPECT_LT(digest.processed().back().mean(), 0);
    }
    auto retained = low;
    QuantileState higher(128);
    higher.add_value(sign * 100);
    low.merge(higher);
    expect_digest_compression(low, 128, 100035, sign);
    expect_digest_compression(retained, 32, 100034, sign);
    std::vector<uint8_t> bytes(low.get_serialized_size());
    ASSERT_EQ(bytes.size(), low.serialize(bytes.data()));
    QuantileState restored(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size()));
    expect_digest_compression(restored, 128, 100035, sign);
}

TEST(QuantileStateTest, RaisedCompressionRebuildPreservesWeightsAndExtrema) {
    for (double sign : {1.0, -1.0}) {
        expect_raised_compression_rebuild(sign);
    }
}

TEST(QuantileStateTest, HighCompressionMergePreservesLowDigestEndpoint) {
    QuantileState low(128);
    low.add_value(0);
    for (int i = 0; i <= 128; ++i) {
        low.add_value(100);
    }
    auto& digest = low._mutable_tdigest();
    digest.add(1, 1);
    digest.add(100, 100000);
    EXPECT_EQ(0, low.get_value_by_percentile(0));
    ASSERT_FALSE(digest.processed().empty());
    EXPECT_GT(digest.processed().front().mean(), 0);

    QuantileState high(2048);
    high.add_value(100);
    high.merge(low);
    EXPECT_EQ(2048, high._compression);
    EXPECT_EQ(2048, high._mutable_tdigest().compression());
    EXPECT_EQ(0, high.get_value_by_percentile(0));
    EXPECT_EQ(100, high.get_value_by_percentile(1));
}

TEST(QuantileStateTest, HighCompressionMergePreservesLowDigestMaximum) {
    QuantileState negative_low(128);
    negative_low.add_value(0);
    for (int i = 0; i <= 128; ++i) {
        negative_low.add_value(-100);
    }
    auto& negative_digest = negative_low._mutable_tdigest();
    negative_digest.add(-1, 1);
    negative_digest.add(-100, 100000);
    EXPECT_EQ(0, negative_low.get_value_by_percentile(1));
    ASSERT_FALSE(negative_digest.processed().empty());
    EXPECT_LT(negative_digest.processed().back().mean(), 0);

    QuantileState negative_high(2048);
    negative_high.add_value(-100);
    negative_high.merge(negative_low);
    EXPECT_EQ(-100, negative_high.get_value_by_percentile(0));
    EXPECT_EQ(0, negative_high.get_value_by_percentile(1));
}

static void expect_high_mixed_result(QuantileState& result, const char* label) {
    SCOPED_TRACE(label);
    auto& digest = result._mutable_tdigest();
    EXPECT_EQ(10000, result._compression);
    EXPECT_EQ(10000, digest.compression());
    EXPECT_EQ(0, result.get_value_by_percentile(0));
    EXPECT_EQ(60000, digest._max);
    expect_digest_samples(result, 60001, 0, 60000);
}

TEST(QuantileStateTest, LowCompressionMixedMergeSelectsHigherCompression) {
    QuantileState high(10000);
    for (int i = 0; i < 60000; ++i) {
        high.add_value(i);
    }
    ASSERT_EQ(TDIGEST, high._type);
    EXPECT_EQ(60000, high._mutable_tdigest().unprocessed().size());
    QuantileState low(128);
    low.add_value(60000);

    auto high_first = high;
    high_first.merge(low);
    expect_high_mixed_result(high_first, "pending high first");
    auto low_first = low;
    low_first.merge(high);
    expect_high_mixed_result(low_first, "pending low first");
    EXPECT_EQ(60000, high._mutable_tdigest().unprocessed().size());

    EXPECT_EQ(0, high.get_value_by_percentile(0));
    EXPECT_GT(high._mutable_tdigest().processed().size(), 1000);
    auto processed_high_first = high;
    processed_high_first.merge(low);
    expect_high_mixed_result(processed_high_first, "processed high first");
    auto processed_low_first = low;
    processed_low_first.merge(high);
    expect_high_mixed_result(processed_low_first, "processed low first");
}

TEST(QuantileStateTest, EmptyAndExplicitMergeUseNonemptyCompression) {
    QuantileState low(128);
    QuantileState high(2048);
    for (int i = 0; i < 64; ++i) {
        low.add_value(i);
        high.add_value(i + 64);
    }
    QuantileState empty;
    empty.merge(low);
    EXPECT_EQ(128, empty._compression);
    EXPECT_EQ(EXPLICIT, empty._type);
    empty.merge(high);
    EXPECT_EQ(2048, empty._compression);
    EXPECT_EQ(EXPLICIT, empty._type);
    EXPECT_EQ(128, empty._explicit_data.size());
    empty.add_value(128);
    EXPECT_EQ(EXPLICIT, empty._type);
    EXPECT_EQ(129, empty._explicit_data.size());

    auto reverse = high;
    reverse.merge(low);
    EXPECT_EQ(2048, reverse._compression);
    EXPECT_EQ(EXPLICIT, reverse._type);
    reverse.add_value(128);
    EXPECT_EQ(EXPLICIT, reverse._type);
    EXPECT_EQ(129, reverse._explicit_data.size());
}

TEST(QuantileStateTest, ReadOversizedLowExplicitConvertsBeforeAppendOrMerge) {
    QuantileState legacy(2048);
    for (int i = 0; i < 1440; ++i) {
        legacy.add_value(i);
    }
    std::vector<uint8_t> bytes(legacy.get_serialized_size());
    ASSERT_EQ(bytes.size(), legacy.serialize(bytes.data()));
    const float low_compression = 128;
    std::memcpy(bytes.data(), &low_compression, sizeof(low_compression));
    QuantileState restored;
    ASSERT_TRUE(restored.deserialize(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size())));
    expect_digest_samples(restored, 1440, 0, 1439);
    EXPECT_EQ(0, restored._explicit_data.capacity());
    auto merged = restored;
    QuantileState singleton(2048);
    singleton.add_value(1440);
    merged.merge(singleton);
    EXPECT_EQ(2048, merged._compression);
    expect_digest_samples(merged, 1441, 0, 1440);
    restored.add_value(1440);
    EXPECT_EQ(0, restored._explicit_data.capacity());
    expect_digest_samples(restored, 1441, 0, 1440);
}

TEST(QuantileStateTest, LowCompressionThreePartialTreesAndSelfMerge) {
    QuantileState first(2048);
    QuantileState second(256);
    QuantileState third(128);
    for (int i = 0; i < 480; ++i) {
        first.add_value(10);
        second.add_value(20);
        third.add_value(30);
    }
    auto left_tree = first;
    left_tree.merge(second);
    left_tree.merge(third);
    auto right_tree = second;
    right_tree.merge(third);
    auto reverse = first;
    reverse.merge(right_tree);
    for (auto state : {left_tree, reverse}) {
        EXPECT_EQ(2048, state._compression);
        EXPECT_EQ(2048, state._mutable_tdigest().compression());
        expect_digest_samples(state, 1440, 10, 30);
        const auto before = state;
        state.merge(state);
        expect_digest_samples(state, 2880, 10, 30);
        expect_digest_samples(before, 1440, 10, 30);
    }
}

TEST(QuantileStateTest, MergeSingletonAndExplicitRetainsBoundarySample) {
    for (double value : {-100.0, 100.0}) {
        auto explicit_state = constant_state(0, QUANTILE_STATE_EXPLICIT_MAX_NUM);
        auto singleton = constant_state(value, 1);

        auto explicit_first = explicit_state;
        explicit_first.merge(singleton);
        auto singleton_first = singleton;
        singleton_first.merge(explicit_state);
        expect_digest_samples(explicit_first, QUANTILE_STATE_EXPLICIT_MAX_NUM + 1,
                              std::min(0.0, value), std::max(0.0, value));
        expect_digest_samples(singleton_first, QUANTILE_STATE_EXPLICIT_MAX_NUM + 1,
                              std::min(0.0, value), std::max(0.0, value));
        EXPECT_EQ(QUANTILE_STATE_EXPLICIT_MAX_NUM, explicit_state._explicit_data.size());
        EXPECT_EQ(0, explicit_state.get_value_by_percentile(1));
        EXPECT_EQ(value, singleton.get_value_by_percentile(1));
    }
}

TEST(QuantileStateTest, ExplicitMergeGroupingRetainsAllSamples) {
    auto state = constant_state(0, QUANTILE_STATE_EXPLICIT_MAX_NUM - 1);
    auto other = constant_state(0, 1);
    other.add_value(100);
    state.merge(other);
    expect_digest_samples(state, QUANTILE_STATE_EXPLICIT_MAX_NUM + 1, 0, 100);
}

TEST(QuantileStateTest, SelfMergeAndSharedSourceMerge) {
    for (int count : {2, 4096}) {
        auto state = constant_state(10, count);
        auto unchanged = state;
        state.merge(state);
        state.merge(unchanged);
        if (count == 2) {
            EXPECT_EQ(6, state._explicit_data.size());
        } else {
            EXPECT_EQ(3 * serialized_digest_weight(unchanged), serialized_digest_weight(state));
        }
        state.add_value(110);
        EXPECT_EQ(10, state.get_value_by_percentile(0));
        EXPECT_EQ(110, state.get_value_by_percentile(1));
        EXPECT_EQ(10, unchanged.get_value_by_percentile(1));
    }
}

static void expect_serialized_maximum(const QuantileState& state, double expected) {
    std::vector<uint8_t> bytes(state.get_serialized_size());
    ASSERT_EQ(bytes.size(), state.serialize(bytes.data()));
    QuantileState restored(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size()));
    EXPECT_EQ(expected, restored.get_value_by_percentile(1));
}

TEST(QuantileStateTest, ConcurrentReadsSerializationAndIndependentWrites) {
    const auto tracker = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
    auto source = constant_state(10);
    std::vector<QuantileState> writers(4, source);
    std::barrier start(8);
    std::vector<std::thread> threads;
    for (int i = 0; i < 2; ++i) {
        threads.emplace_back([&] {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
            start.arrive_and_wait();
            for (int j = 0; j < 100; ++j) {
                EXPECT_EQ(10, source.get_value_by_percentile(0.5));
            }
        });
    }
    threads.emplace_back([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        start.arrive_and_wait();
        for (int j = 0; j < 100; ++j) {
            expect_serialized_maximum(source, 10);
        }
    });
    for (int i = 0; i < 4; ++i) {
        threads.emplace_back([&, i] {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
            start.arrive_and_wait();
            for (int j = 0; j < 100; ++j) {
                writers[i].add_value(110 + i);
                writers[i].merge(source);
                EXPECT_EQ(110 + i, writers[i].get_value_by_percentile(1));
            }
        });
    }
    start.arrive_and_wait();
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(10, source.get_value_by_percentile(1));
}

TEST(QuantileStateTest, SharedSourceDetachesAndReadsCanOverlap) {
    const auto tracker = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
    auto source = constant_state(10);
    // A processed query only needs a shared lock; compression still needs an exclusive lock.
    ASSERT_EQ(10, source.get_value_by_percentile(0.5));
    auto first = source;
    auto second = source;
    std::promise<void> first_entered;
    std::promise<void> release_first;
    auto released = release_first.get_future();
    std::atomic<int> arrivals {0};
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "QuantileState::detach:source_locked",
            [&](auto&&) {
                if (arrivals.fetch_add(1) == 0) {
                    first_entered.set_value();
                    released.wait();
                }
            },
            &guard);
    sync->enable_processing();
    std::thread first_thread([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        first.add_value(-10);
    });
    auto first_ready = first_entered.get_future().wait_for(std::chrono::seconds(10));
    std::promise<void> second_finished;
    std::thread second_thread([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        second.add_value(110);
        second_finished.set_value();
    });
    std::promise<double> read_finished;
    auto read_result = read_finished.get_future();
    std::thread reader([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        read_finished.set_value(source.get_value_by_percentile(0.5));
    });
    auto second_ready = second_finished.get_future().wait_for(std::chrono::seconds(10));
    auto read_ready = read_result.wait_for(std::chrono::seconds(10));
    release_first.set_value();
    first_thread.join();
    second_thread.join();
    reader.join();
    sync->disable_processing();
    EXPECT_EQ(std::future_status::ready, first_ready);
    EXPECT_EQ(std::future_status::ready, second_ready);
    EXPECT_EQ(std::future_status::ready, read_ready);
    EXPECT_EQ(10, read_result.get());
    EXPECT_EQ(-10, first.get_value_by_percentile(0));
    EXPECT_EQ(10, first.get_value_by_percentile(1));
    EXPECT_EQ(10, second.get_value_by_percentile(0));
    EXPECT_EQ(110, second.get_value_by_percentile(1));
    EXPECT_EQ(10, source.get_value_by_percentile(0.5));
}

TEST(QuantileStateTest, SharedSourceMergesCanOverlap) {
    const auto tracker = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
    auto source = constant_state(10);
    auto first = constant_state(-10);
    auto second = constant_state(20);
    std::promise<void> first_entered;
    std::promise<void> second_entered;
    std::promise<void> release_first;
    auto released = release_first.get_future();
    std::atomic<int> arrivals {0};
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "QuantileState::merge:source_locked",
            [&](auto&&) {
                if (arrivals.fetch_add(1) == 0) {
                    first_entered.set_value();
                    released.wait();
                } else {
                    second_entered.set_value();
                }
            },
            &guard);
    sync->enable_processing();
    std::thread first_thread([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        first.merge(source);
    });
    auto first_ready = first_entered.get_future().wait_for(std::chrono::seconds(10));
    std::thread second_thread([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        second.merge(source);
    });
    auto second_ready = second_entered.get_future().wait_for(std::chrono::seconds(10));
    release_first.set_value();
    first_thread.join();
    second_thread.join();
    sync->disable_processing();
    EXPECT_EQ(std::future_status::ready, first_ready);
    EXPECT_EQ(std::future_status::ready, second_ready);
    EXPECT_EQ(-10, first.get_value_by_percentile(0));
    EXPECT_EQ(20, second.get_value_by_percentile(1));
    EXPECT_EQ(10, source.get_value_by_percentile(0.5));
}

static QuantileState state_from_digest(const TDigest& digest) {
    constexpr size_t header_size = sizeof(float) + sizeof(uint8_t);
    std::vector<uint8_t> bytes(header_size + digest.serialized_size());
    const float compression = digest.compression();
    memcpy(bytes.data(), &compression, sizeof(compression));
    bytes[sizeof(float)] = TDIGEST;
    digest.serialize(bytes.data() + header_size);
    return QuantileState(Slice(reinterpret_cast<char*>(bytes.data()), bytes.size()));
}

TEST(QuantileStateTest, ReadsLegacyUnprocessedDigestAndKeepsWireLayout) {
    TDigest legacy(2048);
    for (int i = 0; i < 4096; ++i) {
        legacy.add(10);
    }
    auto state = state_from_digest(legacy);
    EXPECT_EQ(10, state.get_value_by_percentile(0.5));
    std::vector<uint8_t> bytes(state.get_serialized_size());
    ASSERT_EQ(bytes.size(), state.serialize(bytes.data()));
    legacy.unserialize(bytes.data() + sizeof(float) + sizeof(uint8_t));
    EXPECT_EQ(4096, legacy.total_weight());
    EXPECT_EQ(10, legacy.quantile(0.5));
}

static void expect_quantile_compression_failure(
        const QuantileState& cached, const TDigest& original,
        const std::shared_ptr<MemTrackerLimiter>& owner,
        const std::shared_ptr<MemTrackerLimiter>& reader_limiter) {
    Status status;
    const auto before = owner->consumption();
    // A failed memory check disables GC waits on its thread. Isolate that reader.
    std::thread reader([&, state = cached] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader_limiter);
        ASSIGN_STATUS_IF_CATCH_EXCEPTION(state.get_serialized_size(), status);
    });
    reader.join();
    EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, status.code());
    EXPECT_EQ(before, owner->consumption());
    EXPECT_EQ(2, original.unprocessed().size());
    EXPECT_TRUE(original.processed().empty());
}

static void expect_quantile_read_after_retry(const QuantileState& cached,
                                             const std::vector<uint8_t>& expected) {
    ASSERT_EQ(expected.size(), cached.get_serialized_size());
    std::vector<uint8_t> actual(expected.size());
    ASSERT_EQ(expected.size(), cached.serialize(actual.data()));
    EXPECT_EQ(expected, actual);
    EXPECT_EQ(2, cached.get_value_by_percentile(0.5));
}

static void check_quantile_compression_retry(const TDigest& pending,
                                             const std::vector<uint8_t>& expected,
                                             int64_t headroom) {
    auto owner = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "quantile-read");
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "reader-read");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
    auto cached = state_from_digest(pending);
    const auto& original = cached._mutable_tdigest();
    owner->set_limit(owner->consumption() + headroom * static_cast<int64_t>(sizeof(Centroid)));
    expect_quantile_compression_failure(cached, original, owner, owner);
    expect_quantile_compression_failure(cached, original, owner, reader);
    owner->set_limit(-1);
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
        expect_quantile_read_after_retry(cached, expected);
        EXPECT_EQ(0, reader->consumption());
        EXPECT_GT(owner->consumption(), 0);
        auto retained = cached.copy_for_result();
        EXPECT_GT(reader->consumption(), 0);
        EXPECT_EQ(2, retained.get_value_by_percentile(0.5));
    }
    EXPECT_EQ(0, reader->consumption());
    expect_quantile_read_after_retry(cached, expected);
}

DORIS_TEST_CONFIG(QuantileStateTest, FailedCompressionLeavesSharedDigestReadable) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(QuantileStateTest, FailedCompressionLeavesSharedDigestReadable) {
    TDigest pending(2048);
    pending.add(3);
    pending.add(1);
    auto reference = state_from_digest(pending);
    std::vector<uint8_t> expected(reference.get_serialized_size());
    ASSERT_EQ(expected.size(), reference.serialize(expected.data()));

    // Fail the output allocation, then allow the output but fail the cumulative index.
    check_quantile_compression_retry(pending, expected, 1);
    check_quantile_compression_retry(pending, expected, 3);

    // A serialized digest may have a smaller processed limit than its output.
    // Allow the initial reserve, then fail growth after sorting the samples.
    TDigest small_limit(2048, 0, 1);
    small_limit.add(3);
    small_limit.add(1);
    auto small_reference = state_from_digest(small_limit);
    expected.resize(small_reference.get_serialized_size());
    ASSERT_EQ(expected.size(), small_reference.serialize(expected.data()));
    check_quantile_compression_retry(small_limit, expected, 2);
}

DORIS_TEST_CONFIG(QuantileStateTest, FirstReadReusesPendingBuffer) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

static void check_first_quantile_read(float compression, int samples) {
    auto owner = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "first-read");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
    QuantileState state(compression);
    for (int i = 0; i < samples; ++i) {
        state.add_value(samples - 1 - i);
    }
    const auto& digest = state._mutable_tdigest();
    ASSERT_EQ(samples, digest.unprocessed().size());
    const auto* pending = digest.unprocessed().data();
    // Room for the output and index, but not another copy of the pending run.
    owner->set_limit(owner->consumption() + 64 * 1024);
    Status st;
    ASSIGN_STATUS_IF_CATCH_EXCEPTION(state.get_serialized_size(), st);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_TRUE(digest.unprocessed().empty());
    EXPECT_EQ(pending, digest.unprocessed().data());
    EXPECT_EQ(0, state.get_value_by_percentile(0));
    EXPECT_EQ(samples - 1, state.get_value_by_percentile(1));
}

TEST(QuantileStateTest, FirstReadReusesPendingBuffer) {
    check_first_quantile_read(10000, 4096);
    // At compression 2048 the processed limit is 4096, the pending limit 16384.
    for (int samples : {4096, 4097, 8192, 16384}) {
        SCOPED_TRACE(samples);
        check_first_quantile_read(2048, samples);
    }
}

DORIS_TEST_CONFIG(QuantileStateTest, SharedDigestReleasedAfterLoad) {
    config::mem_tracker_consume_min_size_bytes = 1;
}

TEST(QuantileStateTest, SharedDigestReleasedAfterLoad) {
    auto load = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, "quantile-load");
    auto worker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "worker");
    std::weak_ptr<MemTrackerLimiter> owner = load;
    QuantileState queued;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);
        auto input = constant_state(10);
        const auto bytes = load->consumption();
        EXPECT_GT(bytes, 0);
        queued = input;
        EXPECT_EQ(bytes, load->consumption());
    }
    // A queued block can outlive both its input and the producing task.
    load.reset();
    ASSERT_FALSE(owner.expired());
    std::thread consumer([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(worker);
        EXPECT_EQ(10, queued.get_value_by_percentile(0.5));
        auto tracker = owner.lock();
        ASSERT_NE(nullptr, tracker);
        EXPECT_GT(tracker->consumption(), 0);
        EXPECT_EQ(0, worker->consumption());
        queued.clear();
        EXPECT_EQ(0, tracker->consumption());
    });
    consumer.join();
    EXPECT_TRUE(owner.expired());
    EXPECT_EQ(0, worker->consumption());
}

TEST(QuantileStateTest, RetainsOnlyNewNestedRows) {
    auto type = std::make_shared<DataTypeMap>(
            std::make_shared<DataTypeInt32>(),
            std::make_shared<DataTypeArray>(std::make_shared<DataTypeQuantileState>()));
    Block empty;
    empty.insert({type->create_column(), type, "m"});
    auto batch = MutableBlock::build_mutable_block(std::move(empty));
    auto& map = assert_cast<ColumnMap&>(*batch.get_column_by_position(0));
    auto& keys = assert_cast<ColumnInt32&>(map.get_keys());
    auto& arrays = assert_cast<ColumnArray&>(map.get_values());
    auto& elements = assert_cast<ColumnNullable&>(arrays.get_data());
    auto& states = assert_cast<ColumnQuantileState&>(elements.get_nested_column());
    auto source = constant_state(10);
    // Row 0 has two map entries and three elements. Row 1 starts at element 3.
    keys.get_data().assign({1, 2, 3});
    map.get_offsets().assign({2, 3});
    arrays.get_offsets().assign({1, 3, 5});
    elements.get_null_map_data().resize_fill(5, 0);
    states.get_data().assign(5, source);

    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "retained");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
    QuantileState::own_batch_digests(batch, 1);
    EXPECT_EQ(source._tdigest_ptr, states.get_element(2)._tdigest_ptr);
    EXPECT_NE(source._tdigest_ptr, states.get_element(3)._tdigest_ptr);
    EXPECT_EQ(states.get_element(3)._tdigest_ptr, states.get_element(4)._tdigest_ptr);
}

TEST(QuantileStateTest, IndexProjectionSharesProcessedDigest) {
    auto source = ColumnQuantileState::create();
    source->insert_value(constant_state(10));
    const auto& cached = source->get_element(0);
    ASSERT_EQ(10, cached.get_value_by_percentile(0.5));

    // A table function can project the same cached group into several rows.
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "projection");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
    auto rows = ColumnQuantileState::create();
    const uint32_t indices[] = {0, 0};
    reader->set_limit(1);
    Status status;
    ASSIGN_STATUS_IF_CATCH_EXCEPTION(rows->insert_indices_from(*source, indices, indices + 2),
                                     status);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(2, rows->size());
    for (const auto& row : rows->get_data()) {
        EXPECT_EQ(cached._tdigest_ptr, row._tdigest_ptr);
        EXPECT_EQ(10, row.get_value_by_percentile(0.5));
    }
}

TEST(QuantileStateTest, CacheRangesShareDigestUntilWrite) {
    auto source = constant_state(10);
    ASSERT_EQ(10, source.get_value_by_percentile(0.5));
    auto values = ColumnQuantileState::create();
    values->insert_value(source);
    Block input;
    input.insert({std::move(values), std::make_shared<DataTypeQuantileState>(), "q"});

    // Both cache fill and cache hits merge a range into an empty block. Neither
    // needs space for a second copy of the already processed digest.
    for (auto type : {MemTrackerLimiter::Type::CACHE, MemTrackerLimiter::Type::QUERY}) {
        auto limiter = MemTrackerLimiter::create_shared(type, "range");
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(limiter);
        auto output = MutableBlock::build_mutable_block(input.clone_empty());
        limiter->set_limit(1);
        auto status = output.merge(input);
        ASSERT_TRUE(status.ok()) << status;
        auto& row =
                assert_cast<ColumnQuantileState&>(*output.get_column_by_position(0)).get_element(0);
        EXPECT_EQ(source._tdigest_ptr, row._tdigest_ptr);
        EXPECT_EQ(10, row.get_value_by_percentile(0.5));
        limiter->set_limit(-1);
        row.add_value(20);
        EXPECT_EQ(20, row.get_value_by_percentile(1));
        EXPECT_EQ(10, source.get_value_by_percentile(1));
    }
}

TEST(QuantileStateTest, CrossTaskReadPreservesReaderReservation) {
    auto producer = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "producer");
    auto reader = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "reader");
    QuantileState state;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(producer);
        state = constant_state(10);
    }
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(reader);
        auto& manager = *thread_context()->thread_mem_tracker_mgr;
        constexpr int64_t reservation = 1024 * 1024;
        ASSERT_TRUE(manager.try_reserve(reservation).ok());
        EXPECT_EQ(10, state.get_value_by_percentile(0.5));
        EXPECT_EQ(reservation, manager.reserved_mem());
        auto copy = state;
        copy.add_value(20);
        EXPECT_LT(manager.reserved_mem(), reservation);
        EXPECT_EQ(reservation, reader->consumption());
        state.clear();
        EXPECT_EQ(0, producer->consumption());
        manager.shrink_reserved();
        EXPECT_GT(reader->consumption(), 0);
        EXPECT_EQ(20, copy.get_value_by_percentile(1));
    }
    EXPECT_EQ(0, reader->consumption());
}

TEST(QuantileStateTest, ReadAndWriteUnderAnotherLimiter) {
    auto load = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::LOAD, "quantile-owner");
    QuantileState state;
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(load);
        state = constant_state(10);
    }
    auto writer = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "writer");
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(writer);
        EXPECT_EQ(10, state.get_value_by_percentile(0.5));
        EXPECT_EQ(0, writer->consumption());
        // A sole remaining reference also detaches on a write under a different limiter.
        state.add_value(20);
        EXPECT_EQ(0, load->consumption());
        EXPECT_GT(writer->consumption(), 0);
        EXPECT_EQ(20, state.get_value_by_percentile(1));
    }
    state.clear();
    EXPECT_EQ(0, load->consumption());
    EXPECT_EQ(0, writer->consumption());
}

TEST(QuantileStateTest, merge) {
    QuantileState empty;
    EXPECT_EQ(EMPTY, empty._type);
    empty.add_value(1);
    EXPECT_EQ(SINGLE, empty._type);
    empty.add_value(2);
    empty.add_value(3);
    empty.add_value(4);
    empty.add_value(5);
    EXPECT_EQ(1, empty.get_value_by_percentile(0));
    EXPECT_EQ(3, empty.get_value_by_percentile(0.5));
    EXPECT_EQ(5, empty.get_value_by_percentile(1));

    QuantileState another;
    another.add_value(6);
    another.add_value(7);
    another.add_value(8);
    another.add_value(9);
    another.add_value(10);
    EXPECT_EQ(6, another.get_value_by_percentile(0));
    EXPECT_EQ(8, another.get_value_by_percentile(0.5));
    EXPECT_EQ(10, another.get_value_by_percentile(1));

    another.merge(empty);
    EXPECT_EQ(1, another.get_value_by_percentile(0));
    EXPECT_EQ(5.5, another.get_value_by_percentile(0.5));
    EXPECT_EQ(10, another.get_value_by_percentile(1));
}

TEST(QuantileStateTest, InvalidSliceFallsBackToEmptyWithDefaultCompression) {
    QuantileState from_empty((Slice()));
    EXPECT_EQ(EMPTY, from_empty._type);
    EXPECT_FLOAT_EQ(static_cast<float>(QUANTILE_STATE_COMPRESSION_DEFAULT),
                    from_empty._compression);

    const uint8_t truncated[2] = {0x01, 0x02};
    QuantileState from_truncated(
            Slice(reinterpret_cast<const char*>(truncated), sizeof(truncated)));
    EXPECT_EQ(EMPTY, from_truncated._type);
    EXPECT_FLOAT_EQ(static_cast<float>(QUANTILE_STATE_COMPRESSION_DEFAULT),
                    from_truncated._compression);

    std::vector<uint8_t> serialized(from_truncated.get_serialized_size());
    ASSERT_EQ(serialized.size(), from_truncated.serialize(serialized.data()));

    QuantileState round_trip(
            Slice(reinterpret_cast<const char*>(serialized.data()), serialized.size()));
    EXPECT_EQ(EMPTY, round_trip._type);
    EXPECT_FLOAT_EQ(static_cast<float>(QUANTILE_STATE_COMPRESSION_DEFAULT),
                    round_trip._compression);

    // Valid non-default compression must be preserved across serialize/deserialize.
    QuantileState custom(128.0f);
    custom.add_value(42.0);
    std::vector<uint8_t> custom_bytes(custom.get_serialized_size());
    ASSERT_EQ(custom_bytes.size(), custom.serialize(custom_bytes.data()));
    QuantileState custom_round_trip(
            Slice(reinterpret_cast<const char*>(custom_bytes.data()), custom_bytes.size()));
    EXPECT_EQ(SINGLE, custom_round_trip._type);
    EXPECT_FLOAT_EQ(128.0f, custom_round_trip._compression);
    EXPECT_DOUBLE_EQ(42.0, custom_round_trip.get_value_by_percentile(0.5));
}

} // namespace doris
