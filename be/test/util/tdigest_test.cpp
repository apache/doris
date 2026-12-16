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

#include "util/tdigest.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <bit>
#include <cstdint>
#include <memory>
#include <numeric>
#include <random>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "common/exception.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"
#include "testutil/test_util.h"
#include "util/defer_op.h"

namespace doris {

class TDigestTest : public ::testing::Test {
protected:
    // You can remove any or all of the following functions if its body
    // is empty.
    TDigestTest() {
        // You can do set-up work for each test here.
    }

    virtual ~TDigestTest() {
        // You can do clean-up work that doesn't throw exceptions here.
    }

    // If the constructor and destructor are not enough for setting up
    // and cleaning up each test, you can define the following methods:

    virtual void SetUp() {
        // Code here will be called immediately after the constructor (right
        // before each test).
    }

    virtual void TearDown() {
        // Code here will be called immediately after each test (right
        // before the destructor).
    }
};

static double quantile(const double q, const std::vector<double>& values) {
    double q1;
    if (values.size() == 0) {
        q1 = NAN;
    } else if (q == 1 || values.size() == 1) {
        q1 = values[values.size() - 1];
    } else {
        auto index = q * values.size();
        if (index < 0.5) {
            q1 = values[0];
        } else if (values.size() - index < 0.5) {
            q1 = values[values.size() - 1];
        } else {
            index -= 0.5;
            const int intIndex = static_cast<int>(index);
            q1 = values[intIndex + 1] * (index - intIndex) +
                 values[intIndex] * (intIndex + 1 - index);
        }
    }
    return q1;
}

TEST_F(TDigestTest, CopyPreservesValuesWithoutSpareCapacity) {
    const auto allocated_bytes = [](const TDigest& digest) {
        return (digest._processed.capacity() + digest._unprocessed.capacity()) * sizeof(Centroid) +
               digest._cumulative.capacity() * sizeof(Weight);
    };
    TDigest source(10000);
    for (int i = 0; i < 300; ++i) {
        source.add(i);
    }
    source.compress();
    TDigest processed_copy(source);
    EXPECT_EQ(0, processed_copy.unprocessed().capacity());
    EXPECT_LT(allocated_bytes(processed_copy), 16 * 1024);
    source.add(1000);
    TDigest copy(source);
    EXPECT_EQ(301, copy.total_weight());
    EXPECT_LT(allocated_bytes(copy), 16 * 1024);
    // Continued writes may grow the copy's buffers, without changing the source.
    for (int i = 0; i < 1000; ++i) {
        copy.add(2000);
    }
    EXPECT_EQ(1301, copy.total_weight());
    EXPECT_EQ(0, copy.quantile(0));
    EXPECT_EQ(2000, copy.quantile(1));
    EXPECT_EQ(1000, source.quantile(1));
    EXPECT_EQ(299, processed_copy.quantile(1));
}

TEST_F(TDigestTest, CrashAfterMerge) {
    TDigest digest(1000);
    std::uniform_real_distribution<> reals(0.0, 1.0);
    std::random_device gen;
    for (int i = 0; i < LOOP_LESS_OR_MORE(100, 100000); i++) {
        digest.add(reals(gen));
    }
    digest.compress();

    TDigest digest2(1000);
    digest2.merge(&digest);
    digest2.quantile(0.5);
}

TEST_F(TDigestTest, EmptyDigest) {
    TDigest digest(100);
    EXPECT_EQ(0, digest.processed().size());
}

TEST_F(TDigestTest, SingleValue) {
    TDigest digest(100);
    std::random_device gen;
    std::uniform_real_distribution<> dist(0, 1000);
    const auto value = dist(gen);
    digest.add(value);
    std::uniform_real_distribution<> dist2(0, 1.0);
    const double q = dist2(gen);
    EXPECT_NEAR(value, digest.quantile(0.0), 0.001f);
    EXPECT_NEAR(value, digest.quantile(q), 0.001f);
    EXPECT_NEAR(value, digest.quantile(1.0), 0.001f);
}

TEST_F(TDigestTest, FewValues) {
    // When there are few values in the tree, quantiles should be exact
    TDigest digest(1000);

    std::random_device gen;
    std::uniform_real_distribution<> reals(0.0, 100.0);
    std::uniform_int_distribution<> dist(0, 10);
    std::uniform_int_distribution<> bools(0, 1);
    std::uniform_real_distribution<> qvalue(0.0, 1.0);

    const auto length = 10; //dist(gen);

    std::vector<double> values;
    values.reserve(length);
    for (int i = 0; i < length; ++i) {
        auto const value = (i == 0 || bools(gen)) ? reals(gen) : values[i - 1];
        digest.add(value);
        values.push_back(value);
    }
    std::sort(values.begin(), values.end());
    digest.compress();

    EXPECT_EQ(digest.processed().size(), values.size());

    std::vector<double> testValues {0.0, 1.0e-10, qvalue(gen), 0.5, 1.0 - 1e-10, 1.0};
    for (auto q : testValues) {
        double q1 = quantile(q, values);
        auto q2 = digest.quantile(q);
        if (std::isnan(q1)) {
            EXPECT_TRUE(std::isnan(q2));
        } else {
            EXPECT_NEAR(q1, q2, 0.03) << "q = " << q;
        }
    }
}

TEST_F(TDigestTest, MoreThan2BValues) {
    TDigest digest(1000);

    std::random_device gen;
    std::uniform_real_distribution<> reals(0.0, 1.0);
    for (int i = 0; i < 1000; ++i) {
        const double next = reals(gen);
        digest.add(next);
    }
    for (int i = 0; i < 10; ++i) {
        const double next = reals(gen);
        const auto count = 1L << 28;
        digest.add(next, count);
    }
    EXPECT_EQ(static_cast<long>(1000 + float(10L * (1 << 28))), digest.total_weight());
    EXPECT_GT(digest.total_weight(), std::numeric_limits<int32_t>::max());
    std::vector<double> quantiles {0, 0.1, 0.5, 0.9, 1, reals(gen)};
    std::sort(quantiles.begin(), quantiles.end());
    auto prev = std::numeric_limits<double>::min();
    for (double q : quantiles) {
        const double v = digest.quantile(q);
        EXPECT_GE(v, prev) << "q = " << q;
        prev = v;
    }
}

TEST_F(TDigestTest, MergeTest) {
    TDigest digest1(1000);
    TDigest digest2(1000);

    digest2.add(std::vector<const TDigest*> {&digest1});
}

TEST_F(TDigestTest, TestSorted) {
    TDigest digest(1000);
    std::uniform_real_distribution<> reals(0.0, 1.0);
    std::uniform_int_distribution<> ints(0, 10);

    std::random_device gen;
    for (int i = 0; i < 10000; ++i) {
        digest.add(reals(gen), 1 + ints(gen));
    }
    digest.compress();
    Centroid previous(0, 0);
    for (auto centroid : digest.processed()) {
        if (previous.weight() != 0) {
            CHECK_LE(previous.mean(), centroid.mean());
        }
        previous = centroid;
    }
}

TEST_F(TDigestTest, ExtremeQuantiles) {
    TDigest digest(1000);
    // t-digest shouldn't merge extreme nodes, but let's still test how it would
    // answer to extreme quantiles in that case ('extreme' in the sense that the
    // quantile is either before the first node or after the last one)

    digest.add(10, 3);
    digest.add(20, 1);
    digest.add(40, 5);
    // this group tree is roughly equivalent to the following sorted array:
    // [ ?, 10, ?, 20, ?, ?, 50, ?, ? ]
    // and we expect it to compute approximate missing values:
    // [ 5, 10, 15, 20, 30, 40, 50, 60, 70]
    std::vector<double> values {5.0, 10.0, 15.0, 20.0, 30.0, 35.0, 40.0, 45.0, 50.0};
    std::vector<double> quantiles {1.5 / 9.0, 3.5 / 9.0, 6.5 / 9.0};
    for (auto q : quantiles) {
        EXPECT_NEAR(quantile(q, values), digest.quantile(q), 0.01) << "q = " << q;
    }
}

TEST_F(TDigestTest, BatchQuantilesMatchSingleQuantiles) {
    TDigest digest(1000);
    for (int i = 0; i < 10000; ++i) {
        digest.add(static_cast<double>((i * 37) % 1000));
    }

    std::vector<double> levels {0.9, 0.0, 0.5, 0.1, 1.0, 0.5, 0.99};
    std::vector<size_t> permutation(levels.size());
    std::iota(permutation.begin(), permutation.end(), 0);
    std::sort(permutation.begin(), permutation.end(),
              [&levels](size_t lhs, size_t rhs) { return levels[lhs] < levels[rhs]; });

    std::vector<double> results(levels.size());
    digest.quantiles(levels.data(), permutation.data(), levels.size(), results.data());

    for (size_t i = 0; i < levels.size(); ++i) {
        EXPECT_DOUBLE_EQ(results[i], static_cast<double>(digest.quantile(levels[i])));
    }
}

TEST_F(TDigestTest, BatchQuantilesMatchSingleQuantileInLeftTail) {
    TDigest digest(2);
    digest.add(0.0F);
    digest.compress();
    digest.add(1.5F, 2.0F);
    digest.add(3.0F, 3.0F);
    digest.compress();

    ASSERT_EQ(digest.processed().size(), 2);
    ASSERT_FLOAT_EQ(digest.processed()[0].mean(), 1.0F);
    ASSERT_FLOAT_EQ(digest.processed()[0].weight(), 3.0F);
    ASSERT_EQ(digest.total_weight(), 6);

    std::vector<double> levels {0.1};
    std::vector<size_t> permutation {0};
    std::vector<double> results(levels.size());
    digest.quantiles(levels.data(), permutation.data(), levels.size(), results.data());

    EXPECT_DOUBLE_EQ(results[0], static_cast<double>(digest.quantile(levels[0])));
}

TEST_F(TDigestTest, AllNegativeValuesHaveCorrectMaximum) {
    TDigest digest(1000);
    digest.add(-3.0);
    digest.add(-2.0);
    digest.add(-1.0);

    std::vector<double> levels {1.0};
    std::vector<size_t> permutation {0};
    std::vector<double> results(levels.size());
    digest.quantiles(levels.data(), permutation.data(), levels.size(), results.data());

    EXPECT_FLOAT_EQ(digest.quantile(levels[0]), -1.0F);
    EXPECT_DOUBLE_EQ(results[0], -1.0);
    EXPECT_DOUBLE_EQ(results[0], static_cast<double>(digest.quantile(levels[0])));
}

TEST_F(TDigestTest, BatchQuantilesHandleEmptyAndSingleValueDigests) {
    std::vector<double> levels {0.0, 0.5, 1.0};
    std::vector<size_t> permutation {0, 1, 2};
    std::vector<double> results(levels.size());

    TDigest empty_digest(1000);
    empty_digest.quantiles(levels.data(), permutation.data(), levels.size(), results.data());
    for (double result : results) {
        EXPECT_TRUE(std::isnan(result));
    }

    TDigest single_value_digest(1000);
    single_value_digest.add(42.0);
    single_value_digest.quantiles(levels.data(), permutation.data(), levels.size(), results.data());
    for (double result : results) {
        EXPECT_DOUBLE_EQ(result, 42.0);
    }
}

TEST_F(TDigestTest, Montonicity) {
    TDigest digest(1000);
    std::uniform_real_distribution<> reals(0.0, 1.0);
    std::random_device gen;
    for (int i = 0; i < LOOP_LESS_OR_MORE(10, 100000); i++) {
        digest.add(reals(gen));
    }

    double lastQuantile = -1;
    double lastX = -1;
    for (double z = 0; z <= 1; z += LOOP_LESS_OR_MORE(0.1, 1e-5)) {
        double x = digest.quantile(z);
        EXPECT_GE(x, lastX);
        lastX = x;

        double q = digest.cdf(z);
        EXPECT_GE(q, lastQuantile);
        lastQuantile = q;
    }
}

TEST_F(TDigestTest, DefaultConstructorDoesNotPrepareCompressionSizedBuffers) {
    const auto allocated_bytes = [](const TDigest& digest) {
        return (digest._processed.capacity() + digest._unprocessed.capacity()) * sizeof(Centroid) +
               digest._cumulative.capacity() * sizeof(Weight);
    };

    TDigest digest(10000);
    // The compression thresholds keep their historical semantics.
    EXPECT_EQ(20000, digest.max_processed());
    EXPECT_EQ(80000, digest.max_unprocessed());
    // A fresh digest must not preallocate O(compression) buffers.
    EXPECT_EQ(0, digest.processed().capacity());
    EXPECT_EQ(0, digest.unprocessed().capacity());
    EXPECT_LT(allocated_bytes(digest), 4 * 1024);

    digest.add(42.0f);
    EXPECT_EQ(1, digest.unprocessed().size());
    EXPECT_LT(allocated_bytes(digest), 4 * 1024);
    EXPECT_FLOAT_EQ(42.0f, digest.quantile(0.5f));
}

TEST_F(TDigestTest, SingletonGroupsKeepMemoryProportionalToData) {
    // percentile_approx keeps one digest per group. With the old eager reserve every
    // singleton group held 800000 bytes, so enough live groups exhausted ASAN's
    // secondary allocator chunk limit.
    constexpr size_t kGroups = 1000;
    std::vector<std::unique_ptr<TDigest>> digests;
    digests.reserve(kGroups);
    size_t allocated_bytes = 0;
    for (size_t i = 0; i < kGroups; ++i) {
        auto digest = TDigest::create_unique(10000.0f);
        digest->add(static_cast<float>(i));
        allocated_bytes += (digest->processed().capacity() + digest->unprocessed().capacity()) *
                                   sizeof(Centroid) +
                           digest->_cumulative.capacity() * sizeof(Weight);
        digests.push_back(std::move(digest));
    }
    EXPECT_LT(allocated_bytes, kGroups * 1024);
    for (size_t i = 0; i < kGroups; ++i) {
        EXPECT_FLOAT_EQ(static_cast<float>(i), digests[i]->quantile(0.5f));
    }
}

namespace tdigest_tracking_test {

std::vector<uint8_t> decode_hex(std::string_view hex) {
    std::vector<uint8_t> out;
    out.reserve(hex.size() / 2);
    auto hex_val = [](char c) -> uint8_t {
        if (c >= '0' && c <= '9') {
            return static_cast<uint8_t>(c - '0');
        }
        return static_cast<uint8_t>(10 + (c - 'a'));
    };
    for (size_t i = 0; i + 1 < hex.size(); i += 2) {
        out.push_back(static_cast<uint8_t>((hex_val(hex[i]) << 4) | hex_val(hex[i + 1])));
    }
    return out;
}

template <typename Digest>
std::vector<uint8_t> serialize_digest(Digest& digest) {
    std::vector<uint8_t> out(digest.serialized_size());
    digest.serialize(out.data());
    return out;
}

template <typename Digest>
size_t vector_capacity_bytes(const Digest& digest) {
    return (digest._processed.capacity() + digest._unprocessed.capacity()) * sizeof(Centroid) +
           digest._cumulative.capacity() * sizeof(Weight);
}

// Baseline serialized payloads and IEEE-754 bit patterns captured on unmodified
// dfef549661a before TDigestImpl parameterization.
constexpr std::string_view kBaselineWeightedC2048Hex =
        "7401000000000045ffff7f7fffff7fff001000000000000000400000000000000000000000001b43"
        "00000000280000000000a0c10000803f000088c100000040000060c100004040000030c100008040"
        "000000c10000a0400000a0c00000c040000000c00000e0400000803f0000803f0000804000000040"
        "0000e040000040400000204100008040000050410000a040000080410000c040000098410000e040"
        "0000b0410000803f0000c841000000400000e041000040400000f84100008040000008420000a040"
        "000014420000c040000020420000e04000002c420000803f00003842000000400000444200004040"
        "000050420000804000005c420000a040000068420000c040000074420000e040000080420000803f"
        "000086420000004000008c42000040400000924200008040000098420000a04000009e420000c040"
        "0000a4420000e0400000aa420000803f0000b042000000400000b642000040400000bc4200008040"
        "0000c2420000a04000000000";

constexpr std::string_view kBaselineScalarC2048Hex =
        "38050000000000450000ccc100009542001000000000000000400000000000000000804200008042"
        "400000000000ccc10000803f0000bcc10000803f0000b4c10000803f0000a4c10000803f00009cc1"
        "0000803f00008cc10000803f000084c10000803f000078c10000803f000058c10000803f000048c1"
        "0000803f000028c10000803f000018c10000803f0000d0c00000803f0000b0c00000803f000060c0"
        "0000803f000020c00000803f000000bf0000803f0000003f0000803f000060400000803f00009040"
        "0000803f0000d0400000803f0000f0400000803f000018410000803f000028410000803f00003841"
        "0000803f000058410000803f000068410000803f000084410000803f00008c410000803f0000a441"
        "0000803f0000ac410000803f0000bc410000803f0000c4410000803f0000d4410000803f0000dc41"
        "0000803f0000f4410000803f0000fc410000803f000006420000803f00000a420000803f00001242"
        "0000803f000016420000803f000022420000803f000026420000803f00002e420000803f00003242"
        "0000803f00003a420000803f00003e420000803f000042420000803f00004a420000803f00004e42"
        "0000803f000056420000803f00005a420000803f000066420000803f00006a420000803f00007242"
        "0000803f000076420000803f00007e420000803f000081420000803f000087420000803f00008942"
        "0000803f00008d420000803f00008f420000803f000093420000803f000095420000803f40000000"
        "000024410000803f00007d420000803f00009a410000803f008090420000803f0000e2410000803f"
        "0080a2420000803f000015420000803f0080b4420000803f000039420000803f0080c6420000803f"
        "00005d420000803f000034410000803f008080420000803f0000a2410000803f008092420000803f"
        "0000ea410000803f0080a4420000803f000019420000803f0080b6420000803f00003d420000803f"
        "0080c8420000803f000061420000803f000044410000803f008082420000803f0000aa410000803f"
        "008094420000803f0000f2410000803f0080a6420000803f00001d420000803f0080b8420000803f"
        "000041420000803f0080ca420000803f000065420000803f000054410000803f008084420000803f"
        "0000b2410000803f008096420000803f0000fa410000803f0080a8420000803f000021420000803f"
        "0080ba420000803f000045420000803f0080cc420000803f000069420000803f000064410000803f"
        "008086420000803f0000ba410000803f008098420000803f000001420000803f0080aa420000803f"
        "000025420000803f0080bc420000803f000049420000803f0080ce420000803f00006d420000803f"
        "000074410000803f008088420000803f0000c2410000803f00809a420000803f000005420000803f"
        "0080ac420000803f000029420000803f0080be420000803f00004d420000803f410000000000003f"
        "0000c03f0000204000006040000090400000b0400000d0400000f040000008410000184100002841"
        "00003841000048410000584100006841000078410000844100008c410000944100009c410000a441"
        "0000ac410000b4410000bc410000c4410000cc410000d4410000dc410000e4410000ec410000f441"
        "0000fc41000002420000064200000a4200000e42000012420000164200001a4200001e4200002242"
        "0000264200002a4200002e42000032420000364200003a4200003e42000042420000464200004a42"
        "00004e42000052420000564200005a4200005e42000062420000664200006a4200006e4200007242"
        "0000764200007a4200007e4200008042";

constexpr std::string_view kBaselineArrayC2048Hex =
        "f403000000000045ffff7f7fffff7fff00100000000000000040000000000000000000000000f042"
        "0000000078000000000000000000803f0000e8410000803f000068420000803f0000ae420000803f"
        "000040400000803f000000420000803f000074420000803f0000b4420000803f0000c0400000803f"
        "00000c420000803f000080420000803f0000ba420000803f000010410000803f000018420000803f"
        "000086420000803f0000c0420000803f000040410000803f000024420000803f00008c420000803f"
        "0000c6420000803f000070410000803f000030420000803f000092420000803f0000cc420000803f"
        "000090410000803f00003c420000803f000098420000803f0000d2420000803f0000a8410000803f"
        "000048420000803f00009e420000803f0000d8420000803f0000c0410000803f000054420000803f"
        "0000a4420000803f0000de420000803f0000d8410000803f000060420000803f0000aa420000803f"
        "0000803f0000803f0000f0410000803f00006c420000803f0000b0420000803f000080400000803f"
        "000004420000803f000078420000803f0000b6420000803f0000e0400000803f000010420000803f"
        "000082420000803f0000bc420000803f000020410000803f00001c420000803f000088420000803f"
        "0000c2420000803f000050410000803f000028420000803f00008e420000803f0000c8420000803f"
        "000080410000803f000034420000803f000094420000803f0000ce420000803f000098410000803f"
        "000040420000803f00009a420000803f0000d4420000803f0000b0410000803f00004c420000803f"
        "0000a0420000803f0000da420000803f0000c8410000803f000058420000803f0000a6420000803f"
        "0000e0420000803f0000e0410000803f000064420000803f0000ac420000803f000000400000803f"
        "0000f8410000803f000070420000803f0000b2420000803f0000a0400000803f000008420000803f"
        "00007c420000803f0000b8420000803f000000410000803f000014420000803f000084420000803f"
        "0000be420000803f000030410000803f000020420000803f00008a420000803f0000c4420000803f"
        "000060410000803f00002c420000803f000090420000803f0000ca420000803f000088410000803f"
        "000038420000803f000096420000803f0000d0420000803f0000a0410000803f000044420000803f"
        "00009c420000803f0000d6420000803f0000b8410000803f000050420000803f0000a2420000803f"
        "0000dc420000803f0000d0410000803f00005c420000803f0000a8420000803f000000000000803f"
        "0000e8410000803f000068420000803f0000ae420000803f000040400000803f000000420000803f"
        "000074420000803f00000000";

template <typename Digest>
void verify_scalar_baseline() {
    const auto baseline_bytes = decode_hex(kBaselineScalarC2048Hex);
    Digest d1(2048);
    Digest d2(2048);
    for (int i = 0; i < 64; ++i) {
        d1.add(static_cast<float>((i * 37) % 101) - 25.5F);
        d2.add(static_cast<float>((i * 53) % 97) + 10.25F);
    }
    d1.compress();
    d1.merge(&d2);
    EXPECT_EQ(serialize_digest(d1), baseline_bytes);

    Digest restored(2048);
    restored.unserialize(baseline_bytes.data());
    EXPECT_EQ(serialize_digest(restored), baseline_bytes);

    const std::vector<std::pair<float, uint32_t>> expected {
            {0.0F, 0xc1cc0000U}, {0.25F, 0x416e0000U}, {0.5F, 0x42238000U},
            {0.9F, 0x42a9e666U}, {1.0F, 0x42ce8000U},
    };
    for (const auto& [q, bits] : expected) {
        EXPECT_EQ(std::bit_cast<uint32_t>(d1.quantile(q)), bits) << "q=" << q;
        EXPECT_EQ(std::bit_cast<uint32_t>(restored.quantile(q)), bits) << "q=" << q;
    }
}

template <typename Digest>
void verify_weighted_baseline() {
    const auto baseline_bytes = decode_hex(kBaselineWeightedC2048Hex);
    Digest dw(2048);
    for (int i = 0; i < 40; ++i) {
        dw.add(static_cast<float>(i * 3 - 20), static_cast<float>((i % 7) + 1));
    }
    EXPECT_EQ(serialize_digest(dw), baseline_bytes);

    Digest restored(2048);
    restored.unserialize(baseline_bytes.data());
    EXPECT_EQ(serialize_digest(restored), baseline_bytes);

    const std::vector<std::pair<float, uint32_t>> expected {
            {0.0F, 0xc1a00000U},
            {0.5F, 0x421a7627U},
            {0.95F, 0x42bab6dbU},
            {1.0F, 0x42c20000U},
    };
    for (const auto& [q, bits] : expected) {
        EXPECT_EQ(std::bit_cast<uint32_t>(dw.quantile(q)), bits) << "q=" << q;
        EXPECT_EQ(std::bit_cast<uint32_t>(restored.quantile(q)), bits) << "q=" << q;
    }
}

template <typename Digest>
void verify_array_baseline() {
    const auto baseline_bytes = decode_hex(kBaselineArrayC2048Hex);
    Digest da(2048);
    for (int i = 0; i < 120; ++i) {
        da.add(static_cast<float>((i * 29) % 113));
    }
    EXPECT_EQ(serialize_digest(da), baseline_bytes);

    Digest restored(2048);
    restored.unserialize(baseline_bytes.data());
    EXPECT_EQ(serialize_digest(restored), baseline_bytes);

    const std::vector<double> levels {0.9, 0.0, 0.5, 0.1, 1.0, 0.99};
    const std::vector<size_t> perm {1, 3, 2, 0, 5, 4};
    const std::vector<uint64_t> expected_bits {0x4059200000000000ULL, 0x0000000000000000ULL,
                                               0x404bc00000000000ULL, 0x4023000000000000ULL,
                                               0x405c000000000000ULL, 0x405bd33340000000ULL};
    std::vector<double> out_live(levels.size());
    std::vector<double> out_restored(levels.size());
    da.quantiles(levels.data(), perm.data(), levels.size(), out_live.data());
    restored.quantiles(levels.data(), perm.data(), levels.size(), out_restored.data());
    for (size_t i = 0; i < levels.size(); ++i) {
        EXPECT_EQ(std::bit_cast<uint64_t>(out_live[i]), expected_bits[i]) << "i=" << i;
        EXPECT_EQ(std::bit_cast<uint64_t>(out_restored[i]), expected_bits[i]) << "i=" << i;
    }
}

template <typename Digest>
void verify_baseline_compatibility() {
    verify_scalar_baseline<Digest>();
    verify_weighted_baseline<Digest>();
    verify_array_baseline<Digest>();
}

void assert_tracker_clean(const std::shared_ptr<MemTrackerLimiter>& tracker, int64_t baseline) {
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), baseline);
    EXPECT_TRUE(tracker->_address_sanitizers.empty());
    EXPECT_TRUE(tracker->_error_address_sanitizers.empty());
}

template <typename Fn>
void expect_mem_alloc_failed(const Fn& fn) {
    bool caught = false;
    try {
        fn();
    } catch (const Exception& e) {
        caught = (e.code() == ErrorCode::MEM_ALLOC_FAILED);
    }
    EXPECT_TRUE(caught);
}

std::vector<uint8_t> build_large_compressed_payload() {
    TDigest donor(2048.0F);
    for (int i = 0; i < 4096; ++i) {
        donor.add(static_cast<float>(i));
    }
    donor.compress();
    return serialize_digest(donor);
}

} // namespace tdigest_tracking_test

class TrackedTDigestTest : public ::testing::Test {};

DORIS_TEST_SUITE_CONFIG(TrackedTDigestTest) {
    config::crash_in_memory_tracker_inaccurate = true;
}

TEST_F(TrackedTDigestTest, BaselineCompatibilityAndUntrackedIsolation) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "TrackedTDigestTest_Baseline");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const int64_t baseline = tracker->consumption();

    // Untracked TDigest keeps baseline compatibility and does not touch QUERY tracker.
    tdigest_tracking_test::verify_baseline_compatibility<TDigest>();
    tdigest_tracking_test::assert_tracker_clean(tracker, baseline);

    // TrackedTDigest keeps exact baseline compatibility and accounts its buffers.
    tdigest_tracking_test::verify_baseline_compatibility<TrackedTDigest>();
    tdigest_tracking_test::assert_tracker_clean(tracker, baseline);
}

TEST_F(TrackedTDigestTest, TracksAllCoreBuffersAndBoundedMerge) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "TrackedTDigestTest_CoreBuffers");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const int64_t baseline = tracker->consumption();

    {
        auto d1 = TrackedTDigest::create_unique(2048.0F);
        auto d2 = TrackedTDigest::create_unique(2048.0F);
        for (int i = 0; i < 4096; ++i) {
            d1->add(static_cast<float>(i));
            d2->add(static_cast<float>(i + 4096));
        }
        d1->compress();
        d1->merge(d2.get());
        d1->compress();

        auto bounded = TrackedTDigest::create_unique(128.0F);
        bounded->merge_bounded(d1.get());
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();

        const auto expected_min_bytes =
                static_cast<int64_t>(tdigest_tracking_test::vector_capacity_bytes(*d1) +
                                     tdigest_tracking_test::vector_capacity_bytes(*d2) +
                                     tdigest_tracking_test::vector_capacity_bytes(*bounded));
        EXPECT_GE(tracker->consumption() - baseline, expected_min_bytes);
        ASSERT_NE(d1->processed().data(), nullptr);
        EXPECT_TRUE(tracker->_address_sanitizers.contains(
                const_cast<Centroid*>(d1->processed().data())));
        ASSERT_NE(d1->_cumulative.data(), nullptr);
        EXPECT_TRUE(tracker->_address_sanitizers.contains(d1->_cumulative.data()));
        ASSERT_NE(d2->unprocessed().data(), nullptr);
        EXPECT_TRUE(tracker->_address_sanitizers.contains(
                const_cast<Centroid*>(d2->unprocessed().data())));
        ASSERT_NE(bounded->processed().data(), nullptr);
        EXPECT_TRUE(tracker->_address_sanitizers.contains(
                const_cast<Centroid*>(bounded->processed().data())));
    }

    tdigest_tracking_test::assert_tracker_clean(tracker, baseline);
}

TEST_F(TrackedTDigestTest, WorkloadMemoryProfiles) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "TrackedTDigestTest_Workloads");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const int64_t baseline = tracker->consumption();

    // 1. Many singleton groups stay proportional to data (< 1 KiB/group average).
    {
        constexpr size_t kGroups = 512;
        std::vector<std::unique_ptr<TrackedTDigest>> groups;
        groups.reserve(kGroups);
        for (size_t i = 0; i < kGroups; ++i) {
            auto d = TrackedTDigest::create_unique(10000.0F);
            d->add(static_cast<float>(i));
            groups.push_back(std::move(d));
        }
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        const int64_t tracked = tracker->consumption() - baseline;
        EXPECT_GT(tracked, 0);
        EXPECT_LT(tracked, static_cast<int64_t>(kGroups * 1024));
    }
    tdigest_tracking_test::assert_tracker_clean(tracker, baseline);

    // 2. Few large groups track hundreds of KiB of digest buffers.
    {
        auto g1 = TrackedTDigest::create_unique(10000.0F);
        auto g2 = TrackedTDigest::create_unique(10000.0F);
        for (int i = 0; i < 20000; ++i) {
            g1->add(static_cast<float>(i));
            g2->add(static_cast<float>(i * 2));
        }
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_GT(tracker->consumption() - baseline, 256 * 1024);
    }
    tdigest_tracking_test::assert_tracker_clean(tracker, baseline);
}

TEST_F(TrackedTDigestTest, TwoPhaseMergeTracksTemporaryVectorAndReleasesCleanly) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "TrackedTDigestTest_TwoPhaseMerge");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const int64_t baseline = tracker->consumption();

    {
        std::vector<std::unique_ptr<TrackedTDigest>> partials;
        for (int p = 0; p < 4; ++p) {
            auto d = TrackedTDigest::create_unique(2048.0F);
            for (int i = 0; i < 2048; ++i) {
                d->add(static_cast<float>(p * 2048 + i));
            }
            d->compress();
            partials.push_back(std::move(d));
        }
        auto merged = TrackedTDigest::create_unique(2048.0F);
        std::vector<const TrackedTDigest*> ptrs;
        for (const auto& p : partials) {
            ptrs.push_back(p.get());
        }
        merged->add(ptrs);
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_GT(tracker->consumption() - baseline,
                  static_cast<int64_t>(tdigest_tracking_test::vector_capacity_bytes(*merged)));
        EXPECT_NEAR(merged->quantile(0.5F), 4095.5F, 16.0F);
    }
    tdigest_tracking_test::assert_tracker_clean(tracker, baseline);
}

TEST_F(TrackedTDigestTest, DirectLimitFailureOnAddAndUnserializeCleansUp) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::QUERY, "TrackedTDigestTest_OOM_AddUnserialize", 1024 * 1024);
    tracker->set_enable_check_limit(true);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    ++enable_thread_catch_bad_alloc;
    Defer restore_catch {[] { --enable_thread_catch_bad_alloc; }};

    // 1. add() hits direct limit on unprocessed vector growth.
    tracker->set_limit(4 * 1024);
    {
        TrackedTDigest digest(10000.0F);
        tdigest_tracking_test::expect_mem_alloc_failed([&]() {
            for (int i = 0; i < 4096; ++i) {
                digest.add(static_cast<float>(i));
            }
        });
    }
    tdigest_tracking_test::assert_tracker_clean(tracker, 0);

    // 2. unserialize() hits direct limit on buffer resize.
    const auto large_payload = tdigest_tracking_test::build_large_compressed_payload();
    tracker->set_limit(1024);
    {
        TrackedTDigest digest(2048.0F);
        tdigest_tracking_test::expect_mem_alloc_failed(
                [&]() { digest.unserialize(large_payload.data()); });
    }
    tdigest_tracking_test::assert_tracker_clean(tracker, 0);
}

TEST_F(TrackedTDigestTest, DirectLimitFailureOnMergeAndLazyQuantileCleansUp) {
    SCOPED_INIT_THREAD_CONTEXT();
    auto tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::QUERY, "TrackedTDigestTest_OOM_MergeQuantile", 1024 * 1024);
    tracker->set_enable_check_limit(true);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    ++enable_thread_catch_bad_alloc;
    Defer restore_catch {[] { --enable_thread_catch_bad_alloc; }};

    // 1. merge() hits direct limit during _merge_processed / _merge_unprocessed.
    const auto large_payload = tdigest_tracking_test::build_large_compressed_payload();
    {
        tracker->set_limit(1024 * 1024);
        TrackedTDigest src(2048.0F);
        src.unserialize(large_payload.data());
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        tracker->set_limit(tracker->consumption() + 1024);
        TrackedTDigest dst(2048.0F);
        tdigest_tracking_test::expect_mem_alloc_failed([&]() { dst.merge(&src); });
    }
    tdigest_tracking_test::assert_tracker_clean(tracker, 0);

    // 2. Lazy _process() triggered by quantile() hits direct limit and destroys cleanly.
    {
        tracker->set_limit(1024 * 1024);
        TrackedTDigest digest(2048.0F);
        for (int i = 0; i < 2048; ++i) {
            digest.add(static_cast<float>(i));
        }
        ASSERT_TRUE(digest.have_unprocessed());
        ASSERT_TRUE(digest.processed().empty());
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        tracker->set_limit(tracker->consumption() + 512);
        tdigest_tracking_test::expect_mem_alloc_failed(
                [&]() { static_cast<void>(digest.quantile(0.5F)); });
    }
    tdigest_tracking_test::assert_tracker_clean(tracker, 0);
}

} // namespace doris
