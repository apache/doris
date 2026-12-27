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

#include "exec/operator/adaptive_bucket_policy.h"

#include <gtest/gtest.h>

namespace doris {

TEST(IntegerRunSamplingTest, SkipsOnlyEligibleBlocksAndProbesPeriodically) {
    using Action = IntegerRunSamplingPolicy::Action;
    IntegerRunSamplingPolicy policy;
    for (size_t i = 1; i <= 51; ++i) {
        EXPECT_EQ(Action::IGNORE, policy.next(256));
        const auto action = policy.next(257);
        if (i <= 3 || i == 19 || i == 35 || i == 51) {
            EXPECT_EQ(i <= 3 ? Action::SAMPLE : Action::RETRY, action);
            policy.observe(false);
        } else {
            EXPECT_EQ(Action::SKIP, action);
        }
    }
}

TEST(IntegerRunSamplingTest, HitClearsMissStreakAndRestoresSampling) {
    using Action = IntegerRunSamplingPolicy::Action;
    IntegerRunSamplingPolicy policy;
    for (int i = 0; i < 6; ++i) {
        EXPECT_EQ(Action::SAMPLE, policy.next(65535));
        policy.observe(i == 2);
    }
    for (int i = 0; i < 15; ++i) {
        EXPECT_EQ(Action::SKIP, policy.next(4096));
    }
    EXPECT_EQ(Action::RETRY, policy.next(4096));
    policy.observe(true);
    for (int i = 0; i < 3; ++i) {
        EXPECT_EQ(Action::SAMPLE, policy.next(4096));
        policy.observe(false);
    }
    EXPECT_EQ(Action::SKIP, policy.next(4096));
    IntegerRunSamplingPolicy other;
    EXPECT_EQ(Action::SAMPLE, other.next(4096));
}

TEST(AdaptiveBucketPolicyTest, DisabledAndSmallSamplesStayLocal) {
    AdaptiveBucketPolicy disabled;
    disabled.observe(20000, 20000);
    EXPECT_FALSE(disabled.deferring());
    AdaptiveBucketPolicy enabled;
    enabled.start_sampling();
    enabled.observe(16383, 16383);
    EXPECT_FALSE(enabled.deferring());
    enabled.observe(1, 16384);
    EXPECT_TRUE(enabled.deferring());
}

TEST(AdaptiveBucketPolicyTest, ThresholdUsesAllRowsThroughLastBlock) {
    AdaptiveBucketPolicy high;
    AdaptiveBucketPolicy low;
    high.start_sampling();
    low.start_sampling();
    high.observe(16000, 15500);
    low.observe(16000, 15500);
    high.observe(4000, 18000);
    low.observe(4000, 17999);
    EXPECT_TRUE(high.deferring());
    EXPECT_FALSE(low.deferring());
    high.observe(200000, 18000);
    low.observe(200000, 217999);
    EXPECT_TRUE(high.deferring());
    EXPECT_FALSE(low.deferring());
}

TEST(AdaptiveBucketPolicyTest, SkewFallbackIsStickyAndIgnoresShortTails) {
    AdaptiveBucketPolicy policy;
    policy.start_sampling();
    policy.observe(16384, 16384);
    ASSERT_TRUE(policy.deferring());
    EXPECT_FALSE(policy.resume_if_skewed(255, 255));
    EXPECT_FALSE(policy.resume_if_skewed(256, 63));
    EXPECT_TRUE(policy.resume_if_skewed(256, 64));
    EXPECT_FALSE(policy.deferring());
    policy.observe(20000, 20000);
    EXPECT_FALSE(policy.deferring());
    EXPECT_FALSE(policy.resume_if_skewed(256, 256));
}

TEST(AdaptiveBucketPolicyTest, IndependentLimitsAndMemoryGuard) {
    BucketFreezePolicy a;
    BucketFreezePolicy b;
    EXPECT_FALSE(a.should_freeze(63, 64, false));
    EXPECT_TRUE(a.should_freeze(64, 64, false));
    a.freeze();
    EXPECT_FALSE(a.should_freeze(64, 64, false));
    EXPECT_FALSE(b.frozen());
    EXPECT_FALSE(b.observe_probes(1000, 0, 256));
    EXPECT_TRUE(b.should_freeze(3, 64, true));
    EXPECT_FALSE(a.bypass());
}

TEST(AdaptiveBucketPolicyTest, ProbeThresholdAndStickyBypass) {
    BucketFreezePolicy a;
    a.freeze();
    EXPECT_FALSE(a.observe_probes(255, 64, 256));
    EXPECT_FALSE(a.observe_probes(1, 0, 256));
    EXPECT_TRUE(a.observe_probes(1, 0, 256));
    EXPECT_TRUE(a.bypass());
    EXPECT_FALSE(a.observe_probes(1000, 1000, 256));
    EXPECT_TRUE(a.bypass());
    BucketFreezePolicy b;
    b.freeze();
    EXPECT_FALSE(b.observe_probes(1023, 0, 64));
    EXPECT_TRUE(b.observe_probes(1, 0, 64));
}

} // namespace doris
