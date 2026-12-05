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

package org.apache.doris.mtmv.ivm;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class IvmFailureReasonTest {

    @Test
    public void testRequiresCompleteRefresh() {
        Assertions.assertTrue(IvmFailureReason.CHANGELOG_BROKEN.requiresCompleteRefresh());
        // An unusable stream can only be recreated by the COMPLETE path's reconcile step; a
        // PARTITIONS fallback would read the same stream and fail again.
        Assertions.assertTrue(IvmFailureReason.STREAM_UNSUPPORTED.requiresCompleteRefresh());
        Assertions.assertTrue(IvmFailureReason.NEGATIVE_AGGREGATE_COUNT.requiresCompleteRefresh());
        Assertions.assertTrue(IvmFailureReason.PLAN_SIGNATURE_MISMATCH.requiresCompleteRefresh());
        // Row-level agg delete fallbacks can be repaired by PARTITIONS refresh on affected PCT
        // partitions without rebuilding unchanged MV partitions.
        Assertions.assertFalse(IvmFailureReason.MIN_MAX_BOUNDARY_HIT.requiresCompleteRefresh());
        Assertions.assertFalse(IvmFailureReason.BITMAP_AGG_DELETE.requiresCompleteRefresh());
        Assertions.assertTrue(IvmFailureReason.MIN_MAX_BOUNDARY_HIT.allowsPartialPartitionFallback());
        Assertions.assertTrue(IvmFailureReason.BITMAP_AGG_DELETE.allowsPartialPartitionFallback());
        Assertions.assertTrue(IvmFailureReason.allowsPartialPartitionFallback(
                IvmFailureReason.MIN_MAX_BOUNDARY_HIT.name()));
        Assertions.assertFalse(IvmFailureReason.CHANGELOG_BROKEN.allowsPartialPartitionFallback());
        Assertions.assertFalse(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED.allowsPartialPartitionFallback());
        Assertions.assertFalse(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED.requiresCompleteRefresh());
    }
}
