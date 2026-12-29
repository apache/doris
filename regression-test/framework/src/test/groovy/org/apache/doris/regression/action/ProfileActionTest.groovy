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

package org.apache.doris.regression.action

import org.junit.jupiter.api.Test

import static org.junit.jupiter.api.Assertions.*

class ProfileActionTest {
    @Test
    void sumScannerCountersWithoutCountingTheMergedProfileTwice() {
        String profile = """
            MergedProfile:
              - Rows: sum 1.024K (1024), avg 512, max 1024, min 0
            DetailProfile(query):
              - Rows: 0
              - Rows: 1.024K (1024)
              - LateReader: 2
              - LateReader: 3
              - Filtered: 0
            Appendix:
              - Rows: 7
        """
        assertEquals(1024L, ProfileAction.sumProfileCounter(profile, "Rows"))
        assertEquals(5L, ProfileAction.sumProfileCounter(profile, "LateReader"))
        assertEquals(0L, ProfileAction.sumProfileCounter(profile, "Filtered"))
        assertNull(ProfileAction.sumProfileCounter(profile, "Missing"))
    }

    @Test
    void useTheSumWhenOnlyMergedCountersAreAvailable() {
        String profile = "MergedProfile:\n - Rows: sum 5, avg 2, max 3, min 2"
        assertEquals(5L, ProfileAction.sumProfileCounter(profile, "Rows"))
    }
}
