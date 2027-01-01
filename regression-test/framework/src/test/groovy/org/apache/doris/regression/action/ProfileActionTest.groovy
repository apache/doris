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
    void parseProfileListOnlyOnSuccess() {
        assertEquals([], ProfileAction.parseProfileRows('{"code":0,"data":{"rows":[]}}'))
        assertEquals([[id:42]], ProfileAction.parseProfileRows('{"code":0,"data":{"rows":[{"id":42}]}}'))
        for (String body : ['{"code":0,"data":"private"}', '{"code":0,"data":{"rows":{}}}',
                            '{"data":{"rows":[]}}', '[]', 'private']) {
            def error = assertThrows(IllegalStateException) { ProfileAction.parseProfileRows(body) }
            assertFalse(error.message.contains("private"))
        }
    }

    @Test
    void reportFeErrorsWithoutEchoingProfileData() {
        for (String data : ['"private"', '{"rows":[]}']) {
            def error = assertThrows(IllegalStateException) {
                ProfileAction.parseProfileRows('{"code":401,"msg":"private","data":' + data + '}')
            }
            assertTrue(error.message.contains("401 (unauthorized)"))
            assertFalse(error.message.contains("private"))
        }
    }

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
