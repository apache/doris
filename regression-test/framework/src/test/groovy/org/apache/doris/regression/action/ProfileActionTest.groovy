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

import static org.junit.jupiter.api.Assertions.assertEquals
import static org.junit.jupiter.api.Assertions.assertThrows
import static org.junit.jupiter.api.Assertions.assertTrue

class ProfileActionTest {
    private static final String COUNTER = "RowsInvertedIndexFiltered"
    private static final String COLLECTING = "Profile Completion State: COLLECTING"
    private static final String COMPLETE = "Profile Completion State: COMPLETE\n - RowsInvertedIndexFiltered: 0"

    private static class ProfileStub extends ProfileAction {
        int listReads = 0
        int detailReads = 0

        ProfileStub() {
            super(null)
        }

        @Override
        List getProfileList() {
            return [["Sql Statement": "/* marker */ SELECT 1", "Profile ID": "query-id",
                     "Profile Completion State": ++listReads == 1 ? "COLLECTING" : "COMPLETE"]]
        }

        @Override
        String getProfile(String profileId) {
            assertEquals("query-id", profileId)
            ++detailReads
            return listReads == 0 && detailReads == 1 ? COLLECTING : COMPLETE
        }
    }

    @Test
    void refreshesSqlProfileWhenTheNextPollFallsPastTheDeadline() {
        def action = new ProfileStub()
        // An interval longer than the budget forces the first wait across the deadline.
        assertEquals(COMPLETE, action.getProfileBySql("marker", [COUNTER], 50L, 100L))
        assertEquals(2, action.listReads)
        assertEquals(1, action.detailReads)
    }

    @Test
    void refreshesProfileByIdAtTheDeadline() {
        def action = new ProfileStub()
        assertEquals(COMPLETE, action.getProfile("query-id", [COUNTER], 50L, 100L))
        assertEquals(2, action.detailReads)
    }

    @Test
    void finalReadStillRequiresCompletionAndAllCounters() {
        def action = new ProfileAction(null)
        for (String last : ["${COLLECTING}\n - ${COUNTER}: 0", "Profile Completion State: COMPLETE"]) {
            int reads = 0
            def error = assertThrows(IllegalStateException) {
                action.waitProfile({ ++reads == 1 ? COLLECTING : last }, [COUNTER], "query", 50L, 100L)
            }
            assertEquals(2, reads)
            assertTrue(error.message.contains(COUNTER))
            assertTrue(error.message.endsWith(last))
        }
    }
}
