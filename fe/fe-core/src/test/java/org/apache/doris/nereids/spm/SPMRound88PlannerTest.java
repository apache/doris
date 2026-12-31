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

package org.apache.doris.nereids.spm;

import org.junit.jupiter.api.Test;

/** A wrapper cannot make a fixed NULL or compound literal replaceable. */
public class SPMRound88PlannerTest {

    @Test
    public void testEveryTypePreservingArrayWrapperKeepsNullFixed() {
        // {function name, its array argument list}
        String[][] cases = {
                {"array_sort", "array(NULL)"},
                {"array_distinct", "array(NULL)"},
                {"array_reverse_sort", "array(NULL)"},
                {"reverse", "array(NULL)"},
                {"array_slice", "array(NULL), 1, 2"},
                {"array_union", "array(NULL), array(NULL)"},
                {"array_intersect", "array(NULL), array(NULL)"},
                {"array_except", "array(NULL), array(NULL)"},
                {"array_compact", "array(NULL)"},
                {"array_shuffle", "array(NULL)"},
                {"array_popback", "array(NULL)"},
                {"array_pushback", "array(NULL), NULL"},
                {"trim_array", "array(NULL), 1"},
        };
        for (String[] testCase : cases) {
            String sql = "SELECT k, k > 0 OR element_at(" + testCase[0] + "(" + testCase[1]
                    + "), 1) AS c FROM t";
            SPMFixedLiteralAssertions.assertFixedNull(sql);
        }
    }

    @Test
    public void testBracketContainerUnderAWrapperIsFixed() {
        SPMFixedLiteralAssertions.assertFixedNull(
                "SELECT k, k > 0 OR element_at(array_reverse_sort([NULL]), 1) AS c FROM t");
    }

    @Test
    public void testTypePreservingMapWrapperKeepsMapFixed() {
        SPMFixedLiteralAssertions.assertFixedNull("SELECT k, k > 0 OR element_at(map_filter({'a': NULL},"
                + " (m_k, m_v) -> TRUE), 'a') AS c FROM t");
    }

    @Test
    public void testUnrelatedArrayCallsKeepNullFixed() {
        SPMFixedLiteralAssertions.assertFixedNull("SELECT k, k > 0 OR size(array(NULL)) > 1 AS c FROM t");
    }
}
