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

import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.placeholder.PlaceholderSnapshot;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.spm.placeholder.TestSPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;

import org.junit.jupiter.api.Assertions;

import java.util.HashMap;
import java.util.Map;

/** Structural matching controls for a fixed literal surrounded by replaceable scalars. */
final class SPMFixedLiteralAssertions {
    private SPMFixedLiteralAssertions() {
    }

    static void assertFixedNull(String sql) {
        // Change one operand at a time. A single fixed argument could otherwise mask a second,
        // incorrectly parameterized one in the same expression.
        int index = sql.indexOf("NULL");
        Assertions.assertTrue(index >= 0, sql);
        while (index >= 0) {
            assertFixed(sql, sql.substring(0, index) + "TRUE" + sql.substring(index + 4));
            index = sql.indexOf("NULL", index + 4);
        }
    }

    static void assertFixed(String sql, String changed) {
        NereidsParser parser = new NereidsParser();
        LogicalPlan original = parser.parseSingle(sql);
        TestSPMPlaceholderBuilder builder = new TestSPMPlaceholderBuilder();
        builder.startNewTree(original);
        LogicalPlan bind = SPMPlanTreeSupport.transform(original, builder);
        for (PlaceholderSnapshot snapshot : builder.getPlaceholderExprs()) {
            Expression value = snapshot.originalExpr();
            SpmConstVar marker = (SpmConstVar) snapshot.placeholderExpr();
            Assertions.assertFalse(value.getDataType().isComplexType(), sql);
            if (value.isNullLiteral()) {
                Assertions.assertFalse(marker.isNullReplaceable(), sql);
            }
            Assertions.assertSame(value, marker.getValue(), sql);
            Assertions.assertEquals(value.getDataType(), marker.getDataType(), sql);
        }

        String control = sql.replace("k > 0", "k > 9").replace("k = 0", "k = 9");
        Map<Long, Expression> extracted = new HashMap<>();
        Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parser.parseSingle(control), extracted), control);
        Assertions.assertEquals(SPMPlanTreeSupport.collectPlaceholderIds(bind), extracted.keySet(), sql);
        if (!control.equals(sql)) {
            Assertions.assertTrue(extracted.values().stream().anyMatch(value -> value.toSql().equals("9")), control);
        }
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind, parser.parseSingle(changed), new HashMap<>()), changed);
    }
}
