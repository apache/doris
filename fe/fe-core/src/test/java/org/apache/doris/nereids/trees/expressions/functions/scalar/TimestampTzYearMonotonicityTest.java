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

package org.apache.doris.nereids.trees.expressions.functions.scalar;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.DateAddSubMonotonic;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.TimestampTzLiteral;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

class TimestampTzYearMonotonicityTest {
    @Test
    void testTimestampTzYearsDoNotInferRanges() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            ExpressionRewriteContext rewriteContext = new ExpressionRewriteContext(CascadesContext.initTempContext());
            SlotReference date = new SlotReference("ts", TimeStampTzType.of(6));
            Literal lower = new TimestampTzLiteral(TimeStampTzType.of(6), "2024-02-28 12:00:00 +00:00");
            Literal upper = new TimestampTzLiteral(TimeStampTzType.of(6), "2024-02-28 20:00:00 +00:00");
            for (String zone : new String[] {"+08:00", "+00:00", "America/New_York"}) {
                context.getSessionVariable().setTimeZone(zone);
                for (DateAddSubMonotonic function : Arrays.asList(
                        new YearsAdd(date, new IntegerLiteral(1)), new YearsSub(date, new IntegerLiteral(1)))) {
                    // Even one UTC day can cross local midnight or a DST transition.
                    Assertions.assertFalse(function.isMonotonic(lower, upper));
                    Assertions.assertFalse(function.isMonotonic(lower, null));
                    Assertions.assertFalse(function.isMonotonic(null, upper));
                    Assertions.assertFalse(function.inferRange(lower, upper, rewriteContext).isPresent());
                    Assertions.assertFalse(function.inferRange(lower, null, rewriteContext).isPresent());
                    Assertions.assertFalse(function.inferRange(null, upper, rewriteContext).isPresent());
                }
            }
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }
}
