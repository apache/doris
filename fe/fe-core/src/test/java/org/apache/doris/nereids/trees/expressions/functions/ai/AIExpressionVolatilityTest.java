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

package org.apache.doris.nereids.trees.expressions.functions.ai;

import org.apache.doris.nereids.trees.expressions.functions.agg.AIAgg;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class AIExpressionVolatilityTest {
    @Test
    void aiFunctionHasVolatileIdentity() {
        AIFilter filter = new AIFilter(new StringLiteral("resource"), new StringLiteral("input"));
        Assertions.assertTrue(filter.isVolatile());
        Assertions.assertEquals(filter, filter.withChildren(filter.children()));
        AIFilter rewritten = filter.withChildren(List.of(filter.child(0), new StringLiteral("rewritten")));
        Assertions.assertSame(filter.getVolatileIdentity(), rewritten.getVolatileIdentity());
        Assertions.assertNotEquals(filter, rewritten);
        Assertions.assertNotEquals(filter, new AIFilter(new StringLiteral("resource"), new StringLiteral("input")));
        Assertions.assertEquals(filter.withIgnoreUniqueId(true),
                new AIFilter(new StringLiteral("resource"), new StringLiteral("input")).withIgnoreUniqueId(true));
    }

    @Test
    void aiAggHasVolatileIdentity() {
        AIAgg agg = new AIAgg(new StringLiteral("resource"), new StringLiteral("input"), new StringLiteral("task"));
        Assertions.assertTrue(agg.isVolatile());
        Assertions.assertEquals(agg, agg.withChildren(agg.children()));
        Assertions.assertEquals(agg, agg.withAlwaysNullable(agg.isAlwaysNullable()));
        AIAgg rewritten = agg.withDistinctAndChildren(false,
                List.of(agg.child(0), agg.child(1), new StringLiteral("rewritten")));
        Assertions.assertSame(agg.getVolatileIdentity(), rewritten.getVolatileIdentity());
        Assertions.assertNotEquals(agg, rewritten);
        Assertions.assertNotEquals(agg, agg.withAlwaysNullable(!agg.isAlwaysNullable()));
        Assertions.assertNotEquals(agg,
                new AIAgg(new StringLiteral("resource"), new StringLiteral("input"), new StringLiteral("task")));
        Assertions.assertEquals(agg.withIgnoreUniqueId(true),
                new AIAgg(new StringLiteral("resource"), new StringLiteral("input"), new StringLiteral("task"))
                        .withIgnoreUniqueId(true));
    }
}
