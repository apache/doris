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

package org.apache.doris.nereids;

import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class CTEContextTest {
    @Test
    public void testCaseFoldedNameLookupAndBoundIdLookup() {
        int originalMode = GlobalVariable.lowerCaseTableNames;
        try (AutoCloseConnectContext ignored = new AutoCloseConnectContext(new ConnectContext())) {
            for (int mode : ImmutableList.of(0, 1, 2)) {
                GlobalVariable.lowerCaseTableNames = mode;
                CTEContext first = context(1, "c", 1, new CTEContext());
                CTEContext second = context(2, "C", 2, first);
                Assertions.assertSame(mode == 0 ? first : second, second.findCTEContext("c").get());
                Assertions.assertSame(second, second.findCTEContext("C").get());
                Assertions.assertSame(first, second.findCTEContext(new CTEId(1)).get());
                Assertions.assertSame(second, second.findCTEContext(new CTEId(2)).get());
                Assertions.assertSame(first.getAnalyzedCTEPlan("c").get(),
                        second.getAnalyzedCTEPlan(new CTEId(1)).get());
                Assertions.assertFalse(first.findCTEContext(new CTEId(2)).isPresent());
                Assertions.assertFalse(second.findCTEContext(new CTEId(99)).isPresent());
            }
        } finally {
            GlobalVariable.lowerCaseTableNames = originalMode;
        }
    }

    @Test
    public void testIdIndexSeesBindingUpdatesAndNearestScope() {
        CTEContext outer = context(10, "source", 1, new CTEContext());
        CTEContext inner = context(11, "source", 2, outer);
        Assertions.assertSame(outer, inner.findCTEContext(new CTEId(10)).get());
        LogicalPlan replacement = context(12, "replacement", 3, new CTEContext())
                .getAnalyzedCTEPlan("replacement").get();
        outer.setAnalyzedPlan(replacement);
        Assertions.assertSame(replacement, inner.getAnalyzedCTEPlan(new CTEId(10)).get());
        Assertions.assertSame(inner, inner.findCTEContext("source").get());
        CTEContext anchored = context(10, "source", 4, outer);
        Assertions.assertSame(anchored, anchored.findCTEContext(new CTEId(10)).get());
        Assertions.assertNotSame(replacement, anchored.getAnalyzedCTEPlan(new CTEId(10)).get());
    }

    @Test
    public void testRecursiveBindingAndUnknownId() {
        CTEId id = new CTEId(20);
        CTEContext recursive = new CTEContext(id, "recursive_source", ImmutableList.of());
        Assertions.assertSame(recursive, recursive.findCTEContext(id).get());
        Assertions.assertFalse(recursive.getAnalyzedCTEPlan(id).isPresent());
        Assertions.assertFalse(recursive.findCTEContext(new CTEId(21)).isPresent());
        LogicalPlan analyzed = context(22, "recursive_source", 1, new CTEContext())
                .getAnalyzedCTEPlan("recursive_source").get();
        recursive.setAnalyzedPlan(analyzed);
        Assertions.assertSame(analyzed, recursive.getAnalyzedCTEPlan(id).get());
    }

    private CTEContext context(int id, String name, int value, CTEContext previous) {
        LogicalSubQueryAlias<Plan> alias = new LogicalSubQueryAlias<>(name,
                new LogicalOneRowRelation(new RelationId(value),
                        ImmutableList.of(new Alias(new IntegerLiteral(value), "x"))));
        CTEContext context = new CTEContext(new CTEId(id), alias, previous);
        context.setAnalyzedPlan(alias);
        return context;
    }
}
