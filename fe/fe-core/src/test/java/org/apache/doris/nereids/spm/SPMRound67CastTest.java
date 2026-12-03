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

import org.apache.doris.nereids.rules.expression.rules.SimplifyCastRule;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.types.TinyIntType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Same-type CAST simplification must preserve user-declared conversions during SPM
 * capture, not every implicit cast whose child contains a capture placeholder.
 */
public class SPMRound67CastTest {

    @Test
    public void testExplicitCastOverAPlaceholderSurvivesSimplification() {
        Expression marker = SpmConstVar.of(1L, new TinyIntLiteral((byte) 1));
        Cast explicit = new Cast(marker, TinyIntType.INSTANCE, true);
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertSame(explicit, SimplifyCastRule.simplifyCast(explicit),
                    "the caller may substitute a wider literal");
        }
    }

    @Test
    public void testExplicitCastOverDerivedSlotSurvivesCapture() {
        Cast explicit = new Cast(new SlotReference("kk", TinyIntType.INSTANCE), TinyIntType.INSTANCE, true);
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertSame(explicit, SimplifyCastRule.simplifyCast(explicit));
        }
    }

    @Test
    public void testImplicitSameTypeCastOverPlaceholderIsEliminatedDuringCapture() {
        Expression marker = SpmConstVar.of(1L, new TinyIntLiteral((byte) 1));
        Cast implicit = new Cast(marker, TinyIntType.INSTANCE);
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            Assertions.assertSame(marker, SimplifyCastRule.simplifyCast(implicit));
        }
    }

    @Test
    public void testComparisonSourceMarkerSurvivesSameTypeSimplification() {
        StringLiteral source = new StringLiteral("02");
        Cast comparison = new Cast(new TinyIntLiteral((byte) 2), TinyIntType.INSTANCE)
                .withSpmComparisonCoercion(source);
        Assertions.assertSame(comparison, SimplifyCastRule.simplifyCast(comparison));
        Assertions.assertSame(source, comparison.getSpmComparisonOperand());
    }

    /** Control: normal planning can still eliminate an explicit redundant cast. */
    @Test
    public void testOrdinaryRedundantCastIsStillEliminated() {
        Expression literal = new TinyIntLiteral((byte) 1);
        Cast plain = new Cast(literal, TinyIntType.INSTANCE, true);
        Assertions.assertSame(literal, SimplifyCastRule.simplifyCast(plain));
    }
}
