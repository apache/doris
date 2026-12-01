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

package org.apache.doris.nereids.trees.expressions.functions.agg;

import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.BoundFunction;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

class LinearHistogramTypeTest {
    @Test
    void testPreserveEachNumericType() {
        Expression value = SlotReference.of("v", DoubleType.INSTANCE);
        Expression width = new DecimalV3Literal(new BigDecimal("0.1"));
        Expression offset = new DecimalV3Literal(new BigDecimal("0.05"));
        assertTypes(new LinearHistogram(value, width, offset));
        assertTypes(new LinearHistogram(value, new Cast(width, DoubleType.INSTANCE), new IntegerLiteral(0)));
        assertTypes(new LinearHistogram(value, SlotReference.of("w", DecimalV3Type.createDecimalV3Type(9, 1)),
                SlotReference.of("o", IntegerType.INSTANCE)));
        assertTypes(new LinearHistogram(value, new IntegerLiteral(1)));
        assertTypes(new LinearHistogram(SlotReference.of("d", DecimalV2Type.CATALOG_DEFAULT),
                SlotReference.of("w", DecimalV2Type.CATALOG_DEFAULT)));
    }

    @Test
    void testPreserveExpressionResultType() {
        Expression value = SlotReference.of("v", DecimalV3Type.createDecimalV3Type(18, 2));
        Expression width = TypeCoercionUtils.processBinaryArithmetic(new Add(
                new DecimalV3Literal(new BigDecimal("0.1")), new DecimalV3Literal(new BigDecimal("0.0"))));
        assertTypes(new LinearHistogram(value, width));
    }

    @Test
    void testPreserveStateAndCombineParameterTypes() {
        LinearHistogram nested = new LinearHistogram(
                SlotReference.of("d", DecimalV3Type.createDecimalV3Type(18, 2)),
                SlotReference.of("w", DecimalV3Type.createDecimalV3Type(9, 1)),
                SlotReference.of("o", DecimalV3Type.createDecimalV3Type(9, 2)));
        assertStateTypes(StateCombinator.create(nested));
        assertStateTypes(new CombineCombinator(nested.children(), nested));
    }

    @Test
    void testUntypedNullHasNumericCarrier() {
        LinearHistogram bound = (LinearHistogram) TypeCoercionUtils.processBoundFunction(
                new LinearHistogram(NullLiteral.INSTANCE, NullLiteral.INSTANCE));
        Assertions.assertEquals(IntegerType.INSTANCE, bound.getArgument(0).getDataType());
        Assertions.assertEquals(IntegerType.INSTANCE, bound.getArgument(1).getDataType());
    }

    @Test
    void testRejectUnsupportedTypes() {
        Expression array = SlotReference.of("a", ArrayType.of(IntegerType.INSTANCE));
        LinearHistogram function = new LinearHistogram(array, new IntegerLiteral(1));
        Assertions.assertThrows(AnalysisException.class, function::checkLegalityBeforeTypeCoercion);
        Assertions.assertThrows(AnalysisException.class, () -> TypeCoercionUtils.processBoundFunction(
                new LinearHistogram(new IntegerLiteral(1), array)));
    }

    @Test
    void testKeepLegacyDoubleConversionForStringWidth() {
        Expression offset = new DecimalV3Literal(new BigDecimal("0.05"));
        LinearHistogram bound = (LinearHistogram) TypeCoercionUtils.processBoundFunction(
                new LinearHistogram(new IntegerLiteral(1), new VarcharLiteral("0.1"), offset));
        Assertions.assertEquals(DoubleType.INSTANCE, bound.getArgument(1).getDataType());
        Assertions.assertEquals(offset.getDataType(), bound.getArgument(2).getDataType());
    }

    @Test
    void testRejectOldExecutionVersion() {
        int saved = Config.be_exec_version;
        try {
            Config.be_exec_version = Config.TYPED_LINEAR_HISTOGRAM_MIN_BE_EXEC_VERSION - 1;
            LinearHistogram function = new LinearHistogram(new IntegerLiteral(1), new IntegerLiteral(1));
            Assertions.assertThrows(AnalysisException.class, function::checkLegalityBeforeTypeCoercion);
        } finally {
            Config.be_exec_version = saved;
        }
    }

    private void assertStateTypes(BoundFunction original) {
        assertTypes(original);
        BoundFunction bound = (BoundFunction) TypeCoercionUtils.processBoundFunction(original);
        AggStateType stateType = (AggStateType) bound.getDataType();
        for (int index = 0; index < original.arity(); index++) {
            Assertions.assertEquals(original.getArgument(index).getDataType(), stateType.getSubTypes().get(index));
        }
    }

    private void assertTypes(BoundFunction original) {
        Expression bound = TypeCoercionUtils.processBoundFunction(original);
        for (int index = 0; index < original.arity(); index++) {
            Assertions.assertEquals(original.getArgument(index).getDataType(),
                    ((BoundFunction) bound).getArgument(index).getDataType());
            Assertions.assertEquals(original.getArgument(index).getDataType(),
                    ((BoundFunction) bound).getSignature().getArgType(index));
        }
    }
}
