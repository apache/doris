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

package org.apache.doris.nereids.types;

import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AnyValue;
import org.apache.doris.nereids.trees.expressions.functions.agg.ArrayAgg;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

class AggStateTypeTest {
    private static AggStateType countState(int arguments) {
        return new AggStateType("count", Collections.nCopies(arguments, IntegerType.INSTANCE),
                Collections.nCopies(arguments, false), false, BigIntType.INSTANCE);
    }

    @Test
    void testShallowNestedStateCanBeFinalized() {
        ConnectContext context = MemoTestUtils.createConnectContext();
        context.getSessionVariable().enableAggState = true;
        PlanChecker checker = PlanChecker.from(context)
                .analyze("select sum_finalize(any_value_merge(any_value_state(sum_state(cast(1 as int)))))");
        Assertions.assertEquals(BigIntType.INSTANCE, checker.getPlan().getOutput().get(0).getDataType());
    }

    @Test
    void testGroupConcatChecksSignatureAfterInputCast() {
        ConnectContext context = MemoTestUtils.createConnectContext();
        context.getSessionVariable().enableAggState = true;
        // Counting the raw STRUCT, its fields, the state root and the result would exceed the limit by one.
        List<StructField> fields = new ArrayList<>();
        for (int i = 0; i < AggStateType.MAX_SIGNATURE_NODES - 2; i++) {
            fields.add(new StructField("f" + i, IntegerType.INSTANCE, true, ""));
        }
        SlotReference input = new SlotReference("s", new StructType(fields));
        for (String name : List.of("group_concat_state", "group_concat_combine")) {
            Expression producer = ExpressionAnalyzer.analyzeFunction(null, null,
                    new UnboundFunction(name, List.of(input)));
            Assertions.assertInstanceOf(Cast.class, producer.child(0));
            Assertions.assertEquals(VarcharType.SYSTEM_DEFAULT, producer.child(0).getDataType());
            AggStateType state = (AggStateType) producer.getDataType();
            Assertions.assertEquals(List.of(VarcharType.SYSTEM_DEFAULT), state.getSubTypes());
            Assertions.assertEquals(VarcharType.SYSTEM_DEFAULT, state.getResultType());
        }
    }

    @Test
    void testNestedProducerCountsTheInputAndResultSeparately() {
        MemoTestUtils.createConnectContext();
        // COUNT has one state node, one node per argument and one result node.
        AggStateType inner = countState(AggStateType.MAX_SIGNATURE_NODES / 2 - 3);
        SlotReference input = new SlotReference("s", inner);
        ArrayType array = ArrayType.of(inner);
        // ARRAY_AGG(s) uses 1 + size(s) + (1 + size(s)) nodes, exactly the limit.
        AggStateType atLimit = (AggStateType) StateCombinator.create(new ArrayAgg(input)).getDataType();
        Assertions.assertEquals(List.of(inner), atLimit.getSubTypes());
        Assertions.assertEquals(array, atLimit.getResultType());

        // ANY_VALUE(array) has the extra ARRAY node on its input as well.
        AnyValue anyValue = new AnyValue(new SlotReference("a", array));
        String expected = "AGG_STATE signature for any_value exceeds the limit of "
                + AggStateType.MAX_SIGNATURE_NODES + " type nodes";
        Assertions.assertEquals(expected, Assertions.assertThrows(AnalysisException.class,
                () -> StateCombinator.create(anyValue).getDataType()).getMessage());
        Assertions.assertEquals(expected, Assertions.assertThrows(AnalysisException.class,
                () -> new CombineCombinator(anyValue.children(), anyValue).getDataType()).getMessage());
    }

    @Test
    void testResolvedDeclarationCountsMapAndStructFields() {
        MemoTestUtils.createConnectContext();
        // State root, struct, map, map key, array and COUNT result add six nodes to the inner state.
        AggStateType inner = countState(AggStateType.MAX_SIGNATURE_NODES - 8);
        StructField field = new StructField("m", MapType.of(IntegerType.INSTANCE, ArrayType.of(inner)), true, "");
        StructType atLimit = new StructType(List.of(field));
        Assertions.assertEquals(BigIntType.INSTANCE,
                AggStateType.declaration("count", List.of(atLimit), List.of(true), false)
                        .resolveDeclaration().getResultType());
        StructType overLimit = new StructType(List.of(field, new StructField("i", IntegerType.INSTANCE, true, "")));
        AggStateType declaration = AggStateType.declaration("count", List.of(overLimit), List.of(true), false);
        Assertions.assertThrows(AnalysisException.class, declaration::resolveDeclaration);
    }

    @Test
    void testStoredSignatureNodeLimit() {
        AggStateType atLimit = countState(AggStateType.MAX_SIGNATURE_NODES - 2);
        Assertions.assertEquals(atLimit, DataType.fromCatalogType(atLimit.toCatalogDataType()));

        int arity = AggStateType.MAX_SIGNATURE_NODES - 1;
        org.apache.doris.catalog.AggStateType stored = new org.apache.doris.catalog.AggStateType("count", false,
                Collections.nCopies(arity, Type.INT), Collections.nCopies(arity, false), Type.BIGINT);
        Assertions.assertThrows(AnalysisException.class, () -> DataType.fromCatalogType(stored));

        int limit = AggStateType.MAX_SIGNATURE_NODES;
        Assertions.assertThrows(AnalysisException.class, () -> AggStateType.declaration("count",
                Collections.nCopies(limit, IntegerType.INSTANCE), Collections.nCopies(limit, false), false));
    }
}
