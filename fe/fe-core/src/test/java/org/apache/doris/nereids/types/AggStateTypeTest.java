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
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.combinator.CombineCombinator;
import org.apache.doris.nereids.trees.expressions.functions.combinator.StateCombinator;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

class AggStateTypeTest {
    private static StructType structOf(DataType fieldType, int fieldCount) {
        List<StructField> fields = new ArrayList<>(fieldCount);
        for (int i = 0; i < fieldCount; i++) {
            fields.add(new StructField("f" + i, fieldType, true, ""));
        }
        return new StructType(fields);
    }

    private static AggStateType nestedAnyValueState(int wrappers) {
        AggStateType state = AggStateType.fromAggregateFunction(new Count());
        for (int i = 0; i < wrappers; i++) {
            state = AggStateType.fromAggregateFunction(new AnyValue(new SlotReference("s", state)));
        }
        return state;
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
        SlotReference input = new SlotReference("s", structOf(IntegerType.INSTANCE, 8190));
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
    void testExpandedStateOccurrencesThroughContainers() {
        MemoTestUtils.createConnectContext();
        // ANY_VALUE over COUNT has three state occurrences. Sharing it across 33 fields gives 99.
        StructType states = structOf(nestedAnyValueState(1), 33);
        StructType payload = new StructType(List.of(
                new StructField("states", MapType.of(IntegerType.INSTANCE, ArrayType.of(states)), true, ""),
                new StructField("file", FileType.INSTANCE, true, "")));
        Count count = new Count(new SlotReference("p", payload));
        AggStateType atLimit = (AggStateType) StateCombinator.create(count).getDataType();
        Assertions.assertEquals(List.of(payload), atLimit.getSubTypes());
        Assertions.assertEquals(BigIntType.INSTANCE, atLimit.getResultType());
        Assertions.assertEquals(atLimit,
                AggStateType.declaration("count", List.of(payload), List.of(count.child(0).nullable()), false)
                        .resolveDeclaration());

        // COUNT adds the 100th state. One more COUNT must fail.
        Count overLimit = new Count(new SlotReference("s", atLimit));
        String expected = "AGG_STATE signature for count exceeds the limit of 100 AGG_STATE occurrences";
        Assertions.assertEquals(expected, Assertions.assertThrows(AnalysisException.class,
                () -> StateCombinator.create(overLimit).getDataType()).getMessage());
        Assertions.assertEquals(expected, Assertions.assertThrows(AnalysisException.class,
                () -> new CombineCombinator(overLimit.children(), overLimit).getDataType()).getMessage());
        Assertions.assertThrows(AnalysisException.class,
                () -> AggStateType.declaration("count", List.of(atLimit), List.of(true), false));
    }

    @Test
    void testStoredSignatureCountsOnlySerializedStates() {
        MemoTestUtils.createConnectContext();
        // The argument has 63 states. The legacy signature contains 64, the explicit one 127.
        AggStateType nested = nestedAnyValueState(5);
        Type argument = nested.toCatalogDataType();
        org.apache.doris.catalog.AggStateType legacy = new org.apache.doris.catalog.AggStateType(
                "any_value", true, List.of(argument), List.of(true));
        AggStateType loaded = (AggStateType) DataType.fromCatalogType(legacy);
        Assertions.assertEquals(nested, loaded.getResultType());
        Assertions.assertEquals(legacy, loaded.toCatalogDataType());

        org.apache.doris.catalog.AggStateType explicit = new org.apache.doris.catalog.AggStateType(
                "any_value", true, List.of(argument), List.of(true), argument);
        Assertions.assertThrows(AnalysisException.class, () -> DataType.fromCatalogType(explicit));
    }

    @Test
    void testCopyLegacyStateWithWideStructResult() {
        MemoTestUtils.createConnectContext();
        Type argument = structOf(IntegerType.INSTANCE, 4095).toCatalogDataType();
        org.apache.doris.catalog.AggStateType source = new org.apache.doris.catalog.AggStateType(
                "any_value", true, List.of(argument), List.of(true));
        ColumnDefinition copy = new ColumnDefinition("s", DataType.fromCatalogType(source), true);
        copy.copyAggStateType(source);
        org.apache.doris.catalog.AggStateType copied = (org.apache.doris.catalog.AggStateType)
                copy.getType().toCatalogDataType();
        Assertions.assertNull(source.getResultType());
        Assertions.assertEquals(List.of(argument), copied.getSubTypes());
        Assertions.assertEquals(argument, copied.getResultType());
    }
}
