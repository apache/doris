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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.analyzer.Scope;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.analysis.ExpressionAnalyzer;
import org.apache.doris.nereids.trees.expressions.CaseWhen;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WhenClause;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Array;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ArrayMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateMap;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.functions.scalar.MapFromEntries;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ShortCircuitIf;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class RowLevelAssignmentsTest {
    private final RowLevelAssignments checked = new RowLevelAssignments(true, true);
    private final StructType target = pair("a", "b");
    private final StructType swapped = pair("B", "A");

    private static StructType pair(String first, String second) {
        return new StructType(List.of(new StructField(first, IntegerType.INSTANCE, true, ""),
                new StructField(second, IntegerType.INSTANCE, true, "")));
    }

    private static Expression bind(RowLevelAssignments policy, DataType source, DataType destination) {
        ConnectContext session = new ConnectContext();
        session.setThreadLocalInfo();
        try {
            SlotReference input = new SlotReference("item", source);
            ExpressionAnalyzer analyzer = new ExpressionAnalyzer(null, new Scope(List.of(input)),
                    CascadesContext.initTempContext(), true, true);
            return analyzer.analyze(policy.cast(new UnboundSlot("item"), destination));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    void reorderAfterBindingAndKeepNullStructDistinctFromNullFields() {
        Expression cast = bind(checked, swapped, target);
        Assertions.assertEquals(Cast.class, cast.getClass());
        Assertions.assertTrue(((Cast) cast).isStrict());
        ShortCircuitIf conditional = Assertions.assertInstanceOf(ShortCircuitIf.class, cast.child(0));
        Assertions.assertInstanceOf(NullLiteral.class, conditional.child(1));
        CreateNamedStruct row = Assertions.assertInstanceOf(CreateNamedStruct.class, conditional.child(2));
        for (int i = 0; i < 2; i++) {
            StringLiteral name = new StringLiteral(target.getFields().get(i).getName());
            Assertions.assertEquals(name, row.child(i * 2));
            ElementAt extract = Assertions.assertInstanceOf(ElementAt.class, row.child(i * 2 + 1));
            Assertions.assertEquals(name, extract.child(1));
        }
    }

    @Test
    void keepExistingOrderAndOtherConnectorsPositional() {
        Assertions.assertInstanceOf(SlotReference.class, bind(checked, target, target).child(0));
        Expression legacy = bind(RowLevelAssignments.DEFAULT, swapped, target);
        Assertions.assertFalse(legacy.anyMatch(child -> child instanceof CreateNamedStruct));
        Expression positional = bind(new RowLevelAssignments(true, false), swapped, target);
        Assertions.assertTrue(((Cast) positional).isStrict());
        Assertions.assertInstanceOf(SlotReference.class, positional.child(0));
        Expression nonStrict = bind(new RowLevelAssignments(false, true), swapped, target);
        Assertions.assertFalse(((Cast) nonStrict).isStrict());
        Assertions.assertInstanceOf(ShortCircuitIf.class, nonStrict.child(0));
    }

    @Test
    void alignNestedValuesAndRejectDifferentNames() {
        DataType input = ArrayType.of(MapType.of(StringType.INSTANCE, swapped));
        DataType output = ArrayType.of(MapType.of(StringType.INSTANCE, target));
        Expression cast = bind(checked, input, output);
        Assertions.assertEquals(output, cast.getDataType());
        Assertions.assertInstanceOf(ArrayMap.class, cast.child(0));
        Assertions.assertTrue(cast.anyMatch(expr -> expr instanceof MapFromEntries));
        Assertions.assertTrue(cast.anyMatch(expr -> expr instanceof CreateNamedStruct));
        Assertions.assertThrows(AnalysisException.class, () -> bind(checked, pair("c", "b"), target));
        Assertions.assertThrows(AnalysisException.class, () -> bind(checked, input,
                ArrayType.of(MapType.of(StringType.INSTANCE, pair("a", "c")))));
    }

    @Test
    void bindOneCheckedCastForMapKeysAndText() {
        DataType input = MapType.of(StringType.INSTANCE, StringType.INSTANCE);
        DataType output = MapType.of(IntegerType.INSTANCE, StringType.INSTANCE);
        for (boolean byName : List.of(false, true)) {
            RowLevelAssignments strict = new RowLevelAssignments(true, byName);
            for (DataType source : List.of(input, StringType.INSTANCE)) {
                Cast cast = Assertions.assertInstanceOf(Cast.class, bind(strict, source, output));
                Assertions.assertTrue(cast.isStrict());
                Assertions.assertEquals(output, cast.getDataType());
                Assertions.assertInstanceOf(SlotReference.class, cast.child(0));
            }
            Cast array = Assertions.assertInstanceOf(Cast.class,
                    bind(strict, ArrayType.of(input), ArrayType.of(output)));
            Assertions.assertTrue(array.isStrict());
            Assertions.assertInstanceOf(SlotReference.class, array.child(0));
            Cast ordinary = Assertions.assertInstanceOf(Cast.class,
                    bind(new RowLevelAssignments(false, byName), input, output));
            Assertions.assertFalse(ordinary.isStrict());
        }
    }

    @Test
    void evaluateVolatileMapOnce() {
        Expression input = new CreateMap(new StringLiteral("1"), new Random());
        DataType output = MapType.of(IntegerType.INSTANCE, DoubleType.INSTANCE);
        Expression expression = checked.cast(input, output).prepareBeforeTypeCoercion();
        Cast cast = Assertions.assertInstanceOf(Cast.class, expression);
        Assertions.assertTrue(cast.isStrict());
        Assertions.assertSame(input, cast.child(0));
    }

    @Test
    void volatileInputIsEvaluatedOnceBeforeExtractingFields() {
        Expression input = new CreateNamedStruct(new StringLiteral("b"), new Random(),
                new StringLiteral("a"), new Random());
        Expression converted = checked.cast(input, target).prepareBeforeTypeCoercion();
        ElementAt single = Assertions.assertInstanceOf(ElementAt.class, converted.child(0));
        ArrayMap mapped = Assertions.assertInstanceOf(ArrayMap.class, single.child(0));
        Assertions.assertSame(input, mapped.child(0).child(1).child(0).child(0));
        Assertions.assertFalse(mapped.child(0).child(0).containsNondeterministic());
    }

    @Test
    void rejectMixedOrdersBeforeCommonTypeCoercionErasesNames() {
        SlotReference left = new SlotReference("left", swapped);
        SlotReference right = new SlotReference("right", target);
        List<Expression> inputs = List.of(new Array(left, right),
                new CreateMap(new StringLiteral("x"), left, new StringLiteral("y"), right),
                new If(BooleanLiteral.TRUE, left, right), new Coalesce(left, right),
                new CaseWhen(List.of(new WhenClause(BooleanLiteral.TRUE, left)), right),
                new Cast(left, target));
        for (Expression input : inputs) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> checked.cast(input, input.getDataType()).prepareBeforeTypeCoercion(), input.toString());
            Assertions.assertTrue(error.getMessage().contains("Inconsistent struct field order"));
        }
        Cast explicit = new Cast(left, target, true);
        Assertions.assertSame(explicit, checked.cast(explicit, target).prepareBeforeTypeCoercion().child(0));
    }
}
