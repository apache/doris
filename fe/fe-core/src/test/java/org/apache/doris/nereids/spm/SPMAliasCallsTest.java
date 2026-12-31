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

import org.apache.doris.nereids.glue.translator.ExpressionTranslator;
import org.apache.doris.nereids.spm.builder.SPMExprSqlBuilder;
import org.apache.doris.nereids.spm.builder.SQLRelation;
import org.apache.doris.nereids.spm.placeholder.SpmAliasCall;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdf;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdfBuilder;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class SPMAliasCallsTest {
    @Test
    void opaqueCallUsesActualResultTypeAndRemappedArgument() {
        SlotReference original = new SlotReference(new ExprId(10), "k", IntegerType.INSTANCE, false, List.of());
        SlotReference remapped = new SlotReference(new ExprId(20), "v", IntegerType.INSTANCE, false, List.of());
        SpmAliasCall call = new SpmAliasCall(1, "db", "f", StringType.INSTANCE, List.of(original),
                List.of(Optional.of(StringType.INSTANCE)));
        Assertions.assertTrue(call.nullable());
        Assertions.assertFalse(call.foldable());
        Assertions.assertFalse(call.isConstant());
        Assertions.assertEquals(StringType.INSTANCE, call.getDataType());
        Assertions.assertEquals(List.of(original), call.children());
        SpmAliasCall replaced = (SpmAliasCall) call.withChildren(List.of(remapped));
        SQLRelation relation = new SQLRelation();
        relation.registerRef(remapped.getExprId(), "t.c_20");
        String sql = new SPMExprSqlBuilder(Map.of()).print(replaced, relation);
        Assertions.assertTrue(sql.contains("db.f(t.c_20)"), sql);
        Assertions.assertTrue(SPMAliasCalls.preservesCalls("SELECT " + sql, Set.of(1L)));
        Assertions.assertEquals(call.getArgumentTargets(), replaced.getArgumentTargets());
        Assertions.assertThrows(IllegalStateException.class, () -> ExpressionTranslator.translate(call, null));
    }

    @Test
    void finalSqlMustContainExactlyOneMarkerForEachCall() {
        String call = SPMAliasCalls.callMarker(1) + " db.f(k)";
        Assertions.assertTrue(SPMAliasCalls.preservesCalls("SELECT " + call, Set.of(1L)));
        Assertions.assertFalse(SPMAliasCalls.preservesCalls("SELECT " + call + ", " + call, Set.of(1L)));
        Assertions.assertFalse(SPMAliasCalls.preservesCalls("SELECT '" + call + "'", Set.of(1L)));
        Assertions.assertFalse(SPMAliasCalls.preservesCalls("SELECT " + call, Set.of(1L, 2L)));
    }

    @Test
    void overloadsMayChangeTogetherButScopeAndMultiplicityMustMatch() {
        SPMAliasCalls.Contract integer = contract("db", IntegerType.INSTANCE);
        SPMAliasCalls.Contract string = contract("db", StringType.INSTANCE);
        Assertions.assertNotEquals(integer, string);
        String frozen = SPMAliasCalls.annotate("SELECT db.f(1)", integer);
        Assertions.assertTrue(SPMAliasCalls.matches(frozen, integer, integer));
        Assertions.assertTrue(SPMAliasCalls.matches(frozen, string, string));
        Assertions.assertFalse(SPMAliasCalls.matches(frozen, string, integer));
        SPMAliasCalls.Contract other = contract("other", IntegerType.INSTANCE);
        Assertions.assertFalse(SPMAliasCalls.matches(frozen, other, other));
        Assertions.assertFalse(SPMAliasCalls.matches(frozen, null, null));
        Assertions.assertFalse(SPMAliasCalls.matches(frozen, integer, null));
        Assertions.assertFalse(SPMAliasCalls.matches(frozen, contract("db"), contract("db")));
    }

    @Test
    void mixedSignaturesSurviveProjectionReordering() {
        SPMAliasCalls.Contract mixed = contract("db", IntegerType.INSTANCE, StringType.INSTANCE);
        SPMAliasCalls.Contract reordered = contract("db", StringType.INSTANCE, IntegerType.INSTANCE);
        SPMAliasCalls.Contract integers = contract("db", IntegerType.INSTANCE, IntegerType.INSTANCE);
        String frozen = SPMAliasCalls.annotate("SELECT db.f(1), db.f('x')", mixed);
        Assertions.assertTrue(SPMAliasCalls.matches(frozen, mixed, reordered));
        Assertions.assertTrue(SPMAliasCalls.matches(frozen, integers, integers));
        Assertions.assertFalse(SPMAliasCalls.matches(frozen, mixed, integers));
        SPMAliasCalls.Contract single = contract("db", IntegerType.INSTANCE);
        Assertions.assertFalse(SPMAliasCalls.matches(frozen, single, single));
    }

    private static SPMAliasCalls.Contract contract(String db, DataType... types) {
        Expression argument = new IntegerLiteral(1);
        Expression expanded = new StringLiteral("value");
        try (SPMAliasCalls.Recording recording = SPMAliasCalls.record(false)) {
            for (DataType type : types) {
                AliasUdf definition = new AliasUdf("f", List.of(type), expanded, List.of("x"), Map.of(), argument);
                try (SPMAliasCalls.Call call = SPMAliasCalls.enter()) {
                    Assertions.assertSame(expanded, call.complete(new AliasUdfBuilder(definition, db),
                            List.of(argument), List.of(argument), expanded));
                }
            }
            return recording.contract();
        }
    }
}
