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

package org.apache.doris.nereids.util;

import org.apache.doris.catalog.Type;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.check.CheckCast;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.collect.ImmutableList;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

class AggStateTypeCoercionTest {
    @Test
    void testSameOuterCodecWithNestedStateUpgrade() {
        boolean mode = GlobalVariable.enableNewTypeCoercionBehavior;
        int version = Config.be_exec_version;
        try {
            Config.be_exec_version = 21;
            // A published catalog type has no saved codec. After the FE upgrade,
            // its logical type uses 20, while new STATE expressions use 21.
            Type saved = new org.apache.doris.catalog.AggStateType("sum", true,
                    ImmutableList.of(Type.BIGINT), ImmutableList.of(false), Type.LARGEINT);
            JsonObject legacy = JsonParser.parseString(GsonUtils.GSON.toJson(saved, Type.class)).getAsJsonObject();
            legacy.remove("beExecVersion");
            AggStateType oldInner = (AggStateType) DataType.fromCatalogType(
                    GsonUtils.GSON.fromJson(legacy, Type.class));
            Assertions.assertEquals(20, oldInner.getBeExecVersion());
            AggStateType newInner = oldInner.withBeExecVersion(21);
            // Both outer ANY_VALUE states use 21. Repeat one more layer to check
            // recursion; no configuration change occurs between these producers.
            for (boolean newCoercion : new boolean[] {false, true}) {
                GlobalVariable.enableNewTypeCoercionBehavior = newCoercion;
                AggStateType oldType = oldInner;
                AggStateType newType = newInner;
                for (int depth = 0; depth < 2; ++depth) {
                    oldType = anyValueType(oldType);
                    newType = anyValueType(newType);
                    for (boolean reverse : new boolean[] {false, true}) {
                        AggStateType left = reverse ? newType : oldType;
                        AggStateType right = reverse ? oldType : newType;
                        Assertions.assertEquals(newType,
                                LogicalSetOperation.getAssignmentCompatibleType(left, right));
                        Assertions.assertEquals(Optional.of(newType), TypeCoercionUtils.findWiderCommonTypeByVariable(
                                ImmutableList.of(left, right), false, true));
                        Assertions.assertTrue(CheckCast.check(left, right, true));
                    }
                }
            }
            // A marker downgrade needs a payload rewrite. The outer serialized
            // ANY_VALUE cannot perform that rewrite inside its saved column.
            AggStateType bitmap = new AggStateType("bitmap_intersect", ImmutableList.of(BitmapType.INSTANCE),
                    ImmutableList.of(true), false, BitmapType.INSTANCE, 21);
            Assertions.assertFalse(CheckCast.check(anyValueType(bitmap),
                    anyValueType(bitmap.withBeExecVersion(20)), true));
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = mode;
            Config.be_exec_version = version;
        }
    }

    @Test
    void testEmbeddedStateContainersKeepTheirLayouts() {
        // The saved ANY_VALUE payload can also contain a column of arrays, maps,
        // or structs. Only the nested state codec changes; field names and SQL
        // nullability must stay equal. No input rows are needed for this check.
        AggStateType sum = new AggStateType("sum", ImmutableList.of(BigIntType.INSTANCE),
                ImmutableList.of(false), true, BigIntType.INSTANCE, 21);
        AggStateType bitmap = new AggStateType("bitmap_intersect", ImmutableList.of(BitmapType.INSTANCE),
                ImmutableList.of(true), false, BitmapType.INSTANCE, 21);
        for (AggStateType state : ImmutableList.of(sum, bitmap)) {
            List<DataType> oldTypes = stateContainers(state.withBeExecVersion(20));
            List<DataType> newTypes = stateContainers(state);
            for (int i = 0; i < oldTypes.size(); ++i) {
                AggStateType oldOuter = anyValueType(oldTypes.get(i));
                AggStateType newOuter = anyValueType(newTypes.get(i));
                Assertions.assertEquals(newOuter,
                        LogicalSetOperation.getAssignmentCompatibleType(oldOuter, newOuter));
                Assertions.assertTrue(CheckCast.check(oldOuter, newOuter, true));
                Assertions.assertEquals(state == sum, CheckCast.check(newOuter, oldOuter, true));
            }
        }
        AggStateType original = anyValueType(
                new StructType(ImmutableList.of(new StructField("s", sum, false, ""))));
        for (StructField changed : ImmutableList.of(new StructField("renamed", sum, false, ""),
                new StructField("s", sum, true, ""))) {
            Assertions.assertFalse(CheckCast.check(original,
                    anyValueType(new StructType(ImmutableList.of(changed))), true));
        }
    }

    private List<DataType> stateContainers(AggStateType state) {
        return ImmutableList.of(ArrayType.of(state), MapType.of(IntegerType.INSTANCE, state),
                new StructType(ImmutableList.of(new StructField("s", state, false, ""))));
    }

    private AggStateType anyValueType(DataType input) {
        return new AggStateType("any_value", ImmutableList.of(input), ImmutableList.of(false), true, input, 21);
    }

    @Test
    void testCommonStoredCodec() {
        boolean mode = GlobalVariable.enableNewTypeCoercionBehavior;
        try {
            // No rows are needed to test binding. Both implementations must choose
            // the readable forward codec, for either order of the same input types.
            for (boolean newCoercion : new boolean[] {false, true}) {
                GlobalVariable.enableNewTypeCoercionBehavior = newCoercion;
                for (int[] versions : new int[][] {{8, 18}, {8, 21}, {18, 21}, {19, 20}, {19, 21}, {20, 21}}) {
                    AggStateType oldType = sumType(versions[0]);
                    AggStateType newType = sumType(versions[1]);
                    Assertions.assertNotEquals(oldType, newType);
                    for (boolean reverse : new boolean[] {false, true}) {
                        AggStateType left = reverse ? newType : oldType;
                        AggStateType right = reverse ? oldType : newType;
                        Assertions.assertEquals(newType, LogicalSetOperation.getAssignmentCompatibleType(left, right));
                        // IF, CASE and COALESCE use the same common-type contract.
                        Assertions.assertEquals(Optional.of(newType),
                                TypeCoercionUtils.findWiderCommonTypeByVariable(
                                        ImmutableList.of(left, right), false, true));
                    }
                }
                for (AggStateType incompatible : new AggStateType[] {sumType(7), sumType(22),
                        new AggStateType("avg", ImmutableList.of(BigIntType.INSTANCE),
                                ImmutableList.of(true), true, 21),
                        new AggStateType("sum", ImmutableList.of(BigIntType.INSTANCE),
                                ImmutableList.of(false), true, 21)}) {
                    for (boolean reverse : new boolean[] {false, true}) {
                        DataType left = reverse ? incompatible : sumType(20);
                        DataType right = reverse ? sumType(20) : incompatible;
                        Assertions.assertThrows(AnalysisException.class,
                                () -> LogicalSetOperation.getAssignmentCompatibleType(left, right));
                        Assertions.assertEquals(Optional.empty(),
                                TypeCoercionUtils.findWiderCommonTypeByVariable(
                                        ImmutableList.of(left, right), false, true));
                    }
                }
                // A nested fixed-column frame changes at version 10. Equal
                // signatures must not make this stored ANY_VALUE pair compatible.
                AggStateType innerSum = new AggStateType("sum", ImmutableList.of(BigIntType.INSTANCE),
                        ImmutableList.of(false), true, 8);
                AggStateType oldOuter = new AggStateType("any_value", ImmutableList.of(innerSum),
                        ImmutableList.of(false), true, 9);
                AggStateType newOuter = oldOuter.withBeExecVersion(10);
                for (boolean reverse : new boolean[] {false, true}) {
                    DataType left = reverse ? newOuter : oldOuter;
                    DataType right = reverse ? oldOuter : newOuter;
                    Assertions.assertThrows(AnalysisException.class,
                            () -> LogicalSetOperation.getAssignmentCompatibleType(left, right));
                    Assertions.assertEquals(Optional.empty(), TypeCoercionUtils.findWiderCommonTypeByVariable(
                            ImmutableList.of(left, right), false, true));
                }
            }
        } finally {
            GlobalVariable.enableNewTypeCoercionBehavior = mode;
        }
    }

    private AggStateType sumType(int version) {
        return new AggStateType("sum", ImmutableList.of(BigIntType.INSTANCE), ImmutableList.of(true), true, version);
    }
}
