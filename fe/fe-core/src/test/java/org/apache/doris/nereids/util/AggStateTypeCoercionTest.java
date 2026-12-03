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

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Optional;

class AggStateTypeCoercionTest {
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
