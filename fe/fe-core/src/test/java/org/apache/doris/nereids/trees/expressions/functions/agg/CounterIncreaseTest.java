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

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class CounterIncreaseTest {

    @Test
    void testTimeKeepsItsTypeAndPrecision() {
        assertTimeType(DateTimeV2Type.of(3), DateTimeV2Type.of(3));
        assertTimeType(TimeStampTzType.of(6), TimeStampTzType.of(6));
        // Converting nanoseconds to DATETIME would make samples within a microsecond collide.
        assertTimeType(TimeStampNsType.INSTANCE, TimeStampNsType.INSTANCE);
        assertTimeType(DateV2Type.INSTANCE, DateTimeV2Type.SYSTEM_DEFAULT);
    }

    @Test
    void testRejectOtherTypes() {
        assertRejected(StringType.INSTANCE, DateTimeV2Type.SYSTEM_DEFAULT,
                "The value argument of counter_increase must be numeric");
        assertRejected(BigIntType.INSTANCE, BigIntType.INSTANCE,
                "The time argument of counter_increase must be DATE, DATETIME, TIMESTAMP_NS or TIMESTAMPTZ");
    }

    private void assertTimeType(DataType timeType, DataType expected) {
        CounterIncrease function = function(BigIntType.INSTANCE, timeType);
        Assertions.assertDoesNotThrow(function::checkLegalityBeforeTypeCoercion);
        FunctionSignature signature = function.getSignature();
        Assertions.assertEquals(DoubleType.INSTANCE, signature.returnType);
        Assertions.assertEquals(DoubleType.INSTANCE, signature.getArgType(0));
        Assertions.assertEquals(expected, signature.getArgType(1));
    }

    private void assertRejected(DataType valueType, DataType timeType, String message) {
        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                function(valueType, timeType)::checkLegalityBeforeTypeCoercion);
        Assertions.assertEquals(message, exception.getMessage());
    }

    private CounterIncrease function(DataType valueType, DataType timeType) {
        return new CounterIncrease(SlotReference.of("v", valueType), SlotReference.of("ts", timeType));
    }
}
