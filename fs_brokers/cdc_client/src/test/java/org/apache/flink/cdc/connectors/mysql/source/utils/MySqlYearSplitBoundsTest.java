/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.mysql.source.utils;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MySqlYearSplitBoundsTest {
    @Test
    void distributionFactorUsesNumericYearBounds() {
        assertEquals(BigDecimal.valueOf(2), ObjectUtils.minus((short) 2003, (short) 2001));
        assertEquals(BigDecimal.valueOf(2155), ObjectUtils.minus((short) 2155, (short) 0));
    }

    @Test
    void successiveChunkEndsCanCrossTheShortRange() {
        Object first = ObjectUtils.plus((short) 2001, 2);
        assertEquals(2003, first);
        assertEquals(2005, ObjectUtils.plus(first, 2));
        assertEquals(42001, ObjectUtils.plus((short) 2001, 40000));
        assertThrows(ArithmeticException.class, () -> ObjectUtils.plus((short) 1, Integer.MAX_VALUE));
    }

    @Test
    void widenedEndpointsCompareNumericallyWithJdbcMaximum() {
        assertTrue(ObjectUtils.compare(999, (short) 2001) < 0);
        assertTrue(ObjectUtils.compare((short) 2001, 999) > 0);
        assertEquals(0, ObjectUtils.compare(2001, (short) 2001));
        assertTrue(ObjectUtils.compare(10000, (short) 2155) > 0);
    }

    @Test
    void otherArithmeticKeepsExistingContracts() {
        assertEquals(17L, ObjectUtils.plus(15L, 2));
        assertEquals(BigDecimal.ONE, ObjectUtils.minus(3, 2));
        assertThrows(IllegalStateException.class, () -> ObjectUtils.minus(1, 1L));
    }
}
