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

package org.apache.doris.datasource.jdbc.source;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.BinaryPredicate.Operator;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.thrift.TOdbcTableType;

import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Method;
import java.time.LocalDateTime;
import java.util.Arrays;

public class JdbcClickHouseTimestampRangeTest {
    @Test
    public void testHalfOpenRangesAndFallbacks() throws Exception {
        Method push = JdbcScanNode.class.getDeclaredMethod("shouldPushDownConjunct",
                TOdbcTableType.class, Expr.class);
        push.setAccessible(true);
        SlotRef slot = new SlotRef(null, "log_time");
        slot.setType(ScalarType.createTimeStampTzType(6));
        DateLiteral literal = new DateLiteral(LocalDateTime.parse("2026-12-04T03:21:00"), slot.getType());
        for (Operator op : Arrays.asList(Operator.GE, Operator.LT)) {
            Assert.assertEquals(true, push.invoke(null, TOdbcTableType.CLICKHOUSE,
                    new BinaryPredicate(op, slot, literal)));
            Assert.assertEquals(false, push.invoke(null, TOdbcTableType.MYSQL,
                    new BinaryPredicate(op, slot, literal)));
        }
        for (Operator op : Arrays.asList(Operator.LE, Operator.GT)) {
            Assert.assertEquals(true, push.invoke(null, TOdbcTableType.CLICKHOUSE,
                    new BinaryPredicate(op, literal, slot)));
            Assert.assertEquals(false, push.invoke(null, TOdbcTableType.CLICKHOUSE,
                    new BinaryPredicate(op, slot, literal)));
        }
        for (Operator op : Arrays.asList(Operator.EQ, Operator.NE, Operator.EQ_FOR_NULL)) {
            Assert.assertEquals(false, push.invoke(null, TOdbcTableType.CLICKHOUSE,
                    new BinaryPredicate(op, slot, literal)));
        }
        for (String boundary : Arrays.asList("1969-12-31T23:59:59.999999", "1970-01-01T00:00:00",
                "2106-02-07T06:28:16")) {
            DateLiteral outside = new DateLiteral(LocalDateTime.parse(boundary), slot.getType());
            Assert.assertEquals(false, push.invoke(null, TOdbcTableType.CLICKHOUSE,
                    new BinaryPredicate(Operator.GE, slot, outside)));
        }
    }

    @Test
    public void testUtcMicrosecondSerialization() throws Exception {
        Method render = JdbcScanNode.class.getDeclaredMethod("clickHouseTimestampOperand", Expr.class, TableIf.class);
        render.setAccessible(true);
        DateLiteral literal = new DateLiteral(LocalDateTime.parse("2026-12-04T03:21:00.123456"),
                ScalarType.createTimeStampTzType(6));
        Assert.assertEquals("fromUnixTimestamp64Micro(toInt64(1796354460123456), 'UTC')",
                render.invoke(null, literal, null));
    }
}
