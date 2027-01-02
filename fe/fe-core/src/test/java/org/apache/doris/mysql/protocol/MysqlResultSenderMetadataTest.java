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

package org.apache.doris.mysql.protocol;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.qe.CommonResultSet;
import org.apache.doris.qe.CommonResultSet.CommonResultSetMetaData;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.qe.ShowResultSetMetaData;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;

public class MysqlResultSenderMetadataTest {

    @Test
    public void testShowResultSetWidensPlaceholderVarchar() {
        ShowResultSetMetaData metaData = ShowResultSetMetaData.builder()
                .addColumn(new Column("Variable_name", ScalarType.createVarchar(20)))
                .addColumn(new Column("Value", ScalarType.createVarchar(20)))
                .build();
        String longValue = "x".repeat(120);
        ShowResultSet resultSet = new ShowResultSet(metaData, ImmutableList.of(
                ImmutableList.of("max_prepared_stmt_count", longValue)));

        Type nameType = MysqlResultSender.resolveResultSetFieldType(resultSet, 0, metaData.getColumn(0).getType());
        Type valType = MysqlResultSender.resolveResultSetFieldType(resultSet, 1, metaData.getColumn(1).getType());

        Assertions.assertEquals(PrimitiveType.VARCHAR, nameType.getPrimitiveType());
        Assertions.assertEquals(85, nameType.getLength());
        Assertions.assertEquals(PrimitiveType.VARCHAR, valType.getPrimitiveType());
        Assertions.assertEquals(120, valType.getLength());
    }

    @Test
    public void testShowResultSetEmptyPreservesMinimumFloor() {
        ShowResultSetMetaData metaData = ShowResultSetMetaData.builder()
                .addColumn(new Column("Field", ScalarType.createVarchar(30)))
                .build();
        ShowResultSet resultSet = new ShowResultSet(metaData, Collections.emptyList());

        Type fieldType = MysqlResultSender.resolveResultSetFieldType(resultSet, 0, metaData.getColumn(0).getType());
        Assertions.assertEquals(PrimitiveType.VARCHAR, fieldType.getPrimitiveType());
        Assertions.assertEquals(85, fieldType.getLength());
    }

    @Test
    public void testCommonResultSetKeepsExactLengthAndWidensOnlyWhenExceeded() {
        CommonResultSetMetaData metaData = new CommonResultSetMetaData(ImmutableList.of(
                new Column("short_col", ScalarType.createVarchar(1)),
                new Column("wide_col", ScalarType.createVarchar(10)),
                new Column("char_overflow", ScalarType.createChar(10))));
        String longStr = "a".repeat(300);
        CommonResultSet resultSet = new CommonResultSet(metaData, ImmutableList.of(
                ImmutableList.of("a", "hello_world_12345", longStr)));

        Type shortType = MysqlResultSender.resolveResultSetFieldType(resultSet, 0, metaData.getColumn(0).getType());
        Type wideType = MysqlResultSender.resolveResultSetFieldType(resultSet, 1, metaData.getColumn(1).getType());
        Type charOverflowType = MysqlResultSender.resolveResultSetFieldType(
                resultSet, 2, metaData.getColumn(2).getType());

        Assertions.assertEquals(1, shortType.getLength());
        Assertions.assertEquals(17, wideType.getLength());
        Assertions.assertEquals(PrimitiveType.VARCHAR, charOverflowType.getPrimitiveType());
        Assertions.assertEquals(300, charOverflowType.getLength());
    }

    @Test
    public void testShowResultSetThriftRoundTripPreservesColumnLengths() {
        ShowResultSetMetaData metaData = ShowResultSetMetaData.builder()
                .addColumn(new Column("v32", ScalarType.createVarchar(32)))
                .addColumn(new Column("c10", ScalarType.createChar(10)))
                .addColumn(new Column("uv", ScalarType.createVarcharType(-1)))
                .build();
        ShowResultSet original = new ShowResultSet(metaData, ImmutableList.of(
                ImmutableList.of("job_1", "ok", "unbounded")));
        ShowResultSet forwarded = new ShowResultSet(original.tothrift());

        for (int i = 0; i < 3; i++) {
            Type origResolved = MysqlResultSender.resolveResultSetFieldType(
                    original, i, original.getMetaData().getColumn(i).getType());
            Type fwdResolved = MysqlResultSender.resolveResultSetFieldType(
                    forwarded, i, forwarded.getMetaData().getColumn(i).getType());
            Assertions.assertEquals(origResolved.getPrimitiveType(), fwdResolved.getPrimitiveType());
            Assertions.assertEquals(origResolved.getLength(), fwdResolved.getLength());
            if (origResolved instanceof ScalarType) {
                Assertions.assertEquals(((ScalarType) origResolved).isUnboundedVarchar(),
                        ((ScalarType) fwdResolved).isUnboundedVarchar());
            }
        }
    }
}
