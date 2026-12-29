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

package org.apache.doris.jdbc;

import org.apache.doris.common.jni.vec.ColumnType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.Types;
import java.util.Arrays;

class PostgreSQLArrayTest {
    @Test
    void keepBulkReadsForStringArrays() throws Exception {
        PostgreSQLJdbcExecutor handler = Mockito.mock(PostgreSQLJdbcExecutor.class, Mockito.CALLS_REAL_METHODS);
        ColumnType type = ColumnType.parseType("items", "array<string>");
        ResultSet result = Mockito.mock(ResultSet.class);
        handler.resultSet = result;
        for (String name : Arrays.asList("text", "varchar", "bpchar", "json", "jsonb")) {
            Array array = Mockito.mock(Array.class);
            Mockito.when(result.getArray(1)).thenReturn(array);
            Mockito.when(array.getBaseTypeName()).thenReturn(name);
            int jdbcType = name.startsWith("json") ? Types.OTHER : "bpchar".equals(name) ? Types.CHAR : Types.VARCHAR;
            Mockito.when(array.getBaseType()).thenReturn(jdbcType);
            Mockito.when(array.getArray()).thenReturn(new String[] {"{}", null});
            Object raw = handler.getColumnValue(0, type, new String[0]);
            Assertions.assertEquals(Arrays.asList("{}", null), raw, name);
            Mockito.verify(array, Mockito.never()).getResultSet();
            Mockito.verify(array).free();
        }
    }

    @Test
    void readStringMappedNumericArrayWithoutBigDecimalConversion() throws Exception {
        PostgreSQLJdbcExecutor handler = Mockito.mock(PostgreSQLJdbcExecutor.class, Mockito.CALLS_REAL_METHODS);
        ColumnType type = ColumnType.parseType("items", "array<string>");
        ResultSet result = Mockito.mock(ResultSet.class);
        Array array = Mockito.mock(Array.class);
        ResultSet elements = Mockito.mock(ResultSet.class);
        Mockito.when(result.getArray(1)).thenReturn(array);
        Mockito.when(array.getBaseTypeName()).thenReturn("numeric");
        Mockito.when(array.getResultSet()).thenReturn(elements);
        Mockito.when(elements.next()).thenReturn(true, true, true, false);
        Mockito.when(elements.getString(2)).thenReturn("1.25", "NaN", null);
        handler.resultSet = result;
        Object raw = handler.getColumnValue(0, type, new String[0]);
        Object[] converted = handler.getOutputConverter(type, "").convert(new Object[] {raw});
        Assertions.assertEquals(Arrays.asList("1.25", "NaN", null), converted[0]);
        Mockito.verify(array, Mockito.never()).getArray();
        Mockito.verify(elements).close();
        Mockito.verify(array).free();
    }
}
