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

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;

public class PostgreSQLJdbcExecutorTest {
    private static final UUID FIRST = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
    private static final UUID SECOND = UUID.fromString("ffeeddcc-bbaa-9988-7766-554433221100");

    private Object readArray(String type, Object values) throws SQLException {
        PostgreSQLJdbcExecutor executor = Mockito.mock(PostgreSQLJdbcExecutor.class, Mockito.CALLS_REAL_METHODS);
        executor.resultSet = Mockito.mock(ResultSet.class);
        Array array = Mockito.mock(Array.class);
        Mockito.when(array.getArray()).thenReturn(values);
        Mockito.when(executor.resultSet.getArray(1)).thenReturn(values == null ? null : array);
        ColumnType column = ColumnType.parseType("items", type);
        Object raw = executor.getColumnValue(0, column, new String[0]);
        return executor.getOutputConverter(column, "").convert(new Object[] {raw})[0];
    }

    @Test
    public void testUuidArrays() throws SQLException {
        Assert.assertNull(readArray("array<string>", null));
        Assert.assertEquals(Collections.emptyList(), readArray("array<string>", new UUID[0]));
        Assert.assertEquals(Arrays.asList(FIRST.toString(), null, SECOND.toString()),
                readArray("array<string>", new UUID[] {FIRST, null, SECOND}));
    }

    @Test
    public void testNestedUuidArrays() throws SQLException {
        Assert.assertEquals(Arrays.asList(Arrays.asList(FIRST.toString(), null),
                        Arrays.asList(null, SECOND.toString())),
                readArray("array<array<string>>", new UUID[][] {{FIRST, null}, {null, SECOND}}));
    }

    @Test
    public void testNumericArrayMappedToStrings() throws SQLException {
        PostgreSQLJdbcExecutor executor = Mockito.mock(PostgreSQLJdbcExecutor.class, Mockito.CALLS_REAL_METHODS);
        executor.resultSet = Mockito.mock(ResultSet.class);
        Array array = Mockito.mock(Array.class);
        ResultSet elements = Mockito.mock(ResultSet.class);
        Mockito.when(executor.resultSet.getArray(1)).thenReturn(array);
        Mockito.when(array.getBaseType()).thenReturn(Types.NUMERIC);
        Mockito.when(array.getResultSet()).thenReturn(elements);
        Mockito.when(elements.next()).thenReturn(true, true, true, false);
        Mockito.when(elements.getString(2)).thenReturn("12.34", "NaN", null);
        ColumnType column = ColumnType.parseType("items", "array<string>");
        Assert.assertEquals(Arrays.asList("12.34", "NaN", null),
                executor.getColumnValue(0, column, new String[0]));
        Mockito.verify(elements).close();
        Mockito.verify(array).free();
    }

    @Test
    public void testOtherArrayElements() throws SQLException {
        Assert.assertEquals(Arrays.asList("a", null), readArray("array<string>", new String[] {"a", null}));
        Assert.assertEquals(Arrays.asList(1, 2), readArray("array<int>", new Integer[] {1, 2}));
    }
}
