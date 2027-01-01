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

package org.apache.doris.datasource.jdbc.client;

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.jdbc.util.JdbcFieldSchema;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

public class JdbcPostgreSQLClientTest {
    private final JdbcPostgreSQLClient client = Mockito.mock(JdbcPostgreSQLClient.class, Mockito.CALLS_REAL_METHODS);

    private Type map(String name, int jdbcType, int dimensions) throws SQLException {
        ResultSet column = Mockito.mock(ResultSet.class);
        Mockito.when(column.getInt("DATA_TYPE")).thenReturn(jdbcType);
        Mockito.when(column.getString("TYPE_NAME")).thenReturn(name);
        return client.jdbcTypeToDoris(new JdbcFieldSchema(column, dimensions));
    }

    @Test
    public void testUuidArrayDimensions() throws SQLException {
        Type string = ScalarType.createStringType();
        Type array = ArrayType.create(string, true);
        Assert.assertEquals(string, map("uuid", Types.OTHER, 0));
        Assert.assertEquals(array, map("_uuid", Types.ARRAY, 1));
        Assert.assertEquals(ArrayType.create(array, true), map("_uuid", Types.ARRAY, 2));
    }

    @Test
    public void testArrayWithoutDeclaredDimensions() throws SQLException {
        Type array = ArrayType.create(ScalarType.createStringType(), true);
        Assert.assertEquals(array, map("_text", Types.ARRAY, 0));
        Assert.assertEquals(array, map("_uuid", Types.ARRAY, 0));
        Assert.assertEquals(Type.UNSUPPORTED, map("_unknown", Types.ARRAY, 0));
    }
}
