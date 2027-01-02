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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.ResultSet;
import java.sql.Types;
import java.util.Optional;

public class JdbcMySQLClientTest {

    @Test
    public void testDorisTextTypesMapToString() throws Exception {
        JdbcMySQLClient client = Mockito.mock(JdbcMySQLClient.class, Mockito.CALLS_REAL_METHODS);
        for (String typeName : new String[] {"STRING", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT"}) {
            JdbcFieldSchema field = new JdbcFieldSchema(Mockito.mock(ResultSet.class));
            field.setDataTypeName(Optional.of(typeName));
            Assertions.assertEquals(ScalarType.createStringType(), client.dorisTypeToDoris(field));
        }
    }

    @Test
    public void testVectorTypeMappingUsesNativeTypeName() throws Exception {
        JdbcMySQLClient client = Mockito.mock(JdbcMySQLClient.class, Mockito.CALLS_REAL_METHODS);
        JdbcFieldSchema field = new JdbcFieldSchema(Mockito.mock(ResultSet.class));
        field.setDataTypeName(Optional.of("VECTOR"));
        for (int jdbcType : new int[] {Types.OTHER, Types.LONGVARBINARY}) {
            field.setDataType(jdbcType);
            Assertions.assertEquals(Type.UNSUPPORTED, client.jdbcTypeToDoris(field));
        }
        client.enableVectorMapping();
        for (int jdbcType : new int[] {Types.OTHER, Types.LONGVARBINARY}) {
            field.setDataType(jdbcType);
            Assertions.assertEquals(ArrayType.create(Type.FLOAT, true), client.jdbcTypeToDoris(field));
        }
        field.setDataTypeName(Optional.of("UNKNOWN"));
        Assertions.assertEquals(Type.UNSUPPORTED, client.jdbcTypeToDoris(field));
    }

    @Test
    public void testIsDorisServerIdentity() {
        Assertions.assertTrue(JdbcMySQLClient.isDorisServerIdentity("apache_doris"));
        Assertions.assertTrue(JdbcMySQLClient.isDorisServerIdentity("APACHE_DORIS"));
        Assertions.assertFalse(JdbcMySQLClient.isDorisServerIdentity("mysql"));
        Assertions.assertFalse(JdbcMySQLClient.isDorisServerIdentity(null));
    }

    @Test
    public void testIsDorisCompatibleVersionComment() {
        Assertions.assertTrue(JdbcMySQLClient.isDorisCompatibleVersionComment("Apache Doris version 3.1.0"));
        Assertions.assertTrue(JdbcMySQLClient.isDorisCompatibleVersionComment("SelectDB Cloud version 4.0.5"));
        Assertions.assertTrue(JdbcMySQLClient.isDorisCompatibleVersionComment("VeloDB version 2.1.0"));
        Assertions.assertTrue(JdbcMySQLClient.isDorisCompatibleVersionComment(
                "enterprise version enterprise-4.0.5-rc01-0724569463d (Cloud Mode)"));
        Assertions.assertTrue(JdbcMySQLClient.isDorisCompatibleVersionComment(
                "enterprise version enterprise-current"));

        Assertions.assertFalse(JdbcMySQLClient.isDorisCompatibleVersionComment("MySQL Community Server - GPL"));
        Assertions.assertFalse(JdbcMySQLClient.isDorisCompatibleVersionComment(""));
        Assertions.assertFalse(JdbcMySQLClient.isDorisCompatibleVersionComment(null));
    }
}
