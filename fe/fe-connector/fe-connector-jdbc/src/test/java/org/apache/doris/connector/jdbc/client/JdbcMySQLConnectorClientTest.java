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

package org.apache.doris.connector.jdbc.client;

import org.apache.doris.connector.jdbc.JdbcDbType;
import org.apache.doris.connector.spi.ConnectorType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.sql.Types;
import java.util.Collections;
import java.util.Optional;

public class JdbcMySQLConnectorClientTest {

    @Test
    void testDorisTextTypesMapToString() throws ReflectiveOperationException {
        JdbcMySQLConnectorClient client = new JdbcMySQLConnectorClient("test", JdbcDbType.MYSQL,
                "jdbc:mysql://localhost/test", false, Collections.emptyMap(), Collections.emptyMap(), false, false);
        Field isDoris = JdbcMySQLConnectorClient.class.getDeclaredField("isDoris");
        isDoris.setAccessible(true);
        isDoris.setBoolean(client, true);
        for (String typeName : new String[] {"STRING", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT"}) {
            JdbcFieldInfo field = new JdbcFieldInfo("col", Optional.of(typeName), Types.LONGVARCHAR,
                    Optional.of(715827881), Optional.of(0), Optional.empty());
            Assertions.assertEquals(ConnectorType.of("STRING"), client.jdbcTypeToConnectorType(field));
        }
    }

    @Test
    void testIsDorisServerIdentity() {
        Assertions.assertTrue(JdbcMySQLConnectorClient.isDorisServerIdentity("apache_doris"));
        Assertions.assertTrue(JdbcMySQLConnectorClient.isDorisServerIdentity("APACHE_DORIS"));
        Assertions.assertFalse(JdbcMySQLConnectorClient.isDorisServerIdentity("mysql"));
        Assertions.assertFalse(JdbcMySQLConnectorClient.isDorisServerIdentity(null));
    }

    @Test
    void testIsDorisCompatibleVersionComment() {
        Assertions.assertTrue(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(
                "Apache Doris version 3.1.0"));
        Assertions.assertTrue(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(
                "SelectDB Cloud version 4.0.5"));
        Assertions.assertTrue(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(
                "VeloDB version 2.1.0"));
        Assertions.assertTrue(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(
                "enterprise version enterprise-4.0.5-rc01-0724569463d (Cloud Mode)"));
        Assertions.assertTrue(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(
                "enterprise version enterprise-current"));

        Assertions.assertFalse(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(
                "MySQL Community Server - GPL"));
        Assertions.assertFalse(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(""));
        Assertions.assertFalse(JdbcMySQLConnectorClient.isDorisCompatibleVersionComment(null));
    }
}
