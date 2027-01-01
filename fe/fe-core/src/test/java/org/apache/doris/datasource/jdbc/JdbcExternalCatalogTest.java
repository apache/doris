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

package org.apache.doris.datasource.jdbc;

import org.apache.doris.catalog.JdbcResource;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.datasource.CatalogFactory;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.nereids.trees.plans.commands.CreateCatalogCommand;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

public class JdbcExternalCatalogTest {
    private JdbcExternalCatalog jdbcExternalCatalog;

    @Before
    public void setUp() throws DdlException {
        FeConstants.runningUnitTest = true;
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "jdbc");
        properties.put(JdbcResource.DRIVER_URL, "ojdbc8.jar");
        properties.put(JdbcResource.JDBC_URL, "jdbc:oracle:thin:@127.0.0.1:1521:XE");
        properties.put(JdbcResource.DRIVER_CLASS, "oracle.jdbc.driver.OracleDriver");
        jdbcExternalCatalog = new JdbcExternalCatalog(1L, "testCatalog", null, properties, "testComment");
    }

    @Test
    public void testProcessCompatibleProperties() {
        // Create a properties map with lower_case_table_names
        jdbcExternalCatalog.getCatalogProperty().addProperty("lower_case_table_names", "true");

        // Call processCompatibleProperties
        jdbcExternalCatalog.setDefaultPropsIfMissing(true);

        // Assert that lower_case_meta_names is present and has the correct value
        Assert.assertTrue(
                jdbcExternalCatalog.getCatalogProperty().getProperties().containsKey("lower_case_meta_names"));
        Assert.assertEquals("true",
                jdbcExternalCatalog.getCatalogProperty().getProperties().get("lower_case_meta_names"));

        // Assert that lower_case_table_names is not present
        Assert.assertFalse(
                jdbcExternalCatalog.getCatalogProperty().getProperties().containsKey("lower_case_table_names"));

        jdbcExternalCatalog.getCatalogProperty().addProperty("lower_case_table_names", "true");
        IllegalArgumentException exceptione = Assert.assertThrows(IllegalArgumentException.class,
                () -> jdbcExternalCatalog.setDefaultPropsIfMissing(false));
        Assert.assertEquals(
                "Jdbc catalog property lower_case_table_names is not supported, please use lower_case_meta_names instead.",
                exceptione.getMessage());
        jdbcExternalCatalog.getCatalogProperty().deleteProperty("lower_case_table_names");
    }

    @Test
    public void testMalformedAlterMappingIsRejectedBeforePublication() {
        Map<String, String> original = new HashMap<>(jdbcExternalCatalog.getProperties());
        Map<String, String> update = new HashMap<>();
        update.put(ExternalCatalog.META_NAMES_MAPPING, "not-json");
        Assert.assertThrows(RuntimeException.class,
                () -> jdbcExternalCatalog.validatePropertiesBeforeUpdate(original, update));
        Assert.assertEquals(original, jdbcExternalCatalog.getProperties());
    }

    @Test
    public void testMysqlCreateUrlPolicy() throws DdlException {
        String base = "jdbc:mysql://db.example/app";
        Map<String, String> properties = mysqlProperties();
        String aliasKey = JdbcResource.JDBC_PROPERTIES_PREFIX + JdbcResource.JDBC_URL;
        String originalUrl = base + "?socketTimeout=3000";
        properties.put(aliasKey, originalUrl);
        CreateCatalogCommand command = new CreateCatalogCommand("mysql_catalog", false, null, "", properties);

        String[] saved = Config.jdbc_mysql_restricted_url_parameters;
        Config.jdbc_mysql_restricted_url_parameters = new String[] {"allowLoadLocalInfile", "socketTimeout"};
        try {
            DdlException error = Assert.assertThrows(DdlException.class,
                    () -> CatalogFactory.createFromCommand(1L, command));
            Assert.assertEquals("MySQL jdbc_url disallows socketTimeout", error.getDetailMessage());

            properties.put(JdbcResource.JDBC_URL, base + "?connectTimeout=5000#catalog-note");
            JdbcExternalCatalog created = (JdbcExternalCatalog) CatalogFactory.createFromCommand(1L, command);
            String expectedPrefix = base + "?allowLoadLocalInfile=false&connectTimeout=5000#catalog-note";
            Assert.assertTrue(created.getJdbcUrl().startsWith(expectedPrefix));
            Assert.assertEquals(created.getJdbcUrl(), created.constructEditLog().getProps().get(JdbcResource.JDBC_URL));
            Assert.assertEquals(originalUrl, properties.get(aliasKey));
        } finally {
            Config.jdbc_mysql_restricted_url_parameters = saved;
        }
    }

    @Test
    public void testMysqlCreateAliasAndReplay() throws DdlException {
        String url = "jdbc:mysql://db.example/app?connectTimeout=5000";
        Map<String, String> properties = mysqlProperties();
        properties.put(JdbcResource.JDBC_PROPERTIES_PREFIX + JdbcResource.JDBC_URL, url);
        CreateCatalogCommand command = new CreateCatalogCommand("mysql_catalog", false, null, "", properties);
        JdbcExternalCatalog created = (JdbcExternalCatalog) CatalogFactory.createFromCommand(1L, command);
        Assert.assertTrue(created.getJdbcUrl().startsWith(url + "&allowLoadLocalInfile=false"));

        JdbcExternalCatalog legacy = new JdbcExternalCatalog(2L, "legacy_catalog", null, properties, "");
        JdbcExternalCatalog replayed = (JdbcExternalCatalog) CatalogFactory.createFromLog(legacy.constructEditLog());
        Assert.assertEquals(legacy.getJdbcUrl(), replayed.getJdbcUrl());
        Assert.assertFalse(replayed.getJdbcUrl().contains("allowLoadLocalInfile"));
    }

    private static Map<String, String> mysqlProperties() {
        return new HashMap<>(ImmutableMap.of("type", "jdbc", JdbcResource.DRIVER_URL, "mysql-example.jar",
                JdbcResource.DRIVER_CLASS, "com.mysql.cj.jdbc.Driver"));
    }

    @Test
    public void replayJdbcCatalogTest() throws DdlException {
        jdbcExternalCatalog.getCatalogProperty().addProperty(JdbcResource.CONNECTION_POOL_MIN_SIZE, "1");
        JdbcExternalCatalog replayJdbcCatalog = (JdbcExternalCatalog) CatalogFactory.createFromLog(
                jdbcExternalCatalog.constructEditLog());
        Map<String, String> properties = replayJdbcCatalog.getProperties();
        Assert.assertEquals("1", properties.get("connection_pool_min_size"));
        Map<String, String> newProperties = Maps.newHashMap();
        newProperties.put(JdbcResource.CONNECTION_POOL_MIN_SIZE, "2");
        jdbcExternalCatalog.getCatalogProperty().modifyCatalogProps(newProperties);
        jdbcExternalCatalog.notifyPropertiesUpdated(newProperties);
        JdbcExternalCatalog replayJdbcCatalog2 = (JdbcExternalCatalog) CatalogFactory.createFromLog(
                jdbcExternalCatalog.constructEditLog());
        Map<String, String> properties2 = replayJdbcCatalog2.getProperties();
        Assert.assertEquals("2", properties2.get("connection_pool_min_size"));
    }

    @Test
    public void checkPropertiesTest() {
        jdbcExternalCatalog.getCatalogProperty().addProperty(JdbcResource.ONLY_SPECIFIED_DATABASE, "1");
        Exception exception1 = Assert.assertThrows(DdlException.class, () -> jdbcExternalCatalog.checkProperties());
        Assert.assertEquals("errCode = 2, detailMessage = only_specified_database must be true or false",
                exception1.getMessage());

        jdbcExternalCatalog.getCatalogProperty().addProperty(JdbcResource.ONLY_SPECIFIED_DATABASE, "true");
        jdbcExternalCatalog.getCatalogProperty().addProperty(ExternalCatalog.LOWER_CASE_META_NAMES, "1");
        Exception exception2 = Assert.assertThrows(DdlException.class, () -> jdbcExternalCatalog.checkProperties());
        Assert.assertEquals("errCode = 2, detailMessage = lower_case_meta_names must be true or false",
                exception2.getMessage());

        jdbcExternalCatalog.getCatalogProperty().addProperty(JdbcResource.ONLY_SPECIFIED_DATABASE, "false");
        jdbcExternalCatalog.getCatalogProperty().addProperty(ExternalCatalog.LOWER_CASE_META_NAMES, "false");
        jdbcExternalCatalog.getCatalogProperty().addProperty(ExternalCatalog.INCLUDE_DATABASE_LIST, "db1,db2");
        DdlException exceptione3 = Assert.assertThrows(DdlException.class, () -> jdbcExternalCatalog.checkProperties());
        Assert.assertEquals(
                "errCode = 2, detailMessage = include_database_list and exclude_database_list cannot be set when only_specified_database is false",
                exceptione3.getMessage());

    }

    @Test
    public void testRejectsReservedInternalDatabaseNames() {
        jdbcExternalCatalog.getCatalogProperty().addProperty(
                ExternalCatalog.INCLUDE_INTERNAL_DATABASE_LIST, "performance_schema,mysql");
        DdlException exception = Assert.assertThrows(DdlException.class,
                () -> jdbcExternalCatalog.checkProperties());
        Assert.assertTrue(exception.getMessage().contains("mysql"));
    }

    @Test
    public void testRejectsInternalOnlyDatabaseSelection() {
        jdbcExternalCatalog.getCatalogProperty().addProperty(JdbcResource.ONLY_SPECIFIED_DATABASE, "true");
        jdbcExternalCatalog.getCatalogProperty().addProperty(
                ExternalCatalog.INCLUDE_INTERNAL_DATABASE_LIST, "performance_schema");
        DdlException exception = Assert.assertThrows(DdlException.class,
                () -> jdbcExternalCatalog.checkProperties());
        Assert.assertTrue(exception.getMessage().contains("requires include_database_list"));
    }

    @Test
    public void testDriverUrlSecurityRule() throws DdlException {
        Assert.assertThrows(DdlException.class,
                () -> JdbcExternalCatalog.checkDriverUrlSecurityRule("../evil.jar"));
        Assert.assertThrows(DdlException.class,
                () -> JdbcExternalCatalog.checkDriverUrlSecurityRule("sub/dir/driver.jar"));
        Assert.assertThrows(DdlException.class,
                () -> JdbcExternalCatalog.checkDriverUrlSecurityRule("driver.jar; rm -rf /"));
        Assert.assertThrows(DdlException.class,
                () -> JdbcExternalCatalog.checkDriverUrlSecurityRule(
                        "file:///opt/doris/plugins/jdbc_drivers/../../etc/evil.jar"));
        Assert.assertThrows(DdlException.class,
                () -> JdbcExternalCatalog.checkDriverUrlSecurityRule("http://host/a/../b.jar"));
        Assert.assertThrows(DdlException.class,
                () -> JdbcExternalCatalog.checkDriverUrlSecurityRule(
                        "file:///opt/doris/plugins/jdbc_drivers/%2e%2e/%2e%2e/etc/evil.jar"));

        JdbcExternalCatalog.checkDriverUrlSecurityRule("mysql-connector-j-8.4.0.jar");
        JdbcExternalCatalog.checkDriverUrlSecurityRule(
                "https://bucket.s3.amazonaws.com/regression/jdbc_driver/mysql-connector-j-8.4.0.jar");
        JdbcExternalCatalog.checkDriverUrlSecurityRule(
                "file:///opt/doris/plugins/jdbc_drivers/mysql-connector-j-8.4.0.jar");
    }
}
