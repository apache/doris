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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.JdbcResource;
import org.apache.doris.catalog.ResourceMgr;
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
import org.mockito.MockedStatic;
import org.mockito.Mockito;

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
    public void testMysqlCreatePreparesEffectiveUrl() throws DdlException {
        String[] original = Config.jdbc_mysql_restricted_url_parameters;
        try {
            Config.jdbc_mysql_restricted_url_parameters = new String[] {"allowLoadLocalInfile", "socketTimeout"};
            String alias = "jdbc." + JdbcResource.JDBC_URL;
            String url = "jdbc:mysql://db.invalid/app?connectTimeout=1000#catalog-note";
            String restricted = "jdbc:mysql://db.invalid/app?socketTimeout=2000";
            Map<String, String> properties = new HashMap<>(ImmutableMap.of(
                    "type", "jdbc", JdbcResource.JDBC_URL, url, alias, restricted));
            CreateCatalogCommand create = new CreateCatalogCommand("jdbc_ctl", false, null, "", properties);

            JdbcExternalCatalog catalog = (JdbcExternalCatalog) CatalogFactory.createFromCommand(2L, create);
            String expected = "jdbc:mysql://db.invalid/app?allowLoadLocalInfile=false&connectTimeout=1000#catalog-note";
            Assert.assertTrue(catalog.getJdbcUrl().startsWith(expected + "&"));
            Assert.assertTrue(catalog.getJdbcUrl().contains("yearIsDateType=false"));
            Assert.assertEquals(catalog.getJdbcUrl(), catalog.constructEditLog().getProps().get(JdbcResource.JDBC_URL));
            Assert.assertEquals(url, properties.get(JdbcResource.JDBC_URL));

            properties.remove(JdbcResource.JDBC_URL);
            DdlException error = Assert.assertThrows(DdlException.class,
                    () -> CatalogFactory.createFromCommand(2L, create));
            Assert.assertEquals("MySQL jdbc_url disallows socketTimeout", error.getDetailMessage());

            properties.put(alias, "jdbc:mysql://db.invalid/app");
            JdbcExternalCatalog fromAlias = (JdbcExternalCatalog) CatalogFactory.createFromCommand(2L, create);
            Assert.assertTrue(fromAlias.getJdbcUrl()
                    .startsWith("jdbc:mysql://db.invalid/app?allowLoadLocalInfile=false&"));
            Assert.assertFalse(fromAlias.getProperties().containsKey(alias));

            Env env = Mockito.mock(Env.class);
            ResourceMgr resourceMgr = Mockito.mock(ResourceMgr.class);
            Mockito.when(env.getResourceMgr()).thenReturn(resourceMgr);
            JdbcResource resource = new JdbcResource("legacy_jdbc");
            Mockito.when(resourceMgr.getResource("legacy_jdbc")).thenReturn(resource);
            try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
                mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
                CreateCatalogCommand fromResource =
                        new CreateCatalogCommand("jdbc_ctl", false, "legacy_jdbc", "",
                                ImmutableMap.of(alias, restricted));
                DdlException legacyError = Assert.assertThrows(DdlException.class,
                        () -> CatalogFactory.createFromCommand(2L, fromResource));
                Assert.assertEquals("MySQL jdbc_url disallows socketTimeout", legacyError.getDetailMessage());
            }
        } finally {
            Config.jdbc_mysql_restricted_url_parameters = original;
        }
    }

    @Test
    public void testMysqlAlterPreparesAliasWhenCanonicalUrlIsAbsent() throws DdlException {
        String alias = "jdbc." + JdbcResource.JDBC_URL;
        String url = "jdbc:mysql://db.invalid/app";
        Map<String, String> updates = ImmutableMap.of(alias, url);
        Assert.assertEquals(ImmutableMap.of(JdbcResource.JDBC_URL, url + "?allowLoadLocalInfile=false"),
                JdbcExternalCatalog.prepareAlterUrlProperties(
                        ImmutableMap.of(alias, "jdbc:mysql://db.invalid/old"), updates));
        Assert.assertEquals(url, updates.get(alias));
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
