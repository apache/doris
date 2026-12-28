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

package org.apache.doris.connector;

import org.apache.doris.common.Config;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.HashMap;
import java.util.Map;

/**
 * Tests the fe-core override of the cross-plugin sibling-connector seam
 * ({@link DefaultConnectorContext#createSiblingConnector}). The override must build the sibling through the shared
 * {@link ConnectorFactory}/{@link ConnectorPluginManager} (so the sibling loads in the requested type's own plugin
 * classloader) and pass THIS context through unchanged (so the sibling reuses the caller catalog's id/auth/storage).
 *
 * <p>Recording providers also verify that driver policy failures happen before a sibling is constructed.
 */
public class DefaultConnectorContextSiblingTest {

    private String savedSecurePath;
    private String[] savedWhiteList;

    @BeforeEach
    void setUp() {
        savedSecurePath = Config.jdbc_driver_secure_path;
        savedWhiteList = Config.jdbc_driver_url_white_list;
        Config.jdbc_driver_secure_path = "*";
        Config.jdbc_driver_url_white_list = new String[0];
    }

    @AfterEach
    void tearDown() {
        Config.jdbc_driver_secure_path = savedSecurePath;
        Config.jdbc_driver_url_white_list = savedWhiteList;
        // The plugin manager is a process-wide static; reset it so this test does not leak the recording fake
        // provider into any other test that shares the ConnectorFactory singleton.
        ConnectorFactory.clearPluginManager();
    }

    @Test
    void createSiblingConnector_buildsViaFactory_passesPropsAndThisContext() {
        RecordingProvider provider = new RecordingProvider("iceberg");
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(provider);
        ConnectorFactory.initPluginManager(manager);

        DefaultConnectorContext ctx = new DefaultConnectorContext("hms_catalog", 42L);
        Map<String, String> props = new HashMap<>();
        props.put("iceberg.catalog.type", "hms");
        props.put("hive.metastore.uris", "thrift://host:9083");

        Connector sibling = ctx.createSiblingConnector("iceberg", props);

        Assertions.assertNotNull(sibling, "sibling must be built when a provider matches the type");
        Assertions.assertSame(provider.lastConnector, sibling,
                "the sibling must be exactly the connector the matching provider produced");
        Assertions.assertSame(props, provider.lastProperties,
                "the caller-synthesized properties must be forwarded to the sibling provider unchanged");
        Assertions.assertSame(ctx, provider.lastContext,
                "the gateway's own context (this) must be passed to the sibling so it shares id/auth/storage");
    }

    @Test
    void createSiblingConnector_returnsNull_whenNoProviderMatches() {
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(new RecordingProvider("iceberg"));
        ConnectorFactory.initPluginManager(manager);

        DefaultConnectorContext ctx = new DefaultConnectorContext("hms_catalog", 42L);
        // A gateway asking for a type no registered provider serves: fe-core returns null (connector-agnostic);
        // the gateway caller is the one that fails loud. Here the only provider serves "iceberg", not "paimon".
        Connector sibling = ctx.createSiblingConnector("paimon", new HashMap<>());

        Assertions.assertNull(sibling, "no matching provider must yield null, not an exception");
    }

    @Test
    void createSiblingConnector_returnsNull_whenPluginManagerUninitialized() {
        // No initPluginManager -> ConnectorFactory has no manager -> null (never throws). Mirrors the pre-flip
        // reality where a connector context may exist before/without the plugin manager being wired.
        ConnectorFactory.clearPluginManager();

        DefaultConnectorContext ctx = new DefaultConnectorContext("hms_catalog", 42L);
        Connector sibling = ctx.createSiblingConnector("iceberg", new HashMap<>());

        Assertions.assertNull(sibling, "uninitialized plugin manager must yield null, not an exception");
    }

    @ParameterizedTest
    @CsvSource({"paimon,paimon.jdbc.driver_url", "paimon,jdbc.driver_url",
            "iceberg,iceberg.jdbc.driver_url", "jdbc,driver_url", "jdbc,jdbc.driver_url"})
    void siblingRejectsDriverOutsideOperatorSecurePath(String type, String key) {
        Config.jdbc_driver_secure_path = "/opt/doris/jdbc_drivers";
        RecordingProvider provider = registerDriverProvider(type);
        Map<String, String> properties = driverProperties(type, key, "https://drivers.example/probe.jar");

        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> new DefaultConnectorContext("gateway", 42L).createSiblingConnector(type, properties));

        Assertions.assertTrue(failure.getMessage().contains("allowed paths"), failure.getMessage());
        Assertions.assertNull(provider.lastConnector, "rejected properties must never reach provider.create");
    }

    @ParameterizedTest
    @CsvSource({"paimon.jdbc.driver_url,file:///opt/drivers/../probe.jar",
            "jdbc.driver_url,file:///opt/drivers/%2e%2e/probe.jar",
            "paimon.jdbc.driver_url,bad name.jar", "jdbc.driver_url,subdir/probe.jar"})
    void siblingRejectsUnsafeDriverEvenWithWildcardSecurePath(String key, String driverUrl) {
        RecordingProvider provider = registerDriverProvider("paimon");
        Map<String, String> properties = driverProperties("paimon", key, driverUrl);

        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> new DefaultConnectorContext("gateway", 42L).createSiblingConnector("paimon", properties));

        Assertions.assertTrue(failure.getMessage().contains("Invalid driver_url"), failure.getMessage());
        Assertions.assertNull(provider.lastConnector);
    }

    @Test
    void siblingRejectsDriverOutsideOperatorWhiteList() {
        Config.jdbc_driver_url_white_list = new String[] {"https://drivers.example/allowed.jar"};
        RecordingProvider provider = registerDriverProvider("paimon");
        Map<String, String> properties = driverProperties(
                "paimon", "paimon.jdbc.driver_url", "https://drivers.example/probe.jar");

        Assertions.assertThrows(DorisConnectorException.class,
                () -> new DefaultConnectorContext("gateway", 42L).createSiblingConnector("paimon", properties));
        Assertions.assertNull(provider.lastConnector);
    }

    @Test
    void siblingChecksTheNormalizedJdbcFlavor() {
        Config.jdbc_driver_secure_path = "/opt/doris/jdbc_drivers";
        RecordingProvider provider = registerDriverProvider("paimon");
        Map<String, String> properties = driverProperties(
                "paimon", "paimon.jdbc.driver_url", "https://drivers.example/probe.jar");
        properties.put("paimon.catalog.type", " JDBC ");

        Assertions.assertThrows(DorisConnectorException.class,
                () -> new DefaultConnectorContext("gateway", 42L).createSiblingConnector("paimon", properties));
        Assertions.assertNull(provider.lastConnector);
    }

    @Test
    void siblingAcceptsDriverAllowedByBothOperatorPolicies() {
        String driverUrl = "https://drivers.example/allowed.jar";
        Config.jdbc_driver_secure_path = "https://drivers.example/";
        Config.jdbc_driver_url_white_list = new String[] {driverUrl};
        RecordingProvider provider = registerDriverProvider("paimon");
        Map<String, String> properties = driverProperties("paimon", "paimon.jdbc.driver_url", driverUrl);
        properties.put("paimon.catalog.type", " JDBC ");
        properties.put("paimon.jdbc.driver_url", " " + driverUrl + " ");

        Connector sibling = new DefaultConnectorContext("gateway", 42L).createSiblingConnector("paimon", properties);

        Assertions.assertNotNull(sibling);
        Assertions.assertSame(provider.lastConnector, sibling);
        Assertions.assertSame(properties, provider.lastProperties);
    }

    @Test
    void siblingIgnoresInactiveAndAbsentDriverUrls() {
        Config.jdbc_driver_secure_path = "/opt/doris/jdbc_drivers";
        registerDriverProvider("paimon");
        Map<String, String> properties = driverProperties(
                "paimon", "paimon.jdbc.driver_url", "https://drivers.example/unused.jar");
        properties.put("paimon.catalog.type", "filesystem");
        Assertions.assertNotNull(new DefaultConnectorContext("gateway", 42L)
                .createSiblingConnector("paimon", properties));

        properties.clear();
        properties.put("paimon.catalog.type", "jdbc");
        Assertions.assertNotNull(new DefaultConnectorContext("gateway", 43L)
                .createSiblingConnector("paimon", properties));
    }

    private static Map<String, String> driverProperties(String type, String key, String driverUrl) {
        Map<String, String> properties = new HashMap<>();
        properties.put(type + ".catalog.type", "jdbc");
        properties.put(key, driverUrl);
        return properties;
    }

    private static RecordingProvider registerDriverProvider(String type) {
        RecordingProvider provider = new RecordingProvider(type);
        if ("paimon".equals(type)) {
            provider.surface = ConnectorSecuritySurface.ofJdbcDriverUrls(
                    "paimon.catalog.type", "paimon.jdbc.driver_url", "jdbc.driver_url");
        } else if ("iceberg".equals(type)) {
            provider.surface = ConnectorSecuritySurface.ofJdbcDriverUrls(
                    "iceberg.catalog.type", "iceberg.jdbc.driver_url");
        } else {
            provider.surface = ConnectorSecuritySurface.ofJdbcDriverUrls(null, "driver_url", "jdbc.driver_url");
        }
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(provider);
        ConnectorFactory.initPluginManager(manager);
        return provider;
    }

    /** A ConnectorProvider that records the exact args of its last {@code create} call and the connector it made. */
    private static final class RecordingProvider implements ConnectorProvider {
        private final String type;
        private Map<String, String> lastProperties;
        private ConnectorContext lastContext;
        private Connector lastConnector;
        private ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY;

        RecordingProvider(String type) {
            this.type = type;
        }

        @Override
        public String getType() {
            return type;
        }

        @Override
        public ConnectorSecuritySurface securitySurface() {
            return surface;
        }

        @Override
        public Connector create(Map<String, String> properties, ConnectorContext context) {
            this.lastProperties = properties;
            this.lastContext = context;
            this.lastConnector = new RecordingConnector();
            return lastConnector;
        }
    }

    /** A minimal Connector — every method uses its SPI default; identity is all the test asserts on. */
    private static final class RecordingConnector implements Connector {
        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return null;
        }
    }
}
