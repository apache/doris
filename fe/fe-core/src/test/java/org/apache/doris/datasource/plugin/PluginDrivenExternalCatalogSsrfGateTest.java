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

package org.apache.doris.datasource.plugin;

import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.connector.CatalogEndpointSecurity;
import org.apache.doris.connector.ConnectorFactory;
import org.apache.doris.connector.ConnectorPluginManager;
import org.apache.doris.connector.fluss.FlussConnectorProvider;
import org.apache.doris.connector.hive.HiveConnectorProvider;
import org.apache.doris.connector.iceberg.IcebergConnectorProvider;
import org.apache.doris.connector.jdbc.JdbcConnectorProvider;
import org.apache.doris.connector.paimon.PaimonConnectorProvider;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.trino.TrinoConnectorProvider;
import org.apache.doris.filesystem.hdfs.OssHdfsFileSystemProvider;
import org.apache.doris.filesystem.oss.OssFileSystemProvider;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.fs.FileSystemPluginManager;

import com.google.common.net.HostAndPort;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * CREATE / ALTER CATALOG must apply the operator's SSRF policy to every user-supplied endpoint the FE would
 * connect to, rejecting an intranet target. This mirrors {@link PluginDrivenExternalCatalogDriverUrlGateTest}:
 * the judgment is delegated to the third-party {@code SecurityChecker} SDK (absent in CI, so a recording
 * fake stands in), the checked endpoint keys are the ones the connector declares through
 * {@code ConnectorSecuritySurface} (looked up through the registered provider), the
 * gate runs on CREATE ({@code checkWhenCreating}) and the {@code !isReplay} ALTER path
 * ({@code validatePropertiesBeforeUpdate}) but never on replay, and it is a no-op when no checker is
 * installed.
 */
public class PluginDrivenExternalCatalogSsrfGateTest {

    private RecordingChecker checker;
    private FileSystemPluginManager previousFileSystemManager;

    @BeforeEach
    public void setUp() {
        checker = new RecordingChecker();
        SecurityChecker.setInstanceForTest(checker);
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(new HiveConnectorProvider() {
            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                throw new AssertionError("Security-surface lookup must not initialize a connector");
            }
        });
        manager.registerProvider(new IcebergConnectorProvider() {
            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                throw new AssertionError("Security-surface lookup must not initialize a connector");
            }
        });
        manager.registerProvider(new TrinoConnectorProvider());
        manager.registerProvider(new FlussConnectorProvider());
        manager.registerProvider(new JdbcConnectorProvider());
        manager.registerProvider(new PaimonConnectorProvider());
        manager.registerProvider(new ConnectorProvider() {
            @Override
            public String getType() {
                return "mongodb";
            }

            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                throw new AssertionError("MongoDB construction must follow endpoint admission");
            }

            @Override
            public ConnectorSecuritySurface securitySurface() {
                // Mirrors MongoConnectorProvider without adding the optional plugin to fe-core's test closure.
                return ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri");
            }
        });
        ConnectorFactory.initPluginManager(manager);
        previousFileSystemManager = FileSystemFactory.getPluginManager();
        FileSystemPluginManager fileSystems = new FileSystemPluginManager();
        fileSystems.registerProvider(new OssFileSystemProvider());
        fileSystems.registerProvider(new OssHdfsFileSystemProvider());
        FileSystemFactory.initPluginManager(fileSystems);
    }

    @AfterEach
    public void tearDown() {
        // Revert to the Config-driven singleton so a reused surefire fork is not left with the fake.
        SecurityChecker.setInstanceForTest(null);
        FileSystemFactory.initPluginManager(previousFileSystemManager);
        // An empty manager, not null: a null singleton would make later tests' ConnectorFactory calls
        // silently no-op instead of fail (same shape as the sibling driver-url gate test's tearDown).
        ConnectorFactory.initPluginManager(new ConnectorPluginManager());
    }

    // ---- static helper: endpoint parsing ----

    @Test
    public void parseEndpointExtractsHostAndPort() {
        HostAndPort schemed = parseEndpoint("thrift://host1:9083");
        Assertions.assertNotNull(schemed);
        Assertions.assertEquals("host1", schemed.getHost());
        Assertions.assertEquals(9083, schemed.getPort());

        HostAndPort bare = parseEndpoint("host2:9083");
        Assertions.assertNotNull(bare);
        Assertions.assertEquals("host2", bare.getHost());
        Assertions.assertEquals(9083, bare.getPort());
    }

    @Test
    public void parseEndpointReturnsNullWhenNoHostPort() {
        Assertions.assertNull(parseEndpoint(""));
        Assertions.assertNull(parseEndpoint("thrift://host-without-port"));
        Assertions.assertNull(parseEndpoint("thrift://"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"thrift://host1:9083?ignored", "thrift://host1:9083#ignored",
            "thrift://user@host1:9083", "thrift://user:password@host1:9083/path?ignored#ignored",
            "thrift://host1:9083/path", "host1:9083/path"})
    public void parseEndpointUsesUriDestination(String endpoint) {
        HostAndPort parsed = parseEndpoint(endpoint);
        Assertions.assertNotNull(parsed);
        Assertions.assertEquals("host1", parsed.getHost());
        Assertions.assertEquals(9083, parsed.getPort());
    }

    /**
     * An http or https client connects to its scheme's default port when the URI names none, as a REST catalog
     * URI such as https://host/ns usually does, so that is the destination to probe.
     */
    @ParameterizedTest
    @CsvSource({"http://host1/ns, host1, 80", "http://host1, host1, 80", "HTTP://host1/, host1, 80",
            "https://host1/v1, host1, 443", "https://user@host1/v1?ignored#ignored, host1, 443",
            "http://[::1]/ns, ::1, 80", "https://host1:8443/v1, host1, 8443"})
    public void parseEndpointUsesTheDefaultPortOfAWebScheme(String endpoint, String host, int port) {
        HostAndPort parsed = parseEndpoint(endpoint);
        Assertions.assertNotNull(parsed, endpoint);
        Assertions.assertEquals(host, parsed.getHost());
        Assertions.assertEquals(port, parsed.getPort());
    }

    @ParameterizedTest
    @ValueSource(strings = {"thrift://[::1]:9083", "thrift://user@[::1]:9083?ignored#ignored", "[::1]:9083"})
    public void parseEndpointPreservesIpv6Destination(String endpoint) {
        HostAndPort parsed = parseEndpoint(endpoint);
        Assertions.assertNotNull(parsed);
        Assertions.assertEquals("::1", parsed.getHost());
        Assertions.assertEquals(9083, parsed.getPort());
    }

    @Test
    public void alterTrinoChecksAStoredProxyHostWhenThePortActivatesIt() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "trino-connector", "trino.connector.name", "hive",
                "trino.hive.metastore.uri", "thrift://public.example.com:9083",
                "trino.hive.s3.proxy.host", "127.0.0.1", "trino.hive.s3.proxy.port", "0");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(current,
                Map.of("trino.hive.s3.proxy.port", "9443")));
        Assertions.assertEquals(List.of("public.example.com:9083", "127.0.0.1:9443"), checker.probed);
        Assertions.assertEquals("0", catalog.getProperties().get("trino.hive.s3.proxy.port"));
    }

    @Test
    public void alterTrinoRechecksTheStoredTupleWhenOnlyProtocolChanges() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "trino-connector", "trino.connector.name", "hive",
                "trino.hive.metastore.uri", "thrift://public.example.com:9083",
                "trino.hive.s3.proxy.host", "127.0.0.1", "trino.hive.s3.proxy.port", "9443");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(current,
                Map.of("trino.hive.s3.proxy.protocol", "HTTP")));
        Assertions.assertEquals(List.of("public.example.com:9083", "127.0.0.1:9443"), checker.probed);
    }

    @Test
    public void alterFlussChecksNestedStorageBeforePublishingTheCandidate() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "fluss", "fluss.bootstrap.servers", "public.example.com:9123",
                "fluss.lake.paimon.warehouse", "/warehouse",
                "fluss.lake.paimon.fs.defaultFS", "hdfs://public.example.com:8020");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(current,
                Map.of("fluss.lake.paimon.fs.defaultFS", "hdfs://127.0.0.1:8020")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8020"));
        Assertions.assertEquals("hdfs://public.example.com:8020",
                catalog.getProperties().get("fluss.lake.paimon.fs.defaultFS"));
    }

    @Test
    public void disabledPolicyPreservesTrinoProcessPortFallbackOnAlter() throws Exception {
        checker.enabled = false;
        Map<String, String> current = Map.of("type", "trino-connector", "trino.connector.name", "hive",
                "trino.hive.metastore.uri", "thrift://public.example.com:9083",
                "trino.hive.s3.proxy.host", "127.0.0.1");
        new TestCatalog(current).validatePropertiesBeforeUpdate(current, Map.of("comment", "updated"));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    public void disabledPolicyDoesNotProjectAnUntouchedDlfEndpointOnAlter() throws Exception {
        checker.enabled = false;
        FileSystemPluginManager fileSystems = new FileSystemPluginManager();
        fileSystems.registerProvider(new OssFileSystemProvider());
        FileSystemFactory.initPluginManager(fileSystems);
        Map<String, String> current = icebergDlf();
        current.remove("oss.endpoint");
        current.put("fs.oss.support", "true");
        current.put("oss.hdfs.enabled", "true");
        current.put("dlf.endpoint", "https://dlf-vpc.test-region.aliyuncs.com");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertTrue(Assertions.assertDoesNotThrow(
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("comment", "updated"))));
        Assertions.assertTrue(checker.probed.isEmpty());
        Assertions.assertEquals("true", catalog.getProperties().get("oss.hdfs.enabled"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl"})
    public void createJdbcChecksTlsStoresBeforeDriverPreValidation(String key) throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(jdbc("jdbc:mysql://public.example.com/db?sslMode=VERIFY_IDENTITY&"
                + key + "=http://127.0.0.1:9000/keys"));
        Mockito.doThrow(new AssertionError("Driver pre-validation must follow TLS-store admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        DdlException error = Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl"})
    public void alterJdbcRejectsTlsStoreRepointingWithoutChangingItsUrl(String key) {
        checker.intranetHost = "127.0.0.1";
        String original = "jdbc:mysql://public.example.com/db?sslMode=VERIFY_IDENTITY";
        Map<String, String> current = jdbc(original);
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(current,
                Map.of("jdbc_url", original + "&" + key + "=http://127.0.0.1:9000/keys")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
        Assertions.assertEquals(original, catalog.getProperties().get("jdbc_url"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc.clientCertificateKeyStoreUrl", "paimon.jdbc.trustCertificateKeyStoreUrl",
            "PAIMON.jdbc.clientCertificateKeyStoreUrl"})
    public void alterPaimonChecksSuppliedTlsStorePropertiesBeforePublishingThem(String key) {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "paimon", "paimon.catalog.type", "jdbc",
                "warehouse", "file:///fixtures/lake", "paimon.jdbc.uri", "jdbc:mysql://public.example.com/db");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(current,
                Map.of(key, "http://127.0.0.1:9000/keys")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
        Assertions.assertFalse(catalog.getProperties().containsKey(key));
    }

    @Test
    public void alterIcebergChecksAStoredTlsStoreWhenSuppliedSslModeActivatesIt() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "iceberg", "iceberg.catalog.type", "jdbc",
                "iceberg.jdbc.uri", "jdbc:mysql://public.example.com/db?sslMode=DISABLED",
                "iceberg.jdbc.driver_url", "fixture.jar", "iceberg.jdbc.driver_class", "com.mysql.cj.jdbc.Driver",
                "iceberg.jdbc.catalog_name", "fixture_catalog", "warehouse", "file:///fixtures/lake",
                "jdbc.sslMode", "DISABLED", "jdbc.clientCertificateKeyStoreUrl", "http://127.0.0.1:9000/keys");
        TestCatalog catalog = new TestCatalog(current);
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("jdbc.sslMode", "VERIFY_CA")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"), error.getMessage());
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"), error.getMessage());
        Assertions.assertEquals("DISABLED", catalog.getProperties().get("jdbc.sslMode"));
    }

    @Test
    public void suppliedTlsStoreSecretsStayMaskedWhenTheOptionalNamePatternIsDisabled() {
        String original = Config.datasource_sensitive_property_pattern;
        try {
            Config.datasource_sensitive_property_pattern = "(?!)";
            for (String prefix : List.of("jdbc.", "paimon.jdbc.", "PAIMON.jdbc.")) {
                for (String suffix : List.of("clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl",
                        "clientCertificateKeyStorePassword", "trustCertificateKeyStorePassword", "serverSslCert",
                        "keyStore", "trustStore", "keyStorePassword", "trustStorePassword", "keyPassword",
                        "SERVERSSLCERT", "KEYSTORE")) {
                    Assertions.assertEquals("*XXX", DatasourcePrintableMap.redactProperty(prefix + suffix,
                            "URL:https://fixture:secret@store.example.com/keys"), prefix + suffix);
                }
            }
        } finally {
            Config.datasource_sensitive_property_pattern = original;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"proxyHTTP=true&proxyHostName=127.0.0.1&proxyPort=9000",
            "proxyHostName=127.0.0.1"})
    public void createHanaRejectsUnmodeledProxyRoutingBeforeDriverPreValidation(String query) throws Exception {
        TestCatalog catalog = new TestCatalog(hana("jdbc:sap://public.example.com:443/?" + query));
        Mockito.doThrow(new AssertionError("Driver pre-validation must follow proxy admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        DdlException error = Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"proxyHTTP=true&proxyHostName=127.0.0.1&proxyPort=9000",
            "proxyHostName=127.0.0.1"})
    public void alterHanaRejectsProxyRoutingWithoutPublishingItsUrl(String query) {
        String original = "jdbc:sap://public.example.com:443/";
        Map<String, String> current = hana(original);
        TestCatalog catalog = new TestCatalog(current);
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("jdbc_url", original + "?" + query)));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertEquals(original, catalog.getProperties().get("jdbc_url"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.rest.uri", "paimon.rest.dlf.token-ecs-metadata-url",
            "paimon.rest.dlf.oss-endpoint"})
    public void createFlussChecksDirectGatewayRestOptionsBeforePreValidation(String key) throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(Map.of("type", "fluss", "fluss.bootstrap.servers",
                "public.example.com:9123", key, "http://127.0.0.1:9000/service"));
        Mockito.doThrow(new AssertionError("Fluss pre-validation must follow gateway REST admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        DdlException error = Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.rest.uri", "paimon.rest.dlf.token-ecs-metadata-url",
            "paimon.rest.dlf.oss-endpoint"})
    public void alterFlussRejectsDirectGatewayRestOptionsBeforePublishingThem(String key) {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "fluss", "fluss.bootstrap.servers",
                "public.example.com:9123", "paimon.rest.uri", "https://gateway.example.com");
        TestCatalog catalog = new TestCatalog(current);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, "http://127.0.0.1:9000")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @Test
    public void alterFlussRevalidatesAStoredDirectGatewayUri() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "fluss", "fluss.bootstrap.servers",
                "public.example.com:9123", "paimon.rest.uri", "http://127.0.0.1:9000");
        TestCatalog catalog = new TestCatalog(current);
        DdlException error = Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(
                current, Map.of("fluss.bootstrap.servers", "updated.example.com:9123")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
        Assertions.assertEquals("public.example.com:9123", catalog.getProperties().get("fluss.bootstrap.servers"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc.proxyHostName", "paimon.jdbc.proxyHostName", "PAIMON.jdbc.PROXYHOSTNAME"})
    public void alterPaimonRejectsSuppliedHanaProxyHostsBeforePublishingThem(String key) {
        Map<String, String> current = Map.of("type", "paimon", "paimon.catalog.type", "jdbc",
                "warehouse", "file:///fixtures/lake", "paimon.jdbc.uri", "jdbc:sap://public.example.com:443/");
        TestCatalog catalog = new TestCatalog(current);
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, "127.0.0.1")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertFalse(catalog.getProperties().containsKey(key));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.socksProxyHost|127.0.0.1",
            "iceberg|jdbc.socksProxyHost|''", "iceberg|jdbc.dnsSrv|true", "paimon|jdbc.socksProxyHost|''",
            "paimon|paimon.jdbc.socksProxyHost|127.0.0.1", "paimon|PAIMON.jdbc.socksProxyHost|''",
            "paimon|paimon.jdbc.dnsSrv|YES", "paimon|PAIMON.jdbc.dnsSrv|true"})
    public void createRejectsSuppliedMysqlRoutingBeforePreValidation(String type, String key, String value)
            throws Exception {
        Map<String, String> properties = new HashMap<>(jdbcWithMysqlUri(type));
        properties.put(key, value);
        TestCatalog catalog = new TestCatalog(properties);
        Mockito.doThrow(new AssertionError("Driver pre-validation must follow route admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        DdlException error = Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.socksProxyHost|127.0.0.1",
            "iceberg|jdbc.socksProxyHost|''", "iceberg|jdbc.dnsSrv|true", "paimon|jdbc.socksProxyHost|''",
            "paimon|paimon.jdbc.socksProxyHost|127.0.0.1", "paimon|PAIMON.jdbc.socksProxyHost|''",
            "paimon|paimon.jdbc.dnsSrv|YES", "paimon|PAIMON.jdbc.dnsSrv|true"})
    public void alterRejectsSuppliedMysqlRoutingBeforePublishingIt(String type, String key, String value) {
        Map<String, String> current = jdbcWithMysqlUri(type);
        TestCatalog catalog = new TestCatalog(current);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, value)));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"), error.getMessage());
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"jdbc|jdbc_url|jdbc:mariadb://public.example.com:3306/db?"
            + "sslMode=verify-ca&serverSslCert=http://127.0.0.1:9000/cert",
            "jdbc|jdbc_url|jdbc:oracle:thin:@//public.example.com:1521/db?"
                    + "oracle.net.socksProxyHost=127.0.0.1&oracle.net.socksProxyPort=9000",
            "iceberg|jdbc.serverSslCert|http://127.0.0.1:9000/cert",
            "paimon|paimon.jdbc.trustStore|http://127.0.0.1:9000/store",
            "paimon|PAIMON.jdbc.KEYSTORE|http://127.0.0.1:9000/store",
            "iceberg|jdbc.oracle.net.socksProxyHost|127.0.0.1",
            "paimon|paimon.jdbc.oracle.net.httpsProxyHost|127.0.0.1",
            "paimon|PAIMON.jdbc.oracle.net.socksProxyPort|9000"})
    public void createRejectsMariaDbAndOracleRoutesBeforePreValidation(String type, String key, String value)
            throws Exception {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = new HashMap<>(beforeDriverRoute(type, key, value));
        properties.put(key, value);
        TestCatalog catalog = new TestCatalog(properties);
        Mockito.doThrow(new AssertionError("Driver pre-validation must follow destination admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        DdlException error = Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"), error.getMessage());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"jdbc|jdbc_url|jdbc:mariadb://public.example.com:3306/db?"
            + "sslMode=verify-ca&serverSslCert=http://127.0.0.1:9000/cert",
            "jdbc|jdbc_url|jdbc:oracle:thin:@//public.example.com:1521/db?"
                    + "oracle.net.socksProxyHost=127.0.0.1&oracle.net.socksProxyPort=9000",
            "iceberg|jdbc.serverSslCert|http://127.0.0.1:9000/cert",
            "paimon|paimon.jdbc.trustStore|http://127.0.0.1:9000/store",
            "paimon|PAIMON.jdbc.KEYSTORE|http://127.0.0.1:9000/store",
            "iceberg|jdbc.oracle.net.socksProxyHost|127.0.0.1",
            "paimon|paimon.jdbc.oracle.net.httpsProxyHost|127.0.0.1",
            "paimon|PAIMON.jdbc.oracle.net.socksProxyPort|9000"})
    public void alterRejectsMariaDbAndOracleRoutesBeforePublication(String type, String key, String value) {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = beforeDriverRoute(type, key, value);
        TestCatalog catalog = new TestCatalog(current);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, value)));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"), error.getMessage());
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @Test
    public void addingMariaDbUriRechecksStoredNativeCertificate() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "paimon", "paimon.catalog.type", "filesystem",
                "warehouse", "file:///fixtures/lake", "jdbc.serverSslCert", "http://127.0.0.1:9000/cert");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(
                current, Map.of("paimon.catalog.type", "jdbc", "paimon.jdbc.uri", "jdbc:mariadb://public.example.com:3306/db")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"), error.getMessage());
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @Test
    public void changingMysqlToMariaDbRechecksStoredCaseInsensitiveStoreAlias() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri("paimon"));
        current.put("paimon.jdbc.trustCertificateKeyStoreURL", "http://127.0.0.1:9000/store");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(
                current, Map.of("paimon.jdbc.uri", "jdbc:mariadb://public.example.com:3306/db")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"), error.getMessage());
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.port", "iceberg|jdbc.PORT", "paimon|jdbc.port",
            "paimon|paimon.jdbc.port", "paimon|PAIMON.jdbc.PORT"})
    public void createChecksSuppliedMysqlPortsBeforePreValidation(String type, String key) throws Exception {
        checker.blockedPort = 1544;
        Map<String, String> properties = new HashMap<>(jdbcWithMysqlUri(type));
        properties.put(key, "1544");
        properties.put("test_connection", "false");
        TestCatalog catalog = new TestCatalog(properties);
        Mockito.doThrow(new AssertionError("Driver pre-validation must follow port admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        DdlException error = Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("public.example.com:1544"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.port", "iceberg|jdbc.PORT", "paimon|jdbc.port",
            "paimon|paimon.jdbc.port", "paimon|PAIMON.jdbc.PORT"})
    public void alterChecksSuppliedMysqlPortsBeforePublication(String type, String key) {
        checker.blockedPort = 1544;
        Map<String, String> current = jdbcWithMysqlUri(type);
        TestCatalog catalog = new TestCatalog(current);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, "1544")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("public.example.com:1544"));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    public void explicitMysqlPortsKeepInertSuppliedFallbacksCompatible(String type) {
        checker.blockedPort = 1544;
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri(type));
        current.put(type + ".jdbc.uri", "jdbc:mysql://public.example.com:3307/db");
        current.put("jdbc.port", "invalid");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Assertions.assertDoesNotThrow(() -> catalog.validatePropertiesBeforeUpdate(
                current, Map.of("jdbc.port", "1544")));
        Assertions.assertFalse(checker.probed.isEmpty());
        Assertions.assertTrue(checker.probed.stream().allMatch(peer -> peer.equals("public.example.com:3307")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    public void removingExplicitMysqlPortRechecksAStoredFallback(String type) {
        checker.blockedPort = 1544;
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri(type));
        current.put(type + ".jdbc.uri", "jdbc:mysql://public.example.com:3307/db");
        current.put("jdbc.port", "1544");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdate(
                current, Map.of(type + ".jdbc.uri", "jdbc:mysql://public.example.com/db")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.clientCertificateKeyStoreUrl",
            "iceberg|jdbc.trustCertificateKeyStoreUrl",
            "paimon|jdbc.clientCertificateKeyStoreUrl", "paimon|paimon.jdbc.clientCertificateKeyStoreUrl",
            "paimon|paimon.jdbc.trustCertificateKeyStoreUrl", "paimon|PAIMON.jdbc.trustCertificateKeyStoreUrl"})
    public void nativeMariaDbLocalAliasesSurviveCreateAndLaterAlter(String type, String key) {
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri(type));
        current.put(type + ".jdbc.uri", "jdbc:mariadb://public.example.com:3306/db");
        current.put(type + ".jdbc.driver_class", "org.mariadb.jdbc.Driver");
        current.put(key, "/fixtures/client.jks");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Assertions.assertDoesNotThrow(() -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, "client.jks")));
        Assertions.assertFalse(checker.probed.isEmpty());
        Assertions.assertTrue(checker.probed.stream().allMatch(peer -> peer.equals("public.example.com:3306")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.region", "AWS_REGION", "client.region"})
    public void createChecksRegionDerivedS3BeforePreValidation(String key) throws Exception {
        checker.intranetHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = new HashMap<>(jdbcWithMysqlUri("paimon"));
        properties.put("fs.s3.support", "true");
        properties.put(key, "us-east-1");
        properties.put("test_connection", "false");
        TestCatalog catalog = new TestCatalog(properties);
        Mockito.doThrow(new AssertionError("FileIO pre-validation must follow derived-peer admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        DdlException error = Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.region", "AWS_REGION", "client.region"})
    public void alterChecksRegionDerivedS3BeforePublication(String key) {
        checker.intranetHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri("paimon"));
        current.put("fs.s3.support", "true");
        current.put(key, "us-west-2");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, "us-east-1")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @Test
    public void clearingCanonicalRegionRechecksTheStoredFallbackAlias() {
        checker.intranetHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri("paimon"));
        current.put("fs.s3.support", "true");
        current.put("s3.region", "us-west-2");
        current.put("AWS_REGION", "us-east-1");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("s3.region", "")));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @Test
    public void paimonExactCommonOverlaySurvivesCreateAndAlter() {
        checker.blockedPort = 2544;
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri("paimon"));
        current.put("jdbc.port", "2544");
        current.put("paimon.jdbc.port", "1544");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Assertions.assertDoesNotThrow(() -> catalog.validatePropertiesBeforeUpdate(
                current, Map.of("jdbc.port", "bad")));
        Assertions.assertFalse(checker.probed.isEmpty());
        Assertions.assertTrue(checker.probed.stream().allMatch(peer -> peer.equals("public.example.com:1544")));
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("paimon.jdbc.port", "2544")));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @ParameterizedTest
    @ValueSource(strings = {"mongodb+srv://seed.example.com/db",
            "mongodb://public.example.com/db?proxyHost=127.0.0.1&proxyPort=1544",
            "mongodb://public.example.com#@127.0.0.1/db"})
    public void mongoDiscoveryAndProxyRoutesEnterCreateAndAlterAdmission(String uri) throws Exception {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "mongodb", "mongodb.uri", "mongodb://public.example.com/db",
                "test_connection", "false");
        Map<String, String> candidate = new HashMap<>(current);
        candidate.put("mongodb.uri", uri);
        TestCatalog rejected = new TestCatalog(candidate);
        Mockito.doThrow(new AssertionError("MongoDB client initialization must follow admission"))
                .when(rejected.getConnector()).preCreateValidation(Mockito.any());
        Assertions.assertThrows(DdlException.class, rejected::checkWhenCreating);
        TestCatalog catalog = new TestCatalog(current);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("mongodb.uri", uri)));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://glue.us-east-1.amazonaws.com", "https://glue-fips.us-east-1.api.aws"})
    public void glueInferredRegionsEnterCreateAndAlterAdmission(String endpoint) throws Exception {
        checker.intranetHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> current = new HashMap<>(jdbcWithMysqlUri("paimon"));
        current.put("fs.s3.support", "true");
        Map<String, String> candidate = new HashMap<>(current);
        candidate.put("glue.endpoint", endpoint);
        TestCatalog rejected = new TestCatalog(candidate);
        Mockito.doThrow(new AssertionError("Storage initialization must follow derived-peer admission"))
                .when(rejected.getConnector()).preCreateValidation(Mockito.any());
        Assertions.assertThrows(DdlException.class, rejected::checkWhenCreating);
        TestCatalog catalog = new TestCatalog(current);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("glue.endpoint", endpoint)));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @Test
    public void trinoMetastoreSocksEntersCreateAndAlterAdmission() {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "trino-connector", "trino.connector.name", "hive",
                "trino.hive.metastore.uri", "thrift://public.example.com:9083", "test_connection", "false");
        String key = "trino.hive.metastore.thrift.client.socks-proxy";
        Map<String, String> candidate = new HashMap<>(current);
        candidate.put(key, "127.0.0.1:1544");
        Assertions.assertThrows(DdlException.class, new TestCatalog(candidate)::checkWhenCreating);
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertDoesNotThrow(catalog::checkWhenCreating);
        Map<String, String> original = new HashMap<>(catalog.getProperties());
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of(key, "127.0.0.1:1544")));
        Assertions.assertEquals(original, catalog.getProperties());
    }

    @Test
    public void alterRejectsBeforeTypedValidationCanResolveADestination() {
        List<String> validations = new ArrayList<>();
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(new ConnectorProvider() {
            @Override
            public String getType() {
                return "ssrf_validation";
            }

            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                throw new AssertionError("Admission must not construct a connector");
            }

            @Override
            public ConnectorSecuritySurface securitySurface() {
                return ConnectorSecuritySurface.ofSsrfEndpoints("uri");
            }

            @Override
            public void validatePropertiesForUpdate(Map<String, String> current, Map<String, String> update) {
                validations.add("typed validation");
            }
        });
        ConnectorFactory.initPluginManager(manager);
        checker.intranetHost = "127.0.0.1";
        Map<String, String> current = Map.of("type", "ssrf_validation", "uri", "http://public.example.com");
        TestCatalog catalog = new TestCatalog(current);
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("uri", "http://127.0.0.1")));
        Assertions.assertTrue(validations.isEmpty(), "Typed validation can perform discovery before constructing a client");
        checker.enabled = false;
        Assertions.assertDoesNotThrow(
                () -> catalog.validatePropertiesBeforeUpdate(current, Map.of("uri", "http://127.0.0.1")));
        Assertions.assertEquals(List.of("typed validation"), validations);
    }

    // ---- ALTER gate ----

    @Test
    public void alterRejectsRepointingMetastoreToIntranet() {
        checker.intranetHost = "10.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        // MUTATION: drop checkEndpointsAgainstSsrf from validatePropertiesBeforeUpdate -> the repoint to an
        // intranet metastore is accepted -> red.
        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(hms("thrift://hms.public.example.com:9083"),
                        Collections.singletonMap("hive.metastore.uris", "thrift://10.0.0.1:9083")));
        Assertions.assertTrue(e.getMessage().contains("SSRF policy"), e.getMessage());
    }

    @Test
    public void alterAcceptsPublicMetastoreAndProbesIt() throws Exception {
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        catalog.validatePropertiesBeforeUpdate(hms("thrift://hms.public.example.com:9083"),
                Collections.singletonMap("hive.metastore.uris", "thrift://hms2.public.example.com:9083"));
        Assertions.assertTrue(checker.probed.contains("hms2.public.example.com:9083"), checker.probed.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"thrift://10.0.0.1:9083?ignored", "thrift://10.0.0.1:9083#ignored",
            "thrift://user@10.0.0.1:9083", "thrift://user:password@10.0.0.1:9083/path?ignored#ignored"})
    public void alterRejectsUriDestinationWithSuffixes(String endpoint) {
        checker.intranetHost = "10.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                        Collections.singletonMap("hive.metastore.uris", endpoint)));
        Assertions.assertEquals(Collections.singletonList("10.0.0.1:9083"), checker.probed);
    }

    /** A web endpoint that names no port must not slip past the gate: its default port is what is probed. */
    @ParameterizedTest
    @CsvSource({"http://10.0.0.1/ns, 10.0.0.1:80", "https://10.0.0.1, 10.0.0.1:443"})
    public void alterRejectsAnIntranetWebEndpointWithoutAPort(String endpoint, String probed) {
        checker.intranetHost = "10.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                        Collections.singletonMap("hive.metastore.uris", endpoint)));
        Assertions.assertTrue(checker.probed.contains(probed), checker.probed.toString());
    }

    @Test
    public void alterChecksEveryEndpointInAnHaUriList() {
        checker.intranetHost = "192.168.0.7";
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        // Second URI in the HA list resolves to an intranet host and must still be rejected.
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(hms("thrift://hms.public.example.com:9083"),
                        Collections.singletonMap("hive.metastore.uris",
                                "thrift://ok.public.example.com:9083,thrift://192.168.0.7:9083?ignored#ignored")));
    }

    @Test
    public void alterTouchingOnlyModernMetastoreKeyIsProbed() {
        // Hive 3's client reads metastore.thrift.uris before hive.metastore.uris, so this ALTER alone repoints
        // the catalog while the stored legacy uri stays public.
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                        Collections.singletonMap("metastore.thrift.uris", "thrift://127.0.0.1:9083")));
        // A touched endpoint key probes every declared endpoint of the candidate, the stored legacy uri included.
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"), checker.probed.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"hive.metastore.uris", "metastore.thrift.uris"})
    public void alterRejectsPlaceholderEndpointWithoutProbing(String key) {
        // MUTATION: drop the placeholder check -> URI parsing fails, the endpoint is skipped and the ALTER is
        // accepted although the client expands it to 127.0.0.1 -> red.
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));
        Map<String, String> update = new HashMap<>();
        update.put(key, "thrift://${hms.target}:9083");
        update.put("hms.target", "127.0.0.1");

        DdlException e = Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(), update));
        Assertions.assertTrue(e.getMessage().contains("placeholder"), e.getMessage());
        Assertions.assertTrue(checker.probed.isEmpty(), checker.probed.toString());
    }

    @Test
    public void alterOfThePropertyAStoredPlaceholderRefersToIsRejected() {
        // A catalog stored before a checker was configured can carry a placeholder; changing only the property
        // it refers to repoints the client without touching an endpoint key.
        // MUTATION: move the placeholder check after the touched guard -> the ALTER is accepted -> red.
        Map<String, String> stored = hms("thrift://${hms.target}:9083");
        stored.put("hms.target", "hms.public.example.com");
        TestCatalog catalog = new TestCatalog(stored);

        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                        Collections.singletonMap("hms.target", "127.0.0.1")));
        Assertions.assertTrue(checker.probed.isEmpty(), checker.probed.toString());
    }

    @Test
    public void alterAcceptsPlaceholderWhenNoCheckerInstalled() throws Exception {
        // MUTATION: run the placeholder check before the isEnabled() guard -> rejected -> red.
        checker.enabled = false;
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                Collections.singletonMap("hive.metastore.uris", "thrift://${hms.target}:9083"));
        Assertions.assertTrue(checker.probed.isEmpty(), checker.probed.toString());
    }

    @Test
    public void alterRechecksStoredEndpointsEvenWhenOnlyAnActivationPropertyChanges() {
        checker.intranetHost = "10.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("thrift://10.0.0.1:9083"));
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                        Collections.singletonMap("only_specified_database", "true")));
        Assertions.assertEquals(Collections.singletonList("10.0.0.1:9083"), checker.probed);
    }

    @Test
    public void alterSkipsTheGateWhenNoCheckerInstalled() throws Exception {
        // MUTATION: drop the isEnabled() guard -> the probe runs and the intranet repoint is rejected -> red.
        checker.enabled = false;
        checker.intranetHost = "10.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("thrift://hms.public.example.com:9083"));

        catalog.validatePropertiesBeforeUpdate(hms("thrift://hms.public.example.com:9083"),
                Collections.singletonMap("hive.metastore.uris", "thrift://10.0.0.1:9083"));
        Assertions.assertTrue(checker.probed.isEmpty(), "disabled checker must not probe");
    }

    // ---- CREATE gate ----

    @Test
    public void createRejectsIntranetMetastore() {
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("thrift://127.0.0.1:9083"));

        // MUTATION: drop checkEndpointsAgainstSsrf from checkWhenCreating -> CREATE accepts the intranet
        // metastore -> red.
        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
    }

    @ParameterizedTest
    @ValueSource(strings = {"thrift://127.0.0.1:9083?ignored", "thrift://127.0.0.1:9083#ignored",
            "thrift://user@127.0.0.1:9083", "thrift://user:password@127.0.0.1:9083/path?ignored#ignored"})
    public void createRejectsUriDestinationWithConnectionTestDisabled(String endpoint) {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = hms(endpoint);
        properties.put("test_connection", "false");
        TestCatalog catalog = new TestCatalog(properties);

        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertEquals(Collections.singletonList("127.0.0.1:9083"), checker.probed);
    }

    @Test
    public void createProbesModernMetastoreKeyBesideLegacyKey() {
        // The client connects to metastore.thrift.uris when both keys are set, so a public legacy uri must not
        // be the only value probed.
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = hms("thrift://hms.public.example.com:9083");
        properties.put("metastore.thrift.uris", "thrift://127.0.0.1:9083");
        properties.put("test_connection", "false");
        TestCatalog catalog = new TestCatalog(properties);

        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"), checker.probed.toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"thrift://${hms.target}:9083", "${hms.target}:9083", "${hms.target}",
            "thrift://${env.HOSTNAME}:9083"})
    public void createRejectsPlaceholderEndpointWithConnectionTestDisabled(String endpoint) {
        // Without the placeholder check the schemed forms fail URI parsing and are skipped, and
        // "${hms.target}:9083" probes a host literally named "${hms.target}", whose DNS failure is ignored.
        Map<String, String> properties = hms(endpoint);
        properties.put("hms.target", "127.0.0.1");
        properties.put("test_connection", "false");
        TestCatalog catalog = new TestCatalog(properties);

        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertTrue(checker.probed.isEmpty(), checker.probed.toString());
    }

    @ParameterizedTest
    @CsvSource({"dlf.endpoint, 127.0.0.1, 443", "dlf.catalog.endpoint, 127.0.0.1, 443",
            "dlf.endpoint, 127.0.0.1:8443, 8443", "dlf.catalog.endpoint, https://127.0.0.1:8443, 8443"})
    public void dlfEndpointIsCheckedOnCreate(String key, String endpoint, int port) throws Exception {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = dlf();
        properties.put("oss.region", "cn-hangzhou");
        properties.put("oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com");
        properties.put(key, endpoint);
        TestCatalog catalog = new TestCatalog(properties);
        catalog.checkProperties();
        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertEquals(List.of("oss-cn-hangzhou.aliyuncs.com:443", "127.0.0.1:" + port), checker.probed);
    }

    @ParameterizedTest
    @CsvSource({"dlf.endpoint, 127.0.0.1, 443", "dlf.catalog.endpoint, 127.0.0.1, 443",
            "dlf.endpoint, 127.0.0.1:8443, 8443", "dlf.catalog.endpoint, https://127.0.0.1:8443, 8443"})
    public void dlfEndpointIsCheckedOnAlter(String key, String endpoint, int port) {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = dlf();
        properties.put("oss.region", "cn-hangzhou");
        properties.put("oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com");
        properties.put(key, "dlf.example.test");
        TestCatalog catalog = new TestCatalog(properties);
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(), Map.of(key, endpoint)));
        Assertions.assertEquals(List.of("oss-cn-hangzhou.aliyuncs.com:443", "127.0.0.1:" + port), checker.probed);
    }

    @ParameterizedTest
    @CsvSource({"hms, dlf.endpoint", "hms, dlf.catalog.endpoint",
            "iceberg, dlf.endpoint", "iceberg, dlf.catalog.endpoint"})
    public void dlfUrlAuthorityIsCheckedOnCreate(String type, String key) throws Exception {
        for (String endpoint : List.of("dlf-vpc.test@127.0.0.1:443/.aliyuncs.com",
                "user:password@127.0.0.1:443/path?ignored#ignored", "user@127.0.0.1",
                "127.0.0.1?ignored", "127.0.0.1#ignored", "%31%32%37.0.0.1",
                "user@127.0.0.1:443/path?redirect=https://example.test")) {
            Map<String, String> properties = icebergDlf();
            properties.put("type", type);
            properties.put(key, endpoint);
            checker.intranetHost = "127.0.0.1";
            checker.probed.clear();
            TestCatalog catalog = new TestCatalog(properties);
            catalog.checkProperties();

            Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating, endpoint);
            Assertions.assertEquals(dlfPeers(type, "127.0.0.1:443"), checker.probed, endpoint);
        }
    }

    @ParameterizedTest
    @CsvSource({"hms, dlf.endpoint", "hms, dlf.catalog.endpoint",
            "iceberg, dlf.endpoint", "iceberg, dlf.catalog.endpoint"})
    public void dlfUrlAuthorityIsCheckedOnAlter(String type, String key) {
        for (String endpoint : List.of("dlf-vpc.test@127.0.0.1:443/.aliyuncs.com",
                "user:password@127.0.0.1:443/path?ignored#ignored", "user@127.0.0.1",
                "127.0.0.1?ignored", "127.0.0.1#ignored", "%31%32%37.0.0.1",
                "user@127.0.0.1:443/path?redirect=https://example.test")) {
            Map<String, String> properties = icebergDlf();
            properties.put("type", type);
            properties.put(key, "dlf.example.test");
            TestCatalog catalog = new TestCatalog(properties);
            checker.intranetHost = "127.0.0.1";
            checker.probed.clear();

            Assertions.assertThrows(DdlException.class,
                    () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(), Map.of(key, endpoint)),
                    endpoint);
            Assertions.assertEquals(dlfPeers(type, "127.0.0.1:443"), checker.probed, endpoint);
            Assertions.assertEquals("dlf.example.test", catalog.getProperties().get(key));
        }
    }

    @ParameterizedTest
    @CsvSource({"hms, dlf.endpoint", "hms, dlf.catalog.endpoint",
            "iceberg, dlf.endpoint", "iceberg, dlf.catalog.endpoint"})
    public void dlfUrlAuthorityPreservesPublicDestinationsAndDisabledChecker(String type, String key) throws Exception {
        Map<String, String> properties = icebergDlf();
        properties.put("type", type);
        properties.put(key, "user:password@dlf.example.test:8443/path?ignored#ignored");
        TestCatalog catalog = new TestCatalog(properties);
        catalog.checkProperties();
        catalog.checkWhenCreating();
        Assertions.assertEquals(dlfPeers(type, "dlf.example.test:8443"), checker.probed);
        checker.probed.clear();
        catalog.validatePropertiesBeforeUpdate(catalog.getProperties(), Map.of(key, "user@other.example.test"));
        Assertions.assertEquals(dlfPeers(type, "other.example.test:443"), checker.probed);

        checker.enabled = false;
        checker.probed.clear();
        checker.intranetHost = "127.0.0.1";
        properties.put(key, "dlf-vpc.test@127.0.0.1:443/.aliyuncs.com");
        new TestCatalog(properties).checkWhenCreating();
        catalog.validatePropertiesBeforeUpdate(catalog.getProperties(), Map.of(key, properties.get(key)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource({"hms, dlf.endpoint", "hms, dlf.catalog.endpoint",
            "iceberg, dlf.endpoint", "iceberg, dlf.catalog.endpoint"})
    public void malformedDlfEndpointsFailClosedWithoutAProbe(String type, String key) throws Exception {
        for (String endpoint : List.of("bad host", "@", "127.0.0.1:99999")) {
            Map<String, String> properties = icebergDlf();
            properties.put("type", type);
            properties.put(key, endpoint);
            TestCatalog catalog = new TestCatalog(properties);
            catalog.checkProperties();
            Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating, endpoint);

            properties.put(key, "dlf.example.test");
            TestCatalog current = new TestCatalog(properties);
            Assertions.assertThrows(DdlException.class,
                    () -> current.validatePropertiesBeforeUpdate(current.getProperties(), Map.of(key, endpoint)),
                    endpoint);
            Assertions.assertTrue(checker.probed.isEmpty(), checker.probed.toString());
        }
    }

    @ParameterizedTest
    @CsvSource({"http://%31%32%37.0.0.1/path, 80", "https://%31%32%37.0.0.1, 443",
            "https://%31%32%37.0.0.1:8443/path?ignored#ignored, 8443"})
    public void encodedWebHostsAreCheckedOnCreateAndAlter(String endpoint, int port) throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(hms(endpoint));
        catalog.checkProperties();
        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertEquals(List.of("127.0.0.1:" + port), checker.probed);

        TestCatalog current = new TestCatalog(hms("thrift://hms.example.test:9083"));
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class,
                () -> current.validatePropertiesBeforeUpdate(current.getProperties(),
                        Map.of("hive.metastore.uris", endpoint)));
        Assertions.assertEquals(List.of("127.0.0.1:" + port), checker.probed);
        Assertions.assertEquals("thrift://hms.example.test:9083", current.getProperties().get("hive.metastore.uris"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://bad host", "https://@", "https://127.0.0.1:99999"})
    public void malformedWebEndpointsHaveNoProbeDestination(String endpoint) {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> CatalogEndpointSecurity.parseEndpoints(endpoint, -1));
    }

    @ParameterizedTest
    @ValueSource(strings = {"METASTORE_ONLY", "METASTORE_DLF_FAILURE", "METASTORE_DLF_SUCCESS",
            "DLF_METASTORE_SUCCESS", "DLF_METASTORE_FAILURE"})
    public void hmsDlfProxyValidatesAuthenticationOnCreateAndAlter(String mode) {
        Map<String, String> properties = icebergDlf();
        properties.put("type", "hms");
        properties.put("dlf.proxy.mode", mode);
        properties.put("hive.metastore.uris", "thrift://hms.example.test:9083");
        properties.put("hive.metastore.authentication.type", "kerberos");
        TestCatalog catalog = new TestCatalog(properties);
        DdlException createError = Assertions.assertThrows(DdlException.class, catalog::checkProperties);
        Assertions.assertTrue(createError.getMessage().contains("are required"), createError.getMessage());

        properties.put("hive.metastore.authentication.type", "simple");
        TestCatalog current = new TestCatalog(properties);
        DdlException alterError = Assertions.assertThrows(DdlException.class,
                () -> current.validatePropertiesBeforeUpdate(current.getProperties(),
                        Map.of("hive.metastore.authentication.type", "kerberos")));
        Assertions.assertTrue(alterError.getMessage().contains("are required"), alterError.getMessage());
        Assertions.assertEquals("simple", current.getProperties().get("hive.metastore.authentication.type"));
    }

    @Test
    public void canonicalDlfRegionPassesCreateAndAlterStorageValidation() throws Exception {
        Map<String, String> properties = dlf();
        properties.put("dlf.catalog.region", "cn-hangzhou");
        TestCatalog catalog = new TestCatalog(properties);
        catalog.checkProperties();
        catalog.checkWhenCreating();
        Assertions.assertTrue(catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                Map.of("dlf.catalog.region", "cn-beijing")));
        Assertions.assertEquals("cn-hangzhou", catalog.getProperties().get("dlf.catalog.region"));
    }

    @ParameterizedTest
    @CsvSource({"iceberg, true", "iceberg, false", "paimon, true", "paimon, false", "hms, true", "hms, false"})
    public void derivedDlfServiceIsCheckedBeforeCreateAndAlter(String type, boolean publicAccess) throws Exception {
        Map<String, String> properties = icebergDlf();
        properties.put("type", type);
        properties.put(type.equals("hms") ? "hive.metastore.type" : type + ".catalog.type", "dlf");
        properties.put("dlf.catalog.accessPublic", Boolean.toString(publicAccess));
        properties.put("warehouse", "oss://fixtures/warehouse");
        checker.intranetHost = (publicAccess ? "dlf." : "dlf-vpc.") + "test-region.aliyuncs.com";
        TestCatalog create = new TestCatalog(properties);
        Mockito.doThrow(new AssertionError("DLF construction must follow service endpoint admission"))
                .when(create.getConnector()).preCreateValidation(Mockito.any());
        Assertions.assertThrows(DdlException.class, create::checkWhenCreating);
        Assertions.assertTrue(checker.probed.contains(checker.intranetHost + ":443"));

        properties.put("dlf.catalog.region", "allowed-region");
        TestCatalog alter = new TestCatalog(properties);
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> alter.validatePropertiesBeforeUpdate(
                alter.getProperties(), Map.of("dlf.catalog.region", "test-region")));
        Assertions.assertTrue(checker.probed.contains(checker.intranetHost + ":443"));
        Assertions.assertEquals("allowed-region", alter.getProperties().get("dlf.catalog.region"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"METASTORE_ONLY", "METASTORE_DLF_FAILURE", "METASTORE_DLF_SUCCESS",
            "DLF_METASTORE_SUCCESS", "DLF_METASTORE_FAILURE"})
    public void nativeIcebergDlfProxyChecksHmsAliasesOnCreateAndAlter(String mode) throws Exception {
        for (String key : List.of("hive.metastore.uris", "uri", "metastore.thrift.uris")) {
            Map<String, String> properties = icebergDlf();
            properties.put("dlf.proxy.mode", mode);
            properties.put(key, "thrift://127.0.0.1:9083");
            checker.intranetHost = "127.0.0.1";
            checker.probed.clear();
            TestCatalog catalog = new TestCatalog(properties);
            catalog.checkProperties();
            Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating, mode + ": " + key);
            Assertions.assertEquals(dlfPeers("iceberg", "127.0.0.1:9083"), checker.probed);

            properties.put(key, "thrift://hms.example.test:9083");
            catalog = new TestCatalog(properties);
            checker.probed.clear();
            TestCatalog current = catalog;
            Assertions.assertThrows(DdlException.class,
                    () -> current.validatePropertiesBeforeUpdate(current.getProperties(),
                            Map.of(key, "thrift://127.0.0.1:9083")), mode + ": " + key);
            Assertions.assertEquals(dlfPeers("iceberg", "127.0.0.1:9083"), checker.probed);
            Assertions.assertEquals("thrift://hms.example.test:9083", current.getProperties().get(key));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"dlf.endpoint", "dlf.catalog.endpoint"})
    public void nativeIcebergDlfChecksBareEndpointsOnCreateAndAlter(String key) throws Exception {
        Map<String, String> properties = icebergDlf();
        properties.put(key, "127.0.0.1");
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(properties);
        catalog.checkProperties();
        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
        Assertions.assertEquals(dlfPeers("iceberg", "127.0.0.1:443"), checker.probed);

        properties.put(key, "dlf.example.test");
        TestCatalog current = new TestCatalog(properties);
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class,
                () -> current.validatePropertiesBeforeUpdate(current.getProperties(), Map.of(key, "127.0.0.1")));
        Assertions.assertEquals(dlfPeers("iceberg", "127.0.0.1:443"), checker.probed);
    }

    @Test
    public void nativeIcebergDlfAcceptsPublicProxyAndRespectsDisabledChecker() throws Exception {
        Map<String, String> properties = icebergDlf();
        properties.put("dlf.proxy.mode", "METASTORE_ONLY");
        properties.put("hive.metastore.uris", "thrift://hms.example.test:9083");
        TestCatalog catalog = new TestCatalog(properties);
        catalog.checkProperties();
        catalog.checkWhenCreating();
        Assertions.assertEquals(dlfPeers("iceberg", "hms.example.test:9083"), checker.probed);
        checker.enabled = false;
        checker.probed.clear();
        catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                Map.of("hive.metastore.uris", "thrift://127.0.0.1:9083"));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"DLF_ONLY", "DLF_METASTORE_FAILURE"})
    public void legacyDlfUriChecksFileIoBeforeConstructionAndRetainsRejectedAlter(String mode) throws Exception {
        Map<String, String> properties = icebergDlf();
        properties.remove("oss.endpoint");
        properties.put("uri", "https://fixtures.oss-test-region.aliyuncs.com/warehouse");
        properties.put("dlf.proxy.mode", mode);
        properties.put("hive.metastore.uris", "thrift://catalog.example.com:9083");
        checker.intranetHost = "s3.oss-test-region.aliyuncs.com";
        TestCatalog create = new TestCatalog(properties);
        Mockito.doThrow(new AssertionError("FileIO construction must follow derived peer admission"))
                .when(create.getConnector()).preCreateValidation(Mockito.any());
        Assertions.assertThrows(DdlException.class, create::checkWhenCreating);
        Assertions.assertTrue(checker.probed.contains(checker.intranetHost + ":80"));
        properties.put("uri", "https://fixtures.oss-allowed-region.aliyuncs.com/warehouse");
        TestCatalog current = new TestCatalog(properties);
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("uri", "https://fixtures.oss-test-region.aliyuncs.com/warehouse")));
        Assertions.assertEquals(properties.get("uri"), current.getProperties().get("uri"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    public void trimEmptyJdbcUriRechecksFallbackBeforeConstruction(String type) throws Exception {
        checker.intranetHost = "127.0.0.1";
        for (String empty : new String[] {"\0", "\37"}) {
            Map<String, String> properties = new HashMap<>(Map.of("type", type, type + ".catalog.type", "jdbc",
                    "uri", empty, type + ".jdbc.uri", "jdbc:mysql://127.0.0.1:3306/metadata",
                    "warehouse", "file:///fixtures/lake", "test_connection", "false"));
            TestCatalog create = new TestCatalog(properties);
            Mockito.doThrow(new AssertionError("JDBC construction must follow bound URI admission"))
                    .when(create.getConnector()).preCreateValidation(Mockito.any());
            Assertions.assertThrows(DdlException.class, create::checkWhenCreating);
            properties.put(type + ".jdbc.uri", "jdbc:mysql://database.example.com:3306/metadata");
            TestCatalog current = new TestCatalog(properties);
            Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                    current.getProperties(), Map.of(type + ".jdbc.uri", "jdbc:mysql://127.0.0.1:3306/metadata")));
            Assertions.assertEquals(properties.get(type + ".jdbc.uri"),
                    current.getProperties().get(type + ".jdbc.uri"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    public void dormantJdbcRoutesAreRecheckedByFlavorAlter(String type) throws Exception {
        checker.intranetHost = "127.0.0.1";
        String inactive = type.equals("iceberg") ? "hadoop" : "filesystem";
        Map<String, String> properties = new HashMap<>(Map.of("type", type, type + ".catalog.type", inactive,
                type + ".jdbc.uri", "jdbc:mysql://database.example.com:3306/metadata",
                "jdbc.socksProxyHost", "127.0.0.1", "warehouse", "file:///fixtures/lake",
                "test_connection", "false"));
        TestCatalog current = new TestCatalog(properties);
        current.checkWhenCreating();
        Assertions.assertFalse(checker.probed.contains("127.0.0.1:1080"));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of(type + ".catalog.type", "jdbc")));
        Assertions.assertEquals(inactive, current.getProperties().get(type + ".catalog.type"));
    }

    @ParameterizedTest
    @CsvSource({"iceberg,hadoop", "iceberg,hms", "paimon,filesystem", "paimon,hms"})
    public void inactiveRestUrisSurviveCreateAndAlterUntilTheirFlavorActivates(String type, String inactive)
            throws Exception {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = new HashMap<>(Map.of("type", type, type + ".catalog.type", inactive,
                type + ".rest.uri", "http://127.0.0.1/catalog", "warehouse", "file:///fixtures/lake",
                "hive.metastore.uris", "thrift://catalog.example.com:9083", "test_connection", "false"));
        TestCatalog current = new TestCatalog(properties);
        current.checkWhenCreating();
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> current.validatePropertiesBeforeUpdate(current.getProperties(),
                        Map.of(type + ".catalog.type", "rest")));
        Assertions.assertTrue(error.getMessage().contains("is rejected by the SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
        Assertions.assertEquals(inactive, current.getProperties().get(type + ".catalog.type"));
    }

    @Test
    public void coBoundStorageCannotRetireTheS3PeerDuringCreate() {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem", "warehouse", "file:///fixtures/lake",
                "fs.oss.support", "true", "fs.s3.support", "true", "oss.region", "test-region",
                "s3.region", "us-west-2", "s3.endpoint", "http://127.0.0.1:9000", "test_connection", "false")));
        Assertions.assertThrows(DdlException.class, current::checkWhenCreating);
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    public void flussTranslatedBareEndpointSurvivesCreateAndBenignAlter() throws Exception {
        checker.intranetHost = "127.0.0.1";
        String key = "fluss.lake.paimon.fs.s3a.endpoint";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "fluss",
                "fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake",
                "fluss.lake.paimon.fs.s3.support", "true", key, "storage.example.com", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("fluss.lake.paimon.warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class,
                () -> current.validatePropertiesBeforeUpdate(current.getProperties(), Map.of(key, "127.0.0.1")));
        Assertions.assertEquals("storage.example.com", current.getProperties().get(key));
    }

    @ParameterizedTest
    @ValueSource(strings = {"hadoop", "hms"})
    public void storageOnlyAwsAliasDoesNotActivateGlueOnCreateOrAlter(String flavor) throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "iceberg",
                "iceberg.catalog.type", flavor, "warehouse", "file:///fixtures/lake",
                "hive.metastore.uris", "thrift://catalog.example.com:9083", "fs.s3.support", "true",
                "aws.endpoint", "storage.example.com", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("aws.endpoint", "127.0.0.1")));
        Assertions.assertEquals("storage.example.com", current.getProperties().get("aws.endpoint"));
    }

    @Test
    public void tokenOnlyOauthRechecksTheTypedEndpointOnCredentialActivation() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "iceberg",
                "iceberg.catalog.type", "rest", "warehouse", "file:///fixtures/lake",
                "iceberg.rest.uri", "https://catalog.example.com", "iceberg.rest.security.type", "oauth2",
                "iceberg.rest.oauth2.token", "fixture-token",
                "iceberg.rest.oauth2.server-uri", "http://127.0.0.1/token", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("iceberg.rest.oauth2.credential", "fixture:secret")));
        Assertions.assertFalse(current.getProperties().containsKey("iceberg.rest.oauth2.credential"));
    }

    @Test
    public void dormantStorageFallbackIsRecheckedBeforeAliasActivation() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem", "warehouse", "file:///fixtures/lake",
                "fs.s3.support", "true", "s3.endpoint", "https://storage.example.com",
                "AWS_ENDPOINT", "127.0.0.1", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("s3.endpoint", "")));
        Assertions.assertEquals("https://storage.example.com", current.getProperties().get("s3.endpoint"));
    }

    @Test
    public void rawPaimonHadoopOssEndpointCannotHideBehindTheTypedRewrite() {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem", "warehouse", "file:///fixtures/lake",
                "fs.oss.support", "true", "oss.region", "test-region",
                "fs.oss.endpoint", "http://127.0.0.1:9000", "test_connection", "false")));
        Assertions.assertThrows(DdlException.class, current::checkWhenCreating);
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    public void pinnedFilesystemLakeActivatesSavedRestOnlyAfterMetastoreChange() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "fluss",
                "fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake",
                "fluss.lake.paimon.metastore", "filesystem",
                "paimon.rest.uri", "http://127.0.0.1/catalog", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("fluss.lake.paimon.warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("fluss.lake.paimon.metastore", "rest")));
        Assertions.assertEquals("filesystem", current.getProperties().get("fluss.lake.paimon.metastore"));
    }

    @Test
    public void stockHadoopGoogleCredentialRoutesAreRecheckedOnFileIOActivation() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "iceberg",
                "iceberg.catalog.type", "hadoop", "warehouse", "hdfs://namenode.example.com:8020/lake",
                "gcp.auth.credentials-json", "{\"type\":\"service_account\","
                        + "\"token_uri\":\"http://127.0.0.1/token\"}", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "hdfs://namenode.example.com:8020/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")));
        Assertions.assertNull(current.getProperties().get("io-impl"));
    }

    @Test
    public void dlfTrimEmptyModePreservesTheMetastoreOnlyFallbackOnCreateAndAlter() throws Exception {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "dlf", "warehouse", "file:///fixtures/lake",
                "fs.hdfs.support", "true", "hive.metastore.uris", "thrift://catalog.example.com:9083",
                "dlf.catalog.proxyMode", "\u0000\u001f", "dlf.proxy.mode", "METASTORE_ONLY",
                "dlf.endpoint", "https://127.0.0.1", "test_connection", "false"));
        properties.put("dlf.access_key", "fixture-access");
        properties.put("dlf.secret_key", "fixture-secret");
        TestCatalog current = new TestCatalog(properties);
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("dlf.proxy.mode", "DLF_ONLY")));
        Assertions.assertEquals("METASTORE_ONLY", current.getProperties().get("dlf.proxy.mode"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg-rest", "paimon-rest", "hms-hms", "iceberg-hms", "paimon-hms"})
    public void trimEmptyMetadataAliasCannotHideCreateOrAlterFallback(String kind) {
        checker.intranetHost = "127.0.0.1";
        String family = kind.substring(0, kind.indexOf('-'));
        boolean rest = kind.endsWith("rest");
        String alias = rest ? family + ".rest.uri" : "hive.metastore.uris";
        Map<String, String> properties = new HashMap<>(Map.of("type", family,
                family + ".catalog.type", rest ? "rest" : "hms", "fs.hdfs.support", "true",
                alias, "\u0000\u001f", "uri", rest ? "http://127.0.0.1/catalog" : "thrift://127.0.0.1:9083",
                "warehouse", "file:///fixtures/lake", "test_connection", "false"));
        TestCatalog current = new TestCatalog(properties);
        Assertions.assertThrows(DdlException.class, current::checkWhenCreating);
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:" + (rest ? 80 : 9083)));
    }

    @Test
    public void savedFlussHmsFallbackIsCheckedWhenHiveIsSelected() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "fluss",
                "fluss.bootstrap.servers", "catalog.example.com:9123", "fluss.lake.paimon.metastore", "filesystem",
                "fluss.lake.paimon.uri", "thrift://127.0.0.1:9083",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("fluss.lake.paimon.warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("fluss.lake.paimon.metastore", "hive")));
        Assertions.assertEquals("filesystem", current.getProperties().get("fluss.lake.paimon.metastore"));
    }

    @ParameterizedTest
    @CsvSource({"hms,hive.metastore.uris", "hms,metastore.thrift.uris", "iceberg,hive.metastore.uris",
            "iceberg,metastore.thrift.uris", "paimon,hive.metastore.uris", "paimon,metastore.thrift.uris"})
    public void dlfOnlyHmsSettingsAreRecheckedOnModeActivation(String family, String key) throws Exception {
        checker.intranetHost = "127.0.0.1";
        Map<String, String> properties = new HashMap<>(Map.of("type", family,
                family + ".catalog.type", "dlf", "hive.metastore.type", "dlf",
                "dlf.catalog.proxyMode", "DLF_ONLY", "dlf.endpoint", "https://catalog.example.com",
                "fs.hdfs.support", "true", key, "thrift://127.0.0.1:9083",
                "warehouse", "file:///fixtures/lake", "test_connection", "false"));
        properties.put("dlf.access_key", "fixture-access");
        properties.put("dlf.secret_key", "fixture-secret");
        TestCatalog current = new TestCatalog(properties);
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("dlf.catalog.proxyMode", "METASTORE_ONLY")));
        Assertions.assertEquals("DLF_ONLY", current.getProperties().get("dlf.catalog.proxyMode"));
    }

    @Test
    public void bareAzureCreateAndAlterUseTheBoundHttpsPeer() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem", "warehouse", "file:///fixtures/lake",
                "fs.azure.support", "true", "azure.endpoint", "storage.example.com", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(checker.probed.contains("storage.example.com:443"));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("azure.endpoint", "127.0.0.1")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:443"));
        Assertions.assertEquals("storage.example.com", current.getProperties().get("azure.endpoint"));
    }

    @Test
    public void nativeOssCreateKeepsDormantFallbackUntilCanonicalIsCleared() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem", "warehouse", "file:///fixtures/lake",
                "fs.oss.support", "true", "oss.endpoint", "http://oss-test-region.aliyuncs.com",
                "OSS_ENDPOINT", "127.0.0.1", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("oss.endpoint", "")));
        Assertions.assertEquals("http://oss-test-region.aliyuncs.com", current.getProperties().get("oss.endpoint"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"azure", "cos", "obs", "minio", "ozone"})
    public void selectingAnotherFilesystemRechecksItsSharedEndpoint(String family) throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem", "warehouse", "file:///fixtures/lake",
                "fs.gcs.support", "true", "gs.endpoint", "https://storage.example.com",
                "s3.endpoint", "http://127.0.0.1:9000", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("fs." + family + ".support", "true")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
        Assertions.assertNull(current.getProperties().get("fs." + family + ".support"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"minio", "ozone", "cos", "obs"})
    public void selectingAnotherClientPreservesItsPeerBesideTheOssRewrite(String family) throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "paimon",
                "paimon.catalog.type", "filesystem", "warehouse", "file:///fixtures/lake",
                "fs.oss.support", "true", "oss.region", "test-region",
                "s3.endpoint", "http://127.0.0.1:9000", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("fs." + family + ".support", "true")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
        Assertions.assertNull(current.getProperties().get("fs." + family + ".support"));
    }

    @Test
    public void rawHiveFlavorKeepsHmsCheckingOnCreateAndAlter() {
        checker.intranetHost = "127.0.0.1";
        for (String flavor : List.of(" dlf", "dlf ", "dlf\u001f")) {
            TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "hms",
                    "hive.metastore.type", flavor, "dlf.catalog.proxyMode", "DLF_ONLY",
                    "dlf.endpoint", "https://catalog.example.com", "fs.hdfs.support", "true",
                    "hive.metastore.uris", "thrift://127.0.0.1:9083", "test_connection", "false")));
            Assertions.assertThrows(DdlException.class, current::checkWhenCreating);
            Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                    current.getProperties(), Map.of("warehouse", "file:///fixtures/updated-lake")));
            Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"));
        }
    }

    @Test
    public void flussRestActivationKeepsTheMetadataPeerBesideStorage() throws Exception {
        checker.intranetHost = "storage.example.com";
        TestCatalog current = new TestCatalog(new HashMap<>(Map.of("type", "fluss",
                "fluss.bootstrap.servers", "catalog.example.com:9123", "fluss.lake.paimon.metastore", "filesystem",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake",
                "fluss.lake.paimon.uri", "http://storage.example.com/bucket/key", "fs.oss.support", "true",
                "oss.region", "test-region", "oss.use_path_style", "true",
                "oss.force_parsing_by_standard_uri", "true", "test_connection", "false")));
        Assertions.assertDoesNotThrow(current::checkWhenCreating);
        Assertions.assertTrue(current.validatePropertiesBeforeUpdate(current.getProperties(),
                Map.of("fluss.lake.paimon.warehouse", "file:///fixtures/updated-lake")));
        Assertions.assertThrows(DdlException.class, () -> current.validatePropertiesBeforeUpdate(
                current.getProperties(), Map.of("fluss.lake.paimon.metastore", "rest")));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:80"));
        Assertions.assertEquals("filesystem", current.getProperties().get("fluss.lake.paimon.metastore"));
    }

    private static List<String> dlfPeers(String type, String metadataPeer) {
        // Iceberg additionally consumes the S3-compatible OSS authority; HMS retains native storage only.
        return type.equals("iceberg")
                ? List.of("oss-test-region.aliyuncs.com:443", "s3.oss-test-region.aliyuncs.com:443", metadataPeer)
                : List.of("oss-test-region.aliyuncs.com:443", metadataPeer);
    }

    private static Map<String, String> icebergDlf() {
        Map<String, String> properties = dlf();
        properties.put("type", "iceberg");
        properties.put("iceberg.catalog.type", "dlf");
        properties.put("dlf.catalog.region", "test-region");
        properties.put("oss.region", "test-region");
        properties.put("oss.endpoint", "https://oss-test-region.aliyuncs.com");
        return properties;
    }

    private static Map<String, String> dlf() {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "hms");
        properties.put("hive.metastore.type", "dlf");
        properties.put("dlf.catalog.accessKeyId", "test-access-key");
        properties.put("dlf.catalog.accessKeySecret", "test-secret-key");
        properties.put("test_connection", "false");
        return properties;
    }

    @Test
    public void createRejectsBeforePreValidationCanConnect() throws Exception {
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("http://127.0.0.1"));
        Mockito.doThrow(new AssertionError("preCreateValidation ran before endpoint admission"))
                .when(catalog.getConnector()).preCreateValidation(Mockito.any());
        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
    }

    @Test
    public void malformedNetworkEndpointCannotSkipThePolicy() {
        TestCatalog catalog = new TestCatalog(hms("http://127.0.0.1:invalid"));
        Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
    }

    @Test
    public void alterOfAnActivationPropertyRechecksStoredEndpoint() {
        checker.intranetHost = "127.0.0.1";
        TestCatalog catalog = new TestCatalog(hms("http://127.0.0.1"));
        Assertions.assertThrows(DdlException.class,
                () -> catalog.validatePropertiesBeforeUpdate(catalog.getProperties(),
                        Collections.singletonMap("metastore.type", "rest")));
    }

    private static HostAndPort parseEndpoint(String value) {
        try {
            List<HostAndPort> endpoints = CatalogEndpointSecurity.parseEndpoints(value, -1);
            return endpoints.size() == 1 ? endpoints.get(0) : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static Map<String, String> hms(String metastoreUris) {
        Map<String, String> props = new HashMap<>();
        props.put("type", "hms");
        props.put("hive.metastore.uris", metastoreUris);
        return props;
    }

    /** Records the net-hook bracket and the probed endpoints; throws SecurityException for an intranet host. */
    private static final class RecordingChecker extends SecurityChecker {
        private boolean enabled = true;
        private String intranetHost;
        private int blockedPort = -1;
        private final List<String> probed = new ArrayList<>();

        @Override
        public String getSafeJdbcUrl(String originJdbcUrl) {
            return originJdbcUrl;
        }

        @Override
        public void startSSRFChecking(String originUri) {
        }

        @Override
        public void startSSRFChecking() {
        }

        @Override
        public void stopSSRFChecking() {
        }

        @Override
        public boolean isEnabled() {
            return enabled;
        }

        @Override
        protected void doConnect(String host, int port, int connectTimeoutMs) throws IOException {
            probed.add(host + ":" + port);
            if (host.equals(intranetHost) || port == blockedPort) {
                throw new SecurityException("simulated SSRFUnsafeConnectionException for " + host);
            }
        }
    }

    private static Map<String, String> jdbc(String url) {
        return Map.of("type", "jdbc", "jdbc_url", url, "driver_url", "fixture.jar",
                "driver_class", "com.mysql.cj.jdbc.Driver", "user", "fixture", "test_connection", "false");
    }

    private static Map<String, String> beforeDriverRoute(String type, String key, String value) {
        boolean oracle = key.contains("oracle.net.") || value.startsWith("jdbc:oracle:");
        String uri = oracle ? "jdbc:oracle:thin:@//public.example.com:1521/db"
                : "jdbc:mariadb://public.example.com:3306/db";
        Map<String, String> properties = new HashMap<>(type.equals("jdbc")
                ? jdbc(uri) : jdbcWithMysqlUri(type));
        properties.put(type.equals("jdbc") ? "jdbc_url" : type + ".jdbc.uri", uri);
        if (type.equals("jdbc")) {
            properties.put("driver_class", oracle ? "oracle.jdbc.OracleDriver" : "org.mariadb.jdbc.Driver");
        }
        return properties;
    }

    private static Map<String, String> jdbcWithMysqlUri(String type) {
        // The selected JDBC metastore activates independent driver-property routes on CREATE and ALTER.
        Map<String, String> properties = new HashMap<>(Map.of("type", type, type + ".catalog.type", "jdbc",
                "warehouse", "file:///fixtures/lake", type + ".jdbc.uri", "jdbc:mysql://public.example.com/db",
                "iceberg.jdbc.catalog_name", "fixture_catalog"));
        // The flat test classpath contains both registries; the Iceberg holder must also accept Paimon's fixture.
        properties.putIfAbsent("iceberg.jdbc.uri", "jdbc:mysql://public.example.com/db");
        return properties;
    }

    private static Map<String, String> hana(String url) {
        Map<String, String> properties = new HashMap<>(jdbc(url));
        properties.put("driver_class", "com.sap.db.jdbc.Driver");
        return properties;
    }

    /** Keeps the real CREATE/ALTER validation; stubs out what needs a full FE environment. */
    private static final class TestCatalog extends PluginDrivenExternalCatalog {
        TestCatalog(Map<String, String> props) {
            super(1L, "ssrf-gate-catalog", null, props, "", Mockito.mock(Connector.class));
            this.initialized = true;
        }

        @Override
        protected Connector createConnectorFromProperties() {
            return null;
        }

        @Override
        protected void initLocalObjectsImpl() {
        }

        @Override
        public ConnectorSession buildConnectorSession() {
            return Mockito.mock(ConnectorSession.class);
        }
    }
}
