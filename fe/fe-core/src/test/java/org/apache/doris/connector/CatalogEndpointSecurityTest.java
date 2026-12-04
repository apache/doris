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

import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.connector.es.EsConnectorProvider;
import org.apache.doris.connector.fluss.FlussConnectorProvider;
import org.apache.doris.connector.hive.HiveConnectorProvider;
import org.apache.doris.connector.iceberg.IcebergConnectorProvider;
import org.apache.doris.connector.jdbc.JdbcConnectorProvider;
import org.apache.doris.connector.maxcompute.MaxComputeConnectorProvider;
import org.apache.doris.connector.paimon.PaimonCatalogFactory;
import org.apache.doris.connector.paimon.PaimonConnectorProvider;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.trino.TrinoConnectorProvider;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

public class CatalogEndpointSecurityTest {
    private final RecordingChecker checker = new RecordingChecker();

    @BeforeEach
    void setUp() {
        SecurityChecker.setInstanceForTest(checker);
    }

    @AfterEach
    void tearDown() {
        SecurityChecker.setInstanceForTest(null);
        ConnectorFactory.initPluginManager(new ConnectorPluginManager());
    }

    @ParameterizedTest
    @CsvSource({"http://127.0.0.1/path, -1, 127.0.0.1:80", "https://127.0.0.1, -1, 127.0.0.1:443",
            "127.0.0.1, 443, 127.0.0.1:443", "'http://user:secret@127.0.0.1:8123/a,b', 443, 127.0.0.1:8123",
            "mongodb://user:secret@127.0.0.1/db, -1, 127.0.0.1:27017",
            "thrift://127.0.0.1:9083, -1, 127.0.0.1:9083",
            "jdbc:postgresql://127.0.0.1/db, -1, 127.0.0.1:5432",
            "grpc+tcp://127.0.0.1, -1, 127.0.0.1:80",
            "http://127%2e0%2e0%2e1, -1, 127.0.0.1:80"})
    void parsesTheActualAuthority(String value, int port, String expected) {
        Assertions.assertEquals(expected, CatalogEndpointSecurity.parseEndpoints(value, port).get(0).toString());
    }

    @Test
    void parsesEveryHostWithoutSplittingCredentialsOrPathCommas() {
        Assertions.assertEquals(2, CatalogEndpointSecurity.parseEndpoints(
                "mongodb://user:secret,part@host1,127.0.0.1:27018/db", -1).size());
        Assertions.assertEquals("127.0.0.1:27018", CatalogEndpointSecurity.parseEndpoints(
                "mongodb://user:secret,part@host1,127.0.0.1:27018/db", -1).get(1).toString());
        ConnectorSecuritySurface nodes = ConnectorSecuritySurface.EMPTY.withCommaSeparatedSsrfEndpoints("nodes");
        List<String> list = nodes.ssrfEndpointValues("nodes", "thrift://host1:9083,thrift://127.0.0.1:9083");
        Assertions.assertEquals(List.of("host1:9083", "127.0.0.1:9083"), list.stream()
                .flatMap(value -> CatalogEndpointSecurity.parseEndpoints(value, -1).stream())
                .map(Object::toString).collect(java.util.stream.Collectors.toList()));
        Assertions.assertEquals(2, CatalogEndpointSecurity.parseEndpoints("host1:9123,127.0.0.1:9123", -1).size());
        Assertions.assertEquals("::1", CatalogEndpointSecurity.parseEndpoints("https://[::1]/a,b", -1)
                .get(0).getHost());
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://127.0.0.1:bad", "http://", "http://host:65536",
            "http://host:0", "http://0x7f000001", "http://0177.0.0.1", "http://127.1", "http://2130706433",
            "thrift://host", "http://host:80,", "http://[::1", "http://host/path with space"})
    void malformedNetworkValuesFailClosed(String value) {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> CatalogEndpointSecurity.parseEndpoints(value, -1));
    }

    @Test
    void zeroDefaultDeclarationCannotAdmitAnUnspecifiedSocketPort() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY.withSsrfEndpoints(0, "service.endpoint"),
                Map.of("service.endpoint", "catalog.example.com")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void localFilesHaveNoNetworkTargetButRemoteAuthoritiesAreRejected() {
        Assertions.assertTrue(CatalogEndpointSecurity.parseEndpoints("file:///tmp/catalog", -1).isEmpty());
        Assertions.assertTrue(CatalogEndpointSecurity.parseEndpoints("file:/tmp/catalog", -1).isEmpty());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> CatalogEndpointSecurity.parseEndpoints("file://remote.example.com/catalog", -1));
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.endpoint", "AWS_ENDPOINT", "endpoint", "aws.endpoint", "oss.endpoint",
            "fs.oss.endpoint", "cos.endpoint", "obs.endpoint", "azure.endpoint", "azure.oauth2_server_uri",
            "azure.oauth2_account_host", "gs.endpoint", "minio.endpoint", "ozone.endpoint", "fs.s3a.endpoint",
            "fs.gs.token.server.url", "warehouse"})
    void sharedStorageAndTokenEndpointsAreChecked(String key) {
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                        Map.of(key, "HtTp://127.0.0.1")));
        Assertions.assertEquals(List.of("127.0.0.1:80"), checker.probed);
    }

    @Test
    void ambiguousStorageDefaultsRequireAnExplicitSchemeOrPort() {
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                        Map.of("oss.endpoint", "127.0.0.1")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "jdbc:sqlserver://allowed.example.com:1433;databaseName=db|allowed.example.com:1433",
            "jdbc:sqlserver://allowed.example.com;password={a;serverName=127.0.0.1}|allowed.example.com:1433",
            "jdbc:sqlserver://allowed.example.com;password={a}}b;server=127.0.0.1}|allowed.example.com:1433",
            "jdbc:sqlserver://allowed.example.com;password= {a;serverName=127.0.0.1}|allowed.example.com:1433",
            "jdbc:sqlserver://allowed.example.com\\named:1544;databaseName=db|allowed.example.com:1544",
            "jdbc:sqlserver://[::1]:1544;databaseName=db|::1:1544",
            "jdbc:sqlserver://allowed.example.com;instanceName=named;portNumber=1544|allowed.example.com:1544",
            "jdbc:sqlserver://old.example.com;server=allowed.example.com;port=1544|allowed.example.com:1544",
            "jdbc:sqlserver://;SERVERNAME=old.example.com;server=allowed.example.com;portNumber=1544"
                    + "|allowed.example.com:1544",
            "jdbc:oracle:thin:@allowed.example.com:1521:ORCL|allowed.example.com:1521",
            "jdbc:oracle:thin:@//allowed.example.com/service|allowed.example.com:1521",
            "jdbc:oracle:thin:@allowed.example.com:1544/service|allowed.example.com:1544",
            "jdbc:oracle:thin:@tcps://allowed.example.com/service|allowed.example.com:1521",
            "jdbc:oracle:thin:@TCPS://allowed.example.com/service|allowed.example.com:1521",
            "jdbc:oracle:thin:@[::1]:1521:ORCL|::1:1521",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=allowed.example.com)(PORT=1521))"
                    + "(CONNECT_DATA=(SERVICE_NAME=db)))|allowed.example.com:1521",
            "jdbc:oracle:thin:@( DESCRIPTION = ( ADDRESS = ( PROTOCOL = TCPS ) ( HOST = \"allowed.example.com\" ) ) )"
                    + "|allowed.example.com:1521"})
    void supportedJdbcGrammarsReachTheActualDestination(String url, String expected) throws Exception {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of(expected), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc:sqlserver://allowed.example.com;serverName=127.0.0.1;portNumber=1544",
            "jdbc:sqlserver://allowed.example.com;enclaveAttestationUrl=http://127.0.0.1:1544/attest",
            "jdbc:oracle:thin:@127.0.0.1:1544:ORCL",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS_LIST=(ADDRESS=(PROTOCOL=TCP)(HOST=allowed.example.com)"
                    + "(PORT=1521))(ADDRESS=(PROTOCOL=TCP)(HOST=127.0.0.1)(PORT=1544))))"})
    void jdbcOverridesAndAdditionalAddressesCannotHideARejectedHost(String url) {
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                        Map.of("jdbc_url", url)));
        Assertions.assertTrue(error.getMessage().contains("SSRF"));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:1544"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc:sqlserver://allowed.example.com\\named;databaseName=db",
            "jdbc:sqlserver://allowed.example.com;failoverPartner=other.example.com",
            "jdbc:sqlserver://allowed.example.com;password={unclosed",
            "jdbc:oracle:thin:@TNS_ALIAS", "jdbc:oracle:thin:@ldap://allowed.example.com/db",
            "jdbc:oracle:thin:@//allowed.example.com/db?https_proxy=other.example.com",
            "jdbc:oracle:thin:@//allowed.example.com/db?https%5Fproxy=other.example.com",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=allowed.example.com)"
                    + "(HTTPS_PROXY=other.example.com)))",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=LDAP)(HOST=allowed.example.com)))",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=allowed.example.com))",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=allowed.example.com)(HOST=other.example.com)))",
            "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=allowed.example.com)))trailing"})
    void unresolvedJdbcDiscoveryAndMalformedDescriptorsFailBeforeProbing(String url) {
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                        Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void azureOauthAccountHostRetainsItsHostOnlyConfiguration() throws Exception {
        Map<String, String> properties = Map.of("azure.auth_type", "OAuth2",
                "azure.oauth2_account_host", "account.dfs.core.windows.net",
                "azure.oauth2_client_id", "test", "azure.oauth2_client_secret", "test",
                "azure.oauth2_server_uri", "https://login.example.com/token");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("account.dfs.core.windows.net:443"));
        Assertions.assertTrue(checker.probed.contains("login.example.com:443"));
        Assertions.assertEquals("account.dfs.core.windows.net", properties.get("azure.oauth2_account_host"));
    }

    @Test
    void prefixedJdbcUrlCannotBypassAdmission() {
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", new JdbcConnectorProvider().securitySurface(),
                        Map.of("jdbc.jdbc_url", "jdbc:mysql://127.0.0.1:3306/db")));
        Assertions.assertEquals(List.of("127.0.0.1:3306"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "jdbc:clickhouse:https://allowed.example.com:8443/db|allowed.example.com:8443",
            "jdbc:clickhouse:http://allowed.example.com:8123/db|allowed.example.com:8123",
            "jdbc:clickhouse://allowed.example.com/db|allowed.example.com:8123",
            "jdbc:ch:https://allowed.example.com/db|allowed.example.com:8443",
            "jdbc:ch://allowed.example.com/db|allowed.example.com:8123",
            "jdbc:clickhouse:http://allowed.example.com/db|allowed.example.com:8123",
            "jdbc:clickhouse:https://allowed.example.com/db|allowed.example.com:8443",
            "jdbc:clickhouse://allowed.example.com/db?ssl=true|allowed.example.com:8443",
            "jdbc:clickhouse://allowed.example.com/db?ssl=TRUE|allowed.example.com:8443",
            "jdbc:clickhouse://allowed.example.com/db?s%73l=true|allowed.example.com:8443",
            "jdbc:clickhouse://allowed.example.com/db?SSL=true|allowed.example.com:8123",
            "jdbc:clickhouse://allowed.example.com/db?ssl=1|allowed.example.com:8123",
            "jdbc:clickhouse://allowed.example.com/db?ssl=true&ssl=false|allowed.example.com:8123",
            "jdbc:clickhouse://allowed.example.com/db?ssl=false&ssl=true|allowed.example.com:8443",
            "jdbc:clickhouse:https://allowed.example.com/db?ssl=false|allowed.example.com:8443",
            "jdbc:clickhouse:http://allowed.example.com:8123/db?ssl=true|allowed.example.com:8123",
            "jdbc:clickhouse://[2001:db8::1]/db|2001:db8::1:8123",
            "jdbc:clickhouse:https://[2001:db8::1]/db|2001:db8::1:8443",
            "jdbc:clickhouse://user:pass@allowed.example.com:8123/db|allowed.example.com:8123",
            "jdbc:clickhouse://allowed.example.com/db?ssl=true#ssl=false|allowed.example.com:8443"})
    void clickhouseExplicitTransportUsesItsNetworkAuthority(String url, String expected) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of(expected), checker.probed);
    }

    @Test
    void clickhouseExplicitTransportCannotHideARejectedHost() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:clickhouse:https://127.0.0.1:8443/db")));
        Assertions.assertEquals(List.of("127.0.0.1:8443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:clickhouse://allowed.example.com/db?connection_url=http%3A%2F%2F127.0.0.1%3A8123",
            "jdbc:clickhouse://allowed.example.com/db?%63onnection_url=http%3A%2F%2F127.0.0.1%3A8123",
            "jdbc:clickhouse://allowed.example.com/db?proxy_host=127.0.0.1&proxy_port=1081",
            "jdbc:clickhouse://allowed.example.com/db?proxy_type=HTTP",
            "jdbc:ch://allowed.example.com/db?proxy%5Fhost=127.0.0.1",
            "jdbc:clickhouse://allowed.example.com/db?clickhouse.jdbc.v1=true",
            "jdbc:clickhouse://allowed.example.com/db#clickhouse.jdbc.v2=false",
            "jdbc:clickhouse://allowed.example.com/clickhouse.jdbc.v1=true/db",
            "jdbc:clickhouse://allowed.example.com/db?x=clickhouse.jdbc.v1=true",
            "jdbc:clickhouse:tcp://allowed.example.com:9000/db",
            "jdbc:clickhouse://allowed.example.com,127.0.0.1:8123/db"})
    void clickhouseUnmodeledRoutingFailsBeforeAnyProbe(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "postgresql://allowed.example.com/db?hostaddr=127.0.0.1&port=1544",
            "postgres://allowed.example.com/db?host=127.0.0.1",
            "postgresql://allowed.example.com/db?port=1544",
            "postgresql://allowed.example.com/db?service=test",
            "postgresql://allowed.example.com/db?h%6Fstaddr=127.0.0.1",
            "postgresql://allowed.example.com/db?serv%69ce=test",
            "postgresql://allowed.example.com/db?host=",
            "postgresql://allowed.example.com/db?application_name=a#b&hostaddr=127.0.0.1",
            "postgresql://allowed.example.com/db#raw?hostaddr=127.0.0.1",
            "postgresql://allowed.example.com?application_name=test@127.0.0.1:1544/db",
            "postgresql://user:p@first.example.com@second.example.com/db"})
    void nativePostgresqlUnmodeledRoutingFailsBeforeAnyProbe(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("uri"), Map.of("uri", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "postgresql://allowed.example.com/db?application_name=a+b",
            "postgres://allowed.example.com:5432/db?application_name=a%20b",
            "postgresql://allowed.example.com/db?application_name=a%23b",
            "postgresql://user:pass@allowed.example.com/db?application_name=a@b",
            "postgresql://allowed.example.com?application_name=test",
            "postgresql://allowed.example.com/db?dbname=host%3D127.0.0.1"})
    void nativePostgresqlNonRoutingOptionsRetainTheLiteralAuthority(String url) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("uri"), Map.of("uri", url)));
        Assertions.assertEquals(List.of("allowed.example.com:5432"), checker.probed);
    }

    @Test
    void nativePostgresqlChecksEveryLiteralAuthority() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("uri"),
                Map.of("uri", "postgresql://allowed.example.com:5432,127.0.0.1:1544/db")));
        Assertions.assertEquals(List.of("allowed.example.com:5432", "127.0.0.1:1544"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:db2://allowed.example.com:50000/db:enableClientAffinitiesList=1;"
                    + "clientRerouteAlternateServerName=allowed.example.com,127.0.0.1;"
                    + "clientRerouteAlternatePortNumber=50000,1544;",
            "jdbc:db2://allowed.example.com:50000/db:clientRerouteAlternateServerName=127.0.0.1;",
            "jdbc:db2://allowed.example.com:50000/db:clientRerouteAlternatePortNumber=1544;",
            "jdbc:db2://allowed.example.com:50000/db:alternateGroupServerName=127.0.0.1;",
            "jdbc:db2://allowed.example.com:50000/db:alternateGroupPortNumber=1544;",
            "jdbc:ibmdb://allowed.example.com:50000/db:clientRerouteAlternateServerName=127.0.0.1;",
            "jdbc:ids://allowed.example.com:50000/db:clientRerouteAlternateServerName=127.0.0.1;",
            "jdbc:informix-sqli://allowed.example.com:50000/db:clientRerouteAlternateServerName=127.0.0.1;",
            "jdbc:db2://allowed.example.com:50000/db:clientRerouteServerListJNDIName=ldap://127.0.0.1/list;",
            "jdbc:db2://allowed.example.com:50000/db:clientRerouteAlternateServerName =127.0.0.1;",
            "jdbc:db2://allowed.example.com:50000/db:password={a;clientRerouteAlternateServerName=127.0.0.1;};"})
    void db2UnmodeledClientRerouteFailsBeforeAnyProbe(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "jdbc:db2://allowed.example.com:50000/db|allowed.example.com:50000",
            "jdbc:db2://allowed.example.com/db|allowed.example.com:446",
            "jdbc:db2://[2001:db8::1]:50000/db|2001:db8::1:50000",
            "jdbc:db2://allowed.example.com:50000/db:user=test;password=test;|allowed.example.com:50000",
            "jdbc:db2://allowed.example.com:50000/db:%63lientRerouteAlternateServerName=127.0.0.1;"
                    + "|allowed.example.com:50000"})
    void db2NonRoutingPropertiesPreserveThePrimaryDestination(String url, String expected) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of(expected), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:clickhouse://allowed.example.com/db?clickhouse.jdbc.v1=true",
            "jdbc:db2://allowed.example.com/db:clientRerouteAlternateServerName=127.0.0.1;",
            "jdbc:trino://allowed.example.com:8080/memory?httpProxy=127.0.0.1:1544",
            "jdbc:presto://allowed.example.com:8080/memory?socksProxy=127.0.0.1:1544",
            "postgresql://allowed.example.com/db?hostaddr=127.0.0.1",
            "jdbc:oceanbase://allowed.example.com:2881/db?socksProxyHost=127.0.0.1"})
    void additionalRoutingRemainsCompatibleWhenPolicyIsDisabled(String url) {
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("uri"), Map.of("uri", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:trino://allowed.example.com:8080/memory?httpProxy=127.0.0.1:1544",
            "jdbc:trino://allowed.example.com:8080/memory?socksProxy=127.0.0.1:1544",
            "jdbc:trino://allowed.example.com:8080/memory?%68ttpProxy=127.0.0.1%3A1544",
            "jdbc:trino://allowed.example.com:8080/memory?user=x%26httpProxy%3D127.0.0.1%3A1544",
            "jdbc:trino://allowed.example.com:8080/memory?user=x%26socksProxy%3D127.0.0.1%3A1544",
            "jdbc:trino://allowed.example.com:8080/memory?user=x%23%26httpProxy%3D127.0.0.1%3A1544",
            "jdbc:presto://allowed.example.com:8080/memory?httpProxy=127.0.0.1:1544",
            "jdbc:presto://allowed.example.com:8080/memory?user=x%26socksProxy%3D127.0.0.1%3A1544",
            "jdbc:presto://allowed.example.com:8080/memory?%68ttpProxy=127.0.0.1%3A1544",
            "jdbc:trino://allowed.example.com:8080/memory?h ttpProxy=127.0.0.1:1544"})
    void trinoAndPrestoDecodedProxyOptionsFailBeforeAnyProbe(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:trino://allowed.example.com:8080/memory?user=test",
            "jdbc:presto://allowed.example.com:8080/memory?user=test",
            "jdbc:trino://user:pass@allowed.example.com:8080/memory?user=test",
            "jdbc:trino://allowed.example.com:8080/memory?user=x%2526httpProxy%253D127.0.0.1",
            "jdbc:trino://allowed.example.com:8080/memory?user=test#httpProxy=127.0.0.1:1544"})
    void trinoAndPrestoOrdinaryQueryValuesRetainTheCoordinator(String url) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of("allowed.example.com:8080"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"http-client.proxy-endpoint", "signer.uri", "signer.endpoint",
            "rest.remote-signing.endpoint"})
    void icebergStockClientDestinationsCannotBypassAdmission(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest", "uri", "https://allowed.example.com",
                "s3.endpoint", "https://allowed.example.com", "s3.remote-signing-enabled", "true",
                key, "http://127.0.0.1:9000/sign");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"/v1/sign", "v1/sign", "//127.0.0.1:9000/sign", "HTTP://127.0.0.1/sign"})
    void icebergRelativeSignerEndpointsRetainTheBaseAuthority(String path) {
        Map<String, String> properties = Map.of("signer.uri", "https://allowed.example.com",
                "signer.endpoint", path, "rest.remote-signing.endpoint", path);
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "client.refresh-credentials-endpoint|/v1/credentials",
            "client.refresh-credentials-endpoint|v1/credentials",
            "iceberg.rest.oauth2.server-uri|v1/oauth/tokens",
            "oauth2-server-uri|v1/oauth/tokens",
            "client.credentials-provider.oauth2-server-uri|v1/oauth/tokens",
            "client.refresh-credentials-endpoint|//127.0.0.1:9000/credentials",
            "iceberg.rest.oauth2.server-uri|HTTP://127.0.0.1/token",
            "oauth2-server-uri|%68ttp://127.0.0.1/token",
            "gcs.oauth2.refresh-credentials-endpoint|v1/gcs/credentials"})
    void icebergRelativeCredentialAndOauthPathsUseTheCatalogBase(String key, String path) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com", key, path);
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"client.refresh-credentials-endpoint", "iceberg.rest.oauth2.server-uri",
            "oauth2-server-uri", "client.credentials-provider.oauth2-server-uri",
            "gcs.oauth2.refresh-credentials-endpoint"})
    void icebergRelativeAuthPathsAlsoCheckTheRawCatalogUriAlias(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "uri", "https://allowed.example.com", key, "v1/path");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"client.refresh-credentials-endpoint", "iceberg.rest.oauth2.server-uri",
            "oauth2-server-uri", "client.credentials-provider.oauth2-server-uri"})
    void icebergAbsoluteAuthPathsStillCheckTheirIndependentDestination(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                "iceberg.rest.security.type", "oauth2", "iceberg.rest.oauth2.credential", "fixture:secret",
                key, "http://127.0.0.1:9000/token");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"client.refresh-credentials-endpoint", "iceberg.rest.oauth2.server-uri",
            "oauth2-server-uri", "client.credentials-provider.oauth2-server-uri",
            "gcs.oauth2.refresh-credentials-endpoint"})
    void icebergRelativeAuthPathsCannotHideARejectedBase(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://127.0.0.1", key, "v1/path");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("127.0.0.1:443"), checker.probed);
    }

    @Test
    void icebergBlankCanonicalUriKeepsTheCheckedRawBase() {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", " ", "uri", "https://allowed.example.com",
                "client.refresh-credentials-endpoint", "/v1/credentials", "oauth2-server-uri", "v1/oauth/tokens");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @Test
    void icebergVendedCredentialsKeepPathsAndOpaqueCredentialsOutOfInference() {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                "client.credentials-provider.oauth2-server-uri", "v1/oauth/tokens",
                "client.credentials-provider.credential", "https://", "client.credentials-provider.token", "http://",
                "client.credentials-provider.rest.header.Authorization", "https://");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @Test
    void icebergRelativeProviderOauthPathStillChecksItsOverridingBase() {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                "client.credentials-provider.uri", "http://127.0.0.1:9000",
                "client.credentials-provider.oauth2-server-uri", "v1/oauth/tokens");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void trinoHiveS3ProxyTupleChecksItsPhysicalPeer() {
        Map<String, String> properties = Map.of("trino.hive.metastore.uri", "thrift://allowed.example.com:9083",
                "trino.hive.s3.proxy.host", "127.0.0.1", "trino.hive.s3.proxy.port", "9443");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9443"));
    }

    @Test
    void trinoHiveS3AllowedProxyTupleKeepsItsExplicitPort() {
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.host", "proxy.example.com",
                "trino.hive.s3.proxy.port", "9443", "trino.hive.s3.proxy.protocol", "HTTP",
                "trino.hive.s3.ssl.enabled", "true");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("proxy.example.com:9443"), checker.probed);
    }

    @Test
    void trinoHiveS3MissingProxyPortCannotUseAnOperatorFallbackUnchecked() {
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.host", "127.0.0.1");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void trinoHiveS3ZeroProxyPortKeepsItsHostInactive() {
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.host", "http://127.0.0.1:9000",
                "trino.hive.s3.proxy.port", "0");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void trinoHiveS3ProxyAuthenticationAndBypassPatternsAreNotPeers() {
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.username", "http://127.0.0.1/user",
                "trino.hive.s3.proxy.password", "http://127.0.0.1/password",
                "trino.hive.s3.proxy.non-proxy-hosts", "http://127.0.0.1/pattern");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:mariadb://allowed.example.com:3306/db?sslMode=verify-ca&serverSslCert=http://127.0.0.1:9000/cert",
            "jdbc:mariadb://allowed.example.com/db?SERVERSSLCERT=http://127.0.0.1:9000/cert",
            "jdbc:mariadb://allowed.example.com/db?trustStore=http://127.0.0.1:9000/store",
            "jdbc:mariadb://allowed.example.com/db?keyStore=http://127.0.0.1:9000/store",
            "jdbc:mariadb://allowed.example.com/db?TRUSTCERTIFICATEKEYSTOREURL=http://127.0.0.1:9000/store",
            "jdbc:mariadb://allowed.example.com/db?serverSslCert=ftp://allowed.example.com/cert",
            "jdbc:mariadb://allowed.example.com/db?serverSslCert=jar:http://allowed.example.com/certs.jar!/cert",
            "jdbc:mariadb://allowed.example.com/db?serverSslCert=file://127.0.0.1/cert",
            "jdbc:mariadb://allowed.example.com/db?password=fixture#&serverSslCert=http://127.0.0.1:9000/cert",
            "jdbc:mariadb://allowed.example.com/db?serverSslCert=http://127.0.0.1:9000/cert&SERVERSSLCERT=",
            "jdbc:mysql://allowed.example.com/db?permitMysqlScheme=true&serverSslCert=http://127.0.0.1:9000/cert",
            "jdbc:mysql://allowed.example.com/db?permitMysqlScheme=true&password=fixture#&keyStore=http://127.0.0.1:9000/store"})
    void mariaDbTlsLocationsCannotHideAnIndependentPeer(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"serverSslCert=https://cert.example.com/cert", "trustStore=file:///fixtures/trust.jks",
            "keyStore=/fixtures/client.jks", "serverSslCert=cert.pem", "serverSslCert=",
            "serverSslCert=-----BEGIN CERTIFICATE-----fixture", "server%53slCert=http://127.0.0.1:9000/cert",
            "serverSslCert=http://127.0.0.1:9000/cert&serverSslCert=",
            "serverSslCert=http%3A%2F%2F127.0.0.1%3A9000%2Fcert"})
    void mariaDbTlsLocationsPreserveAllowedAndLocalInputs(String query) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:mariadb://allowed.example.com:3306/db?" + query)));
        Assertions.assertTrue(checker.probed.contains("allowed.example.com:3306"));
        if (query.startsWith("serverSslCert=https:")) {
            Assertions.assertTrue(checker.probed.contains("cert.example.com:443"));
        } else {
            Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.serverSslCert", "iceberg|jdbc.TRUSTSTORE",
            "iceberg|jdbc.keyStore", "iceberg|jdbc.TRUSTCERTIFICATEKEYSTOREURL", "paimon|jdbc.serverSslCert",
            "paimon|paimon.jdbc.trustStore", "paimon|PAIMON.jdbc.KEYSTORE",
            "paimon|paimon.jdbc.CLIENTCERTIFICATEKEYSTOREURL"})
    void suppliedMariaDbTlsLocationsAreIndependentOfTheJdbcUrl(String type, String key) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                type + ".jdbc.uri", "jdbc:mariadb://allowed.example.com:3306/db",
                key, "http://127.0.0.1:9000/cert"));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
    }

    @ParameterizedTest
    @ValueSource(strings = {"oracle.net.socksProxyHost=127.0.0.1&oracle.net.socksProxyPort=9000",
            "oracle.net.httpsProxyHost=127.0.0.1&oracle.net.httpsProxyPort=9000",
            "oracle.net.socksProxyPort=9000", "oracle.net.httpsProxyPort=9000",
            "\"oracle.net.socksProxyHost\"=127.0.0.1", "oracle.net.\"socksProxyHost\"=127.0.0.1",
            "oracle.net.\tsocksProxyHost=127.0.0.1", "password=fixture#&oracle.net.socksProxyHost=127.0.0.1"})
    void oracleFullProxyNamesCannotHideAnIndependentPeer(String query) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:oracle:thin:@//allowed.example.com:1521/service?" + query)));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.oracle.net.socksProxyHost",
            "iceberg|jdbc.oracle.net.httpsProxyHost", "paimon|jdbc.oracle.net.socksProxyHost",
            "paimon|paimon.jdbc.oracle.net.httpsProxyHost", "paimon|PAIMON.jdbc.oracle.net.socksProxyHost",
            "iceberg|jdbc.oracle.net.socksProxyPort", "paimon|paimon.jdbc.oracle.net.httpsProxyPort"})
    void suppliedOracleProxyHostsAreIndependentOfTheJdbcUrl(String type, String key) {
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        for (String value : key.endsWith("Port") ? List.of("9000") : List.of("127.0.0.1", "")) {
            Map<String, String> properties = activeJdbcProperties(Map.of(type + ".jdbc.uri",
                    "jdbc:oracle:thin:@//allowed.example.com:1521/db", key, value));
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"password=\"opaque&https_proxy=127.0.0.1\"",
            "password=\"opaque&oracle.net.socksProxyHost=127.0.0.1\"",
            "oracle.net.%73ocksProxyHost=127.0.0.1", "oracle.net.socksRemoteDNS=true"})
    void oracleProxyNamesInsideOpaqueOrUnknownOptionsRemainData(String query) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:oracle:thin:@//allowed.example.com:1521/service?" + query)));
        Assertions.assertEquals(List.of("allowed.example.com:1521"), checker.probed);
    }

    @Test
    void mariaDbPermittedMysqlFormChecksBothLiteralPortInterpretations() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url",
                        "jdbc:mysql://allowed.example.com/db?permitMysqlScheme=true&port=1544")));
        Assertions.assertTrue(checker.probed.contains("allowed.example.com:3306"));
        Assertions.assertTrue(checker.probed.contains("allowed.example.com:1544"));
    }

    @Test
    void mariaDbUriAliasesAndDriverSelectionActivateNativeProperties() {
        for (String type : List.of("iceberg", "paimon")) {
            ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                    : new PaimonConnectorProvider();
            List<Map<String, String>> candidates = new ArrayList<>();
            candidates.add(activeJdbcProperties(Map.of("uri", "jdbc:mariadb://allowed.example.com:3306/db",
                    "jdbc.serverSslCert", "http://127.0.0.1:9000/cert")));
            candidates.add(activeJdbcProperties(Map.of(type + ".jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                    type + ".jdbc.driver_class", "org.mariadb.jdbc.Driver",
                    "jdbc.serverSslCert", "http://127.0.0.1:9000/cert")));
            if (type.equals("paimon")) {
                candidates.add(activeJdbcProperties(Map.of("paimon.jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                        "jdbc.driver_class", "org.mariadb.jdbc.Driver",
                        "jdbc.serverSslCert", "http://127.0.0.1:9000/cert")));
            }
            for (Map<String, String> properties : candidates) {
                Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                        provider.securitySurface(properties), properties));
            }
        }
    }

    @Test
    void suppliedMariaDbLocalStoresAndOpaqueOptionsRemainCompatible() {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mariadb://allowed.example.com:3306/db",
                "paimon.jdbc.uri", "jdbc:mariadb://allowed.example.com:3306/db",
                "jdbc.serverSslCert", "https://cert.example.com/cert", "paimon.jdbc.trustStore",
                "file:///fixtures/trust.jks", "PAIMON.jdbc.KEYSTORE", "/fixtures/client.jks",
                "jdbc.CLIENTCERTIFICATEKEYSTOREURL", "relative-store.jks",
                "jdbc.keyStorePassword", "http://127.0.0.1/password", "paimon.jdbc.keyPassword",
                "http://127.0.0.1/key-password", "jdbc.trustStoreType", "http://127.0.0.1/type"));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertTrue(checker.probed.contains("allowed.example.com:3306"));
            Assertions.assertTrue(checker.probed.contains("cert.example.com:443"));
            Assertions.assertEquals(2, checker.probed.size());
        }
    }

    @Test
    void suppliedOracleOpaqueAndUnknownPropertyValuesRemainData() {
        Map<String, String> properties = activeJdbcProperties(Map.of("iceberg.jdbc.uri",
                "jdbc:oracle:thin:@//allowed.example.com:1521/db", "paimon.jdbc.uri",
                "jdbc:oracle:thin:@//allowed.example.com:1521/db", "jdbc.ORACLE.NET.SOCKSPROXYHOST", "127.0.0.1",
                "jdbc.ORACLE.NET.SOCKSPROXYPORT", "9000", "paimon.jdbc.oracle.net.websocketUser",
                "http://127.0.0.1/user", "jdbc.oracle.net.websocketPassword", "http://127.0.0.1/password",
                "jdbc.oracle.net.socksRemoteDNS", "true"));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertEquals(List.of("allowed.example.com:1521"), checker.probed);
        }
    }

    @Test
    void mariaDbAndOracleRoutesKeepDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = activeJdbcProperties(Map.of("jdbc_url",
                "jdbc:mariadb://allowed.example.com/db?serverSslCert=http://127.0.0.1:9000/cert",
                "jdbc.serverSslCert", "http://127.0.0.1:9000/cert",
                "paimon.jdbc.oracle.net.socksProxyHost", "127.0.0.1"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"proxyHTTP=true&proxyHostName=127.0.0.1&proxyPort=9000",
            "proxyHostName=127.0.0.1&proxyPort=9000", "proxyHttp=false&proxyHostName=127.0.0.1",
            "PROXYHOSTNAME=127.0.0.1", "proxyHostName=127.0.0.1&proxyHostName",
            "proxyHostName=&PROXYHOSTNAME=127.0.0.1", "password=fixture#&proxyHostName=127.0.0.1",
            "proxyHostName=%31%32%37.0.0.1", "decodePropertyValuesInUrl=false&proxyHostName=%31%32%37.0.0.1",
            "proxyHostName=+", "proxy HostName=127.0.0.1"})
    void hanaProxyOptionsCannotHideAnIndependentTransportPeer(String query) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:sap://allowed.example.com:443/?" + query)));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.proxyHostName", "iceberg|jdbc.PROXYHOSTNAME",
            "paimon|jdbc.proxyHostName", "paimon|jdbc.PROXYHOSTNAME",
            "paimon|paimon.jdbc.proxyHostName", "paimon|PAIMON.jdbc.PROXYHOSTNAME"})
    void suppliedHanaProxyHostsAreIndependentOfTheJdbcUrl(String type, String key) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                type + ".jdbc.uri", "jdbc:sap://allowed.example.com:443/",
                key, "127.0.0.1", "jdbc.proxyPort", "9000"));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.socksProxyHost", "paimon|jdbc.socksProxyHost",
            "paimon|paimon.jdbc.socksProxyHost", "paimon|PAIMON.jdbc.socksProxyHost"})
    void suppliedMysqlSocksHostsCannotHideAnIndependentTransportPeer(String type, String key) {
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        for (String host : List.of("127.0.0.1", "")) {
            Map<String, String> properties = activeJdbcProperties(Map.of(
                    type + ".jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                    key, host));
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.dnsSrv", "paimon|jdbc.dnsSrv",
            "paimon|paimon.jdbc.dnsSrv", "paimon|PAIMON.jdbc.dnsSrv"})
    void suppliedMysqlDiscoveryCannotOverrideLiteralUrlAdmission(String type, String key) {
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        for (String enabled : List.of("true", "YES")) {
            Map<String, String> properties = activeJdbcProperties(Map.of(
                    type + ".jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                    key, enabled));
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
    }

    @Test
    void suppliedMysqlRoutesKeepExactKeysAndDisabledDiscoverySemantics() {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                "paimon.jdbc.uri", "jdbc:mysql://allowed.example.com/db", "jdbc.SOCKSPROXYHOST", "127.0.0.1",
                "jdbc.DNSSRV", "true", "jdbc.socksProxyPort", "9000", "jdbc.dnsSrv", "false",
                "paimon.jdbc.dnsSrv", "NO", "jdbc.socksProxyUser", "http://127.0.0.1/user"));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
        }
    }

    @Test
    void suppliedMysqlRoutesKeepDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = Map.of("jdbc.socksProxyHost", "", "jdbc.dnsSrv", "true",
                "PAIMON.jdbc.socksProxyHost", "127.0.0.1");
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "?proxyHttp=true", "?proxyHostName=", "?proxyHostName",
            "?proxyHostName=127.0.0.1&PROXYHOSTNAME=", "?%70roxyHostName=127.0.0.1",
            "?password=fixture%26proxyHostName%3D127.0.0.1", "?proxyPassword=http://127.0.0.1/secret",
            "?proxyUserName=http://127.0.0.1/user", "?proxyScpAccount=http://127.0.0.1/account",
            "?webSocketUrl=https://127.0.0.1/socket", "?proxyHostName=&webSocketUrl=//127.0.0.1/socket"})
    void hanaDirectPeersKeepClearingAndOpaqueOptionSemantics(String suffix) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:sap://allowed.example.com:443/" + suffix)));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @Test
    void suppliedHanaCredentialsAndEmptyProxyHostsRemainOpaque() {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:sap://allowed.example.com:443/",
                "paimon.jdbc.uri", "jdbc:sap://allowed.example.com:443/", "jdbc.proxyHostName", "",
                "paimon.jdbc.PROXYHOSTNAME", "", "jdbc.proxyUserName", "http://127.0.0.1/user",
                "jdbc.proxyPassword", "http://127.0.0.1/password", "paimon.jdbc.proxyScpAccount",
                "http://127.0.0.1/account", "jdbc.webSocketUrl", "https://127.0.0.1/socket"));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
        }
    }

    @Test
    void hanaProxyRoutesKeepDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:sap://allowed.example.com:443/?proxyHostName=127.0.0.1",
                "jdbc.proxyHostName", "127.0.0.1", "PAIMON.jdbc.PROXYHOSTNAME", "127.0.0.1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.rest.uri", "paimon.rest.dlf.token-ecs-metadata-url",
            "paimon.rest.dlf.oss-endpoint"})
    void flussDirectGatewayRestDestinationsAreCheckedBeforeSiblingConstruction(String key) {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "allowed.example.com:9123",
                key, "http://127.0.0.1:9000/service");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.rest.uri", "paimon.rest.dlf.token-ecs-metadata-url",
            "paimon.rest.dlf.oss-endpoint"})
    void flussDirectGatewayRestOptionsAcceptAllowedPeers(String key) {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "allowed.example.com:9123",
                key, "https://gateway.example.com:9443/service");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("allowed.example.com:9123"));
        Assertions.assertTrue(checker.probed.contains("gateway.example.com:9443"));
    }

    @Test
    void flussDirectGatewayCredentialsStayOpaqueAlongsideTheLakeOptions() {
        Map<String, String> properties = Map.of("paimon.rest.token", "http://127.0.0.1/token",
                "paimon.rest.dlf.access-key-id", "http://127.0.0.1/id",
                "paimon.rest.dlf.access-key-secret", "http://127.0.0.1/secret");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"uri", "rest.uri", "paimon.rest.uri"})
    void flussRestOverrideRetiresTheDirectGatewayUntilCleared(String alias) {
        String nestedKey = "fluss.lake.paimon." + alias;
        Map<String, String> properties = new LinkedHashMap<>(Map.of("paimon.rest.uri", "http://127.0.0.1:9000",
                nestedKey, "https://gateway.example.com"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("gateway.example.com:443"), checker.probed);
        properties.put(nestedKey, "  ");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void flussDirectGatewayRestOptionsKeepDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = Map.of("paimon.rest.uri", "http://127.0.0.1:9000");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void flussNestedDefaultFilesystemIsCheckedBeforeSiblingConstruction() {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "allowed.example.com:9123",
                "fluss.lake.paimon.warehouse", "/warehouse",
                "fluss.lake.paimon.fs.defaultFS", "hdfs://127.0.0.1:8020/warehouse");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8020"));
    }

    @Test
    void flussNestedHdfsHaKeepsItsCanonicalRoutingContext() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.warehouse", "hdfs:///warehouse",
                "fluss.lake.paimon.fs.defaultFS", "hdfs://lake-ha",
                "fluss.lake.paimon.dfs.nameservices", "lake-ha",
                "fluss.lake.paimon.dfs.ha.namenodes.lake-ha", "nn1,nn2",
                "fluss.lake.paimon.dfs.client.failover.proxy.provider.lake-ha", "example.FailoverProvider",
                "fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn1", "first.example.com:8020",
                "fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn2", "second.example.com:8021");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("first.example.com:8020"));
        Assertions.assertTrue(checker.probed.contains("second.example.com:8021"));
        Assertions.assertFalse(checker.probed.stream().anyMatch(peer -> peer.startsWith("lake-ha:")));
    }

    @Test
    void flussNestedFilesystemProxyRoutingFailsBeforeAnyProbe() {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "allowed.example.com:9123",
                "fluss.lake.paimon.fs.s3a.proxy.host", "127.0.0.1",
                "fluss.lake.paimon.fs.s3a.proxy.port", "9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void flussNestedFilesystemOptionsKeepDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = Map.of("fluss.lake.paimon.fs.defaultFS", "hdfs://127.0.0.1:8020");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void flussNestedOpaqueCredentialsStayOutOfRoutingInference() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.fs.s3a.session-token", "http://127.0.0.1/token",
                "fluss.lake.paimon.fs.oss.accessKeySecret", "http://127.0.0.1/secret");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void flussNestedMetastoreUriListIsCheckedAtStatementTime() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.hive.metastore.uris",
                "thrift://allowed.example.com:9083,thrift://127.0.0.1:9083");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"));
    }

    @Test
    void flussNestedPhysicalHdfsWarehouseIsAnIndependentPeer() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.warehouse", "hdfs://127.0.0.1:8020/warehouse");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8020"));
    }

    @Test
    void flussNestedProxyUsernameIsOpaqueWithoutAProxyHost() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.fs.s3a.proxy.username", "http://127.0.0.1/user");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "-2", "", "bad", "65536", "2147483648"})
    void trinoHiveS3UnmodeledProxyPortFailsBeforeProbing(String port) {
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.host", "127.0.0.1",
                "trino.hive.s3.proxy.port", port);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "bad", "65536"})
    void trinoHiveS3UnmodeledProxyKeepsDisabledPolicyBehavior(String port) {
        checker.enabled = false;
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.host", "127.0.0.1",
                "trino.hive.s3.proxy.port", port);
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource({"HTTP,true", "HTTPS,true", "HTTP,false", "HTTPS,false"})
    void trinoHiveS3ProxyPortDoesNotDependOnTargetOrProxyProtocol(String protocol, String ssl) {
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.host", "proxy.example.com",
                "trino.hive.s3.proxy.port", "9443", "trino.hive.s3.proxy.protocol", protocol,
                "trino.hive.s3.ssl.enabled", ssl);
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("proxy.example.com:9443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"2001:db8::1", "[2001:db8::1]"})
    void trinoHiveS3ProxyKeepsIpv6Authority(String host) {
        Map<String, String> properties = Map.of("trino.hive.s3.proxy.host", host,
                "trino.hive.s3.proxy.port", "9443");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("2001:db8::1:9443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.defaultFS", "fs.default.name", "oss.hdfs.fs.defaultFS"})
    void flussNestedDefaultFilesystemAliasesKeepHdfsDefaultPort(String key) {
        Map<String, String> properties = Map.of("fluss.lake.paimon.warehouse", "/warehouse",
                "fluss.lake.paimon." + key, "127.0.0.1");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8020"));
    }

    @Test
    void flussNestedHdfsWarehouseKeepsItsDefaultPort() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.warehouse", "hdfs://127.0.0.1/warehouse");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("127.0.0.1:8020"), checker.probed);
    }

    @Test
    void flussNestedAuthoritylessWarehouseCanUseTheGatewayDefault() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.warehouse", "hdfs:///warehouse",
                "fs.defaultFS", "hdfs://gateway.example.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("gateway.example.com:8020"), checker.probed);
    }

    @Test
    void flussNestedHaChecksTheSecondPhysicalNode() {
        Map<String, String> properties = nestedFlussHa();
        properties.put("fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn2", "127.0.0.1:8021");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8021"));
        Assertions.assertFalse(checker.probed.stream().anyMatch(peer -> peer.startsWith("lake-ha:")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dfs.client.failover.proxy.provider.lake-ha", "dfs.ha.namenodes.lake-ha",
            "dfs.namenode.rpc-address.lake-ha.nn2"})
    void flussNestedIncompleteHaFailsBeforeProbing(String key) {
        Map<String, String> properties = nestedFlussHa();
        properties.remove("fluss.lake.paimon." + key);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss.",
            "fs.s3a.bucket.test.", "fs.obs.", "fs.obs.bucket.test."})
    void flussNestedLegacyAndBucketProxyRoutesReuseTheStorageRule(String prefix) {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "allowed.example.com:9123",
                "fluss.lake.paimon." + prefix + "proxy.host", "127.0.0.1",
                "fluss.lake.paimon." + prefix + "proxy.port", "9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource({"warehouse,webhdfs://allowed.example.com:9870/warehouse",
            "fs.defaultFS,swebhdfs://allowed.example.com:9871/warehouse", "warehouse,viewfs://mount/warehouse",
            "fs.default.name,ftp://allowed.example.com:21/warehouse", "warehouse,har:///warehouse.har"})
    void flussNestedUnsupportedTransportsFailBeforeProbing(String key, String value) {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "allowed.example.com:9123",
                "fluss.lake.paimon." + key, value);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"warehouse", "fs.defaultFS", "dfs.nameservices", "dfs.ha.namenodes.lake-ha",
            "dfs.client.failover.proxy.provider.lake-ha", "dfs.namenode.rpc-address.lake-ha.nn2"})
    void flussNestedInterpolatedRoutesFailBeforeProbing(String key) {
        Map<String, String> properties = nestedFlussHa();
        properties.put("fluss.lake.paimon." + key, "${route}");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss.", "fs.s3a.bucket.test."})
    void flussNestedOpaqueProxyUsernamesAreNotPeers(String prefix) {
        Map<String, String> properties = Map.of("fluss.lake.paimon." + prefix + "proxy.username",
                "http://127.0.0.1/user");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void flussNestedEndpointsRemainCheckedWhenTheirNamesContainCredentialWords() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.fs.s3a.token.service.endpoint",
                "http://127.0.0.1:9000/token");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @Test
    void flussNestedUnknownRoutingKeepsDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = Map.of("fluss.lake.paimon.fs.s3a.proxy.host", "127.0.0.1",
                "fluss.lake.paimon.warehouse", "webhdfs://127.0.0.1:9870/warehouse");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    private static Map<String, String> activeJdbcProperties(Map<String, String> properties) {
        // Driver routes exist only for the selected JDBC metastore; dormant options have separate coverage.
        Map<String, String> active = new LinkedHashMap<>(properties);
        active.put("iceberg.catalog.type", "jdbc");
        active.put("paimon.catalog.type", "jdbc");
        return active;
    }

    private static Map<String, String> nestedFlussHa() {
        return new LinkedHashMap<>(Map.of("fluss.lake.paimon.warehouse", "hdfs:///warehouse",
                "fluss.lake.paimon.fs.defaultFS", "hdfs://lake-ha",
                "fluss.lake.paimon.dfs.nameservices", "lake-ha",
                "fluss.lake.paimon.dfs.ha.namenodes.lake-ha", "nn1,nn2",
                "fluss.lake.paimon.dfs.client.failover.proxy.provider.lake-ha", "example.FailoverProvider",
                "fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn1", "first.example.com:8020",
                "fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn2", "second.example.com:8021"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json"})
    void googleServiceAccountTokenUriCannotHideInsideOpaqueJson(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                "iceberg.rest.security.type", "google", key,
                "{\"type\":\"service_account\",\"token_uri\":\"http://127.0.0.1:9000/token\"}");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "gcp.auth.credentials-json|service_account", "gcp.auth.credentials-json|authorized_user",
            "client.credentials-provider.gcp.auth.credentials-json|service_account",
            "client.credentials-provider.gcp.auth.credentials-json|authorized_user"})
    void googleSimpleAllowedTokenUriIsProbed(String key, String type) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                key,
                "{\"type\":\"" + type + "\",\"token_uri\":\"https://token.example.com:9443/token\"}");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("token.example.com:9443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json"})
    void googleCredentialRoutesRemainCompatibleWithoutPolicy(String key) {
        checker.enabled = false;
        Map<String, String> properties = Map.of(key,
                "{\"type\":\"service_account\",\"token_uri\":\"http://127.0.0.1:9000/token\"}");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json"})
    void googleCredentialSecretsStayOpaqueWhileTheirTokenUriIsChecked(String key) {
        Map<String, String> properties = Map.of(key,
                "{\"type\":\"service_account\",\"token_uri\":\"https://token.example.com/token\","
                        + "\"private_key\":\"http://127.0.0.1:9000/opaque\",\"client_email\":\"https://\","
                        + "\"auth_uri\":\"http://127.0.0.1/auth\","
                        + "\"auth_provider_x509_cert_url\":\"http://127.0.0.1/cert\","
                        + "\"client_x509_cert_url\":\"http://127.0.0.1/client-cert\","
                        + "\"token_server_uri\":\"http://127.0.0.1/ignored\"}");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("token.example.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json"})
    void googleAuthorizedUserTokenUriIsAnIndependentPeer(String key) {
        Map<String, String> properties = Map.of(key,
                "{\"type\":\"authorized_user\",\"token_uri\":\"http://127.0.0.1:9000/token\"}");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "gcp.auth.credentials-json|service_account",
            "gcp.auth.credentials-json|authorized_user",
            "client.credentials-provider.gcp.auth.credentials-json|service_account",
            "client.credentials-provider.gcp.auth.credentials-json|authorized_user"})
    void googleMissingTokenUriUsesTheSdkDefault(String key, String type) {
        Map<String, String> properties = Map.of(key, "{\"type\":\"" + type + "\"}");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("oauth2.googleapis.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json"})
    void googleAuthorizedUserEmptyTokenUriAlsoUsesTheDefault(String key) {
        Map<String, String> properties = Map.of(key, "{\"type\":\"authorized_user\",\"token_uri\":\"\"}");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("oauth2.googleapis.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"external_account", "impersonated_service_account", "unknown"})
    void unmodeledGoogleCredentialTypesFailOnlyUnderEnforcement(String type) {
        for (String key : List.of("gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json")) {
            Map<String, String> properties = Map.of(key, "{\"type\":\"" + type + "\","
                    + "\"token_uri\":\"https://token.example.com/token\","
                    + "\"credential_source\":{\"url\":\"http://127.0.0.1/credential\"}}");
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertTrue(checker.probed.isEmpty());
            checker.enabled = false;
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            checker.enabled = true;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "v1/tokens", "ftp://token.example.com/token", "http://["})
    void unmodeledServiceAccountTokenUrisFailBeforeAnyProbe(String endpoint) {
        Map<String, String> properties = Map.of("gcp.auth.credentials-json",
                "{\"type\":\"service_account\",\"token_uri\":\"" + endpoint + "\"}");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "[]", "{", "{}", "{\"type\":null}", "{\"type\":1}",
            "{\"type\":\"service_account\",\"token_uri\":null}",
            "{\"type\":\"service_account\",\"token_uri\":1}",
            "{\"type\":\"service_account\",\"token_uri\":[]}",
            "{\"type\":\"service_account\",\"token_uri\":{}}"})
    void googleJsonSurfaceDefersMalformedRoutingToEnforcement(String json) {
        Map<String, String> properties = Map.of("gcp.auth.credentials-json", json);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void googleDuplicateTokenUriUsesTheSdkFinalValue(boolean rejectedLast) {
        String allowed = "https://token.example.com/token";
        String denied = "http://127.0.0.1:9000/token";
        Map<String, String> properties = Map.of("gcp.auth.credentials-json",
                "{\"type\":\"service_account\",\"token_uri\":\"" + (rejectedLast ? allowed : denied)
                        + "\",\"token_uri\":\"" + (rejectedLast ? denied : allowed) + "\"}");
        if (rejectedLast) {
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
        } else {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertEquals(List.of("token.example.com:443"), checker.probed);
        }
    }

    @Test
    void googleEscapedJsonEndpointNameIsStillChecked() {
        Map<String, String> properties = Map.of("gcp.auth.credentials-json",
                "{\"type\":\"service_account\",\"token_\\u0075ri\":\"http://127.0.0.1:9000/token\"}");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @Test
    void googleProviderJsonOverrideIsCheckedAlongsideTheRootCredentials() {
        Map<String, String> properties = Map.of("gcp.auth.credentials-json",
                "{\"type\":\"service_account\",\"token_uri\":\"https://token.example.com/token\"}",
                "client.credentials-provider.gcp.auth.credentials-json",
                "{\"type\":\"authorized_user\",\"token_uri\":\"http://127.0.0.1:9000/token\"}");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("token.example.com:443"));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void googleJsonParseFailureNeverLeaksCredentialMaterial() {
        String marker = "fixture-private-key-marker";
        Map<String, String> properties = Map.of("gcp.auth.credentials-json",
                "{\"type\":\"service_account\",\"private_key\":\"" + marker + "\",\"token_uri\":{}");
        DdlException failure = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertFalse(failure.getMessage().contains(marker));
        Assertions.assertFalse(failure.getMessage().contains("private_key"));
        Assertions.assertNull(failure.getCause());
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void googleDuplicateTypeUsesTheSdkFinalRouteModel(boolean unmodeledLast) {
        String supported = "service_account";
        String unsupported = "external_account";
        Map<String, String> properties = Map.of("gcp.auth.credentials-json",
                "{\"type\":\"" + (unmodeledLast ? supported : unsupported) + "\",\"type\":\""
                        + (unmodeledLast ? unsupported : supported)
                        + "\",\"token_uri\":\"https://token.example.com/token\"}");
        if (unmodeledLast) {
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertTrue(checker.probed.isEmpty());
        } else {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertEquals(List.of("token.example.com:443"), checker.probed);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json"})
    void googleEmptyJsonKeepsOperatorCredentialFallbackOpaque(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com", key, "");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "gcp.auth.credentials-json|gdch_service_account|token_uri|false",
            "gcp.auth.credentials-json|gdch_service_account|token_uri|true",
            "gcp.auth.credentials-json|external_account_authorized_user|token_url|false",
            "gcp.auth.credentials-json|external_account_authorized_user|token_url|true",
            "client.credentials-provider.gcp.auth.credentials-json|gdch_service_account|token_uri|false",
            "client.credentials-provider.gcp.auth.credentials-json|gdch_service_account|token_uri|true",
            "client.credentials-provider.gcp.auth.credentials-json|external_account_authorized_user|token_url|false",
            "client.credentials-provider.gcp.auth.credentials-json|external_account_authorized_user|token_url|true"})
    void googleOtherSimpleTypesCheckTheirLiteralTokenEndpoint(String key, String type, String field, boolean rejected) {
        String endpoint = rejected ? "https://127.0.0.1:9443/token" : "https://token.example.com:9443/token";
        Map<String, String> properties = Map.of(key,
                "{\"type\":\"" + type + "\",\"" + field + "\":\"" + endpoint + "\"}");
        if (rejected) {
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertEquals(List.of("127.0.0.1:9443"), checker.probed);
        } else {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertEquals(List.of("token.example.com:9443"), checker.probed);
        }
    }

    @ParameterizedTest
    @CsvSource({"gdch_service_account, token_uri", "external_account_authorized_user, token_url"})
    void googleOtherSimpleTypesHaveNoDefaultTokenEndpoint(String type, String field) {
        for (String key : List.of("gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json")) {
            for (String value : List.of("", "\"\"", "null", "1", "[]", "{}")) {
                Map<String, String> properties = Map.of(key,
                        "{\"type\":\"" + type + "\"" + (value.isEmpty() ? "" : ",\"" + field + "\":" + value)
                                + "}");
                Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                        new IcebergConnectorProvider().securitySurface(properties), properties));
                Assertions.assertTrue(checker.probed.isEmpty());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {" http://127.0.0.1:9000/token", "\thttps://127.0.0.1:9000/token \n"})
    void canonicalOauthTrimmingCannotHideAnAbsoluteDestination(String value) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                "iceberg.rest.security.type", "oauth2", "iceberg.rest.oauth2.credential", "fixture:secret",
                "iceberg.rest.oauth2.server-uri", value);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"oauth2-server-uri", "client.credentials-provider.oauth2-server-uri",
            "client.refresh-credentials-endpoint", "gcs.oauth2.refresh-credentials-endpoint",
            "signer.endpoint", "rest.remote-signing.endpoint"})
    void rawSdkPathsKeepTheirWhitespaceSemantics(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                key, " http://127.0.0.1:9000/path");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @Test
    void paddedCanonicalRelativeOauthKeepsItsCheckedBase() {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                "iceberg.rest.oauth2.server-uri", " \tv1/oauth/tokens ");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "warehouse|webhdfs://127.0.0.1:9870/warehouse",
            "warehouse|swebhdfs://127.0.0.1:9871/warehouse",
            "hive.metastore.warehouse.dir|webhdfs://127.0.0.1:9870/warehouse",
            "fs.defaultFS|webhdfs://127.0.0.1:9870/warehouse",
            "fs.default.name|swebhdfs://127.0.0.1:9871/warehouse",
            "oss.hdfs.fs.defaultFS|webhdfs://127.0.0.1:9870/warehouse",
            "hadoop.fs.defaultFS|swebhdfs://127.0.0.1:9871/warehouse",
            "fs.viewfs.mounttable.test.link./warehouse|webhdfs://127.0.0.1:9870/warehouse",
            "paimon.s3.assumed.role.sts.endpoint|webhdfs://127.0.0.1:9870/warehouse",
            "dfs.extra.uri|swebhdfs://127.0.0.1:9871/warehouse",
            "warehouse|viewfs://test/warehouse",
            "fs.defaultFS|viewfs://test/warehouse",
            "warehouse|ftp://127.0.0.1:2121/warehouse",
            "warehouse|ftp:/warehouse",
            "fs.defaultFS|ftp://127.0.0.1:2121/warehouse",
            "warehouse|har://webhdfs-storage.example.com:9870/archive.har/warehouse",
            "warehouse|har:///archive.har/warehouse",
            "fs.defaultFS|har://hdfs-storage.example.com:8020/archive.har/warehouse"})
    void unmodeledFilesystemRoutingFailsBeforeAnyProbe(String key, String value) {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("warehouse", "/warehouse");
        properties.put("hive.metastore.uris", "thrift://allowed.example.com:9083");
        properties.put(key, value);
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("hive.metastore.uris");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test", surface, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", surface, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void viewFsNflyCannotHideALaterTargetInAMixedUriList() {
        Map<String, String> properties = Map.of("warehouse", "viewfs://test/warehouse",
                "fs.viewfs.mounttable.test.linkNfly.minReplication=2,readMostRecent=true./warehouse",
                "file:///tmp/catalog_ssrf_test,webhdfs://storage.example.com:9870/base");
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "fs.s3a.session-token|webhdfs://127.0.0.1:9870/credential",
            "paimon.fs.s3.secret-key|webhdfs://127.0.0.1:9870/credential",
            "fs.s3a.session-token|ftp://127.0.0.1:2121/credential",
            "paimon.fs.s3.secret-key|ftp://127.0.0.1:2121/credential",
            "fs.s3a.session-token|har://hdfs-storage.example.com:8020/archive.har/credential",
            "paimon.fs.s3.secret-key|har://hdfs-storage.example.com:8020/archive.har/credential"})
    void filesystemShapedOpaqueCredentialsDoNotBecomeRoutes(String key, String value) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                Map.of(key, value, "warehouse", "file:///tmp/catalog_ssrf_test")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:oceanbase://allowed.example.com:2881/db?socksProxyHost=127.0.0.1&socksProxyPort=1544",
            "jdbc:oceanbase://allowed.example.com:2881/db?socksProxyHost=",
            "jdbc:oceanbase://allowed.example.com:2881/db?socketFactory=example.SocketFactory",
            "jdbc:oceanbase://allowed.example.com:2881/db?localSocket=/tmp/catalog_ssrf.sock",
            "jdbc:oceanbase://allowed.example.com:2881/db?pipe=test_pipe",
            "jdbc:oceanbase://allowed.example.com:2881/db?sharedMemory=test_segment",
            "jdbc:oceanbase://allowed.example.com:2881/db?obProxySocket=https://127.0.0.1/config",
            "jdbc:oceanbase://allowed.example.com:2881/db?user=test#&socksProxyHost=127.0.0.1",
            "jdbc:oceanbase://allowed.example.com:2881/db?\"ignored=x&socksProxyHost=127.0.0.1"})
    void oceanbaseUnmodeledTransportsFailBeforeAnyProbe(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "jdbc:oceanbase://allowed.example.com:2881/db?useSSL=true|allowed.example.com:2881",
            "jdbc:oceanbase://allowed.example.com:2881/db?password='a&socksProxyHost=127.0.0.1'"
                    + "|allowed.example.com:2881",
            "jdbc:oceanbase://allowed.example.com:2881/db?SOCKSPROXYHOST=127.0.0.1|allowed.example.com:2881",
            "jdbc:oceanbase://allowed.example.com:2881/db?%73ocksProxyHost=127.0.0.1|allowed.example.com:2881",
            "jdbc:oceanbase://allowed.example.com:2881/db?port=3307&port=1544|allowed.example.com:3307",
            "jdbc:oceanbase://allowed.example.com:2881/db?password=test#&port=3307|allowed.example.com:3307",
            "jdbc:oceanbase://allowed.example.com/db?useSSL=true|allowed.example.com:3306",
            "jdbc:oceanbase://allowed.example.com:2881,second.example.com:2882/db"
                    + "|allowed.example.com:2881;second.example.com:2882",
            "jdbc:oceanbase://[2001:db8::1]:2881/db|2001:db8::1:2881",
            "jdbc:oceanbase://allowed.example.com:0/db?port=3307|allowed.example.com:3307",
            "jdbc:oceanbase://allowed.example.com:99999/db?port=3307|allowed.example.com:3307",
            "jdbc:oceanbase://[2001:db8::1]/db?port=3307|2001:db8::1:3307"})
    void oceanbaseLiteralPeersAndNonRoutingOptionsArePreserved(String url, String expected) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of(expected.split(";")), checker.probed);
    }

    @Test
    void oceanbaseQuotedPasswordKeepsTheDriversAsymmetricOpeningRule() {
        String url = "jdbc:oceanbase://allowed.example.com:2881/db?password=a\\\"b&socksProxyHost=127.0.0.1";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of("allowed.example.com:2881"), checker.probed);
    }

    @Test
    void oceanbaseQueryPortOverridesItsExplicitAuthorityPort() {
        checker.blockedPort = 1544;
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:oceanbase://allowed.example.com:2881/db?port=1544")));
        Assertions.assertEquals(List.of("allowed.example.com:1544"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc:oceanbase:loadbalance://allowed.example.com:2881/db",
            "jdbc:oceanbase:oracle://allowed.example.com:2881/db",
            "jdbc:oceanbase://address=(host=127.0.0.1)(port=2881)/db",
            "jdbc:oceanbase://[2001:db8::1]/db"})
    void oceanbaseUnmodeledAuthorityFormsFailClosed(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcs.service.host", "gcs.oauth2.refresh-credentials-endpoint"})
    void icebergNativeGcsDestinationsCannotBypassAdmission(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                key, "https://127.0.0.1/credentials");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcs.service.host", "gcs.oauth2.refresh-credentials-endpoint"})
    void icebergNativeGcsDestinationsAcceptAnAllowedAuthority(String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://allowed.example.com",
                key, "https://credentials.example.com/path");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("credentials.example.com:443"));
    }

    @Test
    void icebergProviderProxyPairChecksItsOwnHost() {
        Map<String, String> properties = Map.of("uri", "https://allowed.example.com",
                "client.credentials-provider.rest.client.proxy.hostname", "127.0.0.1",
                "client.credentials-provider.rest.client.proxy.port", "9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void icebergProviderProxyPortCanActivateAnInheritedHost() {
        Map<String, String> properties = Map.of("uri", "https://allowed.example.com",
                "rest.client.proxy.hostname", "127.0.0.1",
                "client.credentials-provider.rest.client.proxy.port", "9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void icebergProviderProxyHostCanInheritTheRootPort() {
        Map<String, String> properties = Map.of("uri", "https://allowed.example.com",
                "client.credentials-provider.rest.client.proxy.hostname", "127.0.0.1",
                "rest.client.proxy.port", "9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void icebergProviderPortOverrideCannotHideBehindTheRootPort() {
        checker.blockedPort = 9100;
        Map<String, String> properties = Map.of("uri", "https://allowed.example.com",
                "rest.client.proxy.hostname", "allowed.example.com", "rest.client.proxy.port", "9000",
                "client.credentials-provider.rest.client.proxy.port", "9100");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("allowed.example.com:9000"));
        Assertions.assertTrue(checker.probed.contains("allowed.example.com:9100"));
    }

    @Test
    void derivedEndpointsAreCheckedWithoutARawProperty() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY
                .withSsrfEndpointValues("derived", "http://127.0.0.1:9000");
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", surface, Map.of()));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " "})
    void derivedEndpointsAreCheckedEvenWhenTheRawValueIsBlank(String raw) {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY
                .withSsrfEndpointValues("derived", "http://127.0.0.1:9000");
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", surface, Map.of("derived", raw)));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @Test
    void derivedEndpointsRetainLiteralValidation() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY
                .withSsrfEndpointValues("derived", "https://${host}");
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", surface, Map.of()));
        Assertions.assertTrue(error.getMessage().contains("must be literal"));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void everyDerivedEndpointParsesBeforeAnyProbe() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY
                .withSsrfEndpointValues("derived", "https://allowed.example.com", "http://");
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", surface, Map.of()));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void icebergProviderProxyProjectionPreservesIpv6AndBothPorts() {
        Map<String, String> properties = Map.of("rest.client.proxy.hostname", "2001:db8::1",
                "rest.client.proxy.port", "9000", "client.credentials-provider.rest.client.proxy.port", "9100");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("2001:db8::1:9000", "2001:db8::1:9100"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"invalid", "${port}", "", "-1", "65536"})
    void icebergUnresolvedProviderProxyPortsFailClosedOnlyWhenEnabled(String port) {
        Map<String, String> properties = Map.of("rest.client.proxy.hostname", "allowed.example.com",
                "rest.client.proxy.port", "9000", "client.credentials-provider.rest.client.proxy.port", port);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void icebergProviderProxyHostRemainsInactiveUntilAPortIsAdded() {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("client.credentials-provider.rest.client.proxy.hostname", "127.0.0.1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        properties.put("rest.client.proxy.port", "9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void icebergRestProxyChecksItsSeparateConfiguredPort() {
        Map<String, String> properties = Map.of("rest.client.proxy.hostname", "127.0.0.1",
                "rest.client.proxy.port", "9000", "rest.client.proxy.password", "https://");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @Test
    void icebergAllowedRestProxyAndOpaqueCredentialsAreAccepted() {
        Map<String, String> properties = Map.of("rest.client.proxy.hostname", "allowed.example.com",
                "rest.client.proxy.port", "9000", "rest.client.proxy.username", "http://",
                "rest.client.proxy.password", "https://");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:9000"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "0", "65536", "${port}", "invalid"})
    void icebergUnresolvedRestProxyPortsFailBeforeProbing(String port) {
        Map<String, String> properties = Map.of("rest.client.proxy.hostname", "allowed.example.com",
                "rest.client.proxy.port", port);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void icebergAddingAProxyPortActivatesTheStoredHost() {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("rest.client.proxy.hostname", "127.0.0.1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        properties.put("rest.client.proxy.port", "9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.s3a.", "paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss.",
            "fs.s3a.bucket.test.", "paimon.s3.bucket.test.", "paimon.s3a.bucket.test.",
            "paimon.fs.s3.bucket.test.", "paimon.fs.oss.bucket.test.", "fs.obs.", "fs.obs.bucket.test."})
    void filesystemProxyHostsAndAliasesFailClosedBeforeProbing(String prefix) {
        Map<String, String> properties = Map.of("s3.endpoint", "https://allowed.example.com",
                prefix + "proxy.host", "127.0.0.1", prefix + "proxy.port", "9000",
                prefix + "proxy.password", "https://");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void s3aProxyOptionsRemainCompatibleWhenPolicyIsDisabled() {
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("fs.s3a.proxy.host", "127.0.0.1",
                        "fs.s3a.proxy.port", "9000")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void allowedFilesystemProxyHostsAlsoRequireModeledRouting() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("fs.s3a.proxy.host", "allowed.example.com",
                        "fs.s3a.proxy.port", "9000")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void blankFilesystemProxyHostsAndCredentialsRemainOpaque() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("fs.s3a.proxy.host", " ", "fs.obs.proxy.host", "",
                        "fs.s3a.proxy.password", "https://", "fs.obs.proxy.username", "http://")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"127.0.0.1:9000", "http://127.0.0.1:9000"})
    void gcsProxyAddressesAreCheckedWithOrWithoutAScheme(String address) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("fs.gs.proxy.address", address)));
        Assertions.assertEquals(List.of("127.0.0.1:9000"), checker.probed);
    }

    @Test
    void allowedGcsProxyAddressRetainsItsConfiguredPort() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("fs.gs.proxy.address", "allowed.example.com:9000")));
        Assertions.assertEquals(List.of("allowed.example.com:9000"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"hosts", "elasticsearch.hosts"})
    void elasticsearchMixedNodeListChecksTheBareNodeAfterAPath(String key) {
        Map<String, String> properties = Map.of(key, "https://allowed.example.com:9200/,127.0.0.1:9200");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new EsConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:9200", "127.0.0.1:9200"), checker.probed);
    }

    @Test
    void urlShapedOpaqueCredentialsDoNotBecomeInferredEndpoints() throws Exception {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY.withSsrfEndpointPrefixes("sdk.")
                .withSensitiveKeyPrefix("sdk.", "password", "secret", "token");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", surface,
                Map.of("sdk.connection-password", "https://", "sdk.client_secret", "http://")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void jdbcWhitespaceNormalizationCannotHideAHostOverride() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:sqlserver://allowed.example.com;server Name=127.0.0.1;port Number=1544")));
        Assertions.assertEquals(List.of("allowed.example.com:1433", "127.0.0.1:1544"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"URL:http://127.0.0.1:9000/keys", "HtTp://127.0.0.1:9000/keys",
            "%09URL%3Ahttps%3A%2F%2F127.0.0.1%3A9000%2Fkeys%0D%0A",
            "http://fixture:secret@127.0.0.1:9000/keys?token=fixture"})
    void mysqlTlsStoreLocationsUseTheJdkUrlConstructor(String value) {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?"
                + "clientCertificateKeyStoreUrl=" + value);
        DdlException error = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
        Assertions.assertFalse(error.getMessage().contains("fixture:secret"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "clientCertificateKeyStoreUrl=http://127.0.0.1:9000/keys&clientCertificateKeyStoreUrl=https://store.example.com:9443/keys",
            "trustCertificateKeyStoreUrl=http://127.0.0.1:9000/keys&trustCertificateKeyStoreUrl=https://store.example.com:9443/keys",
            "clientCertificateKeyStore%55rl=http://127.0.0.1:9000/keys&clientCertificateKeyStoreUrl=https://store.example.com:9443/keys"})
    void mysqlLastDecodedTlsStoreOptionWins(String query) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?" + query)));
        Assertions.assertEquals(List.of("allowed.example.com:3306", "store.example.com:9443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "clientCertificateKeyStoreUrl=http://127.0.0.1:9000/keys&clientCertificateKeyStoreUrl",
            "trustCertificateKeyStoreUrl=http://127.0.0.1:9000/keys&trustCertificateKeyStoreUrl=",
            "clientCertificateKeyStoreURL=http://127.0.0.1:9000/keys",
            "CLIENTCERTIFICATEKEYSTOREURL=http://127.0.0.1:9000/keys"})
    void mysqlClearedOrUnknownTlsStoreOptionsKeepTheirDriverSemantics(String query) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"),
                Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?" + query)));
        Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"file:store.jks", "file:/fixtures/client+keys.p12", "file://LOCALHOST/fixtures/store.jks",
            "file://~/fixtures/store.jks", "file://fixture:secret@localhost:1234/fixtures/store.jks",
            "file://fixture@~:1234/fixtures/store.jks", "URL:file:relative+store.jks"})
    void mysqlLocalTlsStoreFormsStayLocalAfterQueryDecoding(String value) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url",
                        "jdbc:mysql://allowed.example.com/db?clientCertificateKeyStoreUrl=" + value)));
        Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"ftp://allowed.example.com:21/keys", "jar:http://allowed.example.com/keys.jar!/keys",
            "jar:file:/fixtures/keys.jar!/keys", "file://127.0.0.1/keys", "file://localhost./keys",
            "file://[::1]/keys", "/fixtures/keys.jks", "relative.jks", "url:%20http://allowed.example.com/keys",
            "http://", "%20%20"})
    void mysqlUnmodeledTlsStoreRoutesFailBeforeAnyProbe(String value) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url",
                        "jdbc:mysql://allowed.example.com/db?clientCertificateKeyStoreUrl=" + value)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl"})
    void mysqlUrlTlsFlagsCannotHideAStoreActivatedBySuppliedProperties(String key) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://allowed.example.com/db?sslMode=DISABLED"
                + "&" + key.replace("Url", "Type") + "=&" + key + "=http://127.0.0.1:9000/keys",
                "jdbc.sslMode", "VERIFY_IDENTITY", "jdbc." + key.replace("Url", "Type"), "JKS"));
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|JDBC.clientCertificateKeyStoreUrl",
            "iceberg|jdbc.clientCertificateKeyStoreURL", "iceberg|iceberg.jdbc.clientCertificateKeyStoreUrl",
            "paimon|paimon.JDBC.clientCertificateKeyStoreUrl", "paimon|paimon.jdbc.clientCertificateKeyStoreURL",
            "paimon|PAIMON.JDBC.trustCertificateKeyStoreUrl"})
    void suppliedTlsStoreKeysKeepTheirConsumerCaseRules(String type, String key) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                type + ".jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                key, "http://127.0.0.1:9000/keys"));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc.clientCertificateKeyStoreUrl", "jdbc.trustCertificateKeyStoreUrl",
            "paimon.jdbc.clientCertificateKeyStoreUrl", "PAIMON.jdbc.trustCertificateKeyStoreUrl"})
    void suppliedTlsStoreFailuresKeepDisabledPolicyBehavior(String key) {
        checker.enabled = false;
        Map<String, String> properties = activeJdbcProperties(Map.of(key, "jar:http://127.0.0.1/keys.jar!/keys"));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void suppliedTlsStorePasswordsAndTypesRemainOpaque() {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                "paimon.jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                "jdbc.clientCertificateKeyStorePassword", "http://127.0.0.1:9000/password",
                "jdbc.trustCertificateKeyStoreType", "http://127.0.0.1:9000/type",
                "paimon.jdbc.trustCertificateKeyStorePassword", "http://127.0.0.1:9000/password"));
        for (ConnectorProvider provider : List.of(new IcebergConnectorProvider(), new PaimonConnectorProvider())) {
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc.clientCertificateKeyStoreUrl", "jdbc.trustCertificateKeyStoreUrl"})
    void icebergJdbcSuppliedTlsStoresCannotOverrideTheCheckedDatabase(String key) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                key, "http://127.0.0.1:9000/keys"));
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc.clientCertificateKeyStoreUrl", "jdbc.trustCertificateKeyStoreUrl",
            "paimon.jdbc.clientCertificateKeyStoreUrl", "paimon.jdbc.trustCertificateKeyStoreUrl",
            "PAIMON.jdbc.clientCertificateKeyStoreUrl", "PaImOn.jdbc.trustCertificateKeyStoreUrl"})
    void paimonJdbcSuppliedTlsStoreAliasesCannotEscapeAdmission(String key) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "paimon.jdbc.uri", "jdbc:mysql://allowed.example.com/db",
                key, "http://127.0.0.1:9000/keys"));
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @CsvSource({"clientCertificateKeyStoreUrl,REQUIRED", "clientCertificateKeyStoreUrl,PREFERRED",
            "trustCertificateKeyStoreUrl,VERIFY_CA", "trustCertificateKeyStoreUrl,VERIFY_IDENTITY"})
    void mysqlTlsStoreUrlsCannotHideAnIndependentPeer(String key, String mode) {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?sslMode=" + mode
                + "&" + key + "=http://127.0.0.1:9000/keys");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl"})
    void mysqlAllowedTlsStoreUrlsCheckBothTheDatabaseAndStore(String key) {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?sslMode=VERIFY_IDENTITY"
                + "&" + key + "=https://store.example.com:9443/keys");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        Assertions.assertEquals(List.of("allowed.example.com:3306", "store.example.com:9443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl"})
    void mysqlLocalTlsStoresDoNotSelectANetworkPeer(String key) {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?sslMode=VERIFY_IDENTITY"
                + "&" + key + "=file:///tmp/catalog_ssrf_fixture.p12");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStorePassword", "trustCertificateKeyStorePassword"})
    void mysqlTlsStorePasswordsAreOpaque(String key) {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?sslMode=VERIFY_IDENTITY"
                + "&" + key + "=http://127.0.0.1:9000/opaque-password");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        Assertions.assertEquals(List.of("allowed.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStoreUrl", "trustCertificateKeyStoreUrl"})
    void mysqlTlsStoreUrlsKeepDisabledPolicyBehavior(String key) {
        checker.enabled = false;
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?sslMode=VERIFY_IDENTITY"
                + "&" + key + "=http://127.0.0.1:9000/keys");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"clientCertificateKeyStore%55rl", "trustCertificateKeyStore%55rl"})
    void mysqlTlsStorePropertyNamesAndValuesAreDecoded(String key) {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://allowed.example.com/db?sslMode=VERIFY_IDENTITY"
                + "&" + key + "=http%3A%2F%2F127.0.0.1%3A9000%2Fkeys");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:mysql://127.0.0.1:3306,user:pass@allowed.example.com:3306/db",
            "jdbc:mysql://user:pass@127.0.0.1:3306,other:pass@allowed.example.com:3306/db"})
    void mysqlPerHostCredentialsCannotHideAnEarlierDestination(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of("127.0.0.1:3306"), checker.probed);
    }

    @Test
    void mysqlPreservesEveryHostWithIndependentCredentials() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url",
                        "jdbc:mysql://user:pass@first.example.com:3306,other:pass@second.example.com:3307/db")));
        Assertions.assertEquals(List.of("first.example.com:3306", "second.example.com:3307"), checker.probed);
    }

    @Test
    void mysqlDecodesCredentialSeparatorsAfterSplittingHosts() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url",
                        "jdbc:mysql://user:pa%2Css%40word@first.example.com:3306,"
                                + "user%40name:p@second.example.com/db")));
        Assertions.assertEquals(List.of("first.example.com:3306", "second.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "jdbc:mysql://allowed.example.com/db?port=1544|allowed.example.com:1544",
            "jdbc:mysql://allowed.example.com/db?p%6Frt=%31%35%34%34|allowed.example.com:1544",
            "jdbc:mysql://allowed.example.com:3307/db?port=invalid|allowed.example.com:3307",
            "jdbc:mysql://allowed.example.com:3307/db?PORT=1544&port=2544|allowed.example.com:3307",
            "jdbc:mysql://allowed.example.com/db?port=1544&port=2544|allowed.example.com:2544",
            "jdbc:mysql://allowed.example.com/db?port=1544#&port=2544|allowed.example.com:1544",
            "jdbc:mysql://allowed%2Eexample.com:%31%35%34%34/db|allowed.example.com:1544",
            "jdbc:mysql://[2001:db8::1]/db|2001:db8::1:3306",
            "jdbc:mysql://allowed.example.com/db?port|allowed.example.com:3306",
            "jdbc:mysql://allowed.example.com/db?port=-1|allowed.example.com:3306",
            "jdbc:mysql://allowed.example.com:-1/db?port=1544|allowed.example.com:1544",
            "jdbc:mysql://allowed.example.com/db?SOCKSPROXYHOST=127.0.0.1|allowed.example.com:3306",
            "jdbc:mysql://allowed.example.com/db?dnsSrv=false|allowed.example.com:3306"})
    void mysqlUsesDriverPortPrecedenceAndValueDecoding(String url, String expected) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of(expected), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:mysql://allowed.example.com/db?socksProxyHost=127.0.0.1",
            "jdbc:mysql://allowed.example.com/db?socksProxyHost",
            "jdbc:mysql://allowed.example.com/db?socksProxyHost=127.0.0.1&socksProxyHost",
            "jdbc:mysql://allowed.example.com/db?socksProxy%48ost=127.0.0.1",
            "jdbc:mysql://allowed.example.com/db?socksProxyHost=",
            "JDBC:MYSQL://allowed.example.com/db?so cksProxyHost=127.0.0.1",
            "jdbc:mysql://allowed.example.com/db?dnsSrv=true",
            "jdbc:mysql://allowed.example.com/db?PORT=1544&port=2544",
            "jdbc:mysql://[allowed.example.com,127.0.0.1]/db",
            "jdbc:mysql://address=(host=127.0.0.1)(port=3306)/db"})
    void mysqlUnresolvedRoutingFailsBeforeAnyProbe(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss."})
    void paimonStorageAliasesCannotHideTheEffectiveEndpoint(String prefix) {
        Map<String, String> properties = Map.of("paimon.catalog.type", "hms", "warehouse", "s3a://bucket/warehouse",
                "hive.metastore.uris", "thrift://allowed.example.com:9083",
                "s3.endpoint", "https://allowed.example.com",
                prefix + "endpoint", "http://127.0.0.1:9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss."})
    void metastoreStorageAliasesAndStsEndpointsAreShared(String prefix) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of(prefix + "assumed.role.sts.endpoint", "http://127.0.0.1:9000")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss."})
    void paimonStorageCredentialsStayOpaqueWithoutTheConfiguredMaskPattern(String prefix) {
        String previous = Config.datasource_sensitive_property_pattern;
        try {
            Config.datasource_sensitive_property_pattern = "(?!)";
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                    Map.of(prefix + "endpoint", "https://allowed.example.com", prefix + "access.key", "https://",
                            prefix + "secret.key", "http://", prefix + "session.token", "https://",
                            prefix + "proxy.username", "http://", prefix + "proxy.password", "https://",
                            prefix + "access-key", "https://", prefix + "secret-key", "https://")));
            Assertions.assertEquals(List.of("allowed.example.com:443"), checker.probed);
        } finally {
            Config.datasource_sensitive_property_pattern = previous;
        }
    }

    @Test
    void preferredOssHdfsEndpointCannotHideBehindTheCheckedAlias() {
        Map<String, String> properties = Map.of("fs.oss-hdfs.support", "true", "oss.hdfs.region", "test-region",
                "oss.endpoint", "https://allowed.example.com", "oss.hdfs.endpoint", "http://127.0.0.1:9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @Test
    void ossHdfsDefaultFilesystemAliasIsCheckedAndInherited() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("warehouse", "hdfs:///warehouse",
                        "oss.hdfs.fs.defaultFS", "hdfs://127.0.0.1:8020")));
        Assertions.assertEquals(List.of("127.0.0.1:8020"), checker.probed);
    }

    @Test
    void elasticsearchTrailingSeparatorsFollowTheClientSemantics() {
        Map<String, String> properties = Map.of("hosts", "https://allowed.example.com:9200/,  ");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new EsConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("allowed.example.com:9200"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "jdbc:postgresql://old.example.com/db?PGHOST=allowed.example.com&PGPORT=1544|allowed.example.com:1544",
            "jdbc:postgresql://old.example.com/db?HoSt=allowed.example.com&PORT=1544|allowed.example.com:1544",
            "jdbc:postgresql://old.example.com/db?PGHOST=allowed%2Eexample.com&PGPORT=%31%35%34%34"
                    + "|allowed.example.com:1544",
            "jdbc:postgresql://allowed.example.com/db?PGPORT=1544|allowed.example.com:1544",
            "jdbc:postgresql://allowed.example.com/db?pghost=127.0.0.1|allowed.example.com:5432",
            "jdbc:postgresql://allowed.example.com/db?%50GHOST=127.0.0.1|allowed.example.com:5432",
            "jdbc:postgresql://old.example.com/db?PGHOST=127.0.0.1&host=allowed.example.com"
                    + "|allowed.example.com:5432",
            "jdbc:postgresql://allowed.example.com/db?host|allowed.example.com:5432",
            "jdbc:postgresql://old.example.com:invalid/db?host=allowed.example.com&port=1544"
                    + "|allowed.example.com:1544",
            "jdbc:postgresql://old.example.com/db?host=%5B2001%3Adb8%3A%3A1%5D&port=1544"
                    + "|2001:db8::1:1544",
            "jdbc:postgresql:db?PGHOST=allowed.example.com&PGPORT=1544|allowed.example.com:1544"})
    void postgresqlQueryPropertiesUseDriverPrecedence(String url, String expected) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertEquals(List.of(expected), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "jdbc:postgresql://allowed.example.com/db?PGHOST=127.0.0.1&PGPORT=1544",
            "jdbc:postgresql://allowed.example.com/db?host=127%2E0%2E0%2E1&port=1544",
            "jdbc:postgresql://allowed.example.com/db?x=a#fragment&PGHOST=127.0.0.1&PGPORT=1544",
            "jdbc:postgresql://allowed.example.com/db?PGHOST=allowed.example.com,127.0.0.1&PGPORT=5432,1544",
            "jdbc:postgresql://allowed.example.com/db?PGHOST=127.0.0.1&PGPORT=1544&pghost=allowed.example.com",
            "jdbc:postgresql://allowed.example.com/db?PGHOST=127.0.0.1&PGPORT=1544&%50GHOST=allowed.example.com",
            "jdbc:postgresql://allowed.example.com/db?PGHOST=127.0.0.1&PGH OST=allowed.example.com&PGPORT=1544",
            "jdbc:postgresql://allowed.example.com/db?PGHOST=allowed.example.com&PGH OST=127.0.0.1&PGPORT=1544"})
    void postgresqlCannotHideTheEffectiveOrNormalizedDestination(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:1544"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc:postgresql://allowed.example.com/db?PGHOST=first,second&PGPORT=5432",
            "jdbc:postgresql://allowed.example.com/db?PGHOST=", "jdbc:postgresql://allowed.example.com/db?PGPORT=",
            "jdbc:postgresql://allowed.example.com/db?PGHOST", "jdbc:postgresql://allowed.example.com/db?PGPORT=%XX",
            "jdbc:postgresql:db?service=test"})
    void invalidPostgresqlTargetsFailBeforeAnyProbe(String url) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url", url)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void postgresqlPreservesEveryEffectiveHostAndPort() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("jdbc_url",
                        "jdbc:postgresql://old.example.com/db?PGHOST=first.example.com,second.example.com"
                                + "&PGPORT=1544,2544")));
        Assertions.assertEquals(List.of("first.example.com:1544", "second.example.com:2544"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"warehouse", "paimon.warehouse", "hive.metastore.warehouse.dir",
            "fs.defaultFS", "fs.default.name", "fs.viewfs.mounttable.test.link./data"})
    void literalHdfsStorageDestinationsAreChecked(String key) {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("warehouse", "/warehouse");
        properties.put(key, "hdfs://127.0.0.1:8020/warehouse");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("127.0.0.1:8020"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/warehouse", "hdfs:/warehouse", "hdfs:///warehouse"})
    void hdfsWarehousesInheritTheCheckedDefaultFilesystem(String warehouse) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("warehouse", warehouse,
                        "fs.defaultFS", "hdfs://127.0.0.1:1544")));
        Assertions.assertEquals(List.of("127.0.0.1:1544"), checker.probed);
    }

    @Test
    void hdfsDefaultFilesystemAliasesCannotHideOneAnother() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("warehouse", "hdfs:///warehouse",
                        "fs.defaultFS", "hdfs://allowed.example.com:8020", "fs.default.name", "127.0.0.1:1544")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:1544"));
    }

    @Test
    void authoritylessHdfsRequiresAnInlineDefault() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("warehouse", "hdfs:///warehouse")));
        Assertions.assertTrue(checker.probed.isEmpty());
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                Map.of("warehouse", "hdfs:/warehouse", "fs.default.name", "allowed.example.com:9000")));
        Assertions.assertEquals(List.of("allowed.example.com:9000"), checker.probed);
    }

    @Test
    void physicalHdfsDefaultPortAndLegacyDefaultNameAreChecked() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                Map.of("warehouse", "hdfs://allowed.example.com/warehouse")));
        Assertions.assertEquals(List.of("allowed.example.com:8020"), checker.probed);
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("warehouse", "/warehouse",
                        "fs.default.name", "127.0.0.1:1544")));
        Assertions.assertEquals(List.of("127.0.0.1:1544"), checker.probed);
    }

    @Test
    void hadoopLocalDefaultSentinelIsCaseSensitive() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                Map.of("fs.defaultFS", "local")));
        Assertions.assertTrue(checker.probed.isEmpty());
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                Map.of("fs.defaultFS", "LOCAL")));
        Assertions.assertEquals(List.of("LOCAL:8020"), checker.probed);
    }

    @Test
    void logicalHdfsNameservicesUsePhysicalNodesWithoutDnsProbingTheAlias() {
        Map<String, String> properties = hdfsHaProperties();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("first.example.com:8020", "second.example.com:8020"), checker.probed);
        checker.probed.clear();
        properties.put("dfs.namenode.rpc-address.catalog-ha.nn2", "127.0.0.1:1544");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:1544"));
        Assertions.assertFalse(checker.probed.contains("catalog-ha:8020"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dfs.ha.namenodes.catalog-ha", "dfs.namenode.rpc-address.catalog-ha.nn2",
            "dfs.client.failover.proxy.provider.catalog-ha"})
    void incompleteLogicalHdfsConfigurationFailsBeforeAnyProbe(String missing) {
        Map<String, String> properties = hdfsHaProperties();
        properties.remove(missing);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"dfs.nameservices", "dfs.ha.namenodes.catalog-ha",
            "dfs.client.failover.proxy.provider.catalog-ha"})
    void hdfsRoutingPlaceholdersFailBeforeAnyProbe(String key) {
        Map<String, String> properties = hdfsHaProperties();
        properties.put(key, "${hadoop.routing.alias}");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"warehouse", "paimon.warehouse", "hive.metastore.warehouse.dir",
            "fs.defaultFS", "fs.default.name"})
    void interpolatedStorageSchemesFailBeforeAnyProbe(String key) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of(key, "${hadoop.scheme}://127.0.0.1:8020/warehouse",
                        "hadoop.scheme", "hdfs")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    private static Map<String, String> hdfsHaProperties() {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("warehouse", "hdfs://catalog-ha/warehouse");
        properties.put("fs.defaultFS", "hdfs://catalog-ha");
        properties.put("dfs.nameservices", "catalog-ha");
        properties.put("dfs.ha.namenodes.catalog-ha", "nn1,nn2");
        properties.put("dfs.client.failover.proxy.provider.catalog-ha",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        properties.put("dfs.namenode.rpc-address.catalog-ha.nn1", "first.example.com:8020");
        properties.put("dfs.namenode.rpc-address.catalog-ha.nn2", "second.example.com:8020");
        return properties;
    }

    @Test
    void hdfsAndPostgresqlDiscoveryRemainCompatibleWhenPolicyIsDisabled() {
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("jdbc_url"), Map.of("warehouse", "hdfs:///warehouse",
                        "jdbc_url", "jdbc:postgresql:db?service=test")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void opaqueHadoopCredentialsAreNotNetworkDestinations() {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                Map.of("fs.s3a.secret.key", "https://", "fs.azure.account.oauth2.client.secret", "http://")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void paimonBearerTokenIsOpaqueButItsTokenEndpointIsStillChecked() {
        ConnectorSecuritySurface surface = new PaimonConnectorProvider().securitySurface();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", surface,
                Map.of("paimon.rest.token", "https://")));
        Assertions.assertTrue(checker.probed.isEmpty());
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test", surface,
                Map.of("paimon.rest.token", "https://", "paimon.rest.token_uri", "http://127.0.0.1/token")));
        Assertions.assertEquals(List.of("127.0.0.1:80"), checker.probed);
    }

    @Test
    void sdkNamespaceUrlsCannotEscapeThroughAnUnknownOptionName() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY.withSsrfEndpointPrefixes("sdk.");
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", surface,
                        Map.of("sdk.new-token-url", "http://127.0.0.1")));
        Assertions.assertEquals(List.of("127.0.0.1:80"), checker.probed);
    }

    @Test
    void endpointNamedSdkOptionsCannotHideAnInterpolatedTarget() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY.withSsrfEndpointPrefixes("sdk."),
                Map.of("sdk.new-endpoint", "${target}")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void noCheckerPreservesExistingEndpointFormatsAndDoesNotProbe() throws Exception {
        checker.enabled = false;
        CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.ofSsrfEndpoints("uri"),
                Map.of("uri", "http://${host}:invalid"));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void rejectionDoesNotExposeCredentials() {
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.ofSsrfEndpoints("uri"),
                        Map.of("uri", "https://user:private-password@host:bad/?token=private-token")));
        Assertions.assertFalse(error.getMessage().contains("private-password"));
        Assertions.assertFalse(error.getMessage().contains("private-token"));
    }

    @Test
    void siblingIsRejectedBeforeProviderConstructionAndReplayDoesNotProbe() {
        AtomicBoolean created = new AtomicBoolean();
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(new ConnectorProvider() {
            @Override
            public String getType() {
                return "test-network";
            }

            @Override
            public ConnectorSecuritySurface securitySurface() {
                return ConnectorSecuritySurface.ofSsrfEndpoints("uri");
            }

            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                created.set(true);
                return new Connector() {
                    @Override
                    public ConnectorMetadata getMetadata(ConnectorSession session) {
                        return null;
                    }
                };
            }
        });
        ConnectorFactory.initPluginManager(manager);
        DefaultConnectorContext context = new DefaultConnectorContext("test", 1L);
        Map<String, String> properties = Map.of("uri", "http://127.0.0.1");
        Assertions.assertThrows(DorisConnectorException.class,
                () -> context.createSiblingConnector("test-network", properties));
        Assertions.assertFalse(created.get());
        DefaultConnectorContext storageContext = DefaultConnectorContext.forCatalogCreationValidation("test", 1L,
                Map.of("s3.endpoint", "http://127.0.0.1"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> storageContext.createSiblingConnector("test-network",
                        Map.of("uri", "https://catalog.example.com")));
        Assertions.assertFalse(created.get(), "derived lake storage must be checked before constructing its sibling");
        checker.probed.clear();
        Assertions.assertNotNull(context.createCatalogConnector("test-network", properties, false));
        Assertions.assertTrue(created.get());
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "iceberg|jdbc.port|iceberg.jdbc.uri|jdbc:mysql://catalog.example.com/db",
            "iceberg|jdbc.PORT|iceberg.jdbc.uri|jdbc:mysql://catalog.example.com/db?port=2544",
            "iceberg|jdbc.port|iceberg.jdbc.uri|jdbc:mysql://catalog.example.com/db?p%6Frt=2544",
            "iceberg|jdbc.PoRt|uri|jdbc:mysql://catalog.example.com/db?PORT=2544",
            "paimon|jdbc.port|paimon.jdbc.uri|jdbc:mysql://catalog.example.com/db",
            "paimon|paimon.jdbc.port|paimon.jdbc.uri|jdbc:mysql://catalog.example.com/db?port=2544",
            "paimon|PAIMON.jdbc.PORT|uri|jdbc:mysql://catalog.example.com/db",
            "iceberg|jdbc.port|iceberg.jdbc.uri|jdbc:mysql://first.example.com:3307,catalog.example.com/db",
            "paimon|paimon.jdbc.port|paimon.jdbc.uri|jdbc:mysql://catalog.example.com/db?"
                    + "permitMysqlScheme=true#opaque"})
    void suppliedMysqlPortsEnterThePolicyWithTheirUri(String type, String key, String uriKey, String uri) {
        checker.blockedPort = 1544;
        Map<String, String> properties = Map.of("type", type, type + ".catalog.type", "jdbc",
                uriKey, uri, key, "1544");
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        DdlException error = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(error.getMessage().contains("SSRF policy"));
        Assertions.assertTrue(checker.probed.contains("catalog.example.com:1544"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.port|1544", "iceberg|jdbc.PORT|invalid",
            "paimon|paimon.jdbc.port|1544", "paimon|PAIMON.jdbc.PORT|invalid"})
    void explicitMysqlAuthorityPortsKeepSuppliedFallbacksInert(String type, String key, String value) {
        checker.blockedPort = 1544;
        Map<String, String> properties = Map.of("type", type, type + ".catalog.type", "jdbc",
                type + ".jdbc.uri", "jdbc:mysql://catalog.example.com:3307/db?PORT=2544&port=3544", key, value);
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3307"), checker.probed);
    }

    @Test
    void suppliedMysqlPortReplacesTheDefaultRatherThanAddingAnInertProbe() {
        checker.blockedPort = 3306;
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://catalog.example.com/db",
                "jdbc.port", "1544"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:1544"), checker.probed);
    }

    @Test
    void suppliedEmptyMysqlPortClearsAQueryFallback() {
        checker.blockedPort = 1544;
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?port=1544",
                "paimon.jdbc.port", ""));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|jdbc.clientCertificateKeyStoreUrl|/fixtures/client.jks",
            "iceberg|jdbc.trustCertificateKeyStoreUrl|trust.jks",
            "paimon|jdbc.clientCertificateKeyStoreUrl|/fixtures/client.jks",
            "paimon|paimon.jdbc.trustCertificateKeyStoreUrl|trust.jks",
            "paimon|PAIMON.jdbc.clientCertificateKeyStoreUrl|-----BEGIN CERTIFICATE-----fixture",
            "paimon|paimon.jdbc.clientCertificateKeyStoreUrl|relative/client.jks"})
    void definitiveMariaDbUrisUseLocalAliasSemantics(String type, String key, String value) {
        Map<String, String> properties = activeJdbcProperties(Map.of("type", type, type + ".jdbc.uri",
                "jdbc:mariadb://catalog.example.com:3306/db", type + ".jdbc.driver_class",
                "org.mariadb.jdbc.Driver", key, value));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc:mysql://catalog.example.com/db",
            "jdbc:mysql://catalog.example.com/db?permitMysqlScheme=true"})
    void applicableMysqlStoreGrammarStillRejectsABareStorePath(String uri) {
        Map<String, String> properties = activeJdbcProperties(Map.of("iceberg.jdbc.uri", uri,
                "jdbc.clientCertificateKeyStoreUrl", "/fixtures/client.jks"));
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.region", "AWS_REGION", "region", "REGION", "aws.region", "glue.region",
            "aws.glue.region", "iceberg.rest.signing-region", "rest.signing-region", "client.region"})
    void regionOnlyS3DestinationsEnterTheSharedPolicy(String key) {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("warehouse", "s3://fixture-bucket/warehouse", "fs.s3.support", "true",
                "s3.access_key", "fixture-access", "s3.secret_key", "fixture-secret", "use_path_style", "true",
                key, "us-east-1");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints(), properties));
        Assertions.assertEquals(List.of("s3.us-east-1.amazonaws.com:443"), checker.probed);
    }

    @Test
    void derivedS3RegionFollowsCanonicalAliasPrecedenceAndTrimming() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", " us-west-2 ",
                "AWS_REGION", "us-east-1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints(), properties));
        Assertions.assertEquals(List.of("s3.us-west-2.amazonaws.com:443"), checker.probed);
    }

    @Test
    void blankCanonicalS3RegionRetainsTheNextAlias() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", "   ",
                "AWS_REGION", "us-east-1");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints(), properties));
        Assertions.assertEquals(List.of("s3.us-east-1.amazonaws.com:443"), checker.probed);
    }

    @Test
    void explicitS3EndpointDoesNotActivateAnUnusedRegionDefault() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", "us-east-1",
                "s3.endpoint", "https://storage.example.com:9443");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints(), properties));
        Assertions.assertEquals(List.of("storage.example.com:9443"), checker.probed);
    }

    @Test
    void glueEndpointRewritingAlsoChecksTheDerivedS3Peer() {
        checker.blockedHost = "s3.us-west-2.amazonaws.com";
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", "us-west-2",
                "glue.endpoint", "http://glue.example.com:8080");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints(), properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-west-2.amazonaws.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.region", "AWS_REGION", "client.region"})
    void flussNestedStorageIncludesTheRegionDerivedS3Peer(String regionKey) {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.fs.s3.support", "true", "fluss.lake.paimon." + regionKey, "us-east-1");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @Test
    void regionDerivedS3EndpointsKeepDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", "us-east-1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints(), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void suppliedMysqlPortKeepsMariaDbFragmentMaterialInAdmission() {
        Map<String, String> properties = activeJdbcProperties(Map.of("paimon.jdbc.uri",
                "jdbc:mysql://catalog.example.com/db?permitMysqlScheme=true#&serverSslCert=http://127.0.0.1:9000/cert",
                "paimon.jdbc.port", "1544"));
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    void conflictingSuppliedMysqlPortAliasesFailBeforeProbing(String type) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                type + ".jdbc.uri", "jdbc:mysql://catalog.example.com/db",
                "jdbc.port", "1544", "jdbc.PORT", "2544"));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : new PaimonConnectorProvider();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void explicitMysqlPortKeepsConflictingSuppliedFallbacksInert() {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://catalog.example.com:3307/db",
                "jdbc.port", "1544", "jdbc.PORT", "2544"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3307"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "", "+3306", "03306"})
    void suppliedMysqlPortValuesKeepDriverIntegerAndDefaultSemantics(String value) {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://catalog.example.com/db?port=1544",
                "jdbc.port", value));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3306"), checker.probed);
    }

    @Test
    void suppliedMysqlPortIsNotPercentDecodedAsAQueryValue() {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "iceberg.jdbc.uri", "jdbc:mysql://catalog.example.com/db",
                "jdbc.port", "%31%35%34%34"));
        DdlException error = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        Assertions.assertFalse(error.getMessage().contains("%31%35%34%34"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"${region}", "region/branch", "region@host"})
    void regionDerivedS3PeersRequireLiteralHostnameComponents(String region) {
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", region);
        DdlException error = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints(), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        Assertions.assertFalse(error.getMessage().contains(region));
    }

    @Test
    void flussNestedRegionKeepsAnInheritedExplicitEndpoint() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "s3.endpoint", "https://storage.example.com:9443", "fluss.lake.paimon.s3.region", "us-east-1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:9443"));
        Assertions.assertFalse(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @Test
    void flussNestedRegionRewritesAnInheritedGlueEndpoint() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fs.s3.support", "true",
                "fluss.bootstrap.servers", "catalog.example.com:9123",
                "glue.endpoint", "http://glue.example.com:8080", "fluss.lake.paimon.s3.region", "us-east-1");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"paimon.jdbc.port", "PAIMON.jdbc.port", "Paimon.jdbc.port"})
    void paimonCommonPortOverridesTheExactRawOptionBeforeDriverAmbiguity(String key) {
        checker.blockedPort = 2544;
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db",
                "jdbc.port", "2544", key, "1544"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:1544"), checker.probed);
    }

    @Test
    void paimonCommonStoreOverridesTheExactRawOption() {
        Map<String, String> properties = activeJdbcProperties(Map.of(
                "paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db",
                "jdbc.trustCertificateKeyStoreUrl", "http://127.0.0.1:9000/unused",
                "paimon.jdbc.trustCertificateKeyStoreUrl", "file:///fixtures/trust.jks"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://glue.us-east-1.amazonaws.com", "https://glue-fips.us-east-1.amazonaws.com",
            "https://glue.us-east-1.amazonaws.com.cn", "https://glue.us-east-1.api.aws"})
    void glueInferredRegionsAlsoEnterS3Admission(String endpoint) {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fs.s3.support", "true", "glue.endpoint", endpoint);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @Test
    void glueAdmissionRetainsBothItsOriginalAndDerivedPeer() {
        Map<String, String> properties = Map.of("glue.endpoint", "https://glue.us-east-1.amazonaws.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("glue.us-east-1.amazonaws.com:443", "s3.us-east-1.amazonaws.com:443"),
                checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.s3a.endpoint.region", "s3.region"})
    void flussCanonicalStorageRegionMappingReachesAdmission(String key) {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon." + key, "us-east-1");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"mongodb+srv://seed.example.com/db", "mongodb+srv://seed.example.com/db?srvMaxHosts=2"})
    void mongoSrvRequiresModeledDiscoveryInsteadOfProbingASyntheticSeedPort(String uri) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"), Map.of("mongodb.uri", uri)));
        Assertions.assertTrue(checker.probed.isEmpty(), "An SRV seed is not a database peer");
    }

    @Test
    void literalMongoPeersRemainAdmissibleAndSrvKeepsDisabledPolicyBehavior() {
        checker.blockedHost = "seed.example.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"),
                Map.of("mongodb.uri", "mongodb://node.example.com:1544/db")));
        Assertions.assertEquals(List.of("node.example.com:1544"), checker.probed);
        checker.probed.clear();
        checker.enabled = false;
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"),
                Map.of("mongodb.uri", "mongodb+srv://seed.example.com/db")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"proxyHost=127.0.0.1&proxyPort=1544", "PROXYHOST=127.0.0.1",
            "proxyHost=%31%32%37.0.0.1;proxyPort=1544"})
    void mongoQueryProxyCannotEscapeEndpointAdmission(String options) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"),
                Map.of("mongodb.uri", "mongodb://catalog.example.com/db?" + options)));
        Assertions.assertTrue(checker.probed.stream().anyMatch(peer -> peer.startsWith("127.0.0.1:")));
    }

    @Test
    void trinoMetastoreSocksProxyIsAnIndependentPeer() {
        Map<String, String> properties = Map.of("trino.hive.metastore.uri", "thrift://catalog.example.com:9083",
                "trino.hive.metastore.thrift.client.socks-proxy", "127.0.0.1:1544");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:1544"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"proxyHost=proxy.example.com|proxy.example.com:1080",
            "proxyHost=proxy.example.com&proxyPort=1544|proxy.example.com:1544",
            "PROXYHOST=%70roxy.example.com;PROXYPORT=1544|proxy.example.com:1544"})
    void mongoLiteralProxyTuplesPreserveDriverDefaultsAndDecoding(String options, String expected) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"),
                Map.of("mongodb.uri", "mongodb://catalog.example.com/db?" + options
                        + "&proxyUsername=http%3A%2F%2F127.0.0.1&proxyPassword=http%3A%2F%2F127.0.0.1")));
        Assertions.assertEquals(List.of("catalog.example.com:27017", expected), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"proxyHost=proxy.example.com&PROXYHOST=proxy.example.com",
            "proxyHost=proxy.example.com&proxyPort=1544&PROXYPORT=1544", "proxyPort=1544",
            "proxyHost=", "proxyHost=proxy.example.com&proxyPort=0",
            "proxyHost=proxy.example.com&proxyPort=%201544", "proxyHost=proxy.example.com&proxyPort=65536"})
    void ambiguousMongoProxyTuplesFailBeforeAnyEndpointProbe(String options) {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"),
                Map.of("mongodb.uri", "mongodb://catalog.example.com/db?" + options)));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void mongoProxyOptionsAfterAFragmentMarkerKeepTheDriverQueryMeaning() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"), Map.of("mongodb.uri",
                        "mongodb://catalog.example.com/db?appName=fixture#tag&proxyHost=127.0.0.1")));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:1080"));
    }

    @Test
    void explicitRegionOverridesGlueInferredRegionWithoutDiscardingTheGluePeer() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("glue.endpoint", "https://glue.us-east-1.amazonaws.com",
                "s3.region", "us-west-2");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("glue.us-east-1.amazonaws.com:443", "s3.us-west-2.amazonaws.com:443"),
                checker.probed);
    }

    @Test
    void flussStorageMappingPreservesItsActualAliasOverlayOrder() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.fs.s3a.endpoint.region", "us-east-1",
                "fluss.lake.paimon.s3.region", "us-west-2");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-west-2.amazonaws.com:443"));
        Assertions.assertFalse(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"proxy.example.com:1544", "[::1]:1544"})
    void trinoMetastoreLiteralSocksPeersRemainAdmissible(String peer) {
        Map<String, String> properties = Map.of("trino.hive.metastore.uri", "thrift://catalog.example.com:9083",
                "trino.hive.metastore.thrift.client.socks-proxy", peer);
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains(peer.replace("[", "").replace("]", "")));
    }

    @Test
    void trinoMetastoreSocksWithoutAPortFailsBeforeProbing() {
        Map<String, String> properties = Map.of("trino.hive.metastore.uri", "thrift://catalog.example.com:9083",
                "trino.hive.metastore.thrift.client.socks-proxy", "proxy.example.com");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new TrinoConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "uri|https://bucket.glue.us-east-1.amazonaws.com/key|use_path_style|false|false",
            "uri|https://glue.us-east-1.amazonaws.com/bucket/key|s3.path-style-access|true|false",
            "URI|https://bucket.glue.us-east-1.amazonaws.com/key|use_path_style|false|false",
            "uri|s3://bucket.glue.us-east-1.amazonaws.com/key|use_path_style|false|true"})
    void uriDerivedGlueEndpointsAlsoCheckTheRewrittenS3Peer(
            String key, String uri, String pathKey, String pathStyle, String forceStandard) {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of(key, uri, pathKey, pathStyle,
                "force_parsing_by_standard_uri", forceStandard);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-east-1.amazonaws.com:443"));
    }

    @Test
    void mongoAuthorityFragmentsCannotDisagreeWithTheDriverPeer() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"),
                Map.of("mongodb.uri", "mongodb://catalog.example.com#@127.0.0.1/db")));
        Assertions.assertTrue(checker.probed.isEmpty());
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("mongodb.uri"),
                Map.of("mongodb.uri", "mongodb://user%23name:fixture@catalog.example.com/db")));
        Assertions.assertEquals(List.of("catalog.example.com:27017"), checker.probed);
    }

    @Test
    void standaloneJdbcAdmitsOnlyTheSelectedCanonicalUrl() {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:mysql://catalog.example.com/db",
                "jdbc.jdbc_url", "jdbc:mysql://127.0.0.1/db");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new JdbcConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc_url", "jdbc.jdbc_url"})
    void standaloneJdbcUsesTheClientsAsciiSpaceNormalization(String key) {
        Map<String, String> properties = Map.of(key, "jdbc:clickhouse://catalog.example.com/db ?ssl=true");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new JdbcConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:8443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"mc.odps_endpoint", "mc.tunnel_endpoint"})
    void maxComputeCanonicalEndpointRetiresItsLegacyAliases(String key) {
        Map<String, String> properties = Map.of("mc.endpoint", "https://catalog.example.com/api",
                key, "https://127.0.0.1/api");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new MaxComputeConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
    }

    @Test
    void maxComputeLegacyTunnelAdmissionUsesTheResolvedServicePeer() {
        checker.blockedHost = "service.fixture.example.com";
        Map<String, String> properties = Map.of("mc.tunnel_endpoint", "https://dt.fixture.example.com");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new MaxComputeConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("service.fixture.example.com:443"), checker.probed);
    }

    @Test
    void maxComputeLegacyRegionAdmissionUsesTheResolvedServicePeer() {
        checker.blockedHost = "service.test-region.maxcompute.aliyun.com";
        Map<String, String> properties = Map.of("mc.region", "test-region", "mc.public_access", "true");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new MaxComputeConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("service.test-region.maxcompute.aliyun.com:80"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"dlf.endpoint", "dlf.catalog.endpoint"})
    void paimonDlfBareHostRetainsTheHttpsDefault(String key) {
        Map<String, String> properties = Map.of(key, "catalog.example.com", "paimon.catalog.type", "dlf");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
    }

    @Test
    void flussDirectRegionOverridesLakeStorageDefaults() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("s3.region", "us-west-2",
                "fluss.lake.paimon.s3.region", "us-east-1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertFalse(checker.probed.isEmpty());
        Assertions.assertTrue(checker.probed.stream().allMatch(peer -> peer.equals("s3.us-west-2.amazonaws.com:443")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.endpoint", "fs.s3a.endpoint"})
    void flussDirectEndpointOverridesTranslatedLakeDefaults(String key) {
        Map<String, String> properties = Map.of("s3.endpoint", "https://catalog.example.com",
                "fluss.lake.paimon." + key, "https://127.0.0.1");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
    }

    @Test
    void flussBlankDirectRegionDoesNotReactivateTheNestedDefault() {
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", "", "AWS_REGION", "us-west-2",
                "fluss.lake.paimon.fs.s3a.endpoint.region", "us-east-1");
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("s3.us-west-2.amazonaws.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/path?redirect=https://user:fixture@127.0.0.1", "folder/http://127.0.0.1"})
    void relativeEndpointsKeepTheSanitizedAdmissionError(String value) {
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.ofSsrfEndpoints("uri"),
                        Map.of("uri", value)));
        Assertions.assertTrue(error.getMessage().contains("endpoint property 'uri'"));
        Assertions.assertFalse(error.getMessage().contains(value));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "uri|s3://s3.us-west-2.amazonaws.com/bucket/key|true|true",
            "uri|https://bucket.s3.us-west-2.amazonaws.com/key|false|false",
            "URI|https://s3.us-west-2.amazonaws.com/bucket/key|true|false"})
    void legacyS3ResourceUrisAdmitTheBoundHttpsPeer(String key, String uri, String pathStyle, String forceStandard) {
        Map<String, String> properties = Map.of(key, uri, "use_path_style", pathStyle,
                "force_parsing_by_standard_uri", forceStandard,
                "hive.metastore.uris", "thrift://catalog.example.com:9083");
        checker.blockedHost = "s3.us-west-2.amazonaws.com";
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-west-2.amazonaws.com:443"));
        checker.blockedHost = "127.0.0.1";
        checker.probed.clear();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-west-2.amazonaws.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"uri", "URI"})
    void hdfsStorageUriAliasesUseTheirFilesystemDefaultPort(String key) {
        Map<String, String> properties = Map.of(key, "hdfs://node.example.com/warehouse",
                "hive.metastore.uris", "thrift://catalog.example.com:9083");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("node.example.com:8020"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"uri", "URI"})
    void hdfsStorageUriAliasesExpandInlineHaPeers(String key) {
        Map<String, String> properties = Map.of(key, "hdfs://logical/warehouse",
                "hive.metastore.uris", "thrift://catalog.example.com:9083", "dfs.nameservices", "logical",
                "dfs.ha.namenodes.logical", "first,second", "dfs.namenode.rpc-address.logical.first",
                "first.example.com:8021", "dfs.namenode.rpc-address.logical.second", "second.example.com:8022",
                "dfs.client.failover.proxy.provider.logical", "fixture.FailoverProvider");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.containsAll(List.of("first.example.com:8021", "second.example.com:8022")));
        Assertions.assertFalse(checker.probed.stream().anyMatch(peer -> peer.startsWith("logical:")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dlf.endpoint", "dlf.catalog.endpoint"})
    void dlfAliasesAlsoAdmitTheNativeOssStorageDestination(String key) {
        checker.blockedHost = "oss-test-region-internal.aliyuncs.com";
        Map<String, String> properties = Map.of(key, "https://dlf-vpc.test-region.aliyuncs.com");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("oss-test-region-internal.aliyuncs.com:80"));
    }

    @Test
    void unmodeledDlfToOssHdfsTransportFailsClosedBeforeProbing() {
        Map<String, String> properties = Map.of("dlf.endpoint", "https://dlf-vpc.test-region.aliyuncs.com",
                "fs.oss-hdfs.support", "true");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void creationAdmissionReceiptChecksNewPeersAndDoesNotBecomeAnAlterWhitelist() throws Exception {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("uri");
        Map<String, String> initial = Map.of("uri", "https://catalog.example.com");
        CatalogEndpointSecurity.Admission receipt = CatalogEndpointSecurity.validateAndRemember(
                "test", surface, initial, null);
        CatalogEndpointSecurity.validateAndRemember("test", surface, initial, receipt);
        Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
        Map<String, String> changed = Map.of("uri", "https://catalog.example.com:8443");
        CatalogEndpointSecurity.validateAndRemember("test", surface, changed, receipt);
        Assertions.assertEquals(List.of("catalog.example.com:443", "catalog.example.com:8443"), checker.probed);
        CatalogEndpointSecurity.validate("test", surface, initial);
        Assertions.assertEquals(List.of("catalog.example.com:443", "catalog.example.com:8443",
                "catalog.example.com:443"), checker.probed);
    }

    @Test
    void creationAdmissionReceiptCannotSkipAReplacementChecker() throws Exception {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("uri");
        Map<String, String> properties = Map.of("uri", "https://catalog.example.com");
        CatalogEndpointSecurity.Admission receipt = CatalogEndpointSecurity.validateAndRemember(
                "test", surface, properties, null);
        RecordingChecker replacement = new RecordingChecker();
        replacement.blockedHost = "catalog.example.com";
        SecurityChecker.setInstanceForTest(replacement);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validateAndRemember(
                "test", surface, properties, receipt));
        Assertions.assertEquals(List.of("catalog.example.com:443"), replacement.probed);
    }

    @Test
    void metadataUriAndItsDerivedStoragePeerAreIndependentlyAdmitted() throws Exception {
        Map<String, String> properties = Map.of("uri", "https://bucket.s3.us-west-2.amazonaws.com/key");
        CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.ofSsrfEndpoints("uri"), properties);
        Assertions.assertTrue(checker.probed.containsAll(List.of("bucket.s3.us-west-2.amazonaws.com:443",
                "s3.us-west-2.amazonaws.com:443")));
    }

    @Test
    void filesystemDefaultPortDoesNotChangeAnActiveMetadataUri() {
        Map<String, String> properties = Map.of("uri", "hdfs://node.example.com/warehouse");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.ofSsrfEndpoints("uri"), properties));
        Assertions.assertTrue(checker.probed.isEmpty(), "All consumer interpretations must parse before probing");
    }

    @Test
    void inactiveJdbcPortDoesNotReactivateTheRetiredHmsUri() throws Exception {
        Map<String, String> properties = Map.of("uri", "hdfs://node.example.com/warehouse",
                "paimon.catalog.type", "hms", "hive.metastore.uris", "thrift://catalog.example.com:9083",
                "jdbc.port", "1544");
        CatalogEndpointSecurity.validate("test", new PaimonConnectorProvider().securitySurface(properties), properties);
        Assertions.assertTrue(checker.probed.containsAll(List.of("node.example.com:8020", "catalog.example.com:9083")));
    }

    @Test
    void explicitDefaultFilesystemRetiresOnlyTheLegacyStorageFallback() throws Exception {
        Map<String, String> properties = Map.of("URI", "hdfs://127.0.0.1/warehouse",
                "fs.defaultFS", "hdfs://node.example.com");
        CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties);
        Assertions.assertEquals(List.of("node.example.com:8020"), checker.probed);
    }

    @Test
    void nativeDlfStorageUsesTheSelectedPublicRegionAndHttpDefault() throws Exception {
        Map<String, String> properties = Map.of("dlf.endpoint", "https://dlf-vpc.old-region.aliyuncs.com",
                "oss.region", "test-region", "dlf.catalog.accessPublic", "true", "paimon.catalog.type", "dlf");
        CatalogEndpointSecurity.validate("test", new PaimonConnectorProvider().securitySurface(properties), properties);
        Assertions.assertTrue(checker.probed.containsAll(List.of("dlf-vpc.old-region.aliyuncs.com:443",
                "oss-test-region.aliyuncs.com:80")));
    }

    @Test
    void explicitOssHdfsEndpointAvoidsTheUnmodeledDlfRewrite() throws Exception {
        Map<String, String> properties = Map.of("dlf.endpoint", "https://dlf-vpc.test-region.aliyuncs.com",
                "fs.oss-hdfs.support", "true", "oss.hdfs.endpoint", "https://storage.example.com");
        CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties);
        Assertions.assertTrue(checker.probed.containsAll(List.of("dlf-vpc.test-region.aliyuncs.com:443",
                "storage.example.com:443")));
    }

    @Test
    void unmodeledDlfStorageRetainsDisabledPolicyBehavior() {
        checker.enabled = false;
        Map<String, String> properties = Map.of("dlf.endpoint", "https://dlf-vpc.test-region.aliyuncs.com",
                "fs.oss-hdfs.support", "true");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void flussTranslatedStorageEndpointWinsOverAnUnmappedSiblingAlias() {
        checker.blockedHost = "oss-west-region-internal.aliyuncs.com";
        Map<String, String> properties = Map.of(
                "fluss.lake.paimon.fs.oss.endpoint", "https://dlf-vpc.west-region.aliyuncs.com",
                "fluss.lake.paimon.oss.endpoint", "https://dlf-vpc.east-region.aliyuncs.com");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("oss-west-region-internal.aliyuncs.com:80"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dlf.endpoint", "dlf.catalog.endpoint", "oss.endpoint"})
    void nativeOssCustomAliasesCheckTheRewrittenServicePeer(String key) {
        checker.blockedHost = "oss-test-region-internal.aliyuncs.com";
        Map<String, String> properties = Map.of(key, "https://catalog.example.com:9443",
                "oss.region", "test-region", "fs.oss.support", "true");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("oss-test-region-internal.aliyuncs.com:80"));
    }

    @Test
    void nativeOssRegionWithoutAnEndpointChecksTheActualDefault() {
        checker.blockedHost = "oss-test-region-internal.aliyuncs.com";
        Map<String, String> properties = Map.of("oss.region", "test-region", "fs.oss.support", "true");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("oss-test-region-internal.aliyuncs.com:80"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"uri", "URI"})
    void nativeOssLegacyResourceUrisKeepTheSdkHttpDefault(String key) {
        checker.blockedHost = "oss-test-region.aliyuncs.com";
        Map<String, String> properties = Map.of(key, "https://bucket.oss-test-region.aliyuncs.com/key",
                "fs.oss.support", "true");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("oss-test-region.aliyuncs.com:80"));
    }

    @Test
    void explicitS3SelectionDoesNotProbeAnInactiveNativeOssDefault() throws Exception {
        checker.blockedHost = "oss-us-west-2-internal.aliyuncs.com";
        Map<String, String> properties = Map.of("fs.s3.support", "true", "s3.region", "us-west-2",
                "dlf.endpoint", "https://dlf-vpc.test-region.aliyuncs.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-west-2.amazonaws.com:443"));
        Assertions.assertFalse(checker.probed.stream().anyMatch(peer -> peer.startsWith("oss-")));
    }

    @Test
    void guessedOssHdfsSelectionRetiresTheNativeDlfProjection() throws Exception {
        checker.blockedHost = "oss-test-region-internal.aliyuncs.com";
        Map<String, String> properties = Map.of("oss.endpoint", "https://dlf-vpc.test-region.aliyuncs.com",
                "oss.hdfs.endpoint", "https://cn-test.oss-dls.aliyuncs.com", "fs.defaultFS", "oss://bucket");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("cn-test.oss-dls.aliyuncs.com:443"));
        Assertions.assertFalse(checker.probed.stream().anyMatch(peer -> peer.startsWith("oss-")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void elasticsearchRetiresThePrefixedHostList(boolean ssl) {
        Map<String, String> properties = Map.of("hosts", "catalog.example.com", "elasticsearch.hosts", "127.0.0.1",
                "http_ssl_enabled", Boolean.toString(ssl));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new EsConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:" + (ssl ? 443 : 80)), checker.probed);
    }

    @Test
    void standaloneJdbcRetiresOnlyTheInactiveDriverDownloadPeer() {
        Map<String, String> properties = Map.of("jdbc_url", "jdbc:postgresql://catalog.example.com/db",
                "driver_url", "file:///fixtures/driver.jar", "jdbc.driver_url", "https://127.0.0.1/retired.jar");
        ConnectorSecuritySurface surface = new JdbcConnectorProvider().securitySurface(properties);
        Assertions.assertTrue(surface.jdbcDriverUrlKeys().containsAll(List.of("driver_url", "jdbc.driver_url")));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", surface, properties));
        Assertions.assertEquals(List.of("catalog.example.com:5432"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    void metastoreJdbcRetiresTheLowerPriorityServiceUri(String type) {
        Map<String, String> properties = Map.of(type + ".catalog.type", "jdbc",
                "uri", "jdbc:postgresql://catalog.example.com/db",
                type + ".jdbc.uri", "jdbc:postgresql://127.0.0.1/db");
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:5432"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"filesystem", "", "  ", "DEFAULT"})
    void paimonFilesystemUriHasOnlyItsStorageInterpretation(String flavor) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("warehouse", "file:///fixtures/lake",
                "uri", "s3://s3.us-west-2.amazonaws.com/bucket/key", "use_path_style", "true",
                "force_parsing_by_standard_uri", "true", "fs.s3.support", "true"));
        if (!flavor.equals("DEFAULT")) {
            properties.put("paimon.catalog.type", flavor);
        }
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("s3.us-west-2.amazonaws.com:443"), checker.probed);
    }

    @Test
    void explicitOssSelectionDoesNotProbeAnInactiveAwsRegionDefault() {
        checker.blockedHost = "s3.us-east-1.amazonaws.com";
        Map<String, String> properties = Map.of("fs.oss.support", "true", "oss.region", "test-region",
                "AWS_REGION", "us-east-1", "oss.endpoint", "https://oss-test-region.aliyuncs.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("oss-test-region.aliyuncs.com:443"), checker.probed);
    }

    @Test
    void bareNativeOssEndpointUsesItsBoundHttpPort() {
        Map<String, String> properties = Map.of("fs.oss.support", "true",
                "oss.endpoint", "oss-test-region.aliyuncs.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("oss-test-region.aliyuncs.com:80"), checker.probed);
        checker.blockedHost = "oss-test-region.aliyuncs.com";
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("oss-test-region.aliyuncs.com:80"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"oss.use_path_style", "oss.force_parsing_by_standard_uri"})
    void nativeOssUriOptionsPreferTheirProviderSpecificAliases(String option) {
        boolean pathStyle = option.equals("oss.use_path_style");
        String uri = pathStyle ? "https://bucket.oss-uri-region.aliyuncs.com/bucket/key"
                : "s3://oss-uri-region.aliyuncs.com/bucket/key";
        Map<String, String> properties = new LinkedHashMap<>(Map.of("fs.oss.support", "true", "uri", uri,
                "oss.region", "bound-region", "oss.use_path_style", "true",
                "use_path_style", Boolean.toString(!pathStyle), "force_parsing_by_standard_uri", "false"));
        properties.put(option, "true");
        checker.blockedHost = pathStyle ? "oss-bound-region-internal.aliyuncs.com" : "oss-uri-region.aliyuncs.com";
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains(checker.blockedHost + ":80"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"uri", "URI"})
    void authoritylessHdfsWarehouseInheritsTheLegacyStorageUri(String key) {
        Map<String, String> properties = Map.of("paimon.catalog.type", "hms",
                "hive.metastore.uris", "thrift://catalog.example.com:9083", key, "hdfs://storage.example.com/warehouse",
                "warehouse", "hdfs:///lake");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:8020"));
        checker.blockedHost = "storage.example.com";
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:8020"));
    }

    @Test
    void flussBlankDirectEndpointDoesNotRestoreATranslatedLakeAlias() {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "oss.endpoint", "", "oss.region", "direct-region", "fs.oss.support", "true",
                "fluss.lake.paimon.fs.oss.endpoint", "https://oss-nested-region.aliyuncs.com");
        checker.blockedHost = "oss-nested-region.aliyuncs.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("oss-direct-region-internal.aliyuncs.com:80"));
        Assertions.assertFalse(checker.probed.stream().anyMatch(peer -> peer.startsWith(checker.blockedHost + ":")));
    }

    @Test
    void icebergDlfChecksItsS3CompatibleOssServicePeer() {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "dlf", "oss.region", "test-region",
                "dlf.endpoint", "https://dlf-vpc.test-region.aliyuncs.com");
        checker.blockedHost = "s3.oss-test-region-internal.aliyuncs.com";
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains(checker.blockedHost + ":80"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    void metastoreJdbcStoreGrammarUsesOnlyTheSelectedUri(String type) {
        Map<String, String> properties = Map.of(type + ".catalog.type", "jdbc",
                "uri", "jdbc:mysql://catalog.example.com/db",
                type + ".jdbc.uri", "jdbc:mariadb://catalog.example.com/unused",
                "jdbc.serverSslCert", "http://127.0.0.1/unused-certificate");
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:3306"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "jdbc:postgresql:db|storage.example.com|5544|storage.example.com:5544",
            "jdbc:postgresql://|storage.example.com|5544|storage.example.com:5544",
            "jdbc:postgresql:///|storage.example.com|5544|storage.example.com:5544",
            "jdbc:postgresql:db?PGHOST=url.example.com|storage.example.com|5544|url.example.com:5544",
            "jdbc:postgresql:db|DEFAULT|5544|localhost:5544",
            "jdbc:postgresql:db?PGPORT=5544|storage.example.com|6544|storage.example.com:5544",
            "jdbc:postgresql:db|first.example.com,second.example.com|5544,5544|first.example.com:5544"})
    void icebergPostgresqlUsesSuppliedAddressesOnlyWhenTheUrlDoesNotBindThem(
            String uri, String host, String port, String expected) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("iceberg.catalog.type", "jdbc",
                "uri", uri, "jdbc.PGPORT", port));
        if (!host.equals("DEFAULT")) {
            properties.put("jdbc.PGHOST", host);
        }
        checker.blockedPort = 5544;
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains(expected));
        properties.put("uri", "jdbc:postgresql://catalog.example.com/db");
        checker.probed.clear();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:5432"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void paimonJdbcRetiresOnlyTheInactiveDriverDownloadPeer(boolean blankCommonAlias) {
        Map<String, String> properties = Map.of("type", "paimon", "paimon.catalog.type", "jdbc",
                "uri", "jdbc:postgresql://catalog.example.com/db",
                "paimon.jdbc.driver_url", blankCommonAlias ? " " : "file:///fixtures/driver.jar",
                "jdbc.driver_url", blankCommonAlias ? "file:///fixtures/driver.jar"
                        : "https://127.0.0.1/retired.jar");
        ConnectorSecuritySurface surface = new PaimonConnectorProvider().securitySurface(properties);
        Assertions.assertTrue(surface.jdbcDriverUrlKeys().containsAll(
                List.of("paimon.jdbc.driver_url", "jdbc.driver_url")));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", surface, properties));
        Assertions.assertEquals(List.of("catalog.example.com:5432"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|http://127.0.0.1/retired",
            "iceberg|jdbc:postgresql://127.0.0.1/retired", "paimon|http://127.0.0.1/retired",
            "paimon|jdbc:postgresql://127.0.0.1/retired"})
    void restUriRetiresOnlyTheMetadataFallback(String type, String retired) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(type + ".catalog.type", "rest",
                type + ".rest.uri", "https://catalog.example.com",
                "uri", retired));
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
        properties.put(type + ".rest.uri", "  ");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:" + (retired.startsWith("http:") ? 80 : 5432)));
        properties.put(type + ".rest.uri", "https://catalog.example.com");
        properties.put("uri", "hdfs://127.0.0.1/warehouse");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8020"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "iceberg|dlf.region|dlf.access.public|true|dlf.test-region.aliyuncs.com",
            "iceberg|dlf.region|dlf.access.public|false|dlf-vpc.test-region.aliyuncs.com",
            "iceberg|dlf.catalog.region|dlf.catalog.accessPublic|true|dlf.test-region.aliyuncs.com",
            "iceberg|dlf.catalog.region|dlf.catalog.accessPublic|false|dlf-vpc.test-region.aliyuncs.com",
            "paimon|dlf.region|dlf.access.public|true|dlf.test-region.aliyuncs.com",
            "paimon|dlf.region|dlf.access.public|false|dlf-vpc.test-region.aliyuncs.com",
            "paimon|dlf.catalog.region|dlf.catalog.accessPublic|true|dlf.test-region.aliyuncs.com",
            "paimon|dlf.catalog.region|dlf.catalog.accessPublic|false|dlf-vpc.test-region.aliyuncs.com",
            "hms|dlf.region|dlf.access.public|true|dlf.test-region.aliyuncs.com",
            "hms|dlf.region|dlf.access.public|false|dlf-vpc.test-region.aliyuncs.com",
            "hms|dlf.catalog.region|dlf.catalog.accessPublic|true|dlf.test-region.aliyuncs.com",
            "hms|dlf.catalog.region|dlf.catalog.accessPublic|false|dlf-vpc.test-region.aliyuncs.com"})
    void dlfCatalogsAdmitTheRegionDerivedMetadataPeer(String type, String regionKey, String publicKey,
            String publicAccess, String expectedHost) {
        Map<String, String> properties = Map.of(type.equals("hms") ? "hive.metastore.type" : type + ".catalog.type",
                "dlf", regionKey, "test-region",
                publicKey, publicAccess, "oss.endpoint", "https://storage.example.com");
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : type.equals("paimon") ? new PaimonConnectorProvider() : new HiveConnectorProvider();
        checker.blockedHost = expectedHost;
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains(expectedHost + ":443"));
    }

    @ParameterizedTest
    @CsvSource({"iceberg, true", "iceberg, false", "paimon, true", "paimon, false", "hms, true", "hms, false"})
    void metastoreOnlyDlfModeDoesNotActivateADormantService(String type, boolean canonicalMode) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(
                type.equals("hms") ? "hive.metastore.type" : type + ".catalog.type", "dlf",
                "dlf.region", "test-region", "oss.endpoint", "https://storage.example.com",
                "hive.metastore.uris", "thrift://catalog.example.com:9083"));
        properties.put(canonicalMode ? "dlf.catalog.proxyMode" : "dlf.proxy.mode", "METASTORE_ONLY");
        if (canonicalMode) {
            properties.put("dlf.proxy.mode", "DLF_ONLY");
        }
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : type.equals("paimon") ? new PaimonConnectorProvider() : new HiveConnectorProvider();
        checker.blockedHost = "dlf-vpc.test-region.aliyuncs.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("catalog.example.com:9083"));
        Assertions.assertFalse(checker.probed.contains(checker.blockedHost + ":443"));
        properties.put("dlf.catalog.proxyMode", canonicalMode ? " " : "DLF_ONLY");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains(checker.blockedHost + ":443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon", "hms"})
    void dlfOnlyUriHasOnlyItsIndependentStorageRole(String type) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(
                type.equals("hms") ? "hive.metastore.type" : type + ".catalog.type", "dlf",
                "dlf.region", "test-region", "oss.endpoint", "https://object.example.com",
                "uri", "hdfs://storage.example.com/warehouse"));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : type.equals("paimon") ? new PaimonConnectorProvider() : new HiveConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:8020"));
        properties.put("dlf.proxy.mode", "METASTORE_ONLY");
        properties.put("hive.metastore.uris", "thrift://catalog.example.com:9083");
        checker.probed.clear();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("catalog.example.com:9083"));
        properties.put("hive.metastore.uris", " ");
        properties.put("uri", "http://127.0.0.1/metadata");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
        properties.put("dlf.proxy.mode", "DLF_ONLY");
        checker.probed.clear();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertFalse(checker.probed.contains("127.0.0.1:80"));
    }

    @ParameterizedTest
    @CsvSource({"iceberg, dlf.endpoint", "iceberg, dlf.catalog.endpoint", "paimon, dlf.endpoint",
            "paimon, dlf.catalog.endpoint", "hms, dlf.endpoint", "hms, dlf.catalog.endpoint"})
    void inactiveDlfAliasDoesNotReplaceTheSelectedOssOrHmsPeer(String type, String alias) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(
                type.equals("hms") ? "hive.metastore.type" : type + ".catalog.type", "dlf",
                "dlf.region", "test-region", "dlf.proxy.mode", "METASTORE_ONLY",
                "hive.metastore.uris", "thrift://catalog.example.com:9083", "fs.oss.support", "true",
                "oss.endpoint", "https://oss-test-region.aliyuncs.com", alias, "http://127.0.0.1/unused"));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : type.equals("paimon") ? new PaimonConnectorProvider() : new HiveConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("catalog.example.com:9083"));
        Assertions.assertTrue(checker.probed.contains("oss-test-region.aliyuncs.com:443"));
        Assertions.assertFalse(checker.probed.contains("127.0.0.1:80"));
        properties.put("dlf.proxy.mode", "DLF_ONLY");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
        properties.put("dlf.proxy.mode", "METASTORE_ONLY");
        checker.blockedHost = "oss-test-region.aliyuncs.com";
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("oss-test-region.aliyuncs.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon", "hms"})
    void dlfServiceAliasesFollowTheHolderPrecedence(String type) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(
                type.equals("hms") ? "hive.metastore.type" : type + ".catalog.type", "dlf",
                "dlf.region", "test-region", "dlf.endpoint", "https://catalog.example.com",
                "dlf.catalog.endpoint", "http://127.0.0.1/retired", "fs.oss.support", "true",
                "oss.endpoint", "https://oss-test-region.aliyuncs.com"));
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : type.equals("paimon") ? new PaimonConnectorProvider() : new HiveConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("catalog.example.com:443"));
        Assertions.assertFalse(checker.probed.contains("127.0.0.1:80"));
        properties.put("dlf.endpoint", " ");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"dlf.endpoint", "dlf.catalog.endpoint"})
    void ossHdfsKeepsTheSelectedLiteralDlfStorageAliases(String alias) {
        Map<String, String> properties = Map.of("fs.oss-hdfs.support", "true",
                alias, "https://127.0.0.1:8443/storage");
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8443"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"iceberg|hadoop", "iceberg|hms", "hms|hms"})
    void storageOnlyIcebergAndHiveUrisKeepTheirHdfsDefault(String type, String flavor) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("uri", "hdfs://storage.example.com/warehouse"));
        if (type.equals("iceberg")) {
            properties.put("iceberg.catalog.type", flavor);
        }
        if (flavor.equals("hms")) {
            properties.put("hive.metastore.uris", "thrift://catalog.example.com:9083");
        }
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new HiveConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:8020"));
        checker.blockedHost = "storage.example.com";
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:8020"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "hms"})
    void hmsDedicatedUriRetiresOnlyTheMetadataFallback(String type) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("hive.metastore.uris",
                "thrift://catalog.example.com:9083", "uri", "http://127.0.0.1/retired"));
        if (type.equals("iceberg")) {
            properties.put("iceberg.catalog.type", "hms");
        }
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new HiveConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:9083"), checker.probed);
        properties.put("hive.metastore.uris", "  ");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
    }

    @Test
    void inferredGcsDoesNotProbeAnUnusedAwsRegionalPeer() {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("gs.endpoint", "https://storage.googleapis.com",
                "s3.region", "us-west-2"));
        checker.blockedHost = "s3.us-west-2.amazonaws.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("storage.googleapis.com:443"), checker.probed);
        properties.put("fs.s3.support", "true");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("s3.us-west-2.amazonaws.com:443"));
    }

    @Test
    void singleUseAdmissionPointSurvivesEnabledChecks() {
        boolean previousDebugPoints = Config.enable_debug_points;
        checker.enabled = false;
        Config.enable_debug_points = true;
        String name = "CatalogEndpointSecurity.reject_host";
        DebugPointUtil.DebugPoint point = new DebugPointUtil.DebugPoint();
        point.executeLimit = 1;
        point.params = Map.of("host", "127.0.0.1", "port", "80");
        DebugPointUtil.addDebugPoint(name, point);
        try {
            // Availability checks must leave the sole execution for the admission decision.
            Assertions.assertTrue(CatalogEndpointSecurity.isEnabled());
            Assertions.assertTrue(CatalogEndpointSecurity.isEnabled());
            Assertions.assertEquals(0, point.executeNum.get());
            Map<String, String> properties = Map.of("service.uri", "http://127.0.0.1");
            ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("service.uri");
            Assertions.assertThrows(DdlException.class,
                    () -> CatalogEndpointSecurity.validate("test", surface, properties));
            Assertions.assertEquals(1, point.executeNum.get());
            Assertions.assertFalse(CatalogEndpointSecurity.isEnabled());
            Assertions.assertEquals(1, point.executeNum.get());
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", surface, properties));
            Assertions.assertTrue(checker.probed.isEmpty());
        } finally {
            DebugPointUtil.removeDebugPoint(name);
            Config.enable_debug_points = previousDebugPoints;
        }
    }

    @Test
    void expiredAdmissionPointDoesNotConsumeAnExecution() {
        boolean previousDebugPoints = Config.enable_debug_points;
        checker.enabled = false;
        Config.enable_debug_points = true;
        String name = "CatalogEndpointSecurity.reject_host";
        DebugPointUtil.DebugPoint point = new DebugPointUtil.DebugPoint();
        point.executeLimit = 1;
        point.expireTime = System.currentTimeMillis() - 1;
        DebugPointUtil.addDebugPoint(name, point);
        try {
            Assertions.assertFalse(CatalogEndpointSecurity.isEnabled());
            Assertions.assertEquals(0, point.executeNum.get());
        } finally {
            DebugPointUtil.removeDebugPoint(name);
            Config.enable_debug_points = previousDebugPoints;
        }
    }

    @Test
    void disabledDebugPointsDoNotActivateAdmission() {
        boolean previousDebugPoints = Config.enable_debug_points;
        checker.enabled = false;
        Config.enable_debug_points = false;
        String name = "CatalogEndpointSecurity.reject_host";
        DebugPointUtil.DebugPoint point = new DebugPointUtil.DebugPoint();
        point.executeLimit = 1;
        DebugPointUtil.addDebugPoint(name, point);
        try {
            Assertions.assertFalse(CatalogEndpointSecurity.isEnabled());
            Assertions.assertEquals(0, point.executeNum.get());
        } finally {
            DebugPointUtil.removeDebugPoint(name);
            Config.enable_debug_points = previousDebugPoints;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"DLF_ONLY", "DLF_METASTORE_FAILURE"})
    void dlfLegacyUriRetainsBothNativeAndFileIoStoragePeers(String mode) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "dlf",
                "dlf.region", "test-region", "dlf.proxy.mode", mode,
                "hive.metastore.uris", "thrift://catalog.example.com:9083",
                "uri", "https://fixtures.oss-test-region.aliyuncs.com/warehouse");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("oss-test-region.aliyuncs.com:80"));
        Assertions.assertTrue(checker.probed.contains("s3.oss-test-region.aliyuncs.com:80"));
        for (String host : List.of("oss-test-region.aliyuncs.com", "s3.oss-test-region.aliyuncs.com")) {
            checker.blockedHost = host;
            checker.probed.clear();
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertTrue(checker.probed.contains(host + ":80"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    void jdbcTrimEmptyUriReactivatesTheHolderFallback(String type) {
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        for (String empty : List.of("\0", "\37")) {
            Map<String, String> properties = Map.of(type + ".catalog.type", "jdbc", "uri", empty,
                    type + ".jdbc.uri", "jdbc:mysql://127.0.0.1:3306/catalog");
            checker.probed.clear();
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertTrue(checker.probed.contains("127.0.0.1:3306"));
        }
    }

    @Test
    void bareNativeGcsEndpointUsesItsBoundHttpsDefault() {
        Map<String, String> properties = Map.of("fs.gcs.support", "true",
                "gs.credential_provider_type", "DEFAULT", "gs.endpoint", "storage.googleapis.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("storage.googleapis.com:443"), checker.probed);
        checker.blockedHost = "storage.googleapis.com";
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("storage.googleapis.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    void singleRestUriKeepsCommasInItsPathAndQuery(String type) {
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        for (String suffix : List.of("/path,https://127.0.0.1/unused", "/path?next=x,http://127.0.0.1/unused")) {
            Map<String, String> properties = Map.of(type + ".catalog.type", "rest",
                    type + ".rest.uri", "https://catalog.example.com" + suffix);
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
        }
    }

    @ParameterizedTest
    @CsvSource({"iceberg, jdbc.dnsSrv, true", "paimon, paimon.jdbc.dnsSrv, true",
            "iceberg, jdbc.socksProxyHost, 127.0.0.1", "paimon, paimon.jdbc.socksProxyHost, 127.0.0.1",
            "iceberg, jdbc.trustCertificateKeyStoreUrl, http://127.0.0.1/store",
            "paimon, paimon.jdbc.trustCertificateKeyStoreUrl, http://127.0.0.1/store"})
    void dormantJdbcDriverRoutesAreCheckedOnlyAfterFlavorActivation(String type, String key, String value) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(type + ".catalog.type",
                type.equals("iceberg") ? "hadoop" : "filesystem", "warehouse", "file:///fixtures/lake",
                type + ".jdbc.uri", "jdbc:mysql://catalog.example.com:3306/catalog", key, value));
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        properties.put(type + ".catalog.type", "jdbc");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon"})
    void dormantJdbcUriDoesNotContributeAnInactivePeer(String type) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(type + ".catalog.type",
                type.equals("iceberg") ? "hadoop" : "filesystem",
                type + ".jdbc.uri", "jdbc:mysql://127.0.0.1:3306/catalog"));
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
        properties.put(type + ".catalog.type", "jdbc");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:3306"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://auth.example.com/token", "/oauth/token"})
    void icebergTypedOauthEndpointRetiresItsRawFallbackUntilCleared(String typedEndpoint) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://catalog.example.com", "iceberg.rest.security.type", "oauth2",
                "iceberg.rest.oauth2.credential", "fixture-client:fixture-secret",
                "iceberg.rest.oauth2.server-uri", typedEndpoint, "oauth2-server-uri", "http://127.0.0.1/retired"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertFalse(checker.probed.contains("127.0.0.1:80"));
        properties.put("iceberg.rest.oauth2.server-uri", " ");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
    }

    @Test
    void inferredOssWithALegacyRegionDoesNotSelectAnAwsPeer() {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("oss.endpoint",
                "https://oss-test-region.aliyuncs.com", "AWS_REGION", "test-region"));
        checker.blockedHost = "s3.test-region.amazonaws.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("oss-test-region.aliyuncs.com:443"));
        Assertions.assertFalse(checker.probed.contains("s3.test-region.amazonaws.com:443"));
        properties.put("fs.s3.support", "true");
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("s3.test-region.amazonaws.com:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg", "paimon", "hms"})
    void hmsListsStillAdmitEveryDeclaredNode(String type) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("hive.metastore.uris",
                "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083"));
        if (!type.equals("hms")) {
            properties.put(type + ".catalog.type", "hms");
        }
        ConnectorProvider provider = type.equals("iceberg") ? new IcebergConnectorProvider()
                : type.equals("paimon") ? new PaimonConnectorProvider() : new HiveConnectorProvider();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:9083", "127.0.0.1:9083"), checker.probed);
    }

    @ParameterizedTest
    @CsvSource({"gcs,s3.endpoint", "gcs,AWS_ENDPOINT", "gcs,endpoint", "gcs,ENDPOINT",
            "s3,s3.endpoint", "s3,AWS_ENDPOINT", "s3,endpoint", "s3,ENDPOINT", "s3,aws.endpoint",
            "s3,glue.endpoint", "s3,aws.glue.endpoint"})
    void selectedObjectEndpointAliasesUseTheConsumersHttpsDefault(String provider, String key) {
        String host = provider.equals("gcs") ? "storage.googleapis.com" : "storage.example.com";
        Map<String, String> properties = Map.of("fs." + provider + ".support", "true", key, host);
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of(host + ":443"), checker.probed);
        checker.blockedHost = host;
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of(host + ":443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcs", "s3"})
    void selectedObjectEndpointSkipsTrimEmptyAliases(String provider) {
        Map<String, String> properties = Map.of("fs." + provider + ".support", "true",
                "s3.endpoint", "\u0000\u001f", "AWS_ENDPOINT", "storage.example.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("storage.example.com:443"), checker.probed);
    }

    @Test
    void selectedS3RegionSkipsTrimEmptyAliases() {
        Map<String, String> properties = Map.of("fs.s3.support", "true",
                "s3.region", "\u0000\u001f", "AWS_REGION", "us-west-2");
        checker.blockedHost = "s3.us-west-2.amazonaws.com";
        Assertions.assertThrows(DdlException.class,
                () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("s3.us-west-2.amazonaws.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"storage.googleapis.com", "s3.us-west-2.amazonaws.com"})
    void inferredObjectStorageUsesTheSelectedEndpointDefault(String host) {
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("AWS_ENDPOINT", host)));
        Assertions.assertEquals(List.of(host + ":443"), checker.probed);
    }

    @Test
    void unrelatedExplicitFilesystemDoesNotSupplyAnS3Default() {
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY,
                Map.of("fs.hdfs.support", "true", "s3.endpoint", "s3.us-west-2.amazonaws.com")));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @CsvSource({"iceberg,hadoop", "iceberg,hms", "paimon,filesystem", "paimon,hms"})
    void dedicatedRestEndpointsRemainDormantUntilRestIsSelected(String type, String inactive) {
        ConnectorProvider provider = type.equals("iceberg")
                ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        for (String endpoint : List.of("http://127.0.0.1/catalog", "http://")) {
            Map<String, String> properties = new LinkedHashMap<>(Map.of(type + ".catalog.type", inactive,
                    type + ".rest.uri", endpoint, "warehouse", "file:///fixtures/lake",
                    "hive.metastore.uris", "thrift://catalog.example.com:9083"));
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
            Assertions.assertFalse(checker.probed.contains("127.0.0.1:80"));
            properties.put(type + ".catalog.type", "rest");
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                    provider.securitySurface(properties), properties));
        }
    }

    @Test
    void hmsSiblingKeepsAnInheritedRestUriDormant() throws Exception {
        AtomicBoolean created = new AtomicBoolean();
        ConnectorPluginManager manager = new ConnectorPluginManager();
        manager.registerProvider(new IcebergConnectorProvider() {
            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                created.set(true);
                return new Connector() {
                    @Override
                    public ConnectorMetadata getMetadata(ConnectorSession session) {
                        return null;
                    }
                };
            }
        });
        ConnectorFactory.initPluginManager(manager);
        // Hive's HMS sibling inherits the gateway's raw options, including unused REST configuration.
        Map<String, String> properties = new LinkedHashMap<>(Map.of("iceberg.catalog.type", "hms",
                "hive.metastore.uris", "thrift://catalog.example.com:9083",
                "iceberg.rest.uri", "http://127.0.0.1/catalog"));
        try (DefaultConnectorContext context = new DefaultConnectorContext("hive_gateway", 42L)) {
            try (Connector sibling = Assertions.assertDoesNotThrow(
                    () -> context.createSiblingConnector("iceberg", properties))) {
                Assertions.assertNotNull(sibling);
                Assertions.assertTrue(created.get());
            }
            created.set(false);
            properties.put("iceberg.catalog.type", "rest");
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> context.createSiblingConnector("iceberg", properties));
            Assertions.assertFalse(created.get(), "REST activation must be checked before sibling construction");
        }
    }

    @ParameterizedTest
    @CsvSource({"s3,s3.endpoint", "s3,AWS_ENDPOINT", "s3,endpoint", "s3,ENDPOINT",
            "gcs,s3.endpoint", "gcs,AWS_ENDPOINT", "gcs,endpoint", "gcs,ENDPOINT"})
    void coBoundOssAndObjectStorageRetainBothEffectivePeers(String provider, String key) {
        for (String endpoint : List.of("https://storage.example.com:9443", "http://storage.example.com",
                "storage.example.com")) {
            Map<String, String> properties = Map.of("fs.oss.support", "true", "fs." + provider + ".support", "true",
                    "oss.region", "test-region", "s3.region", "us-west-2", key, endpoint);
            checker.blockedHost = "storage.example.com";
            checker.probed.clear();
            Assertions.assertThrows(DdlException.class,
                    () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
            checker.blockedHost = "oss-test-region-internal.aliyuncs.com";
            Assertions.assertThrows(DdlException.class,
                    () -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY, properties));
            checker.blockedHost = "127.0.0.1";
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                    "test", ConnectorSecuritySurface.EMPTY, properties));
            int port = endpoint.startsWith("http://") ? 80 : endpoint.contains(":9443") ? 9443 : 443;
            Assertions.assertEquals(2, checker.probed.size());
            Assertions.assertTrue(checker.probed.contains("storage.example.com:" + port));
            Assertions.assertTrue(checker.probed.contains("oss-test-region-internal.aliyuncs.com:80"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void flussTranslatedBareStorageUsesTheCanonicalClientPort(boolean directSelection) {
        String key = "fluss.lake.paimon.fs.s3a.endpoint";
        Map<String, String> properties = new LinkedHashMap<>(Map.of(
                "fluss.bootstrap.servers", "catalog.example.com:9123", key, "storage.example.com",
                directSelection ? "fs.s3.support" : "fluss.lake.paimon.fs.s3.support", "true"));
        ConnectorProvider provider = new FlussConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:443"));
        checker.blockedHost = "storage.example.com";
        DdlException error = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(error.getMessage().contains("is rejected by the SSRF policy"));
        properties.put(key, "http://");
        DdlException malformed = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(malformed.getMessage().contains(key), "Diagnostics must retain the original lake key");
    }

    @Test
    void flussSiblingWarehouseRetainsItsIndependentPeerBesideADirectWarehouse() {
        Map<String, String> properties = Map.of("warehouse", "file:///fixtures/direct-lake",
                "fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse", "hdfs://127.0.0.1:8020/lake");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8020"));
    }

    @ParameterizedTest
    @CsvSource({"hadoop,glue.endpoint", "hadoop,aws.endpoint", "hadoop,aws.glue.endpoint",
            "hms,glue.endpoint", "hms,aws.endpoint", "hms,aws.glue.endpoint"})
    void icebergStorageAliasesDoNotActivateTheGlueMetastore(String flavor, String key) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", flavor, "fs.s3.support", "true",
                "warehouse", "file:///fixtures/lake", "hive.metastore.uris", "thrift://catalog.example.com:9083",
                key, "storage.example.com");
        ConnectorProvider provider = new IcebergConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:443"));
        checker.blockedHost = "storage.example.com";
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "\u0000\u001f"})
    void tokenOnlyRestKeepsTheTypedOauthEndpointDormant(String credential) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", "https://catalog.example.com", "iceberg.rest.security.type", "oauth2",
                "iceberg.rest.oauth2.token", "fixture-token", "iceberg.rest.oauth2.credential", credential,
                "iceberg.rest.oauth2.server-uri", "http://127.0.0.1/token"));
        ConnectorProvider provider = new IcebergConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
        properties.put("iceberg.rest.oauth2.credential", "fixture:secret");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"hadoop", "hms", "glue"})
    void nonRestFlavorsDoNotEmitTheTypedOauthEndpoint(String flavor) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", flavor,
                "iceberg.rest.security.type", "oauth2", "iceberg.rest.oauth2.credential", "fixture:secret",
                "iceberg.rest.oauth2.server-uri", "http://127.0.0.1/token");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test",
                new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void paimonTrimEmptyDriverUrlKeepsTheRemoteFallbackChecked() {
        Map<String, String> properties = Map.of("paimon.catalog.type", "jdbc",
                "paimon.jdbc.uri", "jdbc:mysql://database.example.com:3306/metadata",
                "paimon.jdbc.driver_class", "com.mysql.cj.jdbc.Driver",
                "paimon.jdbc.driver_url", "\u0000\u001f", "jdbc.driver_url", "http://127.0.0.1:9000/driver.jar");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"jdbc.serverSslCert", "paimon.jdbc.serverSslCert"})
    void paimonTrimEmptyDriverClassSelectsTheFallbackTlsGrammar(String key) {
        Map<String, String> properties = Map.of("paimon.catalog.type", "jdbc",
                "paimon.jdbc.uri", "jdbc:mysql://database.example.com:3306/metadata",
                "paimon.jdbc.driver_class", "\u0000\u001f", "jdbc.driver_class", "org.mariadb.jdbc.Driver",
                key, "http://127.0.0.1:9000/certificate");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                new PaimonConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nativeOssSkipsTrimEmptyPublicAccessAliases(boolean legacyPublic) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("fs.oss.support", "true",
                "oss.endpoint", "https://storage.example.com", "oss.region", "test-region",
                "dlf.access.public", "\u0000\u001f"));
        if (legacyPublic) {
            properties.put("dlf.catalog.accessPublic", "true");
        }
        String peer = "oss-test-region" + (legacyPublic ? "" : "-internal") + ".aliyuncs.com:80";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of(peer), checker.probed);
    }

    @Test
    void nativeOssSkipsTrimEmptyCanonicalEndpoint() {
        Map<String, String> properties = Map.of("fs.oss.support", "true", "oss.endpoint", "\u0000\u001f",
                "oss.region", "test-region", "AWS_ENDPOINT", "http://oss-other-region.aliyuncs.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("oss-other-region.aliyuncs.com:80"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg-rest", "paimon-rest", "hive-hms", "iceberg-hms", "paimon-hms"})
    void trimEmptyMetastoreAliasesKeepTheirBoundFallback(String kind) {
        ConnectorProvider provider = kind.startsWith("iceberg") ? new IcebergConnectorProvider()
                : kind.startsWith("paimon") ? new PaimonConnectorProvider() : new HiveConnectorProvider();
        boolean rest = kind.endsWith("rest");
        String family = kind.substring(0, kind.indexOf('-'));
        String alias = rest ? family + ".rest.uri" : "hive.metastore.uris";
        for (String empty : List.of("\u0000", "\u001f")) {
            Map<String, String> properties = new LinkedHashMap<>(Map.of(family + ".catalog.type",
                    rest ? "rest" : "hms", "fs.hdfs.support", "true", alias, empty,
                    "uri", rest ? "http://127.0.0.1/catalog" : "thrift://127.0.0.1:9083"));
            checker.probed.clear();
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                    "test", provider.securitySurface(properties), properties));
            Assertions.assertEquals(List.of("127.0.0.1:" + (rest ? 80 : 9083)), checker.probed);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"thrift://127.0.0.1:9083", "http://127.0.0.1:9083"})
    void hivePinnedFlussLakeKeepsItsSelectedHmsFallback(String uri) {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.metastore", "hive", "fluss.lake.paimon.uri", uri,
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"));
    }

    @ParameterizedTest
    @CsvSource({"hive,hive.metastore.uris", "hive,metastore.thrift.uris", "iceberg,hive.metastore.uris",
            "iceberg,metastore.thrift.uris", "paimon,hive.metastore.uris", "paimon,metastore.thrift.uris"})
    void dlfOnlyRetainsDormantHmsSettingsUntilHmsActivation(String family, String key) {
        ConnectorProvider provider = family.equals("hive") ? new HiveConnectorProvider()
                : family.equals("iceberg") ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        Map<String, String> properties = new LinkedHashMap<>(Map.of(family + ".catalog.type", "dlf",
                "hive.metastore.type", "dlf", "dlf.catalog.proxyMode", "DLF_ONLY",
                "dlf.endpoint", "https://catalog.example.com", "fs.hdfs.support", "true",
                key, "thrift://127.0.0.1:9083", "warehouse", "file:///fixtures/lake"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:443"), checker.probed);
        properties.put("dlf.catalog.proxyMode", "METASTORE_ONLY");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"azure.endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT", "AZURE_ENDPOINT"})
    void selectedAzureAliasUsesItsActualHttpsDefault(String key) {
        Map<String, String> properties = Map.of("fs.azure.support", "true", key, "storage.example.com");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("storage.example.com:443"), checker.probed);
    }

    @Test
    void nativeOssFallbackStaysDormantUntilCanonicalEndpointIsCleared() {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("fs.oss.support", "true",
                "oss.endpoint", "http://oss-test-region.aliyuncs.com", "OSS_ENDPOINT", "127.0.0.1"));
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("oss-test-region.aliyuncs.com:80"), checker.probed);
        properties.put("oss.endpoint", "");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
    }

    @ParameterizedTest
    @ValueSource(strings = {"azure", "cos", "obs", "minio", "ozone"})
    void coSelectedStorageClientsKeepEveryBoundSharedEndpoint(String family) {
        Map<String, String> properties = Map.of("fs.gcs.support", "true", "fs." + family + ".support", "true",
                "gs.endpoint", "https://storage.example.com", "s3.endpoint", "http://127.0.0.1:9000");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"minio", "ozone", "cos", "obs"})
    void everyCoSelectedClientKeepsItsPeerBesideTheNativeOssRewrite(String family) {
        for (String endpoint : List.of("storage.example.com", "http://storage.example.com",
                "https://storage.example.com:9443")) {
            Map<String, String> properties = Map.of("fs.oss.support", "true", "fs." + family + ".support", "true",
                    "oss.region", "test-region", "s3.endpoint", endpoint);
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                    "test", ConnectorSecuritySurface.EMPTY, properties));
            int port = endpoint.contains(":9443") ? 9443
                    : endpoint.startsWith("http://") && !family.equals("cos") ? 80 : 443;
            Assertions.assertTrue(checker.probed.contains("storage.example.com:" + port));
            Assertions.assertTrue(checker.probed.contains("oss-test-region-internal.aliyuncs.com:80"));
        }
    }

    @Test
    void cosForcedHttpsCannotHideBehindAnHttpEndpointScheme() {
        checker.blockedPort = 443;
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY,
                Map.of("fs.cos.support", "true", "cos.endpoint", "http://storage.example.com")));
        Assertions.assertEquals(List.of("storage.example.com:443"), checker.probed);
    }

    @ParameterizedTest
    @ValueSource(strings = {"minio", "ozone", "cos", "obs"})
    void selectedObjectStorageLegacyUriKeepsItsDerivedTransport(String family) {
        Map<String, String> properties = Map.of("fs." + family + ".support", "true",
                "uri", "https://storage.example.com/bucket/key", family + ".use_path_style", "true",
                family + ".force_parsing_by_standard_uri", "true");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", ConnectorSecuritySurface.EMPTY, properties));
        Assertions.assertEquals(List.of("storage.example.com:443"), checker.probed);
    }

    @Test
    void rawHiveMetastoreTypeCannotRetireTheActiveHmsClient() {
        for (String flavor : List.of(" dlf", "dlf ", "dlf\u001f")) {
            Map<String, String> properties = Map.of("hive.metastore.type", flavor,
                    "dlf.catalog.proxyMode", "DLF_ONLY", "dlf.endpoint", "https://catalog.example.com",
                    "fs.hdfs.support", "true", "hive.metastore.uris", "thrift://127.0.0.1:9083");
            Assertions.assertFalse(org.apache.doris.connector.hms.HmsClientConfig.isDlfMetastore(properties));
            checker.probed.clear();
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                    "test", new HiveConnectorProvider().securitySurface(properties), properties));
            Assertions.assertEquals(List.of("127.0.0.1:9083"), checker.probed);
        }
    }

    @Test
    void flussRestUriKeepsMetadataAlongsideItsStorageProjection() throws Exception {
        String uri = "http://storage.example.com/bucket/key";
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake", "fluss.lake.paimon.metastore", "rest",
                "fluss.lake.paimon.uri", uri, "fs.oss.support", "true", "oss.region", "test-region",
                "oss.use_path_style", "true", "oss.force_parsing_by_standard_uri", "true");
        Class<?> sibling = Class.forName("org.apache.doris.connector.fluss.PaimonSiblingProperties");
        Method synthesize = sibling.getDeclaredMethod("synthesize", Map.class, Map.class, Map.class);
        synthesize.setAccessible(true);
        Method extract = org.apache.doris.connector.fluss.FlussCatalogProperties.class.getDeclaredMethod(
                "extractLakeOverrides", Map.class);
        extract.setAccessible(true);
        Map<?, ?> effective = (Map<?, ?>) synthesize.invoke(null, properties, Map.of(),
                extract.invoke(null, properties));
        Assertions.assertEquals("rest", effective.get("paimon.catalog.type"));
        Assertions.assertEquals(uri, effective.get("paimon.rest.uri"));
        checker.blockedHost = "storage.example.com";
        checker.blockedPort = -1;
        ConnectorProvider provider = new FlussConnectorProvider();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("storage.example.com:80"));
        checker.probed.clear();
        checker.blockedHost = "oss-test-region-internal.aliyuncs.com";
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("oss-test-region-internal.aliyuncs.com:80"));
        checker.probed.clear();
        checker.blockedHost = "unrelated.example.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.containsAll(List.of(
                "storage.example.com:80", "oss-test-region-internal.aliyuncs.com:80")));
        Map<String, String> filesystem = new LinkedHashMap<>(properties);
        filesystem.put("fluss.lake.paimon.metastore", "filesystem");
        Assertions.assertTrue(provider.securitySurface(filesystem)
                .ssrfEndpointValues("fluss.lake.paimon.uri", uri)
                .contains("http://oss-test-region-internal.aliyuncs.com"));
        checker.probed.clear();
        checker.blockedHost = "oss-test-region-internal.aliyuncs.com";
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(filesystem), filesystem));
        checker.probed.clear();
        checker.blockedHost = "storage.example.com";
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", provider.securitySurface(filesystem), filesystem));
        Assertions.assertTrue(checker.probed.contains("oss-test-region-internal.aliyuncs.com:80"));
        Assertions.assertFalse(checker.probed.contains("storage.example.com:80"));
    }

    @Test
    void hivePinnedFlussNodeListsReachTheForbiddenPeer() {
        for (String key : List.of("hive.metastore.uris", "metastore.thrift.uris", "uri")) {
            Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                    "fluss.lake.paimon.metastore", "hive", "fluss.lake.paimon.warehouse", "file:///fixtures/lake",
                    "fluss.lake.paimon." + key, "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083");
            checker.probed.clear();
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                    "test", new FlussConnectorProvider().securitySurface(properties), properties));
            Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"));
        }
    }

    @Test
    void incompleteFilesystemSupportNamesDoNotCrashEndpointSelection() {
        for (String key : List.of("fs.support", "fs..support")) {
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                    "test", ConnectorSecuritySurface.EMPTY, Map.of(key, "true")));
        }
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @Test
    void storageAliasProjectionMatchesAllStockRawProviderGuesses() throws Exception {
        List<org.apache.doris.filesystem.spi.FileSystemProvider<?>> providers = List.of(
                new org.apache.doris.filesystem.azure.AzureFileSystemProvider(),
                new org.apache.doris.filesystem.cos.CosFileSystemProvider(),
                new org.apache.doris.filesystem.obs.ObsFileSystemProvider(),
                new org.apache.doris.filesystem.minio.MinioFileSystemProvider(),
                new org.apache.doris.filesystem.ozone.OzoneFileSystemProvider());
        Class<?> projection = Class.forName("org.apache.doris.filesystem.properties.ObjectStorageEndpointSelection");
        Method aliases = projection.getDeclaredMethod("aliases", Map.class);
        aliases.setAccessible(true);
        List<Map<String, String>> cases = new ArrayList<>(List.of(Map.of(), Map.of("provider", "azure"),
                Map.of("provider", "S3"), Map.of("gs.endpoint", "storage.googleapis.com"),
                Map.of("s3.region", "us-west-2"), Map.of("azure.endpoint", ""),
                Map.of("azure.endpoint", " ", "s3.endpoint", "account.blob.core.windows.net"),
                Map.of("azure.endpoint", "https://account.blob.core.windows.net.attacker.example.com"),
                Map.of("azure.endpoint", "https://account.custom.example.com",
                        "_AZURE_HOST_SUFFIXES_", ".custom.example.com"),
                Map.of("azure.endpoint", "https://account.blob.core.windows.net",
                        "_AZURE_HOST_SUFFIXES_", ".custom.example.com")));
        for (String endpoint : List.of("", " ", "\u0000", "private.example.com", "oss-test.aliyuncs.com",
                "bucket.myqcloud.com", "bucket.myhuaweicloud.com", "s3.us-west-2.amazonaws.com",
                "account.blob.core.windows.net", "storage.googleapis.com")) {
            cases.add(Map.of("s3.endpoint", endpoint, "s3.region", "us-west-2"));
            cases.add(Map.of("s3.endpoint", endpoint, "uri", "s3://bucket.myqcloud.com/lake"));
            cases.add(Map.of("azure.endpoint", endpoint, "s3.endpoint", "account.blob.core.windows.net"));
        }
        for (org.apache.doris.filesystem.spi.FileSystemProvider<?> provider : providers) {
            cases.add(Map.of("fs." + provider.name().toLowerCase(java.util.Locale.ROOT) + ".support", "true"));
        }
        for (Map<String, String> properties : cases) {
            Map<?, ?> selected = (Map<?, ?>) aliases.invoke(null, properties);
            for (org.apache.doris.filesystem.spi.FileSystemProvider<?> provider : providers) {
                boolean expected = provider.supportsExplicit(properties)
                        || (!org.apache.doris.filesystem.properties.StorageEndpointProperties
                                .hasExplicitFilesystem(properties) && provider.supportsGuess(properties));
                Assertions.assertEquals(expected,
                        selected.containsKey(provider.name().toLowerCase(java.util.Locale.ROOT)), provider.name());
            }
        }
    }

    @Test
    void inferredAzureAndAccountDerivedEndpointsKeepTheirActualAuthorities() {
        String[] previous = Config.azure_blob_host_suffixes;
        try {
            Config.azure_blob_host_suffixes = new String[] {".custom.example.com"};
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate("test", ConnectorSecuritySurface.EMPTY,
                    Map.of("gs.endpoint", "https://storage.googleapis.com", "s3.endpoint", "account.custom.example.com")));
            Assertions.assertTrue(checker.probed.contains("account.custom.example.com:443"));
        } finally {
            Config.azure_blob_host_suffixes = previous;
        }
        checker.probed.clear();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate("test",
                ConnectorSecuritySurface.EMPTY, Map.of("fs.azure.support", "true",
                        "azure.account_name", "127.0.0.1/path")));
        Assertions.assertEquals(List.of("127.0.0.1:443"), checker.probed);
    }

    @Test
    void hivePinnedFlussRetainsIndependentStorageBesideItsPreferredHmsAlias() {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.metastore", "hive", "fluss.lake.paimon.uri", "hdfs://127.0.0.1:8020/lake",
                "fluss.lake.paimon.hive.metastore.uris", "thrift://catalog.example.com:9083",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:8020"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "unknown"})
    void clusterSelectedFlussHiveSettingsRemainConservative(String metastore) {
        Map<String, String> properties = Map.of("fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.metastore", metastore,
                "fluss.lake.paimon.hive.metastore.uris", "thrift://127.0.0.1:9083",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", new FlussConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:9083"));
    }

    @ParameterizedTest
    @CsvSource({"s3,AWS_ENDPOINT", "s3,endpoint", "s3,ENDPOINT", "s3,aws.endpoint",
            "s3,glue.endpoint", "s3,aws.glue.endpoint", "gcs,s3.endpoint", "gcs,AWS_ENDPOINT",
            "gcs,endpoint", "gcs,ENDPOINT"})
    void unusedStorageAliasesStayDormantUntilTheSelectedAliasIsCleared(String provider, String fallback) {
        String canonical = provider.equals("s3") ? "s3.endpoint" : "gs.endpoint";
        Map<String, String> properties = new LinkedHashMap<>(Map.of("paimon.catalog.type", "filesystem",
                "warehouse", "file:///fixtures/lake", "fs." + provider + ".support", "true",
                canonical, "https://storage.example.com", fallback, "127.0.0.1"));
        ConnectorProvider catalog = new PaimonConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("storage.example.com:443"), checker.probed);
        properties.put(canonical, "");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:443"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://127.0.0.1:9000", "https://127.0.0.1:9443", "127.0.0.1"})
    void paimonRawOssHadoopOverrideKeepsItsFinalConfigurationPeer(String endpoint) throws Exception {
        Map<String, String> properties = Map.of("paimon.catalog.type", "filesystem",
                "warehouse", "file:///fixtures/lake", "fs.oss.support", "true",
                "oss.region", "test-region", "fs.oss.endpoint", endpoint);
        Map<String, String> finalHadoop = new LinkedHashMap<>();
        // Exercise the factory's final setter without constructing Hadoop configuration or an SDK client.
        Method apply = PaimonCatalogFactory.class.getDeclaredMethod(
                "applyStorageConfig", Map.class, Map.class, BiConsumer.class);
        apply.setAccessible(true);
        apply.invoke(null, Map.of("fs.oss.endpoint", "oss-test-region-internal.aliyuncs.com"), properties,
                (BiConsumer<String, String>) finalHadoop::put);
        Assertions.assertEquals(endpoint, finalHadoop.get("fs.oss.endpoint"));
        DdlException failure = Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", new PaimonConnectorProvider().securitySurface(properties), properties));
        if (endpoint.contains("://")) {
            int port = endpoint.startsWith("https://") ? 9443 : 9000;
            Assertions.assertTrue(checker.probed.contains("127.0.0.1:" + port));
        } else {
            // Hadoop's Jindo implementation must not inherit the native OSS SDK's HTTP default.
            Assertions.assertTrue(failure.getMessage().contains("use an explicit network URI or host:port"));
        }
    }

    @ParameterizedTest
    @CsvSource({"filesystem,paimon.rest.uri", "filesystem,fluss.lake.paimon.rest.uri",
            "filesystem,fluss.lake.paimon.paimon.rest.uri", "hive,paimon.rest.uri",
            "hive,fluss.lake.paimon.rest.uri", "hive,fluss.lake.paimon.paimon.rest.uri"})
    void pinnedNonRestFlussLakesDoNotActivateStoredRestUris(String metastore, String key) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(
                "fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake",
                "fluss.lake.paimon.metastore", metastore, key, "http://127.0.0.1/catalog"));
        ConnectorProvider catalog = new FlussConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("catalog.example.com:9123"), checker.probed);
        properties.put("fluss.lake.paimon.metastore", "rest");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcp.auth.credentials-json", "client.credentials-provider.gcp.auth.credentials-json"})
    void stockIcebergHdfsDoesNotConsumeGoogleTokenOptions(String key) {
        String json = "{\"type\":\"authorized_user\",\"client_id\":\"fixture-client\","
                + "\"client_secret\":\"fixture-secret\",\"refresh_token\":\"fixture-refresh\","
                + "\"token_uri\":\"http://127.0.0.1/token\"}";
        Map<String, String> properties = new LinkedHashMap<>(Map.of("iceberg.catalog.type", "hadoop",
                "warehouse", "hdfs://namenode.example.com:8020/lake", key, json));
        ConnectorProvider catalog = new IcebergConnectorProvider();
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
        Assertions.assertEquals(List.of("namenode.example.com:8020"), checker.probed);
        properties.put("io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"file:///fixtures/lake", "s3://fixture-bucket/lake"})
    void stockHadoopFileIOAlsoKeepsGoogleJsonDormantForOtherWarehouses(String warehouse) {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "hadoop", "warehouse", warehouse,
                "gcp.auth.credentials-json", "{\"type\":\"service_account\","
                        + "\"token_uri\":\"http://127.0.0.1/token\"}");
        Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                "test", new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"hive", "iceberg", "paimon"})
    void dlfTrimEmptyModeUsesTheBoundLegacyFallback(String type) {
        ConnectorProvider catalog = type.equals("hive") ? new HiveConnectorProvider()
                : type.equals("iceberg") ? new IcebergConnectorProvider() : new PaimonConnectorProvider();
        for (String empty : List.of("\u0000", "\u001f")) {
            Map<String, String> properties = new LinkedHashMap<>(Map.of(type + ".catalog.type", "dlf",
                    "hive.metastore.type", "dlf", "fs.hdfs.support", "true",
                    "hive.metastore.uris", "thrift://catalog.example.com:9083",
                    "dlf.catalog.proxyMode", empty, "dlf.proxy.mode", "METASTORE_ONLY",
                    "dlf.endpoint", "https://127.0.0.1", "warehouse", "file:///fixtures/lake"));
            checker.probed.clear();
            Assertions.assertDoesNotThrow(() -> CatalogEndpointSecurity.validate(
                    "test", catalog.securitySurface(properties), properties));
            Assertions.assertEquals(List.of("catalog.example.com:9083"), checker.probed);
            properties.put("dlf.proxy.mode", "DLF_ONLY");
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                    "test", catalog.securitySurface(properties), properties));
        }
    }

    @Test
    void retiringTypedStorageAliasesKeepsIndependentMetadataAndHadoopPeers() {
        for (String key : List.of("aws.endpoint", "fs.s3a.endpoint")) {
            Map<String, String> properties = Map.of("iceberg.catalog.type", "glue", "fs.s3.support", "true",
                    "s3.endpoint", "https://storage.example.com", key, "http://127.0.0.1:9000");
            checker.probed.clear();
            Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                    "test", new IcebergConnectorProvider().securitySurface(properties), properties));
            Assertions.assertTrue(checker.probed.contains("127.0.0.1:9000"), key);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " \t ", "unknown"})
    void clusterSelectedOrUnknownFlussMetastoresKeepConservativeRestAdmission(String metastore) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of(
                "fluss.bootstrap.servers", "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse", "file:///fixtures/lake",
                "fluss.lake.paimon.metastore", metastore, "paimon.rest.uri", "http://127.0.0.1/catalog"));
        ConnectorProvider catalog = new FlussConnectorProvider();
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
        properties.remove("fluss.lake.paimon.metastore");
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", catalog.securitySurface(properties), properties));
    }

    @ParameterizedTest
    @CsvSource({"io-impl,org.apache.iceberg.gcp.gcs.GCSFileIO", "iceberg.rest.io-impl,fixture.CustomFileIO",
            "client.factory,fixture.CustomFactory", "s3.client-factory-impl,fixture.CustomFactory",
            "client.credentials-provider,fixture.CustomCredentials", "fs.gcs.support,true",
            "gs.endpoint,https://storage.example.com", "provider,GCP", "fs.gs.auth.type,APPLICATION_DEFAULT",
            "fs.hdfs.impl,fixture.CustomFileSystem"})
    void googleConsumerOrImplementationOverridesKeepTokenAdmission(String key, String value) {
        Map<String, String> properties = new LinkedHashMap<>(Map.of("iceberg.catalog.type", "hadoop",
                "warehouse", "hdfs://namenode.example.com:8020/lake", "gcp.auth.credentials-json",
                "{\"type\":\"service_account\",\"token_uri\":\"http://127.0.0.1/token\"}"));
        properties.put(key, value);
        Assertions.assertThrows(DdlException.class, () -> CatalogEndpointSecurity.validate(
                "test", new IcebergConnectorProvider().securitySurface(properties), properties));
        Assertions.assertTrue(checker.probed.contains("127.0.0.1:80"));
    }

    private static final class RecordingChecker extends SecurityChecker {
        private boolean enabled = true;
        private int blockedPort = -1;
        private String blockedHost = "127.0.0.1";
        private final List<String> probed = new ArrayList<>();

        @Override
        public String getSafeJdbcUrl(String url) {
            return url;
        }

        @Override
        public void startSSRFChecking(String uri) {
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
        protected void doConnect(String host, int port, int timeout) throws IOException {
            probed.add(host + ":" + port);
            if (host.equals(blockedHost) || port == blockedPort) {
                throw new SecurityException("blocked test endpoint");
            }
        }
    }
}
