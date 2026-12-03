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

package org.apache.doris.connector.metastore.paimon.jdbc;

import org.apache.doris.connector.metastore.spi.JdbcDriverSupport;
import org.apache.doris.foundation.property.ConnectorPropertiesUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

/** T2 parity for the JDBC backend (legacy {@code PaimonJdbcMetaStoreProperties}) + driver-url resolution. */
public class PaimonJdbcMetaStorePropertiesTest {

    @Test
    public void uriDiagnosticsMaskEveryAliasWithoutChangingConnectionValues() {
        String uri = "jdbc:fixture://db.example.com/metadata?password=fixture-uri-secret";
        for (String key : new String[] {"uri", "paimon.jdbc.uri"}) {
            Map<String, String> raw = Map.of(key, uri, "warehouse", "s3://bucket.example.com/warehouse");
            PaimonJdbcMetaStoreProperties properties = PaimonJdbcMetaStoreProperties.of(raw);
            Assertions.assertEquals(uri, properties.getUri());
            Assertions.assertEquals(uri, raw.get(key));
            String rendered = ConnectorPropertiesUtils.toMaskedString(properties);
            Assertions.assertFalse(rendered.contains("fixture-uri-secret"), rendered);
            Assertions.assertTrue(rendered.contains("uri=***"), rendered);
        }
        Assertions.assertFalse(ConnectorPropertiesUtils.getSensitiveKeys(PaimonJdbcMetaStoreProperties.class)
                .contains("uri"), "The shared URI alias must retain value-aware catalog masking");
    }

    @Test
    public void trimEmptyUriUsesTheBoundFallback() {
        String fallback = "jdbc:mysql://database.example.com:3306/metadata";
        // String binding uses trim, which also removes ASCII controls that isBlank does not recognize.
        for (String empty : new String[] {"\0", "\37", " \t "}) {
            Map<String, String> properties = Map.of("uri", empty,
                    "paimon.jdbc.uri", fallback, "warehouse", "file:///fixtures/lake");
            Assertions.assertEquals(fallback, PaimonJdbcMetaStoreProperties.of(properties).getUri());
        }
    }

    @Test
    public void trimEmptyDriverAliasesUseTheBoundFallbacks() {
        for (String empty : new String[] {"\0", "\37", " \t "}) {
            PaimonJdbcMetaStoreProperties properties = PaimonJdbcMetaStoreProperties.of(Map.of(
                    "paimon.jdbc.driver_url", empty, "jdbc.driver_url", "fixture.jar",
                    "paimon.jdbc.driver_class", empty, "jdbc.driver_class", "org.mariadb.jdbc.Driver"));
            Assertions.assertEquals("fixture.jar", properties.getDriverUrl());
            Assertions.assertEquals("org.mariadb.jdbc.Driver", properties.getDriverClass());
        }
    }

    private static Map<String, String> raw(String... kv) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    @Test
    public void gettersReturnRawAliasResolvedValues() {
        PaimonJdbcMetaStoreProperties props = PaimonJdbcMetaStoreProperties.of(raw(
                "uri", "jdbc:mysql://h:3306/db",
                "paimon.jdbc.user", "u",
                "paimon.jdbc.password", "p",
                "paimon.jdbc.driver_url", "mysql-connector.jar",
                "paimon.jdbc.driver_class", "com.mysql.cj.jdbc.Driver",
                "warehouse", "wh"));

        Assertions.assertEquals("JDBC", props.providerName());
        Assertions.assertFalse(props.needsStorage());
        Assertions.assertEquals("jdbc:mysql://h:3306/db", props.getUri());
        Assertions.assertEquals("u", props.getUser());
        Assertions.assertEquals("p", props.getPassword());
        // RAW driver url (resolution is consumer-side via JdbcDriverSupport).
        Assertions.assertEquals("mysql-connector.jar", props.getDriverUrl());
        Assertions.assertEquals("com.mysql.cj.jdbc.Driver", props.getDriverClass());
    }

    @Test
    public void validateChecksWarehouseThenUriThenDriverClass() {
        Assertions.assertEquals("Property warehouse is required.",
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> PaimonJdbcMetaStoreProperties.of(raw("uri", "jdbc:x")).validate()).getMessage());
        Assertions.assertEquals("uri or paimon.jdbc.uri is required",
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> PaimonJdbcMetaStoreProperties.of(raw("warehouse", "wh")).validate()).getMessage());
        Assertions.assertEquals("jdbc.driver_class or paimon.jdbc.driver_class is required when "
                        + "jdbc.driver_url or paimon.jdbc.driver_url is specified",
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> PaimonJdbcMetaStoreProperties.of(raw(
                                "warehouse", "wh", "uri", "jdbc:x", "paimon.jdbc.driver_url", "d.jar")).validate())
                        .getMessage());
    }

    @Test
    public void resolveDriverUrl() {
        // The drivers directory is now passed in rather than read from the engine environment here:
        // which settings file it comes from is the calling connector's business, and this module is
        // shared by connectors whose conf files differ. The resolution itself is unchanged.
        // already scheme-bearing -> as-is
        Assertions.assertEquals("https://host/d.jar",
                JdbcDriverSupport.resolveDriverUrl("https://host/d.jar", null, null));
        // absolute path -> as-is (no driversDir prepend)
        Assertions.assertEquals("/opt/drivers/d.jar",
                JdbcDriverSupport.resolveDriverUrl("/opt/drivers/d.jar", null, null));
        // bare jar with explicit drivers dir
        Assertions.assertEquals("file:///custom/drivers/d.jar",
                JdbcDriverSupport.resolveDriverUrl("d.jar", "/custom/drivers", "/dh"));
        // bare jar falling back to doris_home/plugins/jdbc_drivers
        Assertions.assertEquals("file:///dh/plugins/jdbc_drivers/d.jar",
                JdbcDriverSupport.resolveDriverUrl("d.jar", null, "/dh"));
        // a blank drivers dir falls back the same way as an absent one -- 'drivers_dir=' in a conf
        // file means "not configured", not "resolve under the empty path".
        Assertions.assertEquals("file:///dh/plugins/jdbc_drivers/d.jar",
                JdbcDriverSupport.resolveDriverUrl("d.jar", "  ", "/dh"));
        // neither known -> doris_home defaults to "."
        Assertions.assertEquals("file://./plugins/jdbc_drivers/d.jar",
                JdbcDriverSupport.resolveDriverUrl("d.jar", null, null));
    }

    @Test
    public void uriPrefersFirstAlias() {
        // names = {"uri", "paimon.jdbc.uri"} -> the plain "uri" wins when both are set.
        Assertions.assertEquals("jdbc:a", PaimonJdbcMetaStoreProperties.of(raw(
                "uri", "jdbc:a", "paimon.jdbc.uri", "jdbc:b", "warehouse", "wh")).getUri());
    }
}
