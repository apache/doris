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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Pins the Iceberg connector's driver_url declaration: the engine's operator gate checks this key, but
 * only on a jdbc-flavored catalog ({@code iceberg.catalog.type = jdbc}); on any other flavor it is dead
 * config the gate must leave alone.
 */
public class IcebergConnectorProviderSecuritySurfaceTest {

    @Test
    public void declaresJdbcDriverUrlGatedByFlavor() {
        ConnectorSecuritySurface surface = new IcebergConnectorProvider().securitySurface(Map.of(
                "iceberg.catalog.type", "rest", "iceberg.rest.security.type", "oauth2",
                "iceberg.rest.oauth2.credential", "fixture:secret",
                "oauth2-server-uri", "https://auth.example.com/token",
                "iceberg.rest.oauth2.server-uri", "https://auth.example.com/token",
                "client.refresh-credentials-endpoint", "https://catalog.example.com/credentials",
                "gcs.oauth2.refresh-credentials-endpoint", "https://catalog.example.com/gcs/credentials",
                "gcp.auth.credentials-json", "{\"type\":\"service_account\","
                        + "\"token_uri\":\"https://token.example.com/root\"}",
                "client.credentials-provider.gcp.auth.credentials-json", "{\"type\":\"authorized_user\","
                        + "\"token_uri\":\"https://token.example.com/provider\"}"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("iceberg.jdbc.uri"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("oauth2-server-uri"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("client.refresh-credentials-endpoint"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("dynamodb.endpoint"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("gcs.service.host"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("gcs.oauth2.refresh-credentials-endpoint"));
        Assertions.assertEquals(Collections.singletonList("iceberg.jdbc.driver_url"),
                surface.jdbcDriverUrlKeys());
        Assertions.assertEquals("iceberg.catalog.type", surface.jdbcDriverUrlFlavorKey());
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("kms.endpoint"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("iceberg.rest.uri"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("iceberg.rest.oauth2.server-uri"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().containsAll(List.of(
                "hive.metastore.uris", "metastore.thrift.uris", "dlf.endpoint", "dlf.catalog.endpoint")));
        Assertions.assertEquals(Map.of("dlf.endpoint", 443, "dlf.catalog.endpoint", 443),
                surface.ssrfEndpointDefaultPorts());
        Assertions.assertEquals(List.of("https://token.example.com/root"),
                surface.ssrfEndpointValues("gcp.auth.credentials-json", "opaque-json"));
        Assertions.assertEquals(List.of("https://token.example.com/provider"),
                surface.ssrfEndpointValues("client.credentials-provider.gcp.auth.credentials-json", "opaque-json"));
        Assertions.assertTrue(surface.sensitiveKeys().contains("gcp.auth.credentials-json"));
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().stream()
                .anyMatch(prefix -> prefix.covers("client.credentials-provider.gcp.auth.credentials-json")));
    }

    @Test
    public void declaresTheSecretsOfEveryMetastoreFlavor() {
        // iceberg.jdbc.password was printed in clear by SHOW CREATE CATALOG before it was declared here:
        // fe-core's own list does not know it.
        ConnectorSecuritySurface surface = new IcebergConnectorProvider().securitySurface();
        for (String key : new String[] {"iceberg.jdbc.password", "iceberg.rest.oauth2.token",
                "iceberg.rest.oauth2.credential", "aws.glue.session-token", "dlf.secret_key"}) {
            Assertions.assertTrue(surface.sensitiveKeys().contains(key), key + " missing from "
                    + surface.sensitiveKeys());
        }
        Assertions.assertFalse(surface.sensitiveKeys().contains("hadoop.kerberos.keytab"),
                "a keytab is a path, not a secret");
        Assertions.assertFalse(surface.sensitiveKeys().contains("iceberg.jdbc.user"));
    }

    @Test
    public void declaresClientRoutesWithoutTreatingRelativeSignerPathsAsHosts() {
        ConnectorSecuritySurface surface = new IcebergConnectorProvider().securitySurface(Map.of(
                "signer.endpoint", "/v1/sign", "rest.remote-signing.endpoint", "http://signer.example.com:9000",
                "rest.client.proxy.port", "9000"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("http-client.proxy-endpoint"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("signer.uri"));
        Assertions.assertTrue(surface.ssrfEndpointKeys().contains("rest.remote-signing.endpoint"));
        Assertions.assertFalse(surface.ssrfEndpointKeys().contains("signer.endpoint"));
        Assertions.assertEquals(9000, surface.ssrfEndpointDefaultPort("rest.client.proxy.hostname"));
        Assertions.assertEquals(Collections.singletonList("iceberg.jdbc.driver_url"), surface.jdbcDriverUrlKeys());
    }

    @Test
    public void materializesProviderInferenceWithoutRediscoveringRelativeOauthPaths() {
        Map<String, String> properties = Map.of("client.credentials-provider.oauth2-server-uri", "v1/oauth/tokens",
                "client.credentials-provider.uri", "https://catalog.example.com",
                "client.credentials-provider.credential", "https://",
                "gcs.oauth2.refresh-credentials-endpoint", "v1/gcs/credentials");
        ConnectorSecuritySurface surface = new IcebergConnectorProvider().securitySurface(properties);
        Assertions.assertTrue(surface.ssrfEndpointKeys(properties).contains("client.credentials-provider.uri"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties)
                .contains("client.credentials-provider.oauth2-server-uri"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("client.credentials-provider.credential"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("gcs.oauth2.refresh-credentials-endpoint"));
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().stream()
                .anyMatch(prefix -> prefix.covers("client.credentials-provider.credential")));
    }

    @Test
    public void jdbcTlsStoresKeepDriverRestrictionsSecretsAndLocalPaths() {
        Map<String, String> properties = Map.of("iceberg.catalog.type", "jdbc",
                "jdbc.clientCertificateKeyStoreUrl", "URL:https://store.example.com/keys",
                "jdbc.trustCertificateKeyStoreUrl", "file:relative store.jks");
        ConnectorSecuritySurface surface = new IcebergConnectorProvider().securitySurface(properties);
        ConnectorSecuritySurface base = new IcebergConnectorProvider().securitySurface();
        Assertions.assertEquals(base.jdbcDriverUrlKeys(), surface.jdbcDriverUrlKeys());
        Assertions.assertEquals(base.jdbcDriverUrlFlavorKey(), surface.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(base.sensitiveKeys(), surface.sensitiveKeys());
        Assertions.assertEquals(List.of("https://store.example.com:443"),
                surface.ssrfEndpointValues("jdbc.clientCertificateKeyStoreUrl", null));
        Assertions.assertEquals(List.of(), surface.ssrfEndpointValues("jdbc.trustCertificateKeyStoreUrl", null));
        Assertions.assertEquals("file:relative store.jks", properties.get("jdbc.trustCertificateKeyStoreUrl"));
    }
}
