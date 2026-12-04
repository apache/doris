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

package org.apache.doris.connector.spi;

import org.apache.doris.connector.spi.ConnectorSecuritySurface.SensitiveKeyPrefix;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

public class ConnectorSecuritySurfaceTest {

    @Test
    public void effectiveValuesAreImmutableAndPreservedByEveryBuilder() {
        String[] values = {"https://service.example"};
        ConnectorSecuritySurface projected = ConnectorSecuritySurface.ofJdbcDriverUrls("x.type", "x.driver")
                .withSsrfEndpointValues("x.endpoint", values)
                .withCommaSeparatedSsrfEndpoints("x.nodes");
        ConnectorSecuritySurface combined = projected.withSsrfEndpoints(443, "x.endpoint")
                .withSensitiveKeys("x.password")
                .withSensitiveKeyPrefix("x.auth.", "token")
                .withMysqlJdbcUrlKeys("x.jdbc")
                .withSsrfEndpoints("x.other");
        values[0] = "changed";
        Assertions.assertEquals(List.of("https://service.example"),
                combined.ssrfEndpointValues("x.endpoint", "https://unused.example"));
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> combined.ssrfEndpointValues("x.endpoint", null).clear());
        Assertions.assertTrue(combined.isCommaSeparatedSsrfEndpoint("x.nodes"));
        Assertions.assertTrue(combined.hasSsrfEndpointValueOverride("x.endpoint"));
        Assertions.assertFalse(combined.hasSsrfEndpointValueOverride("x.nodes"));
        Assertions.assertFalse(combined.isCommaSeparatedSsrfEndpoint("x.endpoint"));
        Assertions.assertEquals(List.of("x.driver"), combined.jdbcDriverUrlKeys());
        Assertions.assertEquals("x.type", combined.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(List.of("x.jdbc"), combined.mysqlJdbcUrlKeys());
        Assertions.assertEquals(List.of("x.password"), combined.sensitiveKeys());
        Assertions.assertTrue(combined.sensitiveKeyPrefixes().get(0).covers("x.auth.token"));
        Assertions.assertEquals(Map.of("x.endpoint", 443), combined.ssrfEndpointDefaultPorts());
        Assertions.assertFalse(projected.ssrfEndpointKeys().contains("x.other"));
    }

    @Test
    public void projectionCanSuppressSavedValuesOrIntroduceDerivedTargets() {
        ConnectorSecuritySurface original = ConnectorSecuritySurface.ofSsrfEndpoints("x.endpoint");
        ConnectorSecuritySurface dormant = original.withSsrfEndpointValues("x.endpoint");
        ConnectorSecuritySurface active = dormant.withSsrfEndpointValues("x.endpoint", "https://active.example")
                .withSsrfEndpointValues("x.derived", "https://derived.example");
        Assertions.assertEquals(List.of(), dormant.ssrfEndpointValues("x.endpoint", "https://saved.example"));
        Assertions.assertTrue(dormant.hasSsrfEndpointValueOverride("x.endpoint"));
        Assertions.assertFalse(original.hasSsrfEndpointValueOverride("x.endpoint"));
        Assertions.assertEquals(List.of("https://saved.example"),
                original.ssrfEndpointValues("x.endpoint", "https://saved.example"));
        Assertions.assertEquals(List.of("https://active.example"), active.ssrfEndpointValues("x.endpoint", null));
        Assertions.assertEquals(List.of("https://derived.example"), active.ssrfEndpointValues("x.derived", null));
        Assertions.assertEquals(List.of("x.endpoint", "x.derived"), active.ssrfEndpointKeys());
        Assertions.assertEquals(List.of(), original.ssrfEndpointValues("x.endpoint", null));
        Assertions.assertTrue(ConnectorSecuritySurface.EMPTY.ssrfEndpointKeys().isEmpty());
    }

    @Test
    public void laterProjectionKeepsExistingMysqlAndSecretDeclarations() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofJdbcDriverUrls("x.type", "x.driver")
                .withMysqlJdbcUrlKeys("x.jdbc")
                .withSensitiveKeys("x.password")
                .withSensitiveKeyPrefix("x.auth.")
                .withSsrfEndpoints(443, "x.endpoint")
                .withSsrfEndpointValues("x.endpoint", "https://service.example")
                .withCommaSeparatedSsrfEndpoints("x.nodes");
        Assertions.assertEquals(List.of("x.jdbc"), surface.mysqlJdbcUrlKeys());
        Assertions.assertEquals(List.of("x.driver"), surface.jdbcDriverUrlKeys());
        Assertions.assertEquals("x.type", surface.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(List.of("x.password"), surface.sensitiveKeys());
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().get(0).covers("x.auth.password"));
        Assertions.assertEquals(Map.of("x.endpoint", 443), surface.ssrfEndpointDefaultPorts());
        Assertions.assertTrue(surface.hasSsrfEndpointValueOverride("x.endpoint"));
    }

    @Test
    public void endpointAndDriverDeclarationsSnapshotCallerArrays() {
        String[] keys = {"x.endpoint"};
        ConnectorSecuritySurface endpoints = ConnectorSecuritySurface.ofSsrfEndpoints(keys);
        ConnectorSecuritySurface drivers = ConnectorSecuritySurface.ofJdbcDriverUrls("x.type", keys);
        keys[0] = "changed";
        Assertions.assertEquals(List.of("x.endpoint"), endpoints.ssrfEndpointKeys());
        Assertions.assertEquals(List.of("x.endpoint"), drivers.jdbcDriverUrlKeys());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> endpoints.ssrfEndpointKeys().clear());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> drivers.jdbcDriverUrlKeys().clear());
    }

    @Test
    public void configurationAwareDefaultDoesNotCreateConnector() {
        ConnectorSecuritySurface declared = ConnectorSecuritySurface.ofSsrfEndpoints("x.endpoint");
        ConnectorProvider provider = new ConnectorProvider() {
            @Override
            public String getType() {
                return "fixture";
            }

            @Override
            public Connector create(Map<String, String> properties, ConnectorContext context) {
                throw new AssertionError("Security declarations must not initialize a connector");
            }

            @Override
            public ConnectorSecuritySurface securitySurface() {
                return declared;
            }
        };
        Assertions.assertSame(declared, provider.securitySurface(Map.of("x.endpoint", "https://service.example")));
    }

    @Test
    public void mysqlJdbcUrlKeysAreOrderedAndImmutable() {
        String[] keys = {"x.url", "x.legacy_url"};
        ConnectorSecuritySurface original = ConnectorSecuritySurface.ofJdbcDriverUrls("x.type", "x.driver_url");
        ConnectorSecuritySurface surface = original.withMysqlJdbcUrlKeys(keys)
                .withSsrfEndpoints(80, "x.endpoint")
                .withSensitiveKeys("x.password")
                .withSensitiveKeyPrefix("x.auth.", "token");
        keys[0] = "changed";

        Assertions.assertTrue(original.mysqlJdbcUrlKeys().isEmpty());
        Assertions.assertEquals(List.of("x.url", "x.legacy_url"), surface.mysqlJdbcUrlKeys());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> surface.mysqlJdbcUrlKeys().clear());
        Assertions.assertEquals(List.of("x.driver_url"), surface.jdbcDriverUrlKeys());
        Assertions.assertEquals("x.type", surface.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(List.of("x.endpoint"), surface.ssrfEndpointKeys());
        Assertions.assertEquals(Map.of("x.endpoint", 80), surface.ssrfEndpointDefaultPorts());
        Assertions.assertEquals(List.of("x.password"), surface.sensitiveKeys());
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().get(0).covers("x.auth.token"));
    }

    @Test
    public void endpointDefaultsAreImmutableAndSurviveSurfaceComposition() {
        ConnectorSecuritySurface original = ConnectorSecuritySurface.ofJdbcDriverUrls("x.type", "x.driver_url")
                .withSsrfEndpoints("x.thrift");
        ConnectorSecuritySurface surface = original.withSsrfEndpoints(443, "x.host", "x.alias")
                .withMysqlJdbcUrlKeys("x.url", "x.legacy_url")
                .withSensitiveKeys("x.secret").withSensitiveKeyPrefix("x.credentials.")
                .withSsrfEndpoints("x.other");
        Assertions.assertEquals(Arrays.asList("x.thrift", "x.host", "x.alias", "x.other"),
                surface.ssrfEndpointKeys());
        Assertions.assertEquals(Map.of("x.host", 443, "x.alias", 443), surface.ssrfEndpointDefaultPorts());
        Assertions.assertEquals(List.of("x.url", "x.legacy_url"), surface.mysqlJdbcUrlKeys());
        Assertions.assertTrue(original.ssrfEndpointDefaultPorts().isEmpty());
        Assertions.assertTrue(ConnectorSecuritySurface.EMPTY.ssrfEndpointDefaultPorts().isEmpty());
        Assertions.assertEquals(Collections.singletonList("x.driver_url"), surface.jdbcDriverUrlKeys());
        Assertions.assertEquals("x.type", surface.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(Collections.singletonList("x.secret"), surface.sensitiveKeys());
        Assertions.assertEquals(1, surface.sensitiveKeyPrefixes().size());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> surface.ssrfEndpointDefaultPorts().put("x.other", 80));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> original.withSsrfEndpoints(-1, "x.host"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> original.withSsrfEndpoints(65536, "x.host"));
    }

    @Test
    public void gateOnlySurfacesDeclareNoSecrets() {
        Assertions.assertEquals(Collections.emptyList(), ConnectorSecuritySurface.EMPTY.sensitiveKeys());
        Assertions.assertEquals(Collections.emptyList(),
                ConnectorSecuritySurface.ofSsrfEndpoints("x.uri").sensitiveKeys());
        Assertions.assertEquals(Collections.emptyList(),
                ConnectorSecuritySurface.ofJdbcDriverUrls(null, "x.driver_url").sensitiveKeys());
    }

    @Test
    public void ofSensitiveKeysDeclaresOnlySecrets() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSensitiveKeys("x.token", "x.api-key");

        Assertions.assertEquals(Arrays.asList("x.token", "x.api-key"), surface.sensitiveKeys());
        Assertions.assertEquals(Collections.emptyList(), surface.ssrfEndpointKeys());
        Assertions.assertEquals(Collections.emptyList(), surface.jdbcDriverUrlKeys());
        Assertions.assertNull(surface.jdbcDriverUrlFlavorKey());
    }

    @Test
    public void withSensitiveKeysKeepsTheGateDeclarationsAndAppends() {
        // A connector with a REST endpoint and a token needs both declarations on one surface.
        ConnectorSecuritySurface ssrf = ConnectorSecuritySurface.ofSsrfEndpoints("x.uri");
        ConnectorSecuritySurface surface = ssrf.withSensitiveKeys("x.token").withSensitiveKeys("x.api-key");

        Assertions.assertEquals(Collections.singletonList("x.uri"), surface.ssrfEndpointKeys());
        Assertions.assertEquals(Arrays.asList("x.token", "x.api-key"), surface.sensitiveKeys());

        ConnectorSecuritySurface jdbc = ConnectorSecuritySurface.ofJdbcDriverUrls("x.type", "x.driver_url")
                .withSensitiveKeys("x.password");
        Assertions.assertEquals("x.type", jdbc.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(Collections.singletonList("x.driver_url"), jdbc.jdbcDriverUrlKeys());
        Assertions.assertEquals(Collections.singletonList("x.password"), jdbc.sensitiveKeys());
    }

    @Test
    public void declaringSecretsNeverChangesAnExistingSurface() {
        // EMPTY is shared by every connector that declares nothing; a mutable surface would leak one
        // connector's declaration into all of them.
        ConnectorSecuritySurface ssrf = ConnectorSecuritySurface.ofSsrfEndpoints("x.uri");
        ConnectorSecuritySurface withSecret = ssrf.withSensitiveKeys("x.token");
        ConnectorSecuritySurface.ofSensitiveKeys("x.api-key");

        Assertions.assertEquals(Collections.emptyList(), ssrf.sensitiveKeys());
        Assertions.assertEquals(Collections.emptyList(), ConnectorSecuritySurface.EMPTY.sensitiveKeys());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> withSecret.sensitiveKeys().add("x.other"));
    }

    @Test
    public void withSensitiveKeysTakesTheNamesAConnectorDerivesFromItsAnnotations() {
        // getSensitiveKeys returns a Set; the collection form saves every connector an array copy.
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSensitiveKeys("x.token")
                .withSensitiveKeys(new LinkedHashSet<>(Arrays.asList("x.password", "x.secret")));

        Assertions.assertEquals(Arrays.asList("x.token", "x.password", "x.secret"), surface.sensitiveKeys());
        Assertions.assertEquals(Collections.emptyList(), surface.sensitiveKeyPrefixes());
    }

    @Test
    public void sensitiveKeyPrefixesKeepEveryOtherDeclarationAndAppend() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofSsrfEndpoints("x.uri")
                .withSensitiveKeys("x.token")
                .withSensitiveKeyPrefix("x.lake.", "key", "secret")
                .withSensitiveKeyPrefix("x.raw.");

        Assertions.assertEquals(Collections.singletonList("x.uri"), surface.ssrfEndpointKeys());
        Assertions.assertEquals(Collections.singletonList("x.token"), surface.sensitiveKeys());
        List<SensitiveKeyPrefix> prefixes = surface.sensitiveKeyPrefixes();
        Assertions.assertEquals(2, prefixes.size());
        Assertions.assertEquals("x.lake.", prefixes.get(0).prefix());
        Assertions.assertEquals(Arrays.asList("key", "secret"), prefixes.get(0).markers());
        Assertions.assertEquals("x.raw.", prefixes.get(1).prefix());
        Assertions.assertEquals(Collections.emptyList(), prefixes.get(1).markers());

        ConnectorSecuritySurface only = ConnectorSecuritySurface.ofSensitiveKeyPrefix("x.", "password");
        Assertions.assertEquals(Collections.emptyList(), only.sensitiveKeys());
        Assertions.assertEquals(Collections.emptyList(), only.ssrfEndpointKeys());
        Assertions.assertEquals("x.", only.sensitiveKeyPrefixes().get(0).prefix());
    }

    @Test
    public void keyPrefixCoversTheCredentialLikeKeysUnderIt() {
        SensitiveKeyPrefix lake = ConnectorSecuritySurface.ofSensitiveKeyPrefix("x.Lake.", "Secret", "token")
                .sensitiveKeyPrefixes().get(0);
        Assertions.assertTrue(lake.covers("x.lake.s3.secret-key"));
        Assertions.assertTrue(lake.covers("X.LAKE.REST.TOKEN"), "prefix and markers match case-insensitively");
        Assertions.assertFalse(lake.covers("x.lake.s3.endpoint"), "a key naming no marker stays visible");
        Assertions.assertFalse(lake.covers("x.lakes.secret"), "only keys under the prefix");
        Assertions.assertFalse(lake.covers("y.x.lake.secret"));

        // Only the rest is searched, so a namespace whose own name holds a marker does not cover all of it.
        SensitiveKeyPrefix tokens = ConnectorSecuritySurface.ofSensitiveKeyPrefix("x.token.", "token")
                .sensitiveKeyPrefixes().get(0);
        Assertions.assertFalse(tokens.covers("x.token.endpoint"));
        Assertions.assertTrue(tokens.covers("x.token.refresh-token"));

        SensitiveKeyPrefix all = ConnectorSecuritySurface.ofSensitiveKeyPrefix("x.raw.").sensitiveKeyPrefixes()
                .get(0);
        Assertions.assertTrue(all.covers("x.raw.endpoint"), "with no marker every key under it is a secret");
        Assertions.assertFalse(all.covers("x.ra"));
    }

    @Test
    public void declaringAPrefixNeverChangesAnExistingSurfaceOrTheCallersArray() {
        String[] markers = {"token"};
        ConnectorSecuritySurface keys = ConnectorSecuritySurface.ofSensitiveKeys("x.token");
        ConnectorSecuritySurface withPrefix = keys.withSensitiveKeyPrefix("x.", markers);
        markers[0] = "changed";

        Assertions.assertEquals(Collections.emptyList(), keys.sensitiveKeyPrefixes());
        Assertions.assertEquals(Collections.emptyList(), ConnectorSecuritySurface.EMPTY.sensitiveKeyPrefixes());
        Assertions.assertEquals(Collections.singletonList("token"),
                withPrefix.sensitiveKeyPrefixes().get(0).markers());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> withPrefix.sensitiveKeyPrefixes().clear());
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> withPrefix.sensitiveKeyPrefixes().get(0).markers().add("key"));
    }

    @Test
    public void addingEndpointChecksPreservesTheExistingDriverPolicy() {
        ConnectorSecuritySurface original = ConnectorSecuritySurface.ofJdbcDriverUrls("catalog.type", "driver_url")
                .withSensitiveKeys("catalog.token")
                .withSensitiveKeyPrefix("catalog.auth.", "secret");
        ConnectorSecuritySurface composed = original.withSsrfEndpoints("kms.endpoint");
        Assertions.assertEquals(List.of("driver_url"), composed.jdbcDriverUrlKeys());
        Assertions.assertEquals("catalog.type", composed.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(List.of("kms.endpoint"), composed.ssrfEndpointKeys());
        Assertions.assertEquals(List.of("catalog.token"), composed.sensitiveKeys());
        Assertions.assertEquals(original.sensitiveKeyPrefixes(), composed.sensitiveKeyPrefixes());
        Assertions.assertTrue(composed.sensitiveKeyPrefixes().get(0).covers("catalog.auth.client-secret"));
        Assertions.assertTrue(original.ssrfEndpointKeys().isEmpty(), "composing must not mutate the original surface");
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> composed.ssrfEndpointKeys().clear());
    }

    @Test
    public void composingEndpointChecksKeepsExistingEndpointsWithoutDuplicates() {
        ConnectorSecuritySurface original = ConnectorSecuritySurface.ofSsrfEndpoints("catalog.uri");
        ConnectorSecuritySurface composed = original.withSsrfEndpoints("catalog.uri", "kms.endpoint");
        Assertions.assertEquals(List.of("catalog.uri", "kms.endpoint"), composed.ssrfEndpointKeys());
        Assertions.assertEquals(List.of("catalog.uri"), original.ssrfEndpointKeys());
    }

    @Test
    public void addingSecretsAfterEndpointChecksPreservesEveryDeclaration() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofJdbcDriverUrls("catalog.type", "driver_url")
                .withSsrfEndpoints("kms.endpoint")
                .withSensitiveKeys("catalog.token")
                .withSensitiveKeyPrefix("catalog.auth.", "secret");

        Assertions.assertEquals(List.of("driver_url"), surface.jdbcDriverUrlKeys());
        Assertions.assertEquals("catalog.type", surface.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(List.of("kms.endpoint"), surface.ssrfEndpointKeys());
        Assertions.assertEquals(List.of("catalog.token"), surface.sensitiveKeys());
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().get(0).covers("catalog.auth.client-secret"));
    }
}
