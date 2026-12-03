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
    public void endpointDefaultsAreImmutableAndSurviveSurfaceComposition() {
        ConnectorSecuritySurface original = ConnectorSecuritySurface.ofJdbcDriverUrls("x.type", "x.driver_url")
                .withSsrfEndpoints("x.thrift");
        ConnectorSecuritySurface surface = original.withSsrfEndpoints(443, "x.host", "x.alias")
                .withSensitiveKeys("x.secret").withSensitiveKeyPrefix("x.credentials.")
                .withSsrfEndpoints("x.other");
        Assertions.assertEquals(Arrays.asList("x.thrift", "x.host", "x.alias", "x.other"),
                surface.ssrfEndpointKeys());
        Assertions.assertEquals(Map.of("x.host", 443, "x.alias", 443), surface.ssrfEndpointDefaultPorts());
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

    @Test
    public void endpointDefaultsAndSdkNamespacesSurviveEveryComposition() {
        ConnectorSecuritySurface original = ConnectorSecuritySurface.EMPTY
                .withSsrfEndpoints(443, "service.endpoint")
                .withCommaSeparatedSsrfEndpoints("cluster.nodes")
                .withSsrfEndpointPrefixes("sdk.");
        ConnectorSecuritySurface composed = original.withSensitiveKeys("password")
                .withSensitiveKeyPrefix("secret.").withSsrfEndpoints("other.uri");
        Assertions.assertEquals(443, composed.ssrfEndpointDefaultPort("service.endpoint"));
        Assertions.assertEquals(-1, composed.ssrfEndpointDefaultPort("other.uri"));
        Assertions.assertEquals(List.of("https://first.example.com/path", "second.example.com:9200"),
                composed.ssrfEndpointValues("cluster.nodes", "https://first.example.com/path,second.example.com:9200"));
        Assertions.assertEquals(List.of("https://first.example.com/a,b"),
                composed.ssrfEndpointValues("other.uri", "https://first.example.com/a,b"));
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> composed.ssrfEndpointValues("cluster.nodes", "first,second").clear());
        Assertions.assertTrue(composed.ssrfEndpointKeys(java.util.Map.of("sdk.new-url", " HTTPS://example.com "))
                .contains("sdk.new-url"));
        Assertions.assertFalse(composed.ssrfEndpointKeys(java.util.Map.of("sdk.password", "secret"))
                .contains("sdk.password"));
        Assertions.assertTrue(composed.ssrfEndpointKeys(java.util.Map.of("sdk.new-url", "${host}"))
                .contains("sdk.new-url"));
        Assertions.assertFalse(original.ssrfEndpointKeys().contains("other.uri"));
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> composed.ssrfEndpointKeys(java.util.Map.of()).clear());
        // Keep the published declaration bounds; socket admission still requires a positive port.
        Assertions.assertEquals(0,
                original.withSsrfEndpoints(0, "service.endpoint").ssrfEndpointDefaultPort("service.endpoint"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> original.withSsrfEndpoints(-1, "bad.endpoint"));
    }

    @Test
    public void opaqueUrlShapedCredentialsAreNotInferredAsEndpoints() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.EMPTY.withSsrfEndpointPrefixes("sdk.")
                .withSensitiveKeys("sdk.password").withSensitiveKeyPrefix("sdk.", "secret", "token")
                .withSsrfEndpoints("sdk.explicit-secret");
        List<String> keys = surface.ssrfEndpointKeys(java.util.Map.of(
                "sdk.password", "https://", "sdk.client_secret", "http://",
                "sdk.oauth.token_uri", "https://token.example.com",
                "sdk.new-token-url", "https://token.example.com",
                "sdk.explicit-secret", "https://token.example.com"));
        Assertions.assertEquals(3, keys.size());
        Assertions.assertTrue(keys.containsAll(List.of("sdk.explicit-secret", "sdk.oauth.token_uri",
                "sdk.new-token-url")));
    }

    @Test
    public void derivedEndpointsCopyValuesAndKeepTheOriginalSurfaceUnchanged() {
        String[] values = {"first.example.com:9000", "first.example.com:9100"};
        ConnectorSecuritySurface original = ConnectorSecuritySurface.EMPTY;
        ConnectorSecuritySurface derived = original.withSsrfEndpointValues("proxy.host", values);
        values[0] = "changed.example.com:9200";
        Assertions.assertEquals(List.of("first.example.com:9000", "first.example.com:9100"),
                derived.ssrfEndpointValues("proxy.host", null));
        Assertions.assertTrue(derived.ssrfEndpointKeys(java.util.Map.of()).contains("proxy.host"));
        Assertions.assertEquals(List.of("raw.example.com"),
                original.ssrfEndpointValues("proxy.host", "raw.example.com"));
        Assertions.assertThrows(UnsupportedOperationException.class,
                () -> derived.ssrfEndpointValues("proxy.host", "ignored").clear());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> original.withSsrfEndpointValues("bad", (String) null));
    }

    @Test
    public void derivedEndpointsSurviveEveryCompositionWithoutChangingOrdinaryValues() {
        ConnectorSecuritySurface surface = ConnectorSecuritySurface.ofJdbcDriverUrls("type", "driver_url")
                .withSsrfEndpointValues("proxy.host", "first.example.com:9000", "first.example.com:9100")
                .withSensitiveKeys("password")
                .withSensitiveKeyPrefix("auth.", "token")
                .withSsrfEndpoints("rest.uri")
                .withSsrfEndpoints(443, "service.host")
                .withSsrfEndpointPrefixes("sdk.")
                .withCommaSeparatedSsrfEndpoints("nodes");
        Assertions.assertEquals(List.of("first.example.com:9000", "first.example.com:9100"),
                surface.ssrfEndpointValues("proxy.host", "ignored"));
        Assertions.assertEquals(List.of("first", "second"), surface.ssrfEndpointValues("nodes", "first,second"));
        Assertions.assertEquals(List.of("raw"), surface.ssrfEndpointValues("rest.uri", "raw"));
        Assertions.assertTrue(surface.ssrfEndpointValues("missing", null).isEmpty());
        Assertions.assertEquals(443, surface.ssrfEndpointDefaultPort("service.host"));
        Assertions.assertEquals(List.of("driver_url"), surface.jdbcDriverUrlKeys());
    }
}
