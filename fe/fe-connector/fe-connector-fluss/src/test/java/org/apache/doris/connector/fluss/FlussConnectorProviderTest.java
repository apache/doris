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

package org.apache.doris.connector.fluss;

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.connector.spi.ConnectorSecuritySurface.SensitiveKeyPrefix;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * Guards the fluss connector's identity and its discovery wiring.
 */
public class FlussConnectorProviderTest {

    private static ConnectorContext context() {
        return new ConnectorContext() {
            @Override
            public String getCatalogName() {
                return "fluss_catalog";
            }

            @Override
            public long getCatalogId() {
                return 1L;
            }
        };
    }

    @Test
    public void typeIsFluss() {
        // The type name is what CREATE CATALOG routes on and what every statement-scope namespace is
        // prefixed with, so it is API: renaming it breaks existing catalogs.
        Assertions.assertEquals("fluss", new FlussConnectorProvider().getType());
        Assertions.assertTrue(new FlussConnectorProvider().isStandaloneCatalogType());
    }

    @Test
    public void providerIsDiscoverableThroughServiceLoader() {
        // The META-INF/services line is what makes the plugin loadable at all; a typo in it is invisible
        // until FE starts and the catalog type simply does not exist.
        boolean found = false;
        for (ConnectorProvider provider : ServiceLoader.load(ConnectorProvider.class,
                FlussConnectorProviderTest.class.getClassLoader())) {
            if (provider instanceof FlussConnectorProvider) {
                found = true;
            }
        }
        Assertions.assertTrue(found, "FlussConnectorProvider must be registered in META-INF/services");
    }

    @Test
    public void createValidatesPropertiesBeforeHandingBackACatalog() {
        // Validation must also happen on the create path, not only in validateProperties: a catalog
        // restored from the FE image at startup goes straight through create.
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new FlussConnectorProvider().create(new HashMap<>(), context()));
    }

    @Test
    public void createBuildsAFlussConnectorWithoutTouchingTheCluster() throws IOException {
        // Constructing a catalog must stay offline — FE creates connectors while replaying its image,
        // where an unreachable cluster must not block startup. The fluss connection is therefore lazy,
        // and closing a connector that never connected must be a no-op rather than an NPE.
        Map<String, String> properties = new HashMap<>();
        properties.put(FlussCatalogProperties.BOOTSTRAP_SERVERS, "localhost:9123");

        Connector connector = new FlussConnectorProvider().create(properties, context());
        Assertions.assertTrue(connector instanceof FlussConnector);
        connector.close();
    }

    @Test
    public void declaresNestedColumnPruneButNotFieldIdAccessPath() throws IOException {
        // The scanner honours a pruned nested type by remapping the requested sub-fields while decoding.
        // It carries no field id on the Doris column tree, so rewriting the access paths to ids would
        // make every segment "-1" — which BE matches neither as an id nor as a name, and the pruned
        // leaves would read back NULL.
        Map<String, String> properties = new HashMap<>();
        properties.put(FlussCatalogProperties.BOOTSTRAP_SERVERS, "localhost:9123");

        Connector connector = new FlussConnectorProvider().create(properties, context());
        try {
            Set<ConnectorCapability> capabilities = connector.getCapabilities();
            Assertions.assertTrue(capabilities.contains(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE));
            Assertions.assertFalse(capabilities.contains(ConnectorCapability.SUPPORTS_FIELD_ID_ACCESS_PATH));
        } finally {
            connector.close();
        }
    }

    @Test
    public void declaresTheSaslCredentialsAndTheCredentialLikeLakeOptions() {
        ConnectorSecuritySurface surface = new FlussConnectorProvider().securitySurface();
        Assertions.assertEquals(Arrays.asList("fluss.client.security.sasl.username",
                "fluss.client.security.sasl.password", "fluss.client.security.sasl.jaas.config",
                "paimon.rest.token", "paimon.rest.dlf.access-key-id", "paimon.rest.dlf.access-key-secret"),
                surface.sensitiveKeys());
        Assertions.assertEquals(1, surface.sensitiveKeyPrefixes().size());
        SensitiveKeyPrefix lake = surface.sensitiveKeyPrefixes().get(0);
        Assertions.assertTrue(lake.covers("fluss.lake.paimon.s3.secret-key"));
        Assertions.assertTrue(lake.covers("fluss.lake.paimon.rest.token"));
        Assertions.assertTrue(lake.covers("fluss.lake.paimon.azure.oauth2_client_secret"));
        Assertions.assertFalse(lake.covers("fluss.lake.paimon.s3.endpoint"));
        Assertions.assertFalse(lake.covers("fluss.lake.paimon.warehouse"));
        Assertions.assertFalse(lake.covers("fluss.bootstrap.servers"));
    }

    @Test
    public void dynamicSurfaceDoesNotRequireTheWarehouseLearnedFromTableMetadata() {
        Map<String, String> properties = Map.of("fluss.lake.paimon.s3.secret-key", "http://opaque.example.com",
                "fluss.lake.paimon.fs.s3a.proxy.username", "http://opaque.example.com/user");
        ConnectorSecuritySurface surface = new FlussConnectorProvider().securitySurface(properties);
        Assertions.assertEquals(new FlussConnectorProvider().securitySurface().sensitiveKeys(), surface.sensitiveKeys());
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().get(0).covers("fluss.lake.paimon.s3.secret-key"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("fluss.lake.paimon.fs.s3a.proxy.username"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("fluss.lake.paimon.s3.secret-key"));
    }

    @Test
    public void directGatewayRestOptionsKeepCredentialsOpaqueAndRawPropertiesUnchanged() {
        Map<String, String> properties = Map.of("paimon.rest.uri", "https://gateway.example.com",
                "paimon.rest.dlf.token-ecs-metadata-url", "https://token.example.com",
                "paimon.rest.token", "http://opaque.example.com/token",
                "paimon.rest.dlf.access-key-id", "http://opaque.example.com/id",
                "paimon.rest.dlf.access-key-secret", "http://opaque.example.com/secret");
        Map<String, String> original = new HashMap<>(properties);
        ConnectorSecuritySurface surface = new FlussConnectorProvider().securitySurface(properties);
        Assertions.assertTrue(surface.ssrfEndpointKeys(properties).containsAll(Arrays.asList(
                "paimon.rest.uri", "paimon.rest.dlf.token-ecs-metadata-url")));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("paimon.rest.token"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("paimon.rest.dlf.access-key-id"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("paimon.rest.dlf.access-key-secret"));
        Assertions.assertEquals(original, properties);
    }

    @Test
    public void dynamicSurfacePreservesRawLakePropertiesAndEndpointSnapshots() {
        Map<String, String> properties = new HashMap<>(Map.of("fluss.lake.paimon.fs.defaultFS",
                "hdfs://lake.example.com:8020", "fluss.lake.paimon.s3.secret-key", "fixture-secret"));
        Map<String, String> original = new HashMap<>(properties);
        ConnectorSecuritySurface surface = new FlussConnectorProvider().securitySurface(properties);
        Assertions.assertEquals(original, properties);
        properties.put("fluss.lake.paimon.fs.defaultFS", "hdfs://changed.example.com:8021");
        Assertions.assertEquals(Arrays.asList("hdfs://lake.example.com:8020"), surface.ssrfEndpointValues(
                "fluss.lake.paimon.fs.defaultFS", properties.get("fluss.lake.paimon.fs.defaultFS")));
    }
}
