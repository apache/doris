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
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.filesystem.properties.HdfsEndpointProperties;
import org.apache.doris.filesystem.properties.StorageEndpointProperties;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * SPI entry point for the fluss connector.
 * Discovered via META-INF/services/org.apache.doris.connector.spi.ConnectorProvider.
 */
public class FlussConnectorProvider implements ConnectorProvider {

    @Override
    public String getType() {
        return "fluss";
    }

    /**
     * One line, because binding IS validating: {@link FlussCatalogProperties#of} throws on any bad value.
     * The SPI default {@code validatePropertiesForUpdate} calls this with the merged candidate, so the
     * same line guards CREATE CATALOG and ALTER CATALOG.
     */
    @Override
    public void validateProperties(Map<String, String> properties) {
        FlussCatalogProperties.of(properties);
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new FlussConnector(FlussCatalogProperties.of(properties), context);
    }

    /**
     * The fluss client's SASL and direct gateway REST credentials use stable keys. Lake options under
     * {@link FlussCatalogProperties#LAKE_OPTION_PREFIX} are open-ended (new paimon / filesystem
     * credential names may arrive without a Doris release), so a lake option is a secret when its name
     * carries a credential-like word, and endpoints and other operational settings stay visible.
     */
    @Override
    public ConnectorSecuritySurface securitySurface() {
        return baseSecuritySurface().withSsrfEndpointPrefixes(FlussCatalogProperties.LAKE_OPTION_PREFIX);
    }

    private static ConnectorSecuritySurface baseSecuritySurface() {
        return ConnectorSecuritySurface.ofSensitiveKeys("fluss.client.security.sasl.username",
                        "fluss.client.security.sasl.password", "fluss.client.security.sasl.jaas.config")
                // Direct gateway REST options reach the sibling through a separate namespace on first lake access.
                .withSsrfEndpointPrefixes("paimon.rest.")
                .withSensitiveKeys("paimon.rest.token", "paimon.rest.dlf.access-key-id",
                        "paimon.rest.dlf.access-key-secret")
                .withCommaSeparatedSsrfEndpoints(FlussCatalogProperties.BOOTSTRAP_SERVERS)
                .withCommaSeparatedSsrfEndpoints(FlussCatalogProperties.LAKE_OPTION_PREFIX + "hive.metastore.uris",
                        FlussCatalogProperties.LAKE_OPTION_PREFIX + "metastore.thrift.uris")
                .withSensitiveKeyPrefix(FlussCatalogProperties.LAKE_OPTION_PREFIX,
                        "key", "secret", "password", "token", "credential");
    }

    @Override
    public ConnectorSecuritySurface securitySurface(Map<String, String> properties) {
        ConnectorSecuritySurface base = baseSecuritySurface();
        ConnectorSecuritySurface surface = base;
        Map<String, String> lake = FlussCatalogProperties.extractLakeOverrides(properties);
        Map<String, String> context = new HashMap<>(properties);
        // The storage sibling binds canonical names after translating Hadoop lake aliases.
        Map<String, String> storage = LakeStorageOptions.toStorageProperties(lake);
        // Connector storage is published as defaults: even a blank direct key remains authoritative.
        storage.forEach(context::putIfAbsent);
        // The sibling removes storage options; restoring their aliases could bypass a blank direct canonical key.
        lake.forEach((key, value) -> {
            if (!LakeStorageOptions.isStorageOption(key)) {
                context.putIfAbsent(key, value);
            }
        });
        Map<String, String> siblingOptions = new HashMap<>(lake);
        siblingOptions.keySet().removeIf(LakeStorageOptions::isStorageOption);
        Map<String, String> storageOrigins = new HashMap<>();
        for (Map.Entry<String, String> entry : lake.entrySet()) {
            LakeStorageOptions.toStorageProperties(Map.of(entry.getKey(), entry.getValue()))
                    .forEach((canonical, ignored) -> {
                        storageOrigins.put(canonical, FlussCatalogProperties.LAKE_OPTION_PREFIX + entry.getKey());
                    });
        }
        properties.keySet().forEach(key -> storageOrigins.put(key, key));
        Map<String, String> inferredProperties = new HashMap<>(properties);
        try {
            Predicate<String> opaqueCredential = key ->
                    base.sensitiveKeyPrefixes().stream().anyMatch(prefix ->
                            prefix.covers(FlussCatalogProperties.LAKE_OPTION_PREFIX + key));
            // Storage clients select ports from the merged canonical map, not the original Hadoop alias.
            Map<String, Integer> endpoints = StorageEndpointProperties.endpoints(context, opaqueCredential);
            surface = withStorageEndpoints(surface, endpoints, context, context, storageOrigins);
            // Warehouses and other sibling options keep their own raw interpretation, even beside a direct key.
            Map<String, Integer> siblingEndpoints =
                    StorageEndpointProperties.endpoints(siblingOptions, opaqueCredential);
            surface = withStorageEndpoints(surface, siblingEndpoints, siblingOptions, context, Map.of());
            // Derive storage peers from the direct-first context and report their actual source property.
            Map<String, List<String>> derived = StorageEndpointProperties.derivedEndpointValues(context);
            for (Map.Entry<String, List<String>> entry : derived.entrySet()) {
                String key = entry.getKey();
                String propertyKey = storageOrigins.getOrDefault(key, FlussCatalogProperties.LAKE_OPTION_PREFIX + key);
                surface = surface.withSsrfEndpointValues(propertyKey, entry.getValue().toArray(new String[0]));
                // A derived URI can also name an inactive metastore alias; keep its storage interpretation.
                inferredProperties.remove(propertyKey);
            }
            lake.keySet().stream().filter(key -> LakeStorageOptions.isStorageOption(key)
                    || siblingEndpoints.containsKey(key) || key.endsWith(".proxy.username"))
                    .forEach(key -> inferredProperties.remove(FlussCatalogProperties.LAKE_OPTION_PREFIX + key));
        } catch (IllegalArgumentException e) {
            // Surface lookup also runs without a checker; let only enabled admission reject unknown routes.
            return surface.withSsrfEndpointValues(FlussCatalogProperties.LAKE_OPTION_PREFIX + "warehouse",
                    "unmodeled-lake-route:0");
        }
        // A pinned non-REST sibling never receives these REST routes; cluster-chosen flavors stay conservative.
        Map<String, String> restOrigins = PaimonSiblingProperties.pinsNonRestMetastore(lake)
                ? Map.of() : PaimonSiblingProperties.catalogRestOptionKeys(properties, lake);
        for (String key : properties.keySet()) {
            if (key.startsWith("paimon.rest.") && !key.equals(restOrigins.get(key))) {
                // An explicit lake REST override retires the direct gateway option until the override is cleared.
                surface = surface.withSsrfEndpointValues(key);
            }
        }
        for (String key : lake.keySet()) {
            String normalized = PaimonSiblingProperties.restOptionName(key);
            String propertyKey = FlussCatalogProperties.LAKE_OPTION_PREFIX + key;
            if (normalized != null && !propertyKey.equals(restOrigins.get(normalized))
                    && inferredProperties.containsKey(propertyKey)) {
                // Storage projections were removed from inference above and keep their independent role.
                surface = surface.withSsrfEndpointValues(propertyKey);
            }
        }
        String restUriKey = restOrigins.get("paimon.rest.uri");
        String restUri = restUriKey == null ? null : properties.get(restUriKey);
        if (restUri != null && !restUri.trim().isEmpty()) {
            Set<String> peers = new LinkedHashSet<>();
            if (surface.ssrfEndpointKeys(properties).contains(restUriKey)) {
                peers.addAll(surface.ssrfEndpointValues(restUriKey, restUri));
            }
            // REST keeps its original transport even when storage rewrites this same source property.
            peers.add(restUri.trim());
            surface = surface.withSsrfEndpointValues(restUriKey, peers.toArray(new String[0]));
        }
        for (Map.Entry<String, String> entry
                : PaimonSiblingProperties.catalogHmsOptionKeys(properties, lake).entrySet()) {
            String propertyKey = entry.getValue();
            String value = propertyKey.startsWith(FlussCatalogProperties.LAKE_OPTION_PREFIX)
                    ? lake.get(entry.getKey()) : properties.get(propertyKey);
            Set<String> peers = new LinkedHashSet<>();
            if (surface.ssrfEndpointKeys(properties).contains(propertyKey)) {
                peers.addAll(surface.ssrfEndpointValues(propertyKey, value));
            }
            // Overrides bypass automatic list splitting; merge individual HMS nodes beside storage peers.
            peers.addAll(Arrays.asList(value.trim().split(",")));
            surface = surface.withCommaSeparatedSsrfEndpoints(propertyKey)
                    .withSsrfEndpointValues(propertyKey, peers.toArray(new String[0]));
        }
        // Do not rediscover opaque storage values or logical HA URIs through the raw namespace rule.
        ConnectorSecuritySurface inferred = surface.withSsrfEndpointPrefixes(FlussCatalogProperties.LAKE_OPTION_PREFIX);
        return surface.withSsrfEndpoints(inferred.ssrfEndpointKeys(inferredProperties).toArray(new String[0]));
    }

    private static ConnectorSecuritySurface withStorageEndpoints(ConnectorSecuritySurface surface,
            Map<String, Integer> endpoints, Map<String, String> values, Map<String, String> hdfsContext,
            Map<String, String> origins) {
        for (Map.Entry<String, Integer> entry : endpoints.entrySet()) {
            String key = entry.getKey();
            String propertyKey = origins.getOrDefault(key, FlussCatalogProperties.LAKE_OPTION_PREFIX + key);
            String value = values.get(key);
            List<String> peers = entry.getValue() == 8020
                    ? HdfsEndpointProperties.authorities(value.trim(), hdfsContext).stream()
                            .map(authority -> "hdfs://" + authority).collect(Collectors.toList())
                    : List.of(value);
            if (entry.getValue() > 0) {
                surface = surface.withSsrfEndpoints(entry.getValue(), propertyKey);
            }
            surface = surface.withSsrfEndpointValues(propertyKey, peers.toArray(new String[0]));
        }
        return surface;
    }
}
