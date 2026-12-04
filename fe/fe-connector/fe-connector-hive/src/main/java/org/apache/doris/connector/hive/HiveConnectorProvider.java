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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.hms.HmsClientConfig;
import org.apache.doris.connector.metastore.spi.AbstractDlfMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * SPI entry point for the Hive (HMS) connector plugin.
 *
 * <p>Registered via {@code META-INF/services/org.apache.doris.connector.spi.ConnectorProvider}.
 * The type is {@code "hms"} to match the existing catalog type in CatalogFactory.</p>
 */
public class HiveConnectorProvider implements ConnectorProvider {

    @Override
    public String getType() {
        return "hms";
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new HiveConnector(properties, context);
    }

    /**
     * An HMS catalog has always created hive-engine tables, so {@code CREATE TABLE ... ENGINE=hive} keeps
     * working. The name deliberately differs from {@link #getType()} and from the {@code hms} a table
     * displays: the engine keyword and the catalog type are separate legacy vocabularies.
     */
    @Override
    public Set<String> acceptedCreateTableEngineNames() {
        return Collections.singleton("hive");
    }

    @Override
    public boolean providesEventSource() {
        // HiveConnector returns an HmsEventSource, and an HMS catalog must seed its event cursor even on an
        // FE that never queries it (see MetastoreEventSyncDriver).
        return true;
    }

    /**
     * Binds and validates through the typed holder. ALTER validates the merged candidate while distinguishing
     * explicitly submitted cache keys from unknown entries persisted by another connector version.
     * {@code IllegalArgumentException} — which both halves throw — is required: it is the only type
     * {@code PluginDrivenExternalCatalog.checkProperties} unwraps, preserving the message verbatim.
     */
    @Override
    public void validateProperties(Map<String, String> properties) {
        HiveCatalogProperties.of(properties).checkCreateTimeOnlyRules();
    }

    @Override
    public void validatePropertiesForUpdate(
            Map<String, String> currentProperties, Map<String, String> updatedProperties) {
        Map<String, String> candidate = currentProperties == null
                ? new HashMap<>() : new HashMap<>(currentProperties);
        candidate.putAll(updatedProperties);
        HiveCatalogProperties.of(candidate).checkCreateTimeOnlyRules(updatedProperties);
    }

    @Override
    public ConnectorSecuritySurface securitySurface() {
        // Every key the HMS client may take its endpoint from: hive.metastore.uris, its documented alias
        // uri, and Hive 3's metastore.thrift.uris, which the client reads first. The engine's SSRF gate rejects
        // an intranet target there at CREATE / ALTER CATALOG, including both DLF endpoint spellings.
        // Credential aliases come from the metastore binder; keytab paths are not secret values.
        return ConnectorSecuritySurface.ofSsrfEndpoints(HiveCatalogProperties.HIVE_METASTORE_URIS,
                HiveCatalogProperties.URI, HiveCatalogProperties.METASTORE_THRIFT_URIS)
                // The DLF SDK accepts bare hosts and connects to them over HTTPS.
                .withSsrfEndpoints(443, "dlf.endpoint", "dlf.catalog.endpoint")
                .withCommaSeparatedSsrfEndpoints(HiveCatalogProperties.HIVE_METASTORE_URIS,
                        HiveCatalogProperties.URI, HiveCatalogProperties.METASTORE_THRIFT_URIS)
                .withSensitiveKeys(MetaStoreProviders.sensitivePropertyKeys());
    }

    @Override
    public ConnectorSecuritySurface securitySurface(Map<String, String> properties) {
        // Retired aliases and inactive proxy clients must not contribute unused metadata destinations.
        ConnectorSecuritySurface surface = securitySurface()
                .withSsrfEndpointValues("dlf.endpoint").withSsrfEndpointValues("dlf.catalog.endpoint");
        // The runtime's raw flavor selector differs from URI binding; trimming could retire an active HMS peer.
        boolean dlf = HmsClientConfig.isDlfMetastore(properties);
        if (dlf) {
            // HMS's DLF backend uses the same endpoint derivation as the native DLF catalogs.
            for (Map.Entry<String, String> entry
                    : AbstractDlfMetaStoreProperties.serviceEndpointValues(properties).entrySet()) {
                surface = surface.withSsrfEndpoints(443, entry.getKey())
                        .withSsrfEndpointValues(entry.getKey(), entry.getValue());
            }
        }
        boolean hms = !dlf || AbstractDlfMetaStoreProperties.usesHmsClient(properties);
        if (!hms) {
            // Saved HMS options become routes only when the merged candidate selects an HMS client.
            surface = surface.withSsrfEndpointValues("hive.metastore.uris")
                    .withSsrfEndpointValues("metastore.thrift.uris");
        }
        String metastore = properties.get(HiveCatalogProperties.HIVE_METASTORE_URIS);
        // DLF-only has no HMS client; otherwise its dedicated alias wins independently of raw URI storage.
        return (metastore != null && !metastore.trim().isEmpty())
                || (dlf && !AbstractDlfMetaStoreProperties.usesHmsClient(properties))
                ? surface.withSsrfEndpointValues(HiveCatalogProperties.URI) : surface;
    }
}
