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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.foundation.security.JdbcProxyPropertySecurity;
import org.apache.doris.foundation.security.JdbcTlsStoreUrlSecurity;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * SPI entry point for the Paimon connector.
 *
 * <p>Registered via {@code META-INF/services/org.apache.doris.connector.spi.ConnectorProvider}.
 * Returns type {@code "paimon"} matching the CatalogFactory dispatch key.
 */
public class PaimonConnectorProvider implements ConnectorProvider {

    @Override
    public String getType() {
        return "paimon";
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new PaimonConnector(properties, context);
    }

    /**
     * {@code CREATE TABLE ... ENGINE=paimon} keeps working; omitting the clause is equivalent. The engine
     * keyword is legacy syntax the connector owns, not the catalog type and not the displayed engine name.
     */
    @Override
    public Set<String> acceptedCreateTableEngineNames() {
        return Collections.singleton("paimon");
    }

    @Override
    public String displayEngineName() {
        // System-table diagnostics use this connector-owned name; keep the canonical product spelling while
        // catalog routing and CREATE TABLE continue to accept the lowercase type through their own contracts.
        return "Paimon";
    }

    /**
     * Binds and validates through the typed holder. {@code of(...)} carries what the connector cannot
     * run without; {@code checkCreateTimeOnlyRules()} carries the rules that only ever applied to a
     * statement -- the meta-cache knobs, the dead-knob warning, the paimon table options, and the
     * backend's own fail-fast rules -- which is why none of them run on the connector build path.
     *
     * <p>ALTER validates the merged candidate separately to tolerate persisted unknown cache entries and
     * legacy reader options. Throws {@link IllegalArgumentException}, which the caller
     * ({@code PluginDrivenExternalCatalog.checkProperties}) wraps into a DdlException.
     */
    @Override
    public void validateProperties(Map<String, String> properties) {
        PaimonCatalogProperties.of(properties).checkCreateTimeOnlyRules();
    }

    @Override
    public void validatePropertiesForUpdate(
            Map<String, String> currentProperties, Map<String, String> updatedProperties) {
        PaimonReaderOptions.validateCatalogProperties(updatedProperties);
        Map<String, String> candidate = currentProperties == null
                ? new HashMap<>() : new HashMap<>(currentProperties);
        candidate.putAll(updatedProperties);

        // Old images could contain arbitrary paimon.table-option.* values. Validate the complete
        // catalog candidate, but retain only safe legacy reader values unless this ALTER touched them.
        candidate.keySet().removeIf(PaimonTableOptions::isTableOptionProperty);
        PaimonReaderOptions.compatibleCatalogOptions(currentProperties == null
                        ? Collections.emptyMap() : currentProperties)
                .forEach((key, value) -> candidate.put(PaimonReaderOptions.TABLE_OPTION_PREFIX + key, value));
        updatedProperties.forEach((key, value) -> {
            if (PaimonTableOptions.isTableOptionProperty(key)) {
                candidate.put(key, value);
            }
        });
        PaimonCatalogProperties.of(candidate).checkCreateTimeOnlyRules(updatedProperties);
    }

    @Override
    public ConnectorSecuritySurface securitySurface() {
        // paimon.jdbc.driver_url (documented alias: jdbc.driver_url) is a jar the connector loads, but only
        // live on a jdbc-flavored catalog (paimon.catalog.type = jdbc); otherwise it is dead config.
        // The secrets are those of every metastore flavor: the engine masks by key name alone.
        return ConnectorSecuritySurface.ofJdbcDriverUrls(
                "paimon.catalog.type", "paimon.jdbc.driver_url", "jdbc.driver_url")
                .withSensitiveKeys(MetaStoreProviders.sensitivePropertyKeys())
                .withSensitiveKeys(JdbcTlsStoreUrlSecurity.sensitivePropertyKeys("jdbc."))
                .withSensitiveKeys(JdbcTlsStoreUrlSecurity.sensitivePropertyKeys("paimon.jdbc."))
                // The pass-through bearer token is opaque even when its bytes look like an HTTP URL.
                .withSensitiveKeys("paimon.rest.token")
                // REST token providers also perform HTTP calls; checking only the catalog URI misses them.
                .withSsrfEndpoints("paimon.rest.uri", "uri", "paimon.rest.dlf.token-ecs-metadata-url",
                        "hive.metastore.uris", "metastore.thrift.uris", "paimon.jdbc.uri")
                .withSsrfEndpoints("paimon.rest.dlf.oss-endpoint")
                // DLF's scheme-less metadata aliases retain the HTTPS default of the shared HMS path.
                .withSsrfEndpoints(443, "dlf.endpoint", "dlf.catalog.endpoint")
                .withSsrfEndpointPrefixes("paimon.rest.");
    }

    @Override
    public ConnectorSecuritySurface securitySurface(Map<String, String> properties) {
        ConnectorSecuritySurface surface = securitySurface();
        String flavor = properties.getOrDefault("paimon.catalog.type", "filesystem").trim();
        String metastore = properties.get("hive.metastore.uris");
        boolean canonicalHmsUri = !"jdbc".equalsIgnoreCase(flavor) && !"rest".equalsIgnoreCase(flavor)
                && metastore != null && !metastore.isBlank();
        // A complete ALTER can switch either URI alias or driver and activate stored native options.
        boolean mariaDb = JdbcTlsStoreUrlSecurity.mayUseMariaDb(properties.get("uri"),
                properties.get("paimon.jdbc.driver_class"))
                || JdbcTlsStoreUrlSecurity.mayUseMariaDb(properties.get("paimon.jdbc.uri"),
                        properties.get("jdbc.driver_class"));
        boolean connectorJ = JdbcTlsStoreUrlSecurity.mayUseConnectorJ(
                properties.get("uri"), properties.get("paimon.jdbc.uri"));
        List<String> suppliedPorts = new ArrayList<>();
        for (Map.Entry<String, String> entry : PaimonCatalogFactory.jdbcDriverOptionKeys(properties).entrySet()) {
            String key = entry.getValue();
            String option = entry.getKey();
            String value = properties.get(key);
            if (option.startsWith("jdbc.") && option.substring(5).equalsIgnoreCase("port")) {
                suppliedPorts.add(value);
            }
            if (option.startsWith("jdbc.") && (JdbcTlsStoreUrlSecurity.isStoreUrlProperty(option.substring(5))
                    || (mariaDb && JdbcTlsStoreUrlSecurity.isMariaDbStoreUrlProperty(option.substring(5))))) {
                // ALTER resolves the complete candidate again, including a newly activated stored fallback.
                surface = surface.withSsrfEndpointValues(key,
                        JdbcTlsStoreUrlSecurity.storePropertyEndpointValues(
                                option.substring(5), value, connectorJ, mariaDb).toArray(new String[0]));
            }
            if (option.startsWith("jdbc.")) {
                // Common aliases can independently select proxy/discovery routes absent from the URL.
                List<String> proxy = JdbcProxyPropertySecurity.driverPropertyEndpointValues(
                        option.substring(5), value);
                if (!proxy.isEmpty()) {
                    surface = surface.withSsrfEndpointValues(key, proxy.toArray(new String[0]));
                }
            }
        }
        if (!suppliedPorts.isEmpty()) {
            for (String uriKey : new String[] {"uri", "paimon.jdbc.uri"}) {
                if (properties.containsKey(uriKey)) {
                    surface = surface.withSsrfEndpointValues(uriKey,
                            JdbcProxyPropertySecurity.mysqlPortEndpointValues(properties.get(uriKey), suppliedPorts)
                                    .toArray(new String[0]));
                }
            }
        }
        // The canonical HMS alias retires uri only for metadata, including after JDBC option projection.
        // Shared storage admission independently keeps the raw URI's filesystem role.
        return canonicalHmsUri ? surface.withSsrfEndpointValues("uri") : surface;
    }
}
