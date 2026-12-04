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

import org.apache.doris.connector.metastore.spi.AbstractDlfMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.foundation.property.ConnectorPropertiesUtils;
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
                .withCommaSeparatedSsrfEndpoints("hive.metastore.uris", "metastore.thrift.uris")
                // DLF's scheme-less metadata aliases retain the HTTPS default of the shared HMS path.
                .withSsrfEndpoints(443, "dlf.endpoint", "dlf.catalog.endpoint")
                .withSsrfEndpointPrefixes("paimon.rest.");
    }

    @Override
    public ConnectorSecuritySurface securitySurface(Map<String, String> properties) {
        // Retired aliases and inactive proxy clients must not contribute unused metadata destinations.
        ConnectorSecuritySurface surface = securitySurface()
                .withSsrfEndpointValues("dlf.endpoint").withSsrfEndpointValues("dlf.catalog.endpoint");
        // The factory reapplies raw Hadoop values after typed defaults, including a rewritten OSS endpoint.
        // Its Jindo transport must not inherit the native OSS client's default port.
        surface = surface.withSsrfEndpoints("fs.oss.endpoint");
        String configuredFlavor = boundString(properties, "paimon.catalog.type");
        String flavor = configuredFlavor == null || configuredFlavor.isEmpty() ? "filesystem" : configuredFlavor.trim();
        if (!"rest".equalsIgnoreCase(flavor)) {
            // Preserve dormant REST options; complete-candidate admission rechecks them on REST activation.
            surface = surface.withSsrfEndpointValues("paimon.rest.uri");
        }
        if ("dlf".equalsIgnoreCase(flavor)) {
            // The DLF Hive client receives this derived service host even without an explicit endpoint property.
            for (Map.Entry<String, String> entry
                    : AbstractDlfMetaStoreProperties.serviceEndpointValues(properties).entrySet()) {
                surface = surface.withSsrfEndpoints(443, entry.getKey())
                        .withSsrfEndpointValues(entry.getKey(), entry.getValue());
            }
        }
        boolean hms = "hms".equalsIgnoreCase(flavor) || ("dlf".equalsIgnoreCase(flavor)
                && AbstractDlfMetaStoreProperties.usesHmsClient(properties));
        if (!hms) {
            // Dedicated HMS settings are dormant without an HMS client; storage has a separate interpretation.
            surface = surface.withSsrfEndpointValues("hive.metastore.uris")
                    .withSsrfEndpointValues("metastore.thrift.uris");
        }
        if (hms) {
            surface = surface.withCommaSeparatedSsrfEndpoints("uri");
        }
        String metastore = boundString(properties, "hive.metastore.uris");
        boolean canonicalHmsUri = hms && metastore != null && !metastore.isEmpty();
        // Full candidate validation reactivates stored driver options only for the typed JDBC branch.
        if ("jdbc".equalsIgnoreCase(flavor)) {
            // A complete ALTER can switch either URI alias or driver and activate stored native options.
            String jdbcUriKey = JdbcProxyPropertySecurity.metastoreUriKey(properties, "paimon.jdbc.uri");
            String jdbcUri = properties.get(jdbcUriKey);
            String commonDriverUrl = boundString(properties, "paimon.jdbc.driver_url");
            // String binding skips trim-empty controls; keep both independent artifact-policy declarations.
            surface = surface.withSsrfEndpointValues(commonDriverUrl == null || commonDriverUrl.isEmpty()
                    ? "paimon.jdbc.driver_url" : "jdbc.driver_url");
            String driverClass = boundString(properties, "paimon.jdbc.driver_class");
            if (driverClass == null || driverClass.isEmpty()) {
                driverClass = boundString(properties, "jdbc.driver_class");
            }
            // The selected URI, together with the bound driver class, determines the active TLS-store grammar.
            boolean mariaDb = JdbcTlsStoreUrlSecurity.mayUseMariaDb(jdbcUri, driverClass);
            boolean connectorJ = JdbcTlsStoreUrlSecurity.mayUseConnectorJ(jdbcUri);
            List<String> suppliedPorts = new ArrayList<>();
            Map<String, String> suppliedProperties = new HashMap<>();
            for (Map.Entry<String, String> entry : PaimonCatalogFactory.jdbcDriverOptionKeys(properties).entrySet()) {
                String key = entry.getValue();
                String option = entry.getKey();
                String value = properties.get(key);
                if (option.startsWith("jdbc.")) {
                    suppliedProperties.put(option.substring(5), value);
                }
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
            List<String> jdbcEndpoints = new ArrayList<>();
            for (String endpoint : JdbcProxyPropertySecurity.mysqlPortEndpointValues(jdbcUri, suppliedPorts)) {
                jdbcEndpoints.add(JdbcProxyPropertySecurity.postgresqlPropertyEndpointValue(
                        endpoint, suppliedProperties));
            }
            surface = surface.withSsrfEndpointValues(jdbcUriKey, jdbcEndpoints.toArray(new String[0]))
                    .withSsrfEndpointValues(jdbcUriKey.equals("uri") ? "paimon.jdbc.uri" : "uri");
        } else {
            surface = surface.withSsrfEndpointValues("paimon.jdbc.uri");
        }
        String restUri = boundString(properties, "paimon.rest.uri");
        if ("rest".equalsIgnoreCase(flavor) && restUri != null && !restUri.isEmpty()) {
            // A dedicated REST URI retires the metadata fallback without erasing the raw URI's storage role.
            surface = surface.withSsrfEndpointValues("uri");
        }
        // The canonical HMS alias retires uri only for metadata, including after JDBC option projection.
        // Shared storage admission independently keeps the raw URI's filesystem role.
        // Filesystem and DLF-only catalogs consume uri only through storage, never as an HMS service.
        return canonicalHmsUri || "filesystem".equalsIgnoreCase(flavor)
                || ("dlf".equalsIgnoreCase(flavor) && !AbstractDlfMetaStoreProperties.usesHmsClient(properties))
                ? surface.withSsrfEndpointValues("uri") : surface;
    }

    private static String boundString(Map<String, String> properties, String key) {
        return (String) ConnectorPropertiesUtils.convertValue(properties.get(key), String.class);
    }
}
