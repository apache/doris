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

package org.apache.doris.connector.jdbc;

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import java.util.Map;

/**
 * SPI entry point for the JDBC connector plugin.
 */
public class JdbcConnectorProvider implements ConnectorProvider {

    @Override
    public String getType() {
        return "jdbc";
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new JdbcDorisConnector(properties, context);
    }

    /**
     * Validates catalog properties at CREATE/ALTER time. Building the holder covers what a stored
     * catalog must satisfy; checkCreateTimeOnlyRules covers the rest, which has only ever applied to a
     * statement (see {@link JdbcCatalogProperties}) — including the mandatory driver_url security rule
     * ({@code JdbcDriverUrlSecurity}), shared with the iceberg-jdbc / paimon-jdbc catalogs.
     */
    @Override
    public void validateProperties(Map<String, String> properties) {
        JdbcCatalogProperties.of(properties).checkCreateTimeOnlyRules();
    }

    @Override
    public ConnectorSecuritySurface securitySurface() {
        // driver_url (documented alias: jdbc.driver_url) is the jar the connector loads into the FE JVM;
        // the engine's operator gate applies jdbc_driver_secure_path / the mandatory rule on CREATE + ALTER.
        // The engine masks passwords and complete JDBC connection URLs wherever it shows catalog properties.
        return ConnectorSecuritySurface.ofJdbcDriverUrls(null, "driver_url", "jdbc.driver_url")
                .withSensitiveKeys(JdbcCatalogProperties.sensitiveKeys())
                // Admission sees the raw map before the property holder strips the documented prefix.
                .withSsrfEndpoints(JdbcCatalogProperties.JDBC_URL,
                        JdbcCatalogProperties.JDBC_PROPERTIES_PREFIX + JdbcCatalogProperties.JDBC_URL);
    }

    @Override
    public ConnectorSecuritySurface securitySurface(Map<String, String> properties) {
        String canonical = JdbcCatalogProperties.JDBC_URL;
        String alias = JdbcCatalogProperties.JDBC_PROPERTIES_PREFIX + canonical;
        String selected = properties.containsKey(canonical) ? canonical : alias;
        String value = properties.get(selected);
        // Only standalone JDBC removes ASCII spaces and retires the prefixed URL when the short key exists.
        return securitySurface().withSsrfEndpointValues(selected,
                        value == null ? new String[0] : new String[] {JdbcUrlNormalizer.normalizeSpaces(value.trim())})
                .withSsrfEndpointValues(selected.equals(canonical) ? alias : canonical)
                // Artifact-policy declarations remain intact; only the holder-selected download peer is active.
                .withSsrfEndpointValues(properties.containsKey("driver_url") ? "jdbc.driver_url" : "driver_url");
    }
}
