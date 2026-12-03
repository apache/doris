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

package org.apache.doris.connector.es;

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import java.util.Map;
import java.util.Optional;

/**
 * SPI entry point for the Elasticsearch connector.
 * Discovered via META-INF/services/org.apache.doris.connector.spi.ConnectorProvider.
 */
public class EsConnectorProvider implements ConnectorProvider {

    @Override
    public String getType() {
        return "es";
    }

    @Override
    public Optional<String> defaultDatabaseOnUse() {
        // Elasticsearch has no database layer; Doris presents a single synthetic one, so switching to an es
        // catalog lands the session in it instead of leaving the session with no database.
        return Optional.of(EsConnectorMetadata.DEFAULT_DB);
    }

    /**
     * All of it is {@link EsCatalogProperties}: building one strips the legacy prefix, resolves the
     * legacy key names, binds and validates, so this door and the connector cannot disagree about what
     * a valid catalog is.
     */
    @Override
    public void validateProperties(Map<String, String> properties) {
        EsCatalogProperties.of(properties);
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new EsConnector(properties, context);
    }

    /** The engine masks the sensitive properties (the password) wherever it shows catalog properties. */
    @Override
    public ConnectorSecuritySurface securitySurface() {
        return ConnectorSecuritySurface.EMPTY.withSensitiveKeys(EsCatalogProperties.sensitiveKeys())
                .withSsrfEndpoints(80, "hosts", "elasticsearch.hosts")
                // ES splits every comma, including a bare node following a URI with a path.
                .withCommaSeparatedSsrfEndpoints("hosts", "elasticsearch.hosts");
    }

    @Override
    public ConnectorSecuritySurface securitySurface(Map<String, String> properties) {
        EsCatalogProperties bound = EsCatalogProperties.of(properties);
        String selected = properties.containsKey("hosts") ? "hosts" : "elasticsearch.hosts";
        // Prefix stripping retires the old list, while its selected nodes keep the bound SSL default.
        return securitySurface().withSsrfEndpoints(bound.isHttpSslEnabled() ? 443 : 80,
                        "hosts", "elasticsearch.hosts")
                .withSsrfEndpointValues(selected, bound.getHosts().trim().split(","))
                .withSsrfEndpointValues(selected.equals("hosts") ? "elasticsearch.hosts" : "hosts");
    }
}
