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

import java.util.Map;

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
     * The fluss client's SASL credentials, a small and stable set of keys, and the lake options under
     * {@link FlussCatalogProperties#LAKE_OPTION_PREFIX}: those are open-ended (new paimon / filesystem
     * credential names may arrive without a Doris release), so a lake option is a secret when its name
     * carries a credential-like word, and endpoints and other operational settings stay visible.
     */
    @Override
    public ConnectorSecuritySurface securitySurface() {
        return ConnectorSecuritySurface.ofSensitiveKeys("fluss.client.security.sasl.username",
                        "fluss.client.security.sasl.password", "fluss.client.security.sasl.jaas.config")
                .withSsrfEndpoints(FlussCatalogProperties.BOOTSTRAP_SERVERS)
                .withSsrfEndpointPrefixes(FlussCatalogProperties.LAKE_OPTION_PREFIX)
                .withSensitiveKeyPrefix(FlussCatalogProperties.LAKE_OPTION_PREFIX,
                        "key", "secret", "password", "token", "credential");
    }
}
