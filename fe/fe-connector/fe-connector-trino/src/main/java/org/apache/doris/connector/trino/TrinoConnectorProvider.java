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

package org.apache.doris.connector.trino;

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import java.util.Map;

/**
 * SPI entry point for the Trino Connector bridge.
 * Discovered via META-INF/services/org.apache.doris.connector.spi.ConnectorProvider.
 */
public class TrinoConnectorProvider implements ConnectorProvider {

    /**
     * This connector's type, and therefore its {@code name()} — which is what the engine names its
     * conf file after, so the plugin must ship {@code trino-connector.conf.template}. Note that this is
     * NOT the plugin directory name ({@code plugins/connector/trino}); the directory is the deployer's
     * choice, the conf file name is this string.
     */
    public static final String TYPE = "trino-connector";

    @Override
    public String getType() {
        return TYPE;
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new TrinoDorisConnector(properties, context);
    }

    /**
     * Binds and validates through the typed holder; the ALTER door reaches this same method through the
     * SPI default {@code validatePropertiesForUpdate}, which validates the merged candidate.
     */
    @Override
    public void validateProperties(Map<String, String> properties) {
        TrinoCatalogProperties.of(properties);
    }

    /**
     * The properties under {@link TrinoCatalogProperties#TRINO_PROPERTIES_PREFIX} go to the Trino connector
     * unread, and each Trino connector names its own credentials ({@code trino.connection-password},
     * {@code trino.hive.s3.aws-secret-key}, ...), so one of them is a secret when its name carries a
     * credential-like word.
     */
    @Override
    public ConnectorSecuritySurface securitySurface() {
        return ConnectorSecuritySurface.ofSensitiveKeyPrefix(TrinoCatalogProperties.TRINO_PROPERTIES_PREFIX,
                "key", "secret", "password", "token", "credential")
                .withSsrfEndpoints("trino.hive.metastore.uri", "trino.iceberg.rest-catalog.uri",
                        "trino.iceberg.rest-catalog.oauth2.server-uri")
                .withSsrfEndpoints("trino.s3.endpoint", "trino.hive.s3.endpoint",
                        "trino.hive.metastore.glue.endpoint-url", "trino.hive.metastore.glue.sts.endpoint")
                .withSsrfEndpointPrefixes(TrinoCatalogProperties.TRINO_PROPERTIES_PREFIX);
    }
}
