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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.metastore.deltalake.glue.GlueCatalogProperties;
import org.apache.doris.connector.metastore.deltalake.uc.UnityCatalogProperties;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import java.util.Map;
import java.util.Set;

public final class DeltaLakeConnectorProvider implements ConnectorProvider {
    @Override
    public String getType() {
        return "deltalake";
    }

    @Override
    public Set<String> acceptedCreateTableEngineNames() {
        return Set.of(getType());
    }

    @Override
    public void validateProperties(Map<String, String> properties) {
        DeltaLakeCatalogProperties.of(properties);
    }

    @Override
    public ConnectorSecuritySurface securitySurface() {
        return ConnectorSecuritySurface.ofSsrfEndpoints(
                UnityCatalogProperties.URI_KEY, UnityCatalogProperties.TOKEN_URI, GlueCatalogProperties.ENDPOINT,
                GlueCatalogProperties.AWS_ENDPOINT, GlueCatalogProperties.AWS_GLUE_ENDPOINT)
                .withSensitiveKeys(MetaStoreProviders.sensitivePropertyKeys());
    }

    @Override
    public Connector create(Map<String, String> properties, ConnectorContext context) {
        return new DeltaLakeConnector(properties, context);
    }
}
