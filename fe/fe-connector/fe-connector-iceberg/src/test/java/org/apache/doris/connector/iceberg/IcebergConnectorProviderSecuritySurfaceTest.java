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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Pins the Iceberg connector's driver_url declaration: the engine's operator gate checks this key, but
 * only on a jdbc-flavored catalog ({@code iceberg.catalog.type = jdbc}); on any other flavor it is dead
 * config the gate must leave alone.
 */
public class IcebergConnectorProviderSecuritySurfaceTest {

    @Test
    public void declaresJdbcDriverUrlGatedByFlavor() {
        ConnectorSecuritySurface surface = new IcebergConnectorProvider().securitySurface();
        Assertions.assertEquals(Collections.singletonList("iceberg.jdbc.driver_url"),
                surface.jdbcDriverUrlKeys());
        Assertions.assertEquals("iceberg.catalog.type", surface.jdbcDriverUrlFlavorKey());
        Assertions.assertEquals(List.of("kms.endpoint", "hive.metastore.uris", "uri", "metastore.thrift.uris",
                "gcs.oauth2.refresh-credentials-endpoint",
                "gcs.service.host", "dlf.endpoint", "dlf.catalog.endpoint"), surface.ssrfEndpointKeys());
        Assertions.assertEquals(Map.of("gcs.service.host", 443, "dlf.endpoint", 443, "dlf.catalog.endpoint", 443),
                surface.ssrfEndpointDefaultPorts());
    }

    @Test
    public void declaresTheSecretsOfEveryMetastoreFlavor() {
        // iceberg.jdbc.password was printed in clear by SHOW CREATE CATALOG before it was declared here:
        // fe-core's own list does not know it.
        ConnectorSecuritySurface surface = new IcebergConnectorProvider().securitySurface();
        for (String key : new String[] {"iceberg.jdbc.password", "iceberg.rest.oauth2.token",
                "iceberg.rest.oauth2.credential", "aws.glue.session-token", "dlf.secret_key"}) {
            Assertions.assertTrue(surface.sensitiveKeys().contains(key), key + " missing from "
                    + surface.sensitiveKeys());
        }
        Assertions.assertFalse(surface.sensitiveKeys().contains("hadoop.kerberos.keytab"),
                "a keytab is a path, not a secret");
        Assertions.assertFalse(surface.sensitiveKeys().contains("iceberg.jdbc.user"));
    }
}
