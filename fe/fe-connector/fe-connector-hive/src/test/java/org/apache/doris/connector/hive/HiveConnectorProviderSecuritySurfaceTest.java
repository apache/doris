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

import org.apache.doris.connector.spi.ConnectorSecuritySurface;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;

/**
 * Pins the HMS connector's SSRF endpoint declaration: the engine's CREATE / ALTER CATALOG gate probes
 * exactly these user-supplied metadata endpoint property keys (see
 * {@code PluginDrivenExternalCatalog#checkEndpointsAgainstSsrf}).
 */
public class HiveConnectorProviderSecuritySurfaceTest {

    @Test
    public void declaresMetastoreUriAsSsrfEndpoint() {
        ConnectorSecuritySurface surface = new HiveConnectorProvider().securitySurface();
        // metastore.thrift.uris wins over hive.metastore.uris in Hive 3's MetastoreConf.getVar, so dropping it
        // would let an ALTER of only that key repoint the client unprobed.
        Assertions.assertEquals(Arrays.asList("hive.metastore.uris", "uri", "metastore.thrift.uris",
                        "dlf.endpoint", "dlf.catalog.endpoint", "dlf.rest.endpoint"),
                surface.ssrfEndpointKeys());
        Assertions.assertEquals(Map.of("dlf.endpoint", 443, "dlf.catalog.endpoint", 443, "dlf.rest.endpoint", 443),
                surface.ssrfEndpointDefaultPorts());
        // An HMS catalog loads no driver jar.
        Assertions.assertTrue(surface.jdbcDriverUrlKeys().isEmpty());
        Assertions.assertNull(surface.jdbcDriverUrlFlavorKey());
    }

    @Test
    public void declaresNoKeytabPathAsASecret() {
        // The secrets come from the metastore's sensitive properties; the keytabs are named by path, and
        // masking hadoop.kerberos.keytab by name would also hide it in every storage vault and resource.
        ConnectorSecuritySurface surface = new HiveConnectorProvider().securitySurface();
        Assertions.assertFalse(surface.sensitiveKeys().contains("hive.metastore.client.keytab"));
        Assertions.assertFalse(surface.sensitiveKeys().contains("hadoop.kerberos.keytab"));
        for (String key : Arrays.asList("dlf.access_key", "dlf.secret_key", "dlf.session_token",
                "dlf.catalog.accessKeyId", "dlf.catalog.accessKeySecret", "dlf.catalog.securityToken")) {
            Assertions.assertTrue(surface.sensitiveKeys().contains(key), key);
        }
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().isEmpty());
    }
}
