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

import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.connector.spi.ConnectorSecuritySurface.SensitiveKeyPrefix;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Pins the Trino connector's secrets: its {@code trino.*} properties go to the Trino connector unread, so the
 * credential-like ones are declared as a namespace rather than by name.
 */
public class TrinoConnectorProviderSecuritySurfaceTest {

    @Test
    public void declaresTheCredentialLikeTrinoProperties() {
        ConnectorSecuritySurface surface = new TrinoConnectorProvider().securitySurface();
        Assertions.assertEquals(-1, surface.ssrfEndpointDefaultPort("trino.s3.endpoint"));
        Assertions.assertTrue(surface.sensitiveKeys().isEmpty());
        Assertions.assertEquals(1, surface.sensitiveKeyPrefixes().size());
        SensitiveKeyPrefix trino = surface.sensitiveKeyPrefixes().get(0);
        Assertions.assertTrue(trino.covers("trino.connection-password"));
        Assertions.assertTrue(trino.covers("trino.hive.s3.aws-secret-key"));
        Assertions.assertTrue(trino.covers("trino.bigquery.credentials-key"));
        Assertions.assertFalse(trino.covers("trino.connector.name"));
        Assertions.assertFalse(trino.covers("trino.connection-url"));
        Assertions.assertFalse(trino.covers("trino.connection-user"));
    }

    @Test
    public void dynamicSurfaceSnapshotsProxyRoutingWithoutChangingTheRawProperties() {
        Map<String, String> properties = new HashMap<>(Map.of("trino.hive.s3.proxy.host", "proxy.example.com",
                "trino.hive.s3.proxy.port", "9443", "trino.hive.s3.proxy.username", "https://opaque.example.com"));
        Map<String, String> original = new HashMap<>(properties);
        ConnectorSecuritySurface surface = new TrinoConnectorProvider().securitySurface(properties);
        Assertions.assertEquals(original, properties);
        properties.put("trino.hive.s3.proxy.host", "changed.example.com");
        Assertions.assertEquals(List.of("proxy.example.com:9443"),
                surface.ssrfEndpointValues("trino.hive.s3.proxy.host", properties.get("trino.hive.s3.proxy.host")));
        Assertions.assertTrue(surface.sensitiveKeyPrefixes().get(0).covers("trino.hive.s3.proxy.password"));
        Assertions.assertFalse(surface.ssrfEndpointKeys(properties).contains("trino.hive.s3.proxy.username"));
    }
}
