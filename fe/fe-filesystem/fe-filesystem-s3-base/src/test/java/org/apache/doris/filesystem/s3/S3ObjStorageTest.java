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

package org.apache.doris.filesystem.s3;

import org.apache.doris.filesystem.spi.ObjectStorageEndpoint;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.HashMap;
import java.util.Map;

/** Unit tests for {@link S3ObjStorage} constructor behavior. */
class S3ObjStorageTest {

    // ------------------------------------------------------------------
    // Constructor
    // ------------------------------------------------------------------

    @Test
    void constructor_rejectsEndpointOnlyConfigurationWithoutDerivableRegion() {
        // Align fe-core (ledger 2.4-4): a non-standard endpoint with no region no longer falls
        // back to us-east-1 — property binding throws, same as fe-core.
        Map<String, String> props = new HashMap<>();
        props.put("AWS_ENDPOINT", "https://minio.local");
        props.put("AWS_ACCESS_KEY", "ak");
        props.put("AWS_SECRET_KEY", "sk");

        IllegalArgumentException exception = Assertions.assertThrows(
                IllegalArgumentException.class, () -> new S3ObjStorage(props));
        Assertions.assertTrue(exception.getMessage().startsWith("Region is not set"));
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void getClient_usesConfiguredSchemeForBareEndpoint() throws Exception {
        String previous = System.setProperty(ObjectStorageEndpoint.DEFAULT_SCHEME_PROPERTY, "http");
        try (S3ObjStorage storage = new S3ObjStorage(Map.of(
                "AWS_ENDPOINT", "minio.local", "AWS_REGION", "us-east-1",
                "AWS_ACCESS_KEY", "ak", "AWS_SECRET_KEY", "sk"))) {
            Assertions.assertEquals("http://minio.local",
                    storage.getClient().serviceClientConfiguration().endpointOverride().orElseThrow().toString());
        } finally {
            if (previous == null) {
                System.clearProperty(ObjectStorageEndpoint.DEFAULT_SCHEME_PROPERTY);
            } else {
                System.setProperty(ObjectStorageEndpoint.DEFAULT_SCHEME_PROPERTY, previous);
            }
        }
    }

    @Test
    void getClient_usesExplicitRegionFromProperties() throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put("AWS_ENDPOINT", "https://minio.local");
        props.put("AWS_REGION", "us-west-2");
        props.put("AWS_ACCESS_KEY", "ak");
        props.put("AWS_SECRET_KEY", "sk");

        S3ObjStorage storage = new S3ObjStorage(props);
        S3Client client = storage.getClient();
        try {
            Assertions.assertEquals(Region.US_WEST_2, client.serviceClientConfiguration().region());
        } finally {
            storage.close();
        }
    }

    // ------------------------------------------------------------------
    // close()
    // ------------------------------------------------------------------

    @Test
    void close_doesNotThrowWhenClientNotBuilt() throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put("AWS_ENDPOINT", "https://ep");
        props.put("AWS_REGION", "us-east-1");

        S3ObjStorage storage = new S3ObjStorage(props);
        storage.close();
    }
}
