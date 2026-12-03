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

package org.apache.doris.filesystem.properties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

class GcsEndpointPropertiesTest {
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"provider|GCP", "PROVIDER|gcs", "gs.endpoint|https://storage.example.com",
            "GS.ENDPOINT|https://storage.googleapis.com", "uri|gs://bucket/warehouse", "warehouse|GS://bucket/path",
            "gs.credential_provider_type|''", "GS.IMPERSONATION_SERVICE_ACCOUNT|''",
            "s3.endpoint|https://bucket.storage.googleapis.com", "AWS_ENDPOINT|storage.googleapis.com",
            "ENDPOINT|https://storage.eu.rep.googleapis.com"})
    void bindingSignalsSelectGcsWithoutCreatingCredentials(String key, String value) {
        Assertions.assertTrue(GcsEndpointProperties.guessIsGcs(Map.of(key, value)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"storage.googleapis.com", "https://storage.googleapis.com:443/path",
            "https://bucket.storage.googleapis.com", "https://us-storage.googleapis.com",
            "https://storage.eu.rep.googleapis.com"})
    void recognizesSupportedGoogleStorageHosts(String endpoint) {
        Assertions.assertTrue(GcsEndpointProperties.isGcsEndpoint(endpoint));
    }

    @ParameterizedTest
    @ValueSource(strings = {"https://storage.googleapis.com.example.com", "https://notstorage.googleapis.com",
            "https://example.com/storage.googleapis.com", "not a URI", "https://"})
    void unrelatedOrMalformedHostsDoNotSelectGcs(String endpoint) {
        Assertions.assertFalse(GcsEndpointProperties.isGcsEndpoint(endpoint));
        Assertions.assertFalse(GcsEndpointProperties.guessIsGcs(Map.of("s3.endpoint", endpoint)));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"provider|s3", "fs.s3.support|true", "fs.s3.support|TRUE"})
    void explicitS3RequestsRemainIndependentOfGcsGuessing(String key, String value) {
        Map<String, String> properties = Map.of(key, value, "gs.endpoint", "https://storage.googleapis.com");
        Assertions.assertTrue(GcsEndpointProperties.hasExplicitS3Request(properties));
        Assertions.assertTrue(GcsEndpointProperties.guessIsGcs(properties));
    }

    @Test
    void serviceBasesExcludeBucketPrefixesWithoutNarrowingRequestHosts() {
        Assertions.assertTrue(GcsEndpointProperties.isServiceBaseHost("storage.googleapis.com"));
        Assertions.assertTrue(GcsEndpointProperties.isServiceBaseHost("storage.eu.rep.googleapis.com"));
        Assertions.assertFalse(GcsEndpointProperties.isServiceBaseHost("bucket.storage.googleapis.com"));
        Assertions.assertTrue(GcsEndpointProperties.isGcsHost("bucket.storage.googleapis.com"));
    }
}
