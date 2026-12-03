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

package org.apache.doris.filesystem.spi;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Modifier;
import java.util.Map;
import java.util.Optional;

class LegacyS3UriCompatibilityTest {
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "s3://bucket/key|false|false|bucket|key|<none>|<none>",
            "https://bucket.s3.us-east-1.amazonaws.com/key|false|false|bucket|key|s3.us-east-1.amazonaws.com|us-east-1",
            "https://s3.us-east-1.amazonaws.com/bucket/key|true|false|bucket|key|s3.us-east-1.amazonaws.com|us-east-1"})
    void retainsLegacyLocations(String location, boolean pathStyle, boolean forceStandard,
            String bucket, String key, String endpoint, String region) {
        LegacyS3Uri parsed = LegacyS3Uri.create(location, pathStyle, forceStandard);
        Assertions.assertEquals(bucket, parsed.getBucket());
        Assertions.assertEquals(key, parsed.getKey());
        Assertions.assertEquals(endpoint.equals("<none>") ? Optional.empty() : Optional.of(endpoint),
                parsed.getEndpoint());
        Assertions.assertEquals(region.equals("<none>") ? Optional.empty() : Optional.of(region), parsed.getRegion());
    }

    @Test
    void retainsRawAliasesAndQuietFailure() {
        Map<String, String> properties = Map.of("URI", "https://bucket.glue.us-east-1.amazonaws.com/key");
        Assertions.assertEquals("glue.us-east-1.amazonaws.com",
                LegacyS3Uri.constructEndpointFromUri(properties, "false", "false"));
        Assertions.assertEquals("glue.us-east-1.amazonaws.com",
                LegacyS3Uri.deriveEndpointQuietly(properties, "false", "false"));
        Map<String, String> invalid = Map.of("uri", "https://s3.us-east-1.amazonaws.com/bucket");
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> LegacyS3Uri.constructEndpointFromUri(invalid, "true", "false"));
        Assertions.assertNull(LegacyS3Uri.deriveEndpointQuietly(invalid, "true", "false"));
    }

    @Test
    void retainsLegacyErrorMessages() {
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> LegacyS3Uri.create("", false, false));
        Assertions.assertEquals("s3 location can not be null", error.getMessage());
    }

    @Test
    void retainsThePublicSpiLinkage() throws Exception {
        // Existing extensions link this SPI name; moving parsing down a layer must retain its descriptors.
        Assertions.assertTrue(Modifier.isFinal(LegacyS3Uri.class.getModifiers()));
        Assertions.assertEquals("uri", LegacyS3Uri.class.getField("URI_KEY").get(null));
        Assertions.assertEquals(LegacyS3Uri.class,
                LegacyS3Uri.class.getDeclaredMethod("create", String.class,
                        boolean.class, boolean.class).getReturnType());
        for (String name : new String[] {"constructEndpointFromUri", "deriveEndpointQuietly"}) {
            Assertions.assertEquals(String.class,
                    LegacyS3Uri.class.getDeclaredMethod(name, Map.class, String.class, String.class).getReturnType());
        }
        Assertions.assertEquals(String.class, LegacyS3Uri.class.getDeclaredMethod("getBucket").getReturnType());
        Assertions.assertEquals(String.class, LegacyS3Uri.class.getDeclaredMethod("getKey").getReturnType());
        Assertions.assertEquals(Optional.class, LegacyS3Uri.class.getDeclaredMethod("getEndpoint").getReturnType());
        Assertions.assertEquals(Optional.class, LegacyS3Uri.class.getDeclaredMethod("getRegion").getReturnType());
    }
}
