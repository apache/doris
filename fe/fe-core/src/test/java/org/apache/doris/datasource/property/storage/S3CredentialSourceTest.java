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

package org.apache.doris.datasource.property.storage;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;

import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class S3CredentialSourceTest {
    @Test
    void explicitS3KeysDoNotInheritGlueToken() {
        Map<String, String> raw = glueCredentials();
        raw.put("s3.access_key", "storage-ak");
        raw.put("s3.secret_key", "storage-sk");
        S3Properties properties = (S3Properties) StorageProperties.createPrimary(raw);
        Assertions.assertEquals("storage-ak", properties.getAccessKey());
        Assertions.assertEquals("storage-sk", properties.getSecretKey());
        Assertions.assertEquals("", properties.getSessionToken());
        Assertions.assertFalse(properties.getBackendConfigProperties().containsKey("AWS_TOKEN"));
        Assertions.assertNull(properties.getHadoopStorageConfig().get("fs.s3a.session.token"));
        Assertions.assertFalse(properties.getMatchedProperties().containsKey("aws.glue.session-token"));
        Assertions.assertEquals("glue-token", properties.getOrigProps().get("aws.glue.session-token"));
        Assertions.assertEquals(raw, properties.getOrigProps());
    }

    @Test
    void hadoopUsesTheSelectedTokenUnlessTheProviderIsExplicit() throws Exception {
        Map<String, String> raw = glueCredentials();
        String key = "fs.s3a.aws.credentials.provider";
        Configuration conf = StorageProperties.createPrimary(raw).getHadoopStorageConfig();
        // Resolve through the actual S3A provider. A token in the configuration alone is insufficient.
        AwsCredentialsProvider provider = (AwsCredentialsProvider) Class.forName(conf.get(key))
                .getConstructor(URI.class, Configuration.class).newInstance(URI.create("s3a://fixture-bucket"), conf);
        AwsSessionCredentials credentials = Assertions.assertInstanceOf(
                AwsSessionCredentials.class, provider.resolveCredentials());
        Assertions.assertEquals("glue-ak", credentials.accessKeyId());
        Assertions.assertEquals("glue-token", credentials.sessionToken());
        raw.put(key, "example.CustomProvider");
        Assertions.assertEquals("example.CustomProvider",
                StorageProperties.createPrimary(raw).getHadoopStorageConfig().get(key));
    }

    @Test
    void explicitS3AliasesSelectTheirOwnCompleteCredentials() {
        for (List<String> names : ImmutableList.of(
                ImmutableList.of("s3.access_key", "s3.secret_key", "s3.session_token"),
                ImmutableList.of("s3.access-key-id", "s3.secret-access-key", "s3.session-token"),
                ImmutableList.of("AWS_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_TOKEN"),
                ImmutableList.of("access_key", "secret_key", "session_token"),
                ImmutableList.of("ACCESS_KEY", "SECRET_KEY", "s3.session-token"))) {
            Map<String, String> raw = glueCredentials();
            raw.put(names.get(0), "storage-ak");
            raw.put(names.get(1), "storage-sk");
            raw.put(names.get(2), "storage-token");
            S3Properties properties = S3Properties.of(raw);
            Assertions.assertEquals("storage-ak", properties.getAccessKey(), names.toString());
            Assertions.assertEquals("storage-sk", properties.getSecretKey(), names.toString());
            Assertions.assertEquals("storage-token", properties.getSessionToken(), names.toString());
            Assertions.assertEquals("storage-token", properties.getBackendConfigProperties().get("AWS_TOKEN"));
        }
    }

    @Test
    void partialStorageCredentialsCannotBeCompletedByGlue() {
        for (String name : ImmutableList.of("s3.access_key", "s3.secret_key", "s3.session_token",
                "s3.access-key-id", "s3.secret-access-key", "s3.session-token")) {
            Map<String, String> raw = glueCredentials();
            raw.put(name, "storage-value");
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> S3Properties.of(raw), name);
        }
    }

    @Test
    void glueProviderAliasesPreserveTheCompleteFallback() {
        Map<String, String> raw = new HashMap<>(ImmutableMap.of(
                "s3.endpoint", "https://s3.us-west-2.amazonaws.com", "s3.region", "us-west-2",
                "client.credentials-provider.glue.access_key", "glue-ak",
                "client.credentials-provider.glue.secret_key", "glue-sk",
                "client.credentials-provider.glue.session_token", "glue-token"));
        S3Properties properties = S3Properties.of(raw);
        Assertions.assertEquals("glue-ak", properties.getAccessKey());
        Assertions.assertEquals("glue-sk", properties.getSecretKey());
        Assertions.assertEquals("glue-token", properties.getSessionToken());
        Assertions.assertEquals("glue-token", properties.getBackendConfigProperties().get("AWS_TOKEN"));
    }

    @Test
    void restCredentialsRemainACompleteFallback() {
        Map<String, String> raw = new HashMap<>(ImmutableMap.of(
                "s3.endpoint", "https://s3.us-west-2.amazonaws.com", "s3.region", "us-west-2",
                "iceberg.rest.access-key-id", "rest-ak", "iceberg.rest.secret-access-key", "rest-sk",
                "iceberg.rest.session-token", "rest-token"));
        S3Properties fallback = S3Properties.of(raw);
        Assertions.assertEquals("rest-ak", fallback.getAccessKey());
        Assertions.assertEquals("rest-token", fallback.getSessionToken());
        raw.put("s3.access_key", "storage-ak");
        raw.put("s3.secret_key", "storage-sk");
        S3Properties explicit = S3Properties.of(raw);
        Assertions.assertEquals("storage-ak", explicit.getAccessKey());
        Assertions.assertEquals("storage-sk", explicit.getSecretKey());
        Assertions.assertEquals("", explicit.getSessionToken());
    }

    private static Map<String, String> glueCredentials() {
        return new HashMap<>(ImmutableMap.of(
                "s3.endpoint", "https://s3.us-west-2.amazonaws.com", "s3.region", "us-west-2",
                "glue.access_key", "glue-ak", "glue.secret_key", "glue-sk",
                "aws.glue.session-token", "glue-token"));
    }
}
