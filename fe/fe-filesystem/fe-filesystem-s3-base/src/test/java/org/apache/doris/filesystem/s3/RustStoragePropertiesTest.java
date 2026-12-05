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

import org.apache.doris.filesystem.properties.RustStorageProperties;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.filesystem.spi.StoragePropertyLayers;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class RustStoragePropertiesTest {
    @Test
    public void testS3AndS3aAliases() {
        for (String scheme : Arrays.asList("s3", "s3a")) {
            Map<String, String> normalized = normalize(
                    scheme + "://bucket/t", s3Properties());
            Assertions.assertEquals("access", normalized.get("s3.access-key"));
            Assertions.assertEquals("secret", normalized.get("s3.secret-key"));
            Assertions.assertEquals("token", normalized.get("s3.session.token"));
            Assertions.assertEquals("https://endpoint", normalized.get("s3.endpoint"));
            Assertions.assertEquals("region", normalized.get("s3.region"));
            Assertions.assertEquals("true", normalized.get("s3.path-style-access"));
            Assertions.assertFalse(normalized.containsKey("s3.anonymous"));
            Assertions.assertFalse(normalized.containsKey("s3.assumed.role.arn"));
        }
        Map<String, String> storage = new HashMap<>();
        storage.put("fs.s3a.endpoint", "https://hadoop-endpoint");
        storage.put("fs.s3a.access.key", "hadoop-access");
        storage.put("fs.s3a.secret.key", "hadoop-secret");
        storage.put("fs.s3a.endpoint.region", "hadoop-region");
        Map<String, String> normalized = normalize("s3a://bucket/t", storage);
        Assertions.assertEquals("hadoop-access", normalized.get("s3.access-key"));
        Assertions.assertEquals("hadoop-secret", normalized.get("s3.secret-key"));
        Assertions.assertEquals("hadoop-region", normalized.get("s3.region"));
    }

    @Test
    public void testAnonymousAndAssumeRoleAliases() {
        Map<String, String> storage = s3Properties();
        storage.put("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        storage.put("AWS_ROLE_ARN", "arn:aws:iam::123:role/reader");
        storage.put("AWS_EXTERNAL_ID", "external-123");
        Map<String, String> normalized = normalize("s3://bucket/t", storage);
        Assertions.assertEquals("true", normalized.get("s3.anonymous"));
        Assertions.assertEquals("arn:aws:iam::123:role/reader", normalized.get("s3.assumed.role.arn"));
        Assertions.assertEquals("external-123", normalized.get("s3.assumed.role.externalId"));
    }

    @Test
    public void testNativeS3OptionsWinAndEmptyAliasesAreIgnored() {
        Map<String, String> storage = s3Properties();
        storage.put("s3.access-key", "native-access");
        storage.remove("use_path_style");
        storage.put("s3.path-style-access", "false");
        storage.put("AWS_TOKEN", "");
        Map<String, String> normalized = normalize("s3://bucket/t", storage);
        Assertions.assertEquals("native-access", normalized.get("s3.access-key"));
        Assertions.assertEquals("false", normalized.get("s3.path-style-access"));
        Assertions.assertFalse(normalized.containsKey("s3.session.token"));
    }

    @Test
    public void tableAndVendedAliasesOverrideCatalogWithoutForwardingTableBehavior() {
        Map<String, String> catalog = s3Properties();
        Map<String, String> original = new HashMap<>(catalog);
        List<StorageProperties> schemas = Collections.singletonList(S3FileSystemProperties.of(catalog));
        Map<String, String> table = new HashMap<>();
        table.put("s3.access-key", "table-ak");
        table.put("s3.secret-key", "table-sk");
        table.put("s3.session.token", "table-token");
        table.put("bucket", "4");
        table.put("write-buffer-size", "128 mb");
        table.put("fs.s3a.connection.maximum", "77");
        Map<String, String> effective = StoragePropertyLayers.overlay(catalog, table, schemas);
        Map<String, String> options = normalize("s3://bucket/t", effective);
        Assertions.assertEquals("table-ak", options.get("s3.access-key"));
        Assertions.assertEquals("table-sk", options.get("s3.secret-key"));
        Assertions.assertEquals("table-token", options.get("s3.session.token"));
        Assertions.assertFalse(effective.containsKey("bucket"));
        Assertions.assertFalse(effective.containsKey("write-buffer-size"));
        Assertions.assertEquals("77", options.get("fs.s3a.connection.maximum"));

        Map<String, String> credentials = new HashMap<>();
        credentials.put("AWS_ACCESS_KEY", "vended-ak");
        credentials.put("AWS_SECRET_KEY", "vended-sk");
        credentials.put("AWS_TOKEN", "vended-token");
        effective = StoragePropertyLayers.overlay(effective, credentials, schemas);
        options = normalize("s3a://bucket/t", effective);
        Assertions.assertEquals("vended-ak", options.get("s3.access-key"));
        Assertions.assertEquals("vended-sk", options.get("s3.secret-key"));
        Assertions.assertEquals("vended-token", options.get("s3.session.token"));
        Assertions.assertEquals("https://endpoint", options.get("s3.endpoint"));
        Assertions.assertEquals(original, catalog);
        Assertions.assertEquals("table-ak", table.get("s3.access-key"));
    }

    @Test
    public void unrelatedSchemesRetainTypedOptionsWithoutS3RuntimeAliases() {
        for (String location : Arrays.asList("hdfs://namenode/t", "file:/tmp/t", "cosn://bucket/t",
                "obs://bucket/t", "gs://bucket/t", "abfs://bucket/t")) {
            Map<String, String> options = normalize(location, s3Properties());
            Assertions.assertEquals("access", options.get("AWS_ACCESS_KEY"));
            Assertions.assertEquals("access", options.get("fs.s3a.access.key"));
            Assertions.assertFalse(options.containsKey("s3.access-key"));
        }
    }

    private static Map<String, String> normalize(String location, Map<String, String> properties) {
        return RustStorageProperties.toPaimonOptions(location,
                Collections.singletonList(S3FileSystemProperties.of(properties)));
    }

    private static Map<String, String> s3Properties() {
        Map<String, String> storage = new HashMap<>();
        storage.put("AWS_ACCESS_KEY", "access");
        storage.put("AWS_SECRET_KEY", "secret");
        storage.put("AWS_TOKEN", "token");
        storage.put("AWS_ENDPOINT", "https://endpoint");
        storage.put("AWS_REGION", "region");
        storage.put("use_path_style", "true");
        return storage;
    }
}
