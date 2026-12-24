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

package org.apache.doris.fs;

import org.apache.doris.datasource.credentials.CredentialUtils;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.datasource.storage.StorageTypeId;
import org.apache.doris.filesystem.oss.OssFileSystemProperties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

public class OssCredentialsRoutingTest {

    @Test
    public void testExplicitFsOssSupportWithCustomEndpointBindsOnlyOss() {
        Map<String, String> props = new HashMap<>();
        props.put("fs.oss.support", "true");
        props.put("s3.endpoint", "https://oss-gateway.example.com");
        props.put("s3.region", "cn-beijing");
        props.put("uri", "s3://customer-import-demo/incoming/orders.csv");
        Map<String, String> originalProps = new HashMap<>(props);

        StorageAdapter primary = StorageAdapter.of(props);
        Assertions.assertInstanceOf(OssFileSystemProperties.class, primary.getSpiProperties());

        List<StorageAdapter> objectBindings = StorageAdapter.ofAll(props).stream()
                .filter(adapter -> !"HDFS".equals(adapter.getStorageName()))
                .collect(Collectors.toList());
        Assertions.assertEquals(1, objectBindings.size(), objectBindings.toString());
        Assertions.assertEquals("OSS", objectBindings.get(0).getSpiProperties().providerName());

        Map<String, String> backend = primary.getBackendConfigProperties();
        Assertions.assertEquals("https://oss-gateway.example.com", backend.get("AWS_ENDPOINT"));
        Assertions.assertEquals("cn-beijing", backend.get("AWS_REGION"));
        assertBackendUsesOwnOssChain(primary);
        Assertions.assertEquals(originalProps, props);
    }

    @Test
    public void testStandardOssEndpointOmitsAnonymousForBackendAndPreservesOriginalProps() {
        Map<String, String> props = new HashMap<>();
        props.put("s3.endpoint", "oss-cn-beijing.aliyuncs.com");
        props.put("uri", "s3://customer-import-demo/incoming/orders.csv");
        Map<String, String> originalProps = new HashMap<>(props);

        StorageAdapter primary = StorageAdapter.of(props);
        Assertions.assertInstanceOf(OssFileSystemProperties.class, primary.getSpiProperties());
        assertBackendUsesOwnOssChain(primary);
        OssFileSystemProperties ossProps = (OssFileSystemProperties) primary.getSpiProperties();
        Assertions.assertEquals("", ossProps.getAccessKey());
        Assertions.assertEquals("", ossProps.getSecretKey());
        Assertions.assertEquals(originalProps, props);
    }

    @Test
    public void testExplicitCredentialsAreForwardedToBackendWithOssProvider() {
        Map<String, String> props = new HashMap<>();
        props.put("s3.endpoint", "oss-cn-beijing.aliyuncs.com");
        props.put("s3.access_key", "explicitAk");
        props.put("s3.secret_key", "explicitSk");

        Map<String, String> backend = StorageAdapter.of(props).getBackendConfigProperties();
        Assertions.assertEquals("OSS", backend.get("provider"));
        Assertions.assertEquals("explicitAk", backend.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("explicitSk", backend.get("AWS_SECRET_KEY"));
        Assertions.assertFalse(backend.containsKey("AWS_TOKEN"));
        Assertions.assertFalse(backend.containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));

        props.put("s3.session_token", "explicitToken");
        backend = StorageAdapter.of(props).getBackendConfigProperties();
        Assertions.assertEquals("OSS", backend.get("provider"));
        Assertions.assertEquals("explicitToken", backend.get("AWS_TOKEN"));
        Assertions.assertEquals("explicitAk", backend.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("explicitSk", backend.get("AWS_SECRET_KEY"));
        Assertions.assertFalse(backend.containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
    }

    @Test
    public void testExplicitAnonymousIsPreservedForBackendAndStaticKeysStillWin() {
        Map<String, String> props = new HashMap<>();
        props.put("s3.endpoint", "oss-cn-beijing.aliyuncs.com");
        props.put("s3.credentials_provider_type", "ANONYMOUS");

        Map<String, String> backend = StorageAdapter.of(props).getBackendConfigProperties();
        Assertions.assertEquals("OSS", backend.get("provider"));
        Assertions.assertEquals("ANONYMOUS", backend.get("AWS_CREDENTIALS_PROVIDER_TYPE"));
        Assertions.assertEquals("", backend.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("", backend.get("AWS_SECRET_KEY"));

        props.put("s3.access_key", "explicitAk");
        props.put("s3.secret_key", "explicitSk");
        backend = StorageAdapter.of(props).getBackendConfigProperties();
        Assertions.assertEquals("OSS", backend.get("provider"));
        Assertions.assertEquals("explicitAk", backend.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("explicitSk", backend.get("AWS_SECRET_KEY"));
        Assertions.assertFalse(backend.containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
    }

    @Test
    public void testMixedOssAndS3CatalogDropsSupersededOssProvider() {
        Map<String, String> props = new HashMap<>();
        props.put("fs.oss.support", "true");
        props.put("oss.endpoint", "https://oss-cn-beijing.aliyuncs.com");
        props.put("fs.s3.support", "true");
        props.put("s3.endpoint", "https://s3.us-east-1.amazonaws.com");
        props.put("s3.region", "us-east-1");
        props.put("s3.credentials_provider_type", "ENV");

        Map<StorageTypeId, StorageAdapter> byType = StorageAdapter.ofAll(props).stream()
                .collect(Collectors.toMap(StorageAdapter::getType, Function.identity(),
                        (a, b) -> {
                            throw new IllegalStateException("Duplicate storage type: " + a.getType());
                        }, LinkedHashMap::new));
        Map<String, String> merged = CredentialUtils.getBackendPropertiesFromStorageMap(byType);

        Assertions.assertEquals("https://s3.us-east-1.amazonaws.com", merged.get("AWS_ENDPOINT"));
        Assertions.assertEquals("us-east-1", merged.get("AWS_REGION"));
        Assertions.assertEquals("ENV", merged.get("AWS_CREDENTIALS_PROVIDER_TYPE"));
        Assertions.assertFalse(merged.containsKey("provider"), merged.toString());
    }

    private static void assertBackendUsesOwnOssChain(StorageAdapter adapter) {
        Map<String, String> backend = adapter.getBackendConfigProperties();
        Assertions.assertEquals("OSS", backend.get("provider"));
        Assertions.assertEquals("", backend.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("", backend.get("AWS_SECRET_KEY"));
        Assertions.assertFalse(backend.containsKey("AWS_TOKEN"));
        Assertions.assertFalse(backend.containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
    }
}
