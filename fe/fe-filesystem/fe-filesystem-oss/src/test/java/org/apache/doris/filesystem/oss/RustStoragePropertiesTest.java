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

package org.apache.doris.filesystem.oss;

import org.apache.doris.filesystem.properties.RustStorageProperties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class RustStoragePropertiesTest {
    @Test
    public void testOssUsesItsOwnOptionFamily() {
        Map<String, String> storage = s3Properties();
        Map<String, String> normalized = normalize("oss://bucket/t", storage);
        Assertions.assertEquals("access", normalized.get("fs.oss.accessKeyId"));
        Assertions.assertEquals("secret", normalized.get("fs.oss.accessKeySecret"));
        Assertions.assertEquals("token", normalized.get("fs.oss.securityToken"));
        Assertions.assertEquals("https://oss-cn-hangzhou.aliyuncs.com", normalized.get("fs.oss.endpoint"));
        Assertions.assertFalse(normalized.containsKey("s3.access-key"));
        Assertions.assertFalse(normalized.containsKey("s3.endpoint"));

        storage.remove("AWS_ACCESS_KEY");
        storage.remove("AWS_ENDPOINT");
        storage.put("fs.oss.accessKeyId", "native-access");
        storage.put("fs.oss.endpoint", "https://oss-cn-beijing.aliyuncs.com");
        normalized = normalize("oss://bucket/t", storage);
        Assertions.assertEquals("native-access", normalized.get("fs.oss.accessKeyId"));
        Assertions.assertEquals("https://oss-cn-beijing.aliyuncs.com", normalized.get("fs.oss.endpoint"));
    }

    @Test
    public void testOssAliasesOnS3Tables() {
        Map<String, String> storage = new HashMap<>();
        storage.put("fs.oss.accessKeyId", "oss-access");
        storage.put("fs.oss.accessKeySecret", "oss-secret");
        storage.put("fs.oss.sessionToken", "oss-token");
        storage.put("fs.oss.endpoint", "https://oss-cn-shanghai.aliyuncs.com");
        storage.put("fs.oss.region", "cn-shanghai");
        Map<String, String> normalized = normalize("s3://bucket/t", storage);
        Assertions.assertEquals("oss-access", normalized.get("s3.access-key"));
        Assertions.assertEquals("oss-secret", normalized.get("s3.secret-key"));
        Assertions.assertEquals("oss-token", normalized.get("s3.session.token"));
        Assertions.assertEquals("https://oss-cn-shanghai.aliyuncs.com", normalized.get("s3.endpoint"));
        Assertions.assertEquals("cn-shanghai", normalized.get("s3.region"));
    }

    private static Map<String, String> normalize(String location, Map<String, String> properties) {
        return RustStorageProperties.toPaimonOptions(location,
                Collections.singletonList(OssFileSystemProperties.of(properties)));
    }

    private static Map<String, String> s3Properties() {
        Map<String, String> storage = new HashMap<>();
        storage.put("AWS_ACCESS_KEY", "access");
        storage.put("AWS_SECRET_KEY", "secret");
        storage.put("AWS_TOKEN", "token");
        storage.put("AWS_ENDPOINT", "https://oss-cn-hangzhou.aliyuncs.com");
        storage.put("AWS_REGION", "cn-hangzhou");
        storage.put("use_path_style", "true");
        return storage;
    }
}
