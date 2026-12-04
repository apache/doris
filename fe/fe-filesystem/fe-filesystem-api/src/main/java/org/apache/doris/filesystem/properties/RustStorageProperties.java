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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Runtime-specific Paimon/OpenDAL options derived from already-bound storage models. */
public final class RustStorageProperties {
    private RustStorageProperties() {
    }

    public static Map<String, String> toPaimonOptions(String location, List<StorageProperties> storages) {
        Map<String, String> result = new LinkedHashMap<>();
        for (StorageProperties storage : storages) {
            storage.toHadoopProperties().ifPresent(properties ->
                    result.putAll(properties.toHadoopConfigurationMap()));
            storage.toBackendProperties().ifPresent(properties -> result.putAll(properties.toMap()));
            if (storage instanceof S3CompatibleFileSystemProperties) {
                S3CompatibleFileSystemProperties s3 = (S3CompatibleFileSystemProperties) storage;
                if (location.regionMatches(true, 0, "oss://", 0, 6)) {
                    put(result, "fs.oss.endpoint", s3.getEndpoint());
                    put(result, "fs.oss.region", s3.getRegion());
                    put(result, "fs.oss.accessKeyId", s3.getAccessKey());
                    put(result, "fs.oss.accessKeySecret", s3.getSecretKey());
                    put(result, "fs.oss.securityToken", s3.getSessionToken());
                } else if (location.regionMatches(true, 0, "s3://", 0, 5)
                        || location.regionMatches(true, 0, "s3a://", 0, 6)) {
                    put(result, "s3.endpoint", s3.getEndpoint());
                    put(result, "s3.region", s3.getRegion());
                    put(result, "s3.access-key", s3.getAccessKey());
                    put(result, "s3.secret-key", s3.getSecretKey());
                    put(result, "s3.session.token", s3.getSessionToken());
                    put(result, "s3.path-style-access", s3.getUsePathStyle());
                    put(result, "s3.assumed.role.arn", s3.getRoleArn());
                    put(result, "s3.assumed.role.externalId", s3.getExternalId());
                    if ("ANONYMOUS".equals(result.get("AWS_CREDENTIALS_PROVIDER_TYPE"))) {
                        result.put("s3.anonymous", "true");
                    }
                }
            }
        }
        return result;
    }

    private static void put(Map<String, String> options, String name, String value) {
        if (value != null && !value.isEmpty()) {
            options.put(name, value);
        }
    }
}
