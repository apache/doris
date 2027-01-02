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

package org.apache.doris.datasource.credentials;

import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.datasource.storage.StorageTypeId;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Utility class for Credential operations
 */
public class CredentialUtils {

    /**
     * Supported cloud storage prefixes for filtering vended credentials
     */
    private static final Set<String> CLOUD_STORAGE_PREFIXES = new HashSet<>(Arrays.asList(
            "fs.",           // file system
            "s3.",           // Amazon S3
            "oss.",          // Alibaba OSS
            "cos.",          // Tencent COS
            "obs.",          // Huawei OBS
            "gs.",           // Google Cloud Storage
            "azure.",        // Microsoft Azure
            "client.",       // Iceberg client properties (e.g., client.region)
            "iceberg.rest."  // Iceberg REST catalog properties (e.g., iceberg.rest.access-key-id)
    ));

    private static final String[] GCS_OAUTH_FIELDS = {
            "gs.oauth2.token", "gs.oauth2.token-expires-at", "gcs.oauth2.token", "gcs.oauth2.token-expires-at"
    };

    private static final String[] CANONICAL_GCS_OAUTH_FIELDS = {
            "gs.oauth2.token", "gs.oauth2.token-expires-at"
    };

    public static boolean hasGcsOAuthProperties(Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            return false;
        }
        for (String key : CANONICAL_GCS_OAUTH_FIELDS) {
            if (properties.containsKey(key)) {
                return true;
            }
        }
        String providerType = properties.get("gs.credential_provider_type");
        return providerType != null && "ACCESS_TOKEN".equalsIgnoreCase(providerType.trim());
    }

    public static void validateVendedCredentialPresence(Map<String, String> rawVendedCredentials) {
        // Scoped SDK configs are flattened here, so token syntax belongs to path-aware FileIO validation.
        // Reject only explicit nulls before filtering erases them; SDK scoped credentials cannot contain nulls.
        for (String key : GCS_OAUTH_FIELDS) {
            if (rawVendedCredentials.containsKey(key) && rawVendedCredentials.get(key) == null) {
                throw new IllegalArgumentException("Invalid vended GCS credential: " + key);
            }
        }
    }

    /**
     * Filter cloud storage properties from raw vended credentials
     * Only keeps properties with supported cloud storage prefixes
     *
     * @param rawVendedCredentials Raw vended credentials map
     * @return Filtered cloud storage properties
     */
    public static Map<String, String> filterCloudStorageProperties(Map<String, String> rawVendedCredentials) {
        if (rawVendedCredentials == null || rawVendedCredentials.isEmpty()) {
            return new HashMap<>();
        }

        Map<String, String> filtered = new HashMap<>();
        rawVendedCredentials.entrySet().stream()
                .filter(entry -> entry.getKey() != null && entry.getValue() != null)
                .filter(entry -> CLOUD_STORAGE_PREFIXES.stream().anyMatch(prefix -> entry.getKey().startsWith(prefix)))
                .forEach(entry -> filtered.put(entry.getKey(), entry.getValue()));

        return filtered;
    }

    /**
     * Extract backend properties from StorageAdapter map
     * Reference: CatalogProperty.getBackendStorageProperties()
     *
     * @param storagePropertiesMap Map of storage adapters
     * @return Backend properties with null values filtered out
     */
    public static Map<String, String> getBackendPropertiesFromStorageMap(
            Map<StorageTypeId, StorageAdapter> storagePropertiesMap) {
        Map<String, String> result = new HashMap<>();
        for (StorageAdapter sp : storagePropertiesMap.values()) {
            Map<String, String> backendProps = sp.getBackendConfigProperties();
            // the backend property's value can not be null, because it will be serialized to thrift,
            // which does not support null value.
            backendProps.entrySet().stream().filter(e -> e.getValue() != null)
                    .forEach(e -> result.put(e.getKey(), e.getValue()));
        }
        return result;
    }
}
