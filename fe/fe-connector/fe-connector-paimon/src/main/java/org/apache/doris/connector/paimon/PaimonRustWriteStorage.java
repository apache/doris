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

package org.apache.doris.connector.paimon;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.paimon.table.FileStoreTable;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Filesystems and credentials that the Rust writer can use without Hadoop or token refresh. */
final class PaimonRustWriteStorage {
    private static final String OSS_HDFS_ENDPOINT_SUFFIX = ".oss-dls.aliyuncs.com";

    private PaimonRustWriteStorage() {
    }

    static Optional<String> unsupportedReason(FileStoreTable table, Map<String, String> storageOptions) {
        String scheme = table.location().toUri().getScheme();
        if (scheme == null || scheme.equals("file")) {
            return Optional.empty();
        }
        // Keep HDFS on JNI. The native SDK cannot honor the Hadoop user, including JNI's default user.
        boolean oss = scheme.equals("oss");
        if (!scheme.equals("s3") && !oss && !scheme.equals("s3a")) {
            return Optional.of("unsupported_filesystem");
        }
        Map<String, String> normalized = PaimonTableDescriptor.normalizeStorage(
                table.location().toString(), storageOptions);
        // Both OSS providers install JindoOssFileSystem. Only OSS-HDFS uses the DLS namespace.
        if (oss && (Boolean.parseBoolean(normalized.get("fs.oss-hdfs.support"))
                || Boolean.parseBoolean(normalized.get("oss.hdfs.enabled"))
                || Strings.CI.contains(normalized.get("fs.oss.endpoint"), OSS_HDFS_ENDPOINT_SUFFIX)
                || Strings.CI.contains(table.location().toUri().getAuthority(), OSS_HDFS_ENDPOINT_SUFFIX))) {
            return Optional.of("oss_hdfs");
        }
        if (!oss) {
            if (!compatibleS3Endpoint(normalized)) {
                return Optional.of("s3_endpoint");
            }
            String bucket = table.location().toUri().getAuthority();
            // The SDK collapses all three prefixes into a single flat S3 configuration.
            // Check each spelling before a different alias can hide a conflicting setting.
            for (String prefix : List.of("fs.s3a.", "s3a.", "s3.")) {
                String bucketPrefix = prefix + "bucket." + bucket + ".";
                if (normalized.keySet().stream().anyMatch(key -> key.startsWith(bucketPrefix))) {
                    return Optional.of("s3_bucket_override");
                }
                String credentials = normalized.get(prefix + "aws.credentials.provider");
                if (Boolean.parseBoolean(normalized.get(prefix + "anonymous"))
                        || normalized.containsKey(prefix + "assumed.role.arn")
                        || normalized.containsKey(prefix + "session.token")
                        || normalized.containsKey(prefix + "session-token")
                        || (StringUtils.isNotBlank(credentials)
                                && !"org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider".equals(credentials))) {
                    return Optional.of("temporary_credentials");
                }
            }
        }
        String provider = normalized.get("AWS_CREDENTIALS_PROVIDER_TYPE");
        // Only static credentials can be transferred without a refresh or provider chain.
        if (normalized.containsKey("AWS_ROLE_ARN")
                || (StringUtils.isNotBlank(provider) && !"DEFAULT".equalsIgnoreCase(provider))
                || normalized.containsKey("AWS_TOKEN") || normalized.containsKey("fs.oss.sessionToken")
                || normalized.containsKey("fs.oss.securityToken") || normalized.containsKey("fs.oss.roleArn")) {
            return Optional.of("temporary_credentials");
        }
        if (oss) {
            return StringUtils.isNotBlank(normalized.get("fs.oss.accessKeyId"))
                    && StringUtils.isNotBlank(normalized.get("fs.oss.accessKeySecret"))
                    && StringUtils.isNotBlank(normalized.get("fs.oss.endpoint"))
                    ? Optional.empty() : Optional.of("oss_credentials_or_endpoint");
        }
        boolean staticKeys = StringUtils.isNotBlank(normalized.get("s3.access-key"))
                && StringUtils.isNotBlank(normalized.get("s3.secret-key"))
                && StringUtils.isNotBlank(normalized.get("s3.region"));
        return staticKeys ? Optional.empty() : Optional.of("s3_credentials_or_region");
    }

    private static boolean compatibleS3Endpoint(Map<String, String> options) {
        // Hadoop can retain an explicit endpoint while the SDK picks a generated regional alias.
        String endpoint = null;
        boolean ssl = true;
        for (String prefix : List.of("fs.s3a.", "s3a.", "s3.")) {
            String value = options.get(prefix + "endpoint");
            if (StringUtils.isNotBlank(value)) {
                if (endpoint != null && !endpoint.equals(value)) {
                    return false;
                }
                endpoint = value;
            }
            // Hadoop Configuration.getBoolean trims values from XML and explicit properties.
            ssl &= !"false".equalsIgnoreCase(StringUtils.trim(options.get(prefix + "connection.ssl.enabled")));
        }
        // OpenDAL assumes HTTPS for bare hosts even when S3A has disabled SSL.
        return ssl || (endpoint != null && (endpoint.startsWith("http://") || endpoint.startsWith("https://")));
    }
}
