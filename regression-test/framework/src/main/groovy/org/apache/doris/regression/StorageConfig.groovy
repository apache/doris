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

package org.apache.doris.regression

import groovy.transform.CompileStatic

/** Resolves the generic regression fixture from the selected storage provider. */
@CompileStatic
final class StorageConfig {
    private static final Map<String, String> SOURCES = [
        oss: "aliyun", cos: "tencent", obs: "huawei", aws: "aws", gcs: "gcp", azure: "azure"
    ]
    private static final Map<String, String> PROVIDERS = [
        oss: "OSS", cos: "COS", obs: "OBS", aws: "S3", gcs: "GCP", azure: "Azure"
    ]

    // Use virtual-hosted requests for these fixtures. Older COS buckets may also accept path style.
    static boolean requiresVirtualHostedStyle(String provider) {
        String name = provider.trim()
        return name.equalsIgnoreCase("OSS") || name.equalsIgnoreCase("OBS") || name.equalsIgnoreCase("COS")
    }

    static String endpointUrl(String endpoint, String defaultScheme = "https") {
        String url = endpoint.replaceFirst('/+$', '')
        return url.contains("://") ? url : "${defaultScheme}://${url}".toString()
    }

    static String endpointAuthority(String endpoint) {
        URI url = URI.create(endpointUrl(endpoint))
        if (!url.rawAuthority || url.rawUserInfo != null || url.rawPath || url.rawQuery != null || url.rawFragment != null) {
            throw new IllegalArgumentException("Storage endpoint must be a host with optional scheme and port")
        }
        return url.rawAuthority
    }

    // OSS can infer a regional endpoint only from an unqualified Aliyun host.
    // For a port or custom host, pass the configured endpoint instead of falling back to the internal network.
    static String ossTvfEndpointKey(String authority) {
        return authority ==~ /(?:s3\.)?oss-[a-z0-9-]+\.aliyuncs\.com/ ? "" : "s3.endpoint"
    }

    // Without an endpoint FE builds this exact address from the region, even for China regions.
    static String awsTvfEndpointKey(String endpoint, String region) {
        return endpointUrl(endpoint) == "https://s3.${region}.amazonaws.com".toString() ? "" : "s3.endpoint"
    }

    // The COS SDK expects a DNS suffix after removing the scheme. Keep non-default ports explicit.
    static void normalizeCosEndpoint(Properties properties) {
        String endpoint = configured(properties, "cosEndpoint")
        if (endpoint != null) {
            String value = endpoint.replaceFirst('/+$', '')
            if (value.startsWith("http://")) {
                value = value.replaceFirst(':80$', '')
            } else {
                value = value.replaceFirst(':443$', '')
            }
            properties.setProperty("cosEndpoint", value)
        }
    }

    // Migrate the legacy generic profile once so every consumer sees the same Blob URL.
    static void normalizeAzureEndpoint(Properties properties) {
        if (!"azure".equalsIgnoreCase(configured(properties, "s3Provider"))) {
            return
        }
        String endpoint = configured(properties, "s3Endpoint")
        if (endpoint == "azure-endpoint") {
            String account = configured(properties, "ak")
            if (account == null) {
                throw new IllegalArgumentException("Missing regression config: ak")
            }
            endpoint = "${account}.blob.core.windows.net"
        }
        if (endpoint != null) {
            properties.setProperty("s3Endpoint", endpointUrl(endpoint))
        }
    }

    static String fixtureUrl(String provider, String bucket, String endpoint, String defaultScheme,
                             boolean pathStyle = false) {
        String url = endpointUrl(endpoint, defaultScheme)
        if (pathStyle || provider.equalsIgnoreCase("azure")) {
            return "${url}/${bucket}"
        }
        int host = url.indexOf("://") + 3
        return "${url.substring(0, host)}${bucket}.${url.substring(host)}"
    }

    static String selectFixtureProvider(Properties properties) {
        String provider = configured(properties, "fixtureStorageProvider")
        if (provider == null) {
            return null
        }
        String source = SOURCES[provider]
        if (source == null) {
            throw new IllegalArgumentException("Invalid fixtureStorageProvider '${provider}'; expected ${SOURCES.keySet()}")
        }

        List<String> keys = provider == "azure"
                ? ["azureContainer", "azureBlobEndpoint", "azureRegion", "azureAccountName", "azureAccountKey"]
                : ["Bucket", "Endpoint", "Region", "AccessKey", "SecretKey"].collect { String suffix -> provider + suffix }
        String previousAk = configured(properties, "ak")
        String previousSk = configured(properties, "sk")
        List<String> fixtureKeys = ["s3BucketName", "s3Endpoint", "s3Region", "ak", "sk"]
        keys.eachWithIndex { String key, int index ->
            String value = configured(properties, key)
            if (value == null) {
                throw new IllegalArgumentException("Missing regression config: ${key}")
            }
            properties.setProperty(fixtureKeys[index], value)
        }
        // A session token belongs to the key pair that was supplied with it.
        if ((previousAk != null && previousAk != configured(properties, "ak"))
                || (previousSk != null && previousSk != configured(properties, "sk"))) {
            properties.remove("s3SessionToken")
        }
        properties.setProperty("s3Provider", PROVIDERS[provider])
        return source
    }

    private static String configured(Properties properties, String key) {
        String value = properties.get(key)?.toString()
        return value?.trim() ? value : null
    }
}
