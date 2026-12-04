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

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** SDK-free selection projection; raw guessing and String field binding deliberately have different rules. */
final class ObjectStorageEndpointSelection {
    private static final String HOST_SUFFIXES_PROBE_KEY = "_AZURE_HOST_SUFFIXES_";
    private static final String[] GUESS_ENDPOINT_KEYS = {
            "azure.endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT"};
    private static final List<String> DEFAULT_GUESS_HOST_SUFFIXES = Arrays.asList(
            ".blob.core.windows.net", ".dfs.core.windows.net", ".blob.core.chinacloudapi.cn",
            ".dfs.core.chinacloudapi.cn", ".blob.core.usgovcloudapi.net", ".dfs.core.usgovcloudapi.net",
            ".blob.core.cloudapi.de", ".dfs.core.cloudapi.de");
    private static final List<String> AZURE_ALIASES = List.of(
            "azure.endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT", "AZURE_ENDPOINT");
    private static final String[] MINIO_GUESS_IDENTIFIERS = {
            "minio.access_key", "AWS_ACCESS_KEY", "ACCESS_KEY", "access_key", "s3.access_key",
            "minio.endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT"};
    private static final String[] MINIO_GUESS_ENDPOINT_NAMES = {
            "minio.endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT"};
    // Preserve the stock MinIO provider's raw cloud exclusions, including its missing OBS exclusion.
    private static final String[] OTHER_CLOUD_ENDPOINT_MARKERS = {
            "aliyuncs.com", "myqcloud.com", "amazonaws.com", "storage.googleapis.com"};
    private static final String[] S3_GUESS_REGION_NAMES = {
            "s3.region", "glue.region", "aws.glue.region", "iceberg.rest.signing-region",
            "rest.signing-region", "client.region"};

    private ObjectStorageEndpointSelection() {
    }

    static Map<String, List<String>> aliases(Map<String, String> properties) {
        Map<String, List<String>> result = new LinkedHashMap<>();
        boolean guess = !StorageEndpointProperties.hasExplicitFilesystem(properties);
        if (StorageEndpointProperties.usesS3(properties)) {
            result.put("s3", List.of("s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT", "aws.endpoint",
                    "glue.endpoint", "aws.glue.endpoint"));
        }
        if (StorageEndpointProperties.usesGcs(properties)) {
            result.put("gcs", List.of("gs.endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT"));
        }
        List<String> oss = OssEndpointProperties.selectedEndpointAliases(properties);
        if (!oss.isEmpty()) {
            result.put("oss", oss);
        }
        if (Boolean.parseBoolean(properties.get("fs.azure.support")) || (guess && guessAzure(properties))) {
            result.put("azure", AZURE_ALIASES);
        }
        for (String family : List.of("cos", "obs")) {
            List<String> aliases = List.of(family + ".endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint",
                    "ENDPOINT", family.toUpperCase(Locale.ROOT) + "_ENDPOINT");
            String marker = family.equals("cos") ? "myqcloud.com" : "myhuaweicloud.com";
            if (Boolean.parseBoolean(properties.get("fs." + family + ".support"))
                    || (guess && guessCloud(properties, aliases, marker))) {
                result.put(family, aliases);
            }
        }
        if (Boolean.parseBoolean(properties.get("fs.minio.support")) || (guess && guessMinio(properties))) {
            result.put("minio", Arrays.asList(MINIO_GUESS_ENDPOINT_NAMES));
        }
        if (Boolean.parseBoolean(properties.get("fs.ozone.support"))) {
            result.put("ozone", List.of("ozone.endpoint", "s3.endpoint", "AWS_ENDPOINT"));
        }
        // Unknown support names cannot prove any alias dormant; avoid slicing incomplete names.
        if (properties.entrySet().stream().anyMatch(entry -> entry.getKey().startsWith("fs.")
                && entry.getKey().endsWith(".support") && Boolean.parseBoolean(entry.getValue())
                && (entry.getKey().length() <= 11 || !List.of("s3", "gcs", "oss", "oss-hdfs", "azure", "cos",
                        "obs", "minio", "ozone", "hdfs", "jfs", "local", "http", "broker").contains(
                                entry.getKey().substring(3, entry.getKey().length() - 8))))) {
            return Map.of();
        }
        return result;
    }

    static Map<String, List<String>> otherEndpointValues(Map<String, String> properties) {
        Map<String, List<String>> result = new LinkedHashMap<>();
        Map<String, List<String>> consumers = aliases(properties);
        for (String family : List.of("minio", "ozone", "cos", "obs")) {
            List<String> names = consumers.get(family);
            if (names == null) {
                continue;
            }
            String key = firstBoundKey(properties, names);
            String endpoint = key == null ? "" : properties.get(key).trim();
            if (endpoint.isBlank()) {
                Map<String, String> raw = family.equals("cos") || family.equals("obs")
                        ? new HashMap<>(properties) : properties;
                key = raw.keySet().stream().filter(name -> name.equalsIgnoreCase("uri")).findFirst().orElse(null);
                String pathKey = firstBoundKey(properties,
                        List.of(family + ".use_path_style", "use_path_style", "s3.path-style-access"));
                String forceKey = firstBoundKey(properties,
                        List.of(family + ".force_parsing_by_standard_uri", "force_parsing_by_standard_uri"));
                endpoint = LegacyS3Uri.deriveEndpointQuietly(raw,
                        pathKey == null ? Boolean.toString(family.equals("ozone")) : properties.get(pathKey).trim(),
                        forceKey == null ? "false" : properties.get(forceKey).trim());
            }
            if (key == null || endpoint == null || endpoint.isBlank()) {
                continue;
            }
            if (family.equals("cos")) {
                // CosObjStorage forces HTTPS after stripping these prefixes, even for an HTTP endpoint.
                if (endpoint.startsWith("https://")) {
                    endpoint = endpoint.substring("https://".length());
                } else if (endpoint.startsWith("http://")) {
                    endpoint = endpoint.substring("http://".length());
                } else if (endpoint.contains("://")) {
                    throw new IllegalArgumentException("Unsupported COS endpoint transport");
                }
                endpoint = "https://" + endpoint;
            } else if (!endpoint.contains("://")) {
                // S3ObjStorage adapters and the pinned OBS SDK default bare authorities to HTTPS.
                endpoint = "https://" + endpoint;
            }
            // A sibling provider's rewrite of this source key cannot replace this client's socket peer.
            result.computeIfAbsent(key, ignored -> new ArrayList<>()).add(endpoint);
        }
        return result;
    }

    static Map<String, List<String>> azureEndpointValues(Map<String, String> properties) {
        if (!aliases(properties).containsKey("azure")) {
            return Map.of();
        }
        String key = firstBoundKey(properties, AZURE_ALIASES);
        String endpoint = key == null ? "" : properties.get(key).trim();
        if (!endpoint.isBlank()) {
            return Map.of(key, List.of(endpoint.contains("://") ? endpoint : "https://" + endpoint));
        }
        String account = firstBoundKey(properties, List.of("azure.account_name", "azure.access_key", "s3.access_key",
                "AWS_ACCESS_KEY", "ACCESS_KEY", "access_key", "AZURE_ACCOUNT_NAME"));
        if (account != null && !properties.get(account).trim().isBlank()) {
            // The account-name template also chooses a socket authority; validate the formatted value.
            return Map.of(account, List.of("https://" + properties.get(account).trim() + ".blob.core.windows.net"));
        }
        String host = properties.get("azure.oauth2_account_host");
        return host == null || host.trim().isBlank() ? Map.of()
                : Map.of("azure.oauth2_account_host", List.of(host.trim().contains("://")
                        ? host.trim() : "https://" + host.trim()));
    }

    private static String firstBoundKey(Map<String, String> properties, List<String> aliases) {
        for (String key : aliases) {
            String value = properties.get(key);
            if (value != null && !value.trim().isEmpty()) {
                return key;
            }
        }
        return null;
    }

    private static boolean guessCloud(Map<String, String> properties, List<String> aliases, String marker) {
        for (String key : aliases) {
            String value = properties.get(key);
            if (value != null) {
                if (!value.isEmpty()) {
                    return value.contains(marker);
                }
                break;
            }
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if ("uri".equalsIgnoreCase(entry.getKey()) && entry.getValue() != null) {
                return entry.getValue().contains(marker);
            }
        }
        return false;
    }

    private static boolean guessAzure(Map<String, String> properties) {
        return "azure".equalsIgnoreCase(properties.get("provider")) || azureEndpointMatches(properties);
    }

    private static boolean azureEndpointMatches(Map<String, String> properties) {
        String endpoint = firstPresent(properties, GUESS_ENDPOINT_KEYS);
        String host = endpoint == null ? null : extractHost(endpoint);
        if (host == null || host.isEmpty()) {
            return false;
        }
        String normalized = host.toLowerCase(Locale.ROOT);
        return hostSuffixes(properties).stream().anyMatch(suffix -> matchesSuffix(normalized, suffix));
    }

    private static boolean guessMinio(Map<String, String> properties) {
        // Match the raw supports() path: an explicit S3 request must not also bind MinIO.
        if (GcsEndpointProperties.hasExplicitS3Request(properties)) {
            return false;
        }
        // A GCS selection must not also bind the generic S3-compatible filesystem.
        if (GcsEndpointProperties.guessIsGcs(properties)) {
            return false;
        }
        if ("azure".equalsIgnoreCase(properties.get("provider"))) {
            return false;
        }
        // The raw provider yields to Azure's live suffix predicate before considering its own aliases.
        if (azureEndpointMatches(properties)) {
            return false;
        }
        String endpoint = null;
        for (String name : MINIO_GUESS_ENDPOINT_NAMES) {
            String value = properties.get(name);
            if (value != null && !value.isBlank()) {
                endpoint = value;
                break;
            }
        }
        if (endpoint != null) {
            String lower = endpoint.toLowerCase(java.util.Locale.ROOT);
            for (String marker : OTHER_CLOUD_ENDPOINT_MARKERS) {
                if (lower.contains(marker)) {
                    return false;
                }
            }
            // endpoint present and unclaimed by any cloud marker: legacy S3's uri/region
            // fallbacks never run in this case — do NOT exclude on region keys here.
        } else {
            // No endpoint alias: legacy S3.guessIsMe falls back to the uri marker, then to
            // region keys — replicate both exclusion legs.
            for (Map.Entry<String, String> entry : properties.entrySet()) {
                if ("uri".equalsIgnoreCase(entry.getKey()) && entry.getValue() != null) {
                    // case-sensitive contains, byte-identical to legacy S3Properties.guessIsMe
                    if (entry.getValue().contains("amazonaws.com")) {
                        return false;
                    }
                    break;
                }
            }
            for (String name : S3_GUESS_REGION_NAMES) {
                String value = properties.get(name);
                if (value != null && !value.isBlank()) {
                    return false;
                }
            }
        }
        for (String name : MINIO_GUESS_IDENTIFIERS) {
            String value = properties.get(name);
            if (value != null && !value.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static List<String> hostSuffixes(Map<String, String> properties) {
        String override = properties == null ? null : properties.get(HOST_SUFFIXES_PROBE_KEY);
        if (override == null || override.trim().isEmpty()) {
            return DEFAULT_GUESS_HOST_SUFFIXES;
        }
        return Arrays.asList(override.split(","));
    }

    private static boolean matchesSuffix(String normalizedHost, String suffix) {
        if (suffix == null) {
            return false;
        }
        String normalizedSuffix = suffix.trim().toLowerCase(Locale.ROOT);
        if (normalizedSuffix.isEmpty()) {
            return false;
        }
        if (!normalizedSuffix.startsWith(".")) {
            normalizedSuffix = "." + normalizedSuffix;
        }
        return normalizedHost.endsWith(normalizedSuffix);
    }

    /** Verbatim port of legacy AzurePropertyUtils.extractHost. */
    private static String extractHost(String endpointOrHost) {
        String normalized = endpointOrHost.trim();
        if (normalized.isEmpty()) {
            return null;
        }
        if (normalized.contains("://")) {
            try {
                return new URI(normalized).getHost();
            } catch (URISyntaxException e) {
                return null;
            }
        }
        int slashIndex = normalized.indexOf('/');
        if (slashIndex >= 0) {
            normalized = normalized.substring(0, slashIndex);
        }
        int colonIndex = normalized.indexOf(':');
        if (colonIndex >= 0) {
            normalized = normalized.substring(0, colonIndex);
        }
        return normalized;
    }

    private static String firstPresent(Map<String, String> properties, String[] names) {
        for (String name : names) {
            String value = properties.get(name);
            if (value != null && !value.isEmpty()) {
                return value;
            }
        }
        return null;
    }
}
