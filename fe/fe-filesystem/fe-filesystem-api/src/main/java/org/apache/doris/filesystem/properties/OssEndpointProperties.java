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

import org.apache.doris.foundation.property.ConnectorPropertiesUtils;

import java.net.URI;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Pure OSS routing rules shared by property binding, provider selection and endpoint admission. */
public final class OssEndpointProperties {
    private static final List<String> ENDPOINT_ALIASES = List.of("oss.endpoint", "s3.endpoint", "AWS_ENDPOINT",
            "endpoint", "ENDPOINT", "dlf.endpoint", "dlf.catalog.endpoint", "fs.oss.endpoint", "OSS_ENDPOINT");
    private static final List<String> REGION_ALIASES = List.of("oss.region", "s3.region", "AWS_REGION", "region",
            "REGION", "dlf.region", "dlf.catalog.region", "iceberg.rest.signing-region", "OSS_REGION");
    private static final List<String> HDFS_ENDPOINT_ALIASES = List.of("oss.hdfs.endpoint", "oss.endpoint",
            "dlf.endpoint", "dlf.catalog.endpoint", "fs.oss.endpoint");
    private static final Pattern OSS_ENDPOINT =
            Pattern.compile("^(?:https?://)?(?:s3\\.)?oss-([a-z0-9-]+?)(?:-internal)?\\.aliyuncs\\.com$");
    private static final Pattern DLF_ENDPOINT =
            Pattern.compile("^(?:https?://)?dlf(?:-vpc)?\\.([a-z0-9-]+)\\.aliyuncs\\.com(?:/.*)?$");

    private OssEndpointProperties() {
    }

    public static boolean isDlfEndpoint(String endpoint) {
        return endpoint != null && DLF_ENDPOINT.matcher(endpoint.toLowerCase(Locale.ROOT)).matches();
    }

    public static Optional<String> regionFromEndpoint(String endpoint) {
        if (endpoint == null) {
            return Optional.empty();
        }
        String lower = endpoint.toLowerCase(Locale.ROOT);
        for (Pattern pattern : List.of(OSS_ENDPOINT, DLF_ENDPOINT)) {
            Matcher matcher = pattern.matcher(lower);
            if (matcher.matches()) {
                return Optional.of(matcher.group(1));
            }
        }
        return Optional.empty();
    }

    /** Inputs are bound String fields; standard-endpoint matching deliberately retains its case semantics. */
    public static String normalizeNativeEndpoint(String endpoint, String region, boolean publicAccess) {
        if (region == null || region.isBlank()) {
            return endpoint;
        }
        if (endpoint == null || endpoint.isBlank() || !OSS_ENDPOINT.matcher(endpoint).matches()) {
            // A configured region rewrites every nonstandard endpoint, including custom DLF service URLs.
            return "oss-" + region + (publicAccess ? "" : "-internal") + ".aliyuncs.com";
        }
        return endpoint;
    }

    public static boolean matchesNativeGuess(Map<String, String> properties) {
        // Guessing uses the first non-null alias, whereas field binding uses the first nonblank alias.
        for (String key : List.of("oss.endpoint", "s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT",
                "dlf.endpoint", "dlf.catalog.endpoint", "fs.oss.endpoint", "fs.oss.accessKeyId")) {
            String value = properties.get(key);
            if (value != null) {
                if (!value.isBlank()) {
                    return !value.contains("oss-dls.aliyuncs") && value.contains("aliyuncs.com");
                }
                break;
            }
        }
        String region = properties.get("oss.region");
        if (region != null && !region.isBlank()) {
            return true;
        }
        for (String key : List.of("hive.metastore.type", "iceberg.catalog.type", "paimon.catalog.type")) {
            if ("dlf".equalsIgnoreCase(properties.get(key))) {
                return true;
            }
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String value = entry.getValue();
            if (("uri".equalsIgnoreCase(entry.getKey()) || "warehouse".equalsIgnoreCase(entry.getKey()))
                    && value != null && !value.contains("oss-dls.aliyuncs")
                    && (value.startsWith("oss://")
                    || (value.contains("aliyuncs.com") && (value.contains("oss-") || value.contains("s3."))))) {
                return true;
            }
        }
        return false;
    }

    public static boolean matchesHdfsGuess(Map<String, String> properties) {
        if (properties.entrySet().stream().anyMatch(entry -> "oss.hdfs.".equalsIgnoreCase(entry.getKey())
                && Boolean.parseBoolean(entry.getValue()))) {
            return true;
        }
        // These are the legacy guess aliases; fs.oss.endpoint remains a binding alias after explicit selection.
        return List.of("oss.hdfs.endpoint", "oss.endpoint", "dlf.endpoint", "dlf.catalog.endpoint").stream()
                .map(properties::get).anyMatch(value -> value != null && !value.isBlank()
                        && value.endsWith(".oss-dls.aliyuncs.com"));
    }

    public static String deriveLegacyUriEndpoint(Map<String, String> properties) {
        String pathKey = firstNonblankKey(properties,
                List.of("oss.use_path_style", "use_path_style", "s3.path-style-access"));
        String forceKey = firstNonblankKey(properties,
                List.of("oss.force_parsing_by_standard_uri", "force_parsing_by_standard_uri"));
        return LegacyS3Uri.deriveEndpointQuietly(new HashMap<>(properties),
                pathKey == null ? "false" : properties.get(pathKey).trim(),
                forceKey == null ? "false" : properties.get(forceKey).trim());
    }

    public static String toS3CompatibleEndpoint(String endpoint, String region) {
        String withScheme = endpoint.contains("://") ? endpoint : "http://" + endpoint;
        String host = URI.create(withScheme).getHost();
        String publicHost = "oss-" + region + ".aliyuncs.com";
        String internalHost = "oss-" + region + "-internal.aliyuncs.com";
        // The S3 dialect changes the socket host, not just a property name, and must remain idempotent.
        return publicHost.equalsIgnoreCase(host) || internalHost.equalsIgnoreCase(host)
                ? withScheme.replace(host, "s3." + host) : withScheme;
    }

    static Map<String, List<String>> derivedEndpointValues(Map<String, String> properties) {
        return derivedEndpointValues(properties, false);
    }

    public static Map<String, List<String>> s3CompatibleEndpointValues(Map<String, String> properties) {
        return derivedEndpointValues(properties, true);
    }

    public static boolean usesHdfs(Map<String, String> properties) {
        return usesHdfs(properties, !StorageEndpointProperties.hasExplicitFilesystem(properties));
    }

    private static boolean usesHdfs(Map<String, String> properties, boolean guess) {
        return Boolean.parseBoolean(properties.get("fs.oss-hdfs.support"))
                || Boolean.parseBoolean(properties.get("oss.hdfs.enabled"))
                || (guess && matchesHdfsGuess(properties));
    }

    static List<String> selectedEndpointAliases(Map<String, String> properties) {
        if (usesHdfs(properties)) {
            return HDFS_ENDPOINT_ALIASES;
        }
        return Boolean.parseBoolean(properties.get("fs.oss.support"))
                || (!StorageEndpointProperties.hasExplicitFilesystem(properties) && matchesNativeGuess(properties))
                ? ENDPOINT_ALIASES : List.of();
    }

    private static Map<String, List<String>> derivedEndpointValues(
            Map<String, String> properties, boolean s3Compatible) {
        boolean guess = !StorageEndpointProperties.hasExplicitFilesystem(properties);
        if (usesHdfs(properties, guess)) {
            String key = firstNonblankKey(properties, HDFS_ENDPOINT_ALIASES);
            if (key != null && isDlfEndpoint(properties.get(key).trim())) {
                // Jindo receives a bare rewritten OSS-DLS host; do not invent its unmodeled transport port.
                throw new IllegalArgumentException(
                        "DLF-derived OSS-HDFS routing requires an explicit storage endpoint");
            }
            return Map.of();
        }
        // Raw catalog binding skips native OSS after an OSS-HDFS match.
        // Any explicit filesystem flag also disables heuristic provider selection.
        if (!Boolean.parseBoolean(properties.get("fs.oss.support")) && !(guess && matchesNativeGuess(properties))) {
            return Map.of();
        }
        String endpointKey = firstNonblankKey(properties, ENDPOINT_ALIASES);
        Map<String, String> candidates = new LinkedHashMap<>();
        if (endpointKey != null) {
            candidates.put(endpointKey, properties.get(endpointKey).trim());
        } else {
            Map<String, String> raw = new HashMap<>(properties);
            String uriKey = raw.keySet().stream().filter(key -> key.equalsIgnoreCase("uri")).findFirst().orElse(null);
            String derived = deriveLegacyUriEndpoint(raw);
            if (derived != null && !derived.isBlank()) {
                candidates.put(uriKey, derived);
            }
        }
        String regionKey = firstNonblankKey(properties, REGION_ALIASES);
        if (candidates.isEmpty() && regionKey != null) {
            candidates.put(regionKey, "");
        }
        Map<String, List<String>> result = new LinkedHashMap<>();
        String publicKey = firstNonblankKey(properties, List.of("dlf.access.public", "dlf.catalog.accessPublic"));
        boolean publicAccess = publicKey != null && ConnectorPropertiesUtils.parseBooleanProperty(
                properties.get(publicKey).trim(), "dlf.access.public");
        for (Map.Entry<String, String> entry : candidates.entrySet()) {
            String region = regionKey == null ? regionFromEndpoint(entry.getValue()).orElse("")
                    : properties.get(regionKey).trim();
            if (region.isEmpty()) {
                continue;
            }
            if (!region.matches("[A-Za-z0-9-]+")) {
                throw new IllegalArgumentException("OSS region must be a literal hostname component");
            }
            String endpoint = normalizeNativeEndpoint(entry.getValue(), region, publicAccess);
            // aliyun-sdk-oss 3.15.0 defaults bare endpoint authorities to HTTP, even for HTTPS resource URIs.
            String peer = s3Compatible ? toS3CompatibleEndpoint(endpoint, region)
                    : (endpoint.contains("://") ? endpoint : "http://" + endpoint);
            // This is the storage interpretation; independent metadata declarations retain their own raw peer.
            result.put(entry.getKey(), List.of(peer));
        }
        return result;
    }

    private static String firstNonblankKey(Map<String, String> properties, List<String> aliases) {
        for (String key : aliases) {
            String value = properties.get(key);
            // The String binder ignores trim-empty controls before choosing an alias or its default.
            if (value != null && !value.trim().isEmpty()) {
                return key;
            }
        }
        return null;
    }
}
