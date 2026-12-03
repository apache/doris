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
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Resolves inline HDFS storage authorities without depending on a filesystem implementation. */
public final class HdfsEndpointProperties {
    private HdfsEndpointProperties() {
    }

    /** Logical and inherited authorities are checked through their separately selected physical properties. */
    public static List<String> authorities(String value, Map<String, String> properties) {
        URI uri = URI.create(value.regionMatches(true, 0, "hdfs:", 0, 5) ? value : "hdfs://" + value);
        String authority = uri.getRawAuthority();
        if (authority == null || authority.isEmpty()) {
            // Hadoop inherits the default authority even for hdfs:/path and hdfs:///path.
            // The default's own property enters admission separately; never invent localhost here.
            for (String key : List.of("fs.defaultFS", "fs.default.name", "oss.hdfs.fs.defaultFS")) {
                String fallback = properties.getOrDefault(key, "").trim();
                if (!fallback.isEmpty() && !fallback.equals("local") && !fallback.contains("/")) {
                    fallback = "hdfs://" + fallback;
                }
                URI defaultUri = URI.create(fallback);
                if ("hdfs".equalsIgnoreCase(defaultUri.getScheme()) && defaultUri.getRawAuthority() != null
                        && !defaultUri.getRawAuthority().isEmpty()) {
                    return List.of();
                }
            }
            String explicit = properties.get("fs.defaultFS");
            String legacy = explicit == null || explicit.isBlank() ? legacyUri(properties) : null;
            if (legacy != null) {
                URI inherited = URI.create(legacy.trim());
                // The binder derives a default from this URI; its physical authority is checked independently.
                if ("hdfs".equalsIgnoreCase(inherited.getScheme()) && inherited.getRawAuthority() != null
                        && !inherited.getRawAuthority().isEmpty()) {
                    return List.of();
                }
            }
            throw new IllegalArgumentException("HDFS warehouse requires an inline default authority");
        }
        if (uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException("HDFS authorities must not contain userinfo");
        }
        String nameservice = uri.getHost();
        if (csv(properties.getOrDefault("dfs.nameservices", "")).contains(nameservice)) {
            Set<String> nodes = csv(properties.getOrDefault("dfs.ha.namenodes." + nameservice, ""));
            String provider = literal(properties.getOrDefault("dfs.client.failover.proxy.provider." + nameservice, ""));
            if (nodes.size() < 2 || provider.trim().isEmpty()) {
                throw new IllegalArgumentException("Incomplete inline HDFS HA configuration");
            }
            for (String node : nodes) {
                String mapping = properties.getOrDefault("dfs.namenode.rpc-address." + nameservice + "." + node, "");
                if (mapping.trim().isEmpty()) {
                    throw new IllegalArgumentException("Missing inline HDFS HA node address");
                }
            }
            // Logical nameservices are Hadoop aliases, not DNS hosts. Each physical RPC mapping is
            // selected separately and must pass parsing and policy checks before any connector opens.
            return List.of();
        }
        return List.of(authority);
    }

    public static String legacyUri(Map<String, String> properties) {
        String value = properties.entrySet().stream().filter(entry -> "uri".equalsIgnoreCase(entry.getKey()))
                .map(Map.Entry::getValue).filter(candidate -> candidate != null && !candidate.isBlank())
                .findFirst().orElse(null);
        return value == null || value.split(",").length > 1 ? null : value;
    }

    private static Set<String> csv(String value) {
        return Arrays.stream(literal(value).split(",")).map(String::trim).filter(part -> !part.isEmpty())
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private static String literal(String value) {
        // Hadoop expands routing properties too; expansion must not turn a checked DNS host into an HA alias.
        if (value.contains("${")) {
            throw new IllegalArgumentException("HDFS routing properties must be literal");
        }
        return value;
    }
}
