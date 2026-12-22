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

package org.apache.doris.filesystem.hdfs.properties;

import com.google.common.net.HostAndPort;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;

import java.net.URI;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Selects the Hadoop options SQL may supply. Operator XML and provider-generated options stay separate. */
final class HadoopUserConfigPolicy {
    private static final String FAILOVER = HdfsClientConfigKeys.Failover.PROXY_PROVIDER_KEY_PREFIX + ".";
    private static final String NODES = HdfsClientConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".";
    private static final String ADDRESS = HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".";
    private static final Set<String> FAILOVER_PROVIDERS = Set.of(
            "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
            "org.apache.hadoop.hdfs.server.namenode.ha.RequestHedgingProxyProvider");
    // bindAll gives every provider the same map. Other providers' routing flags stay in Doris.
    private static final Set<String> OTHER_PROVIDER_FLAGS = Set.of(
            "fs.azure.support", "fs.broker.support", "fs.cos.support", "fs.gcs.support", "fs.http.support",
            "fs.local.support", "fs.minio.support", "fs.obs.support", "fs.oss.support", "fs.ozone.support",
            "fs.s3.support");
    private static final Set<String> BOOLEAN_KEYS = Set.of(
            "fs.hdfs.support", "fs.oss-hdfs.support", "dfs.client.use.datanode.hostname",
            "dfs.client.read.shortcircuit",
            "hadoop.security.token.service.use_ip", "hadoop.kerberos.keytab.login.autorenewal.enabled",
            "ipc.client.fallback-to-simple-auth-allowed");
    private static final Set<String> NUMERIC_KEYS = Set.of(
            "dfs.client.socket-timeout", "dfs.client.failover.max.attempts", "dfs.replication", "dfs.blocksize",
            "hadoop.kerberos.min.seconds.before.relogin");
    private static final Set<String> STRING_KEYS = Set.of(
            "hadoop.username", "hadoop.kerberos.principal", "hadoop.kerberos.keytab",
            "dfs.namenode.kerberos.principal", "hadoop.security.auth_to_local", "dfs.nameservices");
    private static final Set<String> PROTECTION = Set.of("authentication", "integrity", "privacy");

    private HadoopUserConfigPolicy() {
    }

    static Map<String, String> select(Map<String, String> raw, Map<String, String> bound,
            Map<String, String> xml, Set<String> schemes) {
        Map<String, String> selected = new HashMap<>();
        Set<String> haKeys = haKeys(raw, xml);
        raw.forEach((key, value) -> {
            String lower = key.trim().toLowerCase(Locale.ROOT);
            boolean hadoopKey = lower.startsWith("fs.") || lower.startsWith("hadoop.")
                    || lower.startsWith("dfs.") || lower.startsWith("juicefs.");
            if (OTHER_PROVIDER_FLAGS.contains(key) || (!hadoopKey && !bound.containsKey(key))) {
                return;
            }
            // Hadoop resolves variables after merging. Check typed aliases as well as native keys.
            if (value.contains("${")) {
                throw unsupported(key);
            }
            // Only the loader consumes the XML reference. Provider-specific aliases are translated later.
            if ("hadoop.config.resources".equals(key)) {
                return;
            }
            if (hadoopKey || "ipc.client.fallback-to-simple-auth-allowed".equals(key)) {
                if (!allowed(key, value, haKeys, schemes)) {
                    throw unsupported(key);
                }
                selected.put(key, value);
            } else if (("hdfs.authentication.type".equals(key) && !validAuthentication(value))
                    || ("oss.hdfs.fs.defaultFS".equals(key) && !validDefaultFs(value, schemes))) {
                throw unsupported(key);
            }
        });
        return selected;
    }

    private static IllegalArgumentException unsupported(String key) {
        // BrokerDesc treats StoragePropertiesException as a request to fall back to a broker.
        return new IllegalArgumentException("Unsupported Hadoop property: " + key);
    }

    private static boolean validAuthentication(String value) {
        return "simple".equalsIgnoreCase(value) || "kerberos".equalsIgnoreCase(value);
    }

    private static boolean allowed(String key, String value, Set<String> haKeys, Set<String> schemes) {
        if (STRING_KEYS.contains(key)) {
            return true;
        }
        if (BOOLEAN_KEYS.contains(key)) {
            return "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value);
        }
        if (NUMERIC_KEYS.contains(key)) {
            return StringUtils.isNumeric(value);
        }
        switch (key) {
            case "fs.defaultFS":
                return validDefaultFs(value, schemes);
            case "hadoop.security.authentication":
                return validAuthentication(value);
            case "hadoop.rpc.protection":
            case "dfs.data.transfer.protection":
                return Arrays.stream(value.split(",", -1))
                        .allMatch(level -> PROTECTION.contains(level.trim().toLowerCase(Locale.ROOT)));
            case "fs.jfs.impl":
                return schemes.contains("jfs") && "io.juicefs.JuiceFileSystem".equals(value);
            case "fs.oss.endpoint":
            case "fs.oss.accessKeyId":
            case "fs.oss.accessKeySecret":
            case "fs.oss.region":
            case "fs.oss.securityToken":
                return schemes.contains("oss");
            case "fs.oss.upload.thread.concurrency":
                return schemes.contains("oss") && StringUtils.isNumeric(value);
            default:
                if (schemes.contains("jfs") && key.matches("juicefs\\.([a-zA-Z0-9_-]+\\.)?meta")) {
                    return true;
                }
                if (!haKeys.contains(key)) {
                    return false;
                }
                if (key.startsWith(FAILOVER)) {
                    return FAILOVER_PROVIDERS.contains(value);
                }
                return key.startsWith(NODES) || validRpcAddress(value);
        }
    }

    private static boolean validDefaultFs(String value, Set<String> schemes) {
        try {
            URI uri = URI.create(value);
            return uri.getScheme() != null && schemes.contains(uri.getScheme().toLowerCase(Locale.ROOT))
                    && !uri.isOpaque() && uri.getRawUserInfo() == null && uri.getQuery() == null
                    && uri.getFragment() == null;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean validRpcAddress(String value) {
        try {
            HostAndPort address = HostAndPort.fromString(value);
            return !address.getHost().isBlank() && address.hasPort() && address.getPort() > 0;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    // Form exact keys from the effective topology. Only the named nodes can receive SQL overrides.
    private static Set<String> haKeys(Map<String, String> raw, Map<String, String> xml) {
        String services = raw.getOrDefault("dfs.nameservices", xml.getOrDefault("dfs.nameservices", ""));
        if (services.isEmpty()) {
            return Set.of();
        }
        Set<String> keys = new HashSet<>();
        for (String service : HdfsPropertiesUtils.splitAndTrim(services)) {
            keys.add(FAILOVER + service);
            String nodesKey = NODES + service;
            keys.add(nodesKey);
            String nodes = raw.getOrDefault(nodesKey, xml.getOrDefault(nodesKey, ""));
            for (String node : HdfsPropertiesUtils.splitAndTrim(nodes)) {
                keys.add(ADDRESS + service + "." + node);
            }
        }
        return keys;
    }
}
