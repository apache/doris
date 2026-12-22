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

import com.google.common.primitives.Longs;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.Failover;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.HedgedRead;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.Read;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.Read.ShortCircuit;
import org.apache.hadoop.util.StringUtils.TraditionalBinaryPrefix;

import java.net.URI;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/**
 * Selects SQL overrides before merging them with operator XML and provider defaults.
 * Prefixes select a family of rules. Only exact client options or declared topology keys may pass.
 */
final class HadoopUserConfigPolicy {
    private static final String FAILOVER = Failover.PROXY_PROVIDER_KEY_PREFIX + ".";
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
    private static final Pattern JFS_META = Pattern.compile("juicefs\\.([a-zA-Z0-9_-]+\\.)?meta");
    private static final Set<String> PROTECTION = Set.of("authentication", "integrity", "privacy");
    // All SQL values, including free-form strings, are checked for variable references in select().
    private static final Predicate<String> LITERAL = v -> true;
    private static final Predicate<String> BOOLEAN = v -> "true".equalsIgnoreCase(v) || "false".equalsIgnoreCase(v);
    private static final Predicate<String> NON_NEGATIVE_INT = range(0, Integer.MAX_VALUE);
    private static final Predicate<String> NON_NEGATIVE_LONG = range(0, Long.MAX_VALUE);
    private static final Predicate<String> AUTH = v -> "simple".equalsIgnoreCase(v) || "kerberos".equalsIgnoreCase(v);
    private static final Predicate<String> QOP = v -> Arrays.stream(v.split(",", -1))
            .allMatch(level -> PROTECTION.contains(level.trim().toLowerCase(Locale.ROOT)));

    // Use the client constants, including options that do not appear in hdfs-default.xml.
    private static final Map<String, Predicate<String>> CLIENT = Map.ofEntries(
            Map.entry(HdfsClientConfigKeys.DFS_CLIENT_USE_DN_HOSTNAME, BOOLEAN),
            Map.entry(HdfsClientConfigKeys.DFS_CLIENT_SOCKET_TIMEOUT_KEY, NON_NEGATIVE_INT),
            Map.entry(Read.PREFETCH_SIZE_KEY, range(1, Long.MAX_VALUE)),
            Map.entry(ShortCircuit.KEY, BOOLEAN),
            Map.entry(ShortCircuit.METRICS_SAMPLING_PERCENTAGE_KEY, range(0, 100)),
            Map.entry(ShortCircuit.STREAMS_CACHE_SIZE_KEY, NON_NEGATIVE_INT),
            Map.entry(ShortCircuit.STREAMS_CACHE_EXPIRY_MS_KEY, NON_NEGATIVE_LONG),
            Map.entry(HedgedRead.THREADPOOL_SIZE_KEY, NON_NEGATIVE_INT),
            Map.entry(HedgedRead.THRESHOLD_MILLIS_KEY, NON_NEGATIVE_LONG),
            Map.entry(HdfsClientConfigKeys.BlockWrite.RETRIES_KEY, NON_NEGATIVE_INT),
            Map.entry(HdfsClientConfigKeys.Retry.MAX_ATTEMPTS_KEY, NON_NEGATIVE_INT),
            Map.entry(Failover.MAX_ATTEMPTS_KEY, NON_NEGATIVE_INT),
            Map.entry(Failover.SLEEPTIME_BASE_KEY, NON_NEGATIVE_INT),
            Map.entry(Failover.SLEEPTIME_MAX_KEY, NON_NEGATIVE_INT),
            Map.entry(Failover.CONNECTION_RETRIES_KEY, NON_NEGATIVE_INT),
            Map.entry(Failover.CONNECTION_RETRIES_ON_SOCKET_TIMEOUTS_KEY, NON_NEGATIVE_INT),
            Map.entry(Failover.RANDOM_ORDER, BOOLEAN));

    private static final Map<String, Predicate<String>> DFS = Map.of(
            HdfsClientConfigKeys.DFS_NAMESERVICES, LITERAL,
            HdfsClientConfigKeys.DFS_NAMENODE_KERBEROS_PRINCIPAL_KEY, LITERAL,
            HdfsClientConfigKeys.DFS_DATA_TRANSFER_PROTECTION_KEY, QOP,
            HdfsClientConfigKeys.DFS_REPLICATION_KEY, range(1, Short.MAX_VALUE),
            HdfsClientConfigKeys.DFS_BLOCK_SIZE_KEY, HadoopUserConfigPolicy::positiveBytes);

    private static final Map<String, Predicate<String>> AUTHENTICATION = Map.ofEntries(
            Map.entry("hadoop.username", LITERAL),
            Map.entry("hadoop.kerberos.principal", LITERAL),
            Map.entry("hadoop.kerberos.keytab", LITERAL),
            Map.entry("hadoop.security.auth_to_local", LITERAL),
            Map.entry("hadoop.security.authentication", AUTH),
            Map.entry("hadoop.rpc.protection", QOP),
            Map.entry("hadoop.security.token.service.use_ip", BOOLEAN),
            Map.entry("hadoop.kerberos.keytab.login.autorenewal.enabled", BOOLEAN),
            Map.entry("ipc.client.fallback-to-simple-auth-allowed", BOOLEAN),
            Map.entry("hadoop.kerberos.min.seconds.before.relogin", range(0, Long.MAX_VALUE / 1000)));

    private static final Map<String, Predicate<String>> OSS = Map.of(
            "fs.oss.endpoint", LITERAL,
            "fs.oss.accessKeyId", LITERAL,
            "fs.oss.accessKeySecret", LITERAL,
            "fs.oss.region", LITERAL,
            "fs.oss.securityToken", LITERAL,
            "fs.oss.connection.timeout", NON_NEGATIVE_INT,
            "fs.oss.connection.establish.timeout", NON_NEGATIVE_INT,
            "fs.oss.upload.thread.concurrency", range(1, Integer.MAX_VALUE));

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
            // Older Broker Load examples include a password. HDFS does not consume it.
            if (OTHER_PROVIDER_FLAGS.contains(key) || "hadoop.password".equals(key)
                    || (!hadoopKey && !bound.containsKey(key))) {
                return;
            }
            // Hadoop resolves variables after merging. Check typed aliases as well as native keys.
            if (value.contains("${")) {
                throw unsupported(key);
            }
            // The loader and username binding consume these directly.
            if ("hadoop.config.resources".equals(key) || "hadoop.user.name".equals(key)) {
                return;
            }
            if (!hadoopKey && !"ipc.client.fallback-to-simple-auth-allowed".equals(key)) {
                // Typed aliases are translated by their provider.
                if (("hdfs.authentication.type".equals(key) && !AUTH.test(value))
                        || ("oss.hdfs.fs.defaultFS".equals(key) && !validDefaultFs(value, schemes))) {
                    throw unsupported(key);
                }
                return;
            }
            if (HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY.equals(key)
                    || (key.startsWith(ADDRESS) && haKeys.contains(key))) {
                selected.put(key, rpcAddress(key, value));
                return;
            }
            Predicate<String> rule = ruleFor(key, haKeys, schemes);
            if (rule == null || !rule.test(value)) {
                throw unsupported(key);
            }
            // bindAll also creates a plain HDFS fallback for OSS catalogs. Keep OSS inputs in their owner.
            if (!key.startsWith("fs.oss.") || schemes.contains("oss")) {
                selected.put(key, value);
            }
        });
        return selected;
    }

    private static IllegalArgumentException unsupported(String key) {
        // BrokerDesc treats StoragePropertiesException as a request to fall back to a broker.
        return new IllegalArgumentException("Unsupported Hadoop property: " + key);
    }

    private static Predicate<String> ruleFor(String key, Set<String> haKeys, Set<String> schemes) {
        if (haKeys.contains(key)) {
            return key.startsWith(FAILOVER) ? FAILOVER_PROVIDERS::contains : LITERAL;
        }
        if (key.startsWith(HdfsClientConfigKeys.PREFIX)) {
            return CLIENT.get(key);
        }
        if (key.startsWith("dfs.")) {
            return DFS.get(key);
        }
        if (key.startsWith("hadoop.") || key.startsWith("ipc.")) {
            return AUTHENTICATION.get(key);
        }
        if (key.startsWith("fs.oss.")) {
            return OSS.get(key);
        }
        switch (key) {
            case "fs.defaultFS":
                return value -> validDefaultFs(value, schemes);
            case "fs.hdfs.support":
            case "fs.oss-hdfs.support":
                return BOOLEAN;
            case "fs.jfs.impl":
                return schemes.contains("jfs") ? "io.juicefs.JuiceFileSystem"::equals : null;
            case "fs.AbstractFileSystem.jfs.impl":
                return schemes.contains("jfs") ? "io.juicefs.JuiceFS"::equals : null;
            default:
                return schemes.contains("jfs") && JFS_META.matcher(key).matches() ? LITERAL : null;
        }
    }

    private static Predicate<String> range(long min, long max) {
        return value -> {
            Long number = Longs.tryParse(value);
            return number != null && number >= min && number <= max;
        };
    }

    private static boolean positiveBytes(String value) {
        try {
            return !value.isBlank() && TraditionalBinaryPrefix.string2long(value) > 0;
        } catch (IllegalArgumentException e) {
            return false;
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

    // Legacy Broker Load statements also supply an HDFS URI where Hadoop expects host:port.
    private static String rpcAddress(String key, String value) {
        URI uri;
        try {
            uri = URI.create(value.contains("://") ? value : "hdfs://" + value);
        } catch (IllegalArgumentException e) {
            throw unsupported(key);
        }
        if (!"hdfs".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null
                || uri.getPort() <= 0 || uri.getPort() > 65535 || uri.getRawUserInfo() != null
                || uri.getQuery() != null || uri.getFragment() != null
                || !(uri.getPath().isEmpty() || "/".equals(uri.getPath()))) {
            throw unsupported(key);
        }
        return uri.getRawAuthority();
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
