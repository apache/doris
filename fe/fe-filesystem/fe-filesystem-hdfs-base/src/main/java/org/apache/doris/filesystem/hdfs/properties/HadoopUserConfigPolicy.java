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

import org.apache.doris.filesystem.hdfs.HdfsConfigBuilder;
import org.apache.doris.kerberos.AuthType;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.Failover;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.HedgedRead;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.Read;
import org.apache.hadoop.hdfs.client.HdfsClientConfigKeys.Read.ShortCircuit;

import java.net.URI;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Selects SQL overrides before merging them with operator XML and provider defaults.
 * Prefixes select the allowed keys. Hadoop parses tuning values. Doris checks security-sensitive
 * values and binds HA options to the declared topology.
 */
final class HadoopUserConfigPolicy {
    private static final String FAILOVER = Failover.PROXY_PROVIDER_KEY_PREFIX + ".";
    private static final String NODES = HdfsClientConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".";
    private static final String ADDRESS = HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".";
    private static final Pattern NODE_ID = Pattern.compile("[A-Za-z0-9_-]+");
    private static final Set<String> FAILOVER_PROVIDERS = Set.of(
            "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
            "org.apache.hadoop.hdfs.server.namenode.ha.RequestHedgingProxyProvider");
    // bindAll gives every provider the same map. Other providers' routing flags stay in Doris.
    private static final Set<String> OTHER_PROVIDER_FLAGS = Set.of(
            "fs.azure.support", "fs.broker.support", "fs.cos.support", "fs.gcs.support", "fs.http.support",
            "fs.local.support", "fs.minio.support", "fs.obs.support", "fs.oss.support", "fs.ozone.support",
            "fs.s3.support");
    private static final Pattern JFS_META = Pattern.compile("juicefs\\.([a-zA-Z0-9_-]+\\.)?meta");
    // Additional Hadoop writer destinations covered by ExportCommandTest and OutFileTest.
    // These are not URI routing schemes for the HDFS provider.
    private static final Set<String> REMOTE_EXPORT_SCHEMES = Set.of("webhdfs", "swebhdfs", "gs", "obs", "s3a", "ftp");
    private static final Set<String> AZURE_EXPORT_SCHEMES = Set.of("abfs", "abfss", "wasb", "wasbs");
    private static final Pattern AZURE_CONTAINER = Pattern.compile("[a-z0-9]+(?:-[a-z0-9]+)*");
    private static final Pattern ONELAKE_WORKSPACE = Pattern.compile("[a-zA-Z0-9][a-zA-Z0-9._-]*");
    private static final Pattern GCS_BUCKET = Pattern.compile("[a-z0-9][a-z0-9._-]*[a-z0-9]");
    private static final Set<String> PROTECTION = Set.of("authentication", "integrity", "privacy");

    // Use the client constants, including options that do not appear in hdfs-default.xml.
    private static final Set<String> CLIENT_OPTIONS = Set.of(
            HdfsClientConfigKeys.DFS_CLIENT_USE_DN_HOSTNAME, HdfsClientConfigKeys.DFS_CLIENT_SOCKET_TIMEOUT_KEY,
            Read.PREFETCH_SIZE_KEY, ShortCircuit.KEY, ShortCircuit.METRICS_SAMPLING_PERCENTAGE_KEY,
            ShortCircuit.STREAMS_CACHE_SIZE_KEY, ShortCircuit.STREAMS_CACHE_EXPIRY_MS_KEY,
            HedgedRead.THREADPOOL_SIZE_KEY, HedgedRead.THRESHOLD_MILLIS_KEY,
            HdfsClientConfigKeys.BlockWrite.RETRIES_KEY, HdfsClientConfigKeys.Retry.MAX_ATTEMPTS_KEY,
            Failover.MAX_ATTEMPTS_KEY, Failover.SLEEPTIME_BASE_KEY, Failover.SLEEPTIME_MAX_KEY,
            Failover.CONNECTION_RETRIES_KEY, Failover.CONNECTION_RETRIES_ON_SOCKET_TIMEOUTS_KEY, Failover.RANDOM_ORDER);
    private static final Set<String> DFS_OPTIONS = Set.of(
            HdfsClientConfigKeys.DFS_NAMESERVICES, HdfsClientConfigKeys.DFS_NAMENODE_KERBEROS_PRINCIPAL_KEY,
            HdfsClientConfigKeys.DFS_REPLICATION_KEY, HdfsClientConfigKeys.DFS_BLOCK_SIZE_KEY);
    private static final Set<String> HADOOP_OPTIONS = Set.of(
            "hadoop.username", "hadoop.kerberos.principal", "hadoop.kerberos.keytab",
            "hadoop.security.auth_to_local", "hadoop.kerberos.min.seconds.before.relogin");
    private static final Set<String> OSS_OPTIONS = Set.of(
            "fs.oss.endpoint", "fs.oss.accessKeyId", "fs.oss.accessKeySecret", "fs.oss.region", "fs.oss.securityToken",
            "fs.oss.connection.timeout", "fs.oss.connection.establish.timeout", "fs.oss.upload.thread.concurrency");

    private HadoopUserConfigPolicy() {
    }

    static Map<String, String> select(Map<String, String> raw, Map<String, String> bound,
            Map<String, String> xml, Set<String> schemes, String exportPath, Set<String> haKeys) {
        Map<String, String> selected = new HashMap<>();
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
            // Match ConnectorPropertiesUtils for typed values. Keep ordinary Hadoop tuning text intact.
            boolean defaultFs = "fs.defaultFS".equals(key) || "oss.hdfs.fs.defaultFS".equals(key);
            if (defaultFs || key.startsWith(FAILOVER) || "hdfs.authentication.type".equals(key)
                    || "fs.jfs.impl".equals(key) || "fs.AbstractFileSystem.jfs.impl".equals(key)
                    || "hadoop.security.token.service.use_ip".equals(key)
                    || "hadoop.kerberos.keytab.login.autorenewal.enabled".equals(key)
                    || "hadoop.security.authentication".equals(key)
                    || "ipc.client.fallback-to-simple-auth-allowed".equals(key)) {
                value = value.trim();
            }
            if (defaultFs && value.isEmpty()) {
                // A blank default is absent, so the URI or site XML can supply it.
                return;
            }
            // The XML loader consumes this option directly.
            if ("hadoop.config.resources".equals(key)) {
                return;
            }
            if (!hadoopKey && !"ipc.client.fallback-to-simple-auth-allowed".equals(key)) {
                // Typed aliases are translated by their provider.
                if (("hdfs.authentication.type".equals(key)
                        && !AuthType.isSupportedAuthType(value.toLowerCase(Locale.ROOT)))
                        || ("oss.hdfs.fs.defaultFS".equals(key) && !validDefaultFs(value, schemes, null))) {
                    throw unsupported(key);
                }
                return;
            }
            if (HdfsClientConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY.equals(key)
                    || (key.startsWith(ADDRESS) && haKeys.contains(key))) {
                selected.put(key, rpcAddress(key, value));
                return;
            }
            if (!isAllowed(key, value, haKeys, schemes, exportPath)) {
                // ALTER can leave keys for the previous nameservice. Report an incomplete new
                // topology first, while still rejecting stale keys when the topology is complete.
                if (isHaKey(key)) {
                    Map<String, String> topology = new HashMap<>(xml);
                    topology.putAll(raw);
                    HdfsPropertiesUtils.checkHaConfig(topology);
                }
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

    private static boolean isAllowed(String key, String value, Set<String> haKeys, Set<String> schemes,
            String exportPath) {
        if (haKeys.contains(key)) {
            return !key.startsWith(FAILOVER) || FAILOVER_PROVIDERS.contains(value);
        }
        switch (key) {
            case "fs.defaultFS":
                return validDefaultFs(value, schemes, exportPath);
            case "fs.jfs.impl":
                return schemes.contains("jfs") && "io.juicefs.JuiceFileSystem".equals(value);
            case "fs.AbstractFileSystem.jfs.impl":
                return schemes.contains("jfs") && "io.juicefs.JuiceFS".equals(value);
            case "hadoop.security.authentication":
                return AuthType.isSupportedAuthType(value.toLowerCase(Locale.ROOT));
            case HdfsClientConfigKeys.DFS_DATA_TRANSFER_PROTECTION_KEY:
            case "hadoop.rpc.protection":
                return Arrays.stream(value.split(",", -1))
                        .allMatch(level -> PROTECTION.contains(level.trim().toLowerCase(Locale.ROOT)));
            case "fs.hdfs.support":
            case "fs.oss-hdfs.support":
            case "hadoop.security.token.service.use_ip":
            case "hadoop.kerberos.keytab.login.autorenewal.enabled":
            case "ipc.client.fallback-to-simple-auth-allowed":
                return "true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value);
            default:
                return isPassThroughOption(key, schemes);
        }
    }

    private static boolean isPassThroughOption(String key, Set<String> schemes) {
        if (key.startsWith(HdfsClientConfigKeys.PREFIX)) {
            return CLIENT_OPTIONS.contains(key);
        }
        if (key.startsWith("dfs.")) {
            return DFS_OPTIONS.contains(key);
        }
        if (key.startsWith("hadoop.")) {
            return HADOOP_OPTIONS.contains(key);
        }
        if (key.startsWith("fs.oss.")) {
            return OSS_OPTIONS.contains(key);
        }
        return schemes.contains("jfs") && JFS_META.matcher(key).matches();
    }

    private static boolean validDefaultFs(String value, Set<String> schemes, String exportPath) {
        try {
            URI uri = URI.create(value);
            if (uri.getScheme() == null || uri.isOpaque() || uri.getQuery() != null || uri.getFragment() != null) {
                return false;
            }
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            if (schemes.contains(scheme)) {
                return uri.getRawUserInfo() == null;
            }
            if (exportPath == null || uri.getRawAuthority() == null
                    || !(uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath()))) {
                return false;
            }
            URI destination = URI.create(exportPath);
            if (!scheme.equalsIgnoreCase(destination.getScheme())
                    || !uri.getRawAuthority().equalsIgnoreCase(destination.getRawAuthority())) {
                return false;
            }
            // A GCS bucket can contain underscores, so it need not parse as a DNS host.
            if (uri.getHost() == null) {
                return "gs".equals(scheme) && GCS_BUCKET.matcher(uri.getRawAuthority()).matches();
            }
            // In Azure Hadoop URIs the container occupies java.net.URI's user-info field.
            String userInfo = uri.getRawUserInfo();
            if (AZURE_EXPORT_SCHEMES.contains(scheme)) {
                if (userInfo == null) {
                    return false;
                }
                // Fabric uses a workspace name or ID in place of a storage container.
                if (scheme.startsWith("abfs") && uri.getHost().toLowerCase(Locale.ROOT)
                        .endsWith(".dfs.fabric.microsoft.com")) {
                    return ONELAKE_WORKSPACE.matcher(userInfo).matches();
                }
                return userInfo.length() <= 63 && AZURE_CONTAINER.matcher(userInfo).matches();
            }
            return REMOTE_EXPORT_SCHEMES.contains(scheme) && userInfo == null;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    // Legacy Broker Load statements also supply an HDFS URI where Hadoop expects host:port.
    private static String rpcAddress(String key, String value) {
        String address = value.trim();
        URI uri;
        try {
            uri = URI.create(address.contains("://") ? address : "hdfs://" + address);
        } catch (IllegalArgumentException e) {
            throw unsupported(key);
        }
        // The writer may supply auxiliary ports from its own hdfs-site.xml. Only a full URI can omit the port.
        boolean portMissing = uri.getPort() == -1 && uri.getRawAuthority() != null
                && uri.getRawAuthority().equals(uri.getHost()) && address.contains("://");
        if (!"hdfs".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null
                || (uri.getPort() <= 0 && !portMissing)
                || uri.getPort() > 65535 || uri.getRawUserInfo() != null
                || uri.getQuery() != null || uri.getFragment() != null
                || !(uri.getPath().isEmpty() || "/".equals(uri.getPath()))) {
            throw unsupported(key);
        }
        // DFSUtilClient resolves auxiliary RPC ports from the original URI scheme and host.
        return address.contains("://") ? "hdfs://" + uri.getRawAuthority() : uri.getRawAuthority();
    }

    static boolean isHaKey(String key) {
        return key.startsWith(NODES) || key.startsWith(ADDRESS) || key.startsWith(FAILOVER);
    }

    // With a BE-only topology, only the resource's logical HDFS authority may own RPC overrides.
    private static List<String> storagePolicyService(Map<String, String> raw) {
        String fs = raw.getOrDefault("fs.defaultFS", "").trim();
        if (!validDefaultFs(fs, Set.of("hdfs"), null)) {
            return List.of();
        }
        String name = URI.create(fs).getRawAuthority();
        return name == null || name.contains(":") ? List.of() : List.of(name);
    }

    // The client also loads hdfs-site.xml from HADOOP_CONF_DIR. Use its declarations for
    // key ownership, but never expose the rest of the client defaults as statement properties.
    static Set<String> activeHaKeys(Map<String, String> raw, Map<String, String> xml, boolean forStoragePolicy) {
        if (raw.keySet().stream().noneMatch(HadoopUserConfigPolicy::isHaKey)) {
            return Set.of();
        }
        String services = raw.getOrDefault("dfs.nameservices", xml.get("dfs.nameservices"));
        Configuration site = null;
        if (services == null) {
            site = HdfsConfigBuilder.build(Map.of());
            services = site.get("dfs.nameservices");
        }
        Set<String> keys = new HashSet<>();
        List<String> names = services == null && forStoragePolicy
                ? storagePolicyService(raw) : HdfsPropertiesUtils.splitAndTrim(services);
        for (String service : names) {
            String nodesKey = NODES + service;
            if (services != null) {
                keys.add(FAILOVER + service);
                keys.add(nodesKey);
            }
            String nodes = raw.getOrDefault(nodesKey, xml.get(nodesKey));
            if (nodes == null) {
                if (site == null) {
                    site = HdfsConfigBuilder.build(Map.of());
                }
                nodes = site.get(nodesKey);
            }
            String prefix = ADDRESS + service + ".";
            if (nodes == null && forStoragePolicy) {
                // Only the receiving BE may know the nodes. Admit a single ID under this
                // nameservice and let select() validate the RPC address as usual.
                raw.keySet().stream().filter(key -> key.startsWith(prefix)
                        && NODE_ID.matcher(key.substring(prefix.length())).matches()).forEach(keys::add);
            }
            for (String node : HdfsPropertiesUtils.splitAndTrim(nodes)) {
                keys.add(prefix + node);
            }
        }
        return keys;
    }
}
