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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class HadoopClientOptions {
    private static final Set<String> HDFS_SCHEMES = Set.of("hdfs", "viewfs", "jfs");
    private static final Set<String> REMOTE_SCHEMES = Set.of("hdfs", "viewfs", "jfs", "oss");
    private static final String VIEWFS_MOUNT_PREFIX = "fs.viewfs.mounttable.";
    private static final Pattern VIEWFS_AUTHORITY = Pattern.compile("(?i)^viewfs://([^/]+)");
    // A table name may contain dots. Match the entry before inspecting its source path.
    private static final Pattern VIEWFS_ENTRY = Pattern.compile(
            "\\.(link(?:Merge)?(?=\\./)|link(?:Nfly|Regex)(?=\\.)|homedir$|linkFallback$|linkMergeSlash$)");
    private static final Pattern VIEWFS_CAPTURE = Pattern.compile("\\$(?:\\{\\w+}|\\w+)");

    private static final Set<String> HDFS_PROPERTY_KEYS = Set.of(
            "fs.defaultFS", "hadoop.username", "hadoop.security.authentication",
            "hadoop.kerberos.principal", "hadoop.kerberos.keytab");

    // SQL binds typed property aliases case-insensitively. Raw Hadoop configuration keys and
    // their variable suffixes (for example, nameservice IDs and mount paths) are case-sensitive.
    private static final Map<String, String> TYPED_STATEMENT_KEYS = Stream.concat(HDFS_PROPERTY_KEYS.stream(),
            Stream.of("oss.hdfs.fs.defaultFS", "fs.oss.endpoint", "fs.oss.region", "fs.oss.accessKeyId",
                    "fs.oss.accessKeySecret", "fs.oss.securityToken"))
            .collect(Collectors.toUnmodifiableMap(key -> key.toLowerCase(Locale.ROOT), key -> key));

    private static final Set<String> USER_CONFIG_KEYS = Set.of(
            "hadoop.security.auth_to_local",
            "hadoop.security.token.service.use_ip",
            "hadoop.rpc.protection",
            "hadoop.kerberos.min.seconds.before.relogin",
            "hadoop.kerberos.keytab.login.autorenewal.enabled",
            "dfs.nameservices",
            "dfs.namenode.rpc-address",
            "dfs.namenode.kerberos.principal",
            "dfs.namenode.kerberos.principal.pattern",
            "dfs.datanode.kerberos.principal",
            "dfs.data.transfer.protection",
            "dfs.encrypt.data.transfer",
            "dfs.encrypt.data.transfer.algorithm",
            "dfs.encrypt.data.transfer.cipher.suites",
            "dfs.encrypt.data.transfer.cipher.key.bitlength",
            "dfs.client.use.datanode.hostname",
            "dfs.client.socket-timeout",
            "dfs.datanode.socket.write.timeout",
            "dfs.domain.socket.path",
            "dfs.client.failover.max.attempts",
            "dfs.client.failover.sleep.base.millis",
            "dfs.client.failover.sleep.max.millis",
            "dfs.client.failover.connection.retries",
            "dfs.client.failover.connection.retries.on.timeouts",
            "dfs.client.failover.random.order",
            "dfs.replication",
            "dfs.blocksize");

    private static final List<String> USER_CONFIG_KEY_PREFIXES = List.of(
            "dfs.ha.namenodes.",
            "dfs.namenode.rpc-address.",
            "dfs.client.read.",
            "dfs.client.hedged.read.",
            "dfs.client.retry.",
            "dfs.client.failover.observer.",
            "dfs.client.block.write.",
            "juicefs.");

    private static final Map<String, String> IMPLEMENTATIONS = Map.of(
            "fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem",
            "fs.AbstractFileSystem.hdfs.impl", "org.apache.hadoop.fs.Hdfs",
            "fs.viewfs.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystem",
            "fs.AbstractFileSystem.viewfs.impl", "org.apache.hadoop.fs.viewfs.ViewFs",
            "fs.jfs.impl", "io.juicefs.JuiceFileSystem",
            "fs.AbstractFileSystem.jfs.impl", "io.juicefs.JuiceFS");

    private HadoopClientOptions() {
    }

    public static boolean isHdfsOption(String key, String value) {
        return isHdfsOption(key, value, Map.of());
    }

    public static boolean isHdfsOption(String key, String value, Map<String, String> options) {
        if (key == null || !key.equals(key.trim())) {
            return false;
        }
        String implementation = IMPLEMENTATIONS.get(key);
        if (implementation != null) {
            if (value == null || !implementation.equals(value.trim())) {
                throw new IllegalArgumentException("Unsupported filesystem implementation for property: " + key);
            }
            return true;
        }
        if (key.startsWith("dfs.client.failover.proxy.provider.")) {
            if (value == null || !value.trim().startsWith("org.apache.hadoop.hdfs.server.namenode.ha.")) {
                throw new IllegalArgumentException("Unsupported failover provider for property: " + key);
            }
            return true;
        }
        if (key.startsWith(VIEWFS_MOUNT_PREFIX)) {
            return isViewFsMountOption(key, value, options);
        }
        if (HDFS_PROPERTY_KEYS.contains(key) || USER_CONFIG_KEYS.contains(key)
                || USER_CONFIG_KEY_PREFIXES.stream().anyMatch(key::startsWith)) {
            return true;
        }
        return HDFS_SCHEMES.stream().anyMatch(scheme -> key.equals("fs." + scheme + ".impl.disable.cache"));
    }

    private static boolean isViewFsMountOption(String key, String value, Map<String, String> options) {
        Matcher entry = VIEWFS_ENTRY.matcher(key);
        // Like Hadoop, strip the complete selected table name before interpreting a link type.
        // Other tables may also be present in a shared configuration.
        int offset = viewFsEntryOffset(key, options);
        boolean matched = offset >= 0 ? entry.region(offset, key.length()).lookingAt()
                : entry.find(VIEWFS_MOUNT_PREFIX.length());
        if (!matched) {
            return false;
        }
        switch (entry.group(1)) {
            case "homedir":
                return true;
            case "linkMerge":
            case "linkNfly":
                for (String target : value.split(",", -1)) {
                    checkMountTarget(key, target);
                }
                break;
            case "linkRegex":
                // Hadoop substitutes captures before parsing the URI. Keep the original template in the config.
                checkMountTarget(key, VIEWFS_CAPTURE.matcher(value).replaceAll("capture"));
                break;
            default:
                // A single URI may itself contain commas.
                checkMountTarget(key, value);
        }
        return true;
    }

    private static int viewFsEntryOffset(String key, Map<String, String> options) {
        for (String name : List.of("uri", "file_path", "fs.defaultFS", "fs.defaultfs", "broker.fs.defaultFS")) {
            Matcher authority = VIEWFS_AUTHORITY.matcher(options.getOrDefault(name, ""));
            if (authority.find() && key.startsWith(VIEWFS_MOUNT_PREFIX + authority.group(1) + ".")) {
                return VIEWFS_MOUNT_PREFIX.length() + authority.group(1).length();
            }
        }
        String selector = options.get("fs.viewfs.mounttable.default.name.key");
        if (selector != null && key.startsWith(VIEWFS_MOUNT_PREFIX + selector + ".")) {
            return VIEWFS_MOUNT_PREFIX.length() + selector.length();
        }
        return -1;
    }

    private static void checkMountTarget(String key, String target) {
        if (remoteUri(target.trim(), HDFS_SCHEMES) == null) {
            throw new IllegalArgumentException("Unsupported mount target for property: " + key);
        }
    }

    public static boolean isOssClientOption(String key) {
        return key.startsWith("fs.oss.") && key.equals(key.trim()) && !key.equals("fs.oss.impl");
    }

    public static Map<String, String> forStatement(Map<String, String> properties) {
        Map<String, String> result = new LinkedHashMap<>();
        properties.forEach((name, value) -> {
            boolean broker = name.regionMatches(true, 0, "broker.", 0, 7);
            String key = broker ? name.substring(7) : name;
            if (!name.equals(name.trim()) || !key.equals(key.trim())) {
                return;
            }
            String lower = key.toLowerCase(Locale.ROOT);
            String canonicalKey = TYPED_STATEMENT_KEYS.get(lower);
            if (canonicalKey != null) {
                key = canonicalKey;
                name = broker ? "broker." + key : key;
            }
            if (lower.equals("fs.defaultfs") || lower.equals("oss.hdfs.fs.defaultfs")) {
                URI uri = remoteUri(value, REMOTE_SCHEMES);
                if (uri == null || (uri.getRawAuthority() == null && !"viewfs".equalsIgnoreCase(uri.getScheme()))) {
                    throw new IllegalArgumentException("Default filesystem must have a remote scheme and authority"
                            + " (authority is optional for ViewFS): " + name);
                }
            } else if (lower.equals("fs.default.name") || lower.equals("_hadoop_config_dir_")
                    || lower.equals("_storage_type_") || lower.endsWith(".config.resources")
                    || lower.startsWith("doris.fs.cache.key.")
                    || (lower.startsWith("fs.") && lower.endsWith(".support"))) {
                throw new IllegalArgumentException("Storage property is not allowed in this statement: " + name);
            } else if (lower.startsWith("fs.") || lower.startsWith("dfs.") || lower.startsWith("hadoop.")
                    || lower.startsWith("juicefs.")) {
                if (!isHdfsOption(key, value, properties) && !isOssClientOption(key)) {
                    return;
                }
            }
            result.put(name, value);
        });
        return result;
    }

    /** An authority-less ViewFS path selects the default mount table. */
    public static String defaultFsFromUri(URI uri) {
        if ("viewfs".equalsIgnoreCase(uri.getScheme()) && uri.getAuthority() == null) {
            return "viewfs:///";
        }
        return uri.getScheme() + "://" + uri.getAuthority();
    }

    public static boolean isRemoteHadoopUri(String location) {
        return remoteUri(location, REMOTE_SCHEMES) != null;
    }

    private static URI remoteUri(String location, Set<String> schemes) {
        try {
            URI uri = new URI(location);
            return !uri.isOpaque() && uri.getScheme() != null
                    && schemes.contains(uri.getScheme().toLowerCase(Locale.ROOT)) ? uri : null;
        } catch (URISyntaxException e) {
            return null;
        }
    }
}
