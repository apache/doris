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
import java.util.StringTokenizer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class HadoopClientOptions {
    private static final Set<String> HDFS_SCHEMES = Set.of("hdfs", "viewfs", "jfs");
    private static final Set<String> REMOTE_SCHEMES = Set.of("hdfs", "viewfs", "jfs", "oss");
    private static final Set<String> ADDITIONAL_EXPORT_SCHEMES = Set.of(
            "webhdfs", "swebhdfs", "abfss", "wasbs", "gs", "obs", "s3a", "ftp");
    private static final String VIEWFS_MOUNT_PREFIX = "fs.viewfs.mounttable.";
    private static final Pattern HADOOP_ROOT = Pattern.compile("(?i)^(?:viewfs|hdfs):/(?:/[^/?#]+)?");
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
        return isHdfsOption(key, value, null);
    }

    public static boolean isHdfsOption(String key, String value, String viewFsTable) {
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
            return isViewFsMountOption(key, value, viewFsTable);
        }
        if (HDFS_PROPERTY_KEYS.contains(key) || USER_CONFIG_KEYS.contains(key)
                || USER_CONFIG_KEY_PREFIXES.stream().anyMatch(key::startsWith)) {
            return true;
        }
        return HDFS_SCHEMES.stream().anyMatch(scheme -> key.equals("fs." + scheme + ".impl.disable.cache"));
    }

    public static boolean isViewFsMountKey(String key) {
        return key.startsWith(VIEWFS_MOUNT_PREFIX) && !key.equals("fs.viewfs.mounttable.default.name.key");
    }

    /** Parse only the filesystem part. A path may contain literal spaces, glob patterns or percent signs. */
    public static URI fileSystemRoot(String path) {
        Matcher root = HADOOP_ROOT.matcher(path);
        return root.find() ? URI.create(root.group()) : null;
    }

    /** Bind direct file statements before BrokerDesc constructs the provider. */
    public static void bindViewFsRoot(Map<String, String> properties, List<String> paths) {
        String root = null;
        for (String path : paths) {
            URI uri = fileSystemRoot(path);
            if (uri == null || !"viewfs".equalsIgnoreCase(uri.getScheme())) {
                return;
            }
            // A LOAD can span filesystems. Table names are case-sensitive, unlike URI hosts.
            String current = defaultFsFromUri(uri);
            if (root != null && !root.equals(current)) {
                return;
            }
            root = current;
        }
        if (root != null) {
            properties.put("fs.defaultFS", root);
        }
    }

    /** A qualified path takes precedence over the default, including an unnamed viewfs:/// path. */
    public static URI fileSystemUri(Map<String, String> options, String defaultFs) {
        for (Map.Entry<String, String> option : options.entrySet()) {
            if ("uri".equalsIgnoreCase(option.getKey()) || "file_path".equalsIgnoreCase(option.getKey())) {
                URI root = fileSystemRoot(option.getValue());
                if (root != null) {
                    return root;
                }
            }
        }
        return defaultFs == null ? null : fileSystemRoot(defaultFs.trim());
    }

    public static String viewFsTable(Map<String, String> options) {
        String defaultFs = options.entrySet().stream()
                .filter(e -> "fs.defaultFS".equalsIgnoreCase(e.getKey())
                        || "broker.fs.defaultFS".equalsIgnoreCase(e.getKey()))
                .map(Map.Entry::getValue).findFirst().orElse(null);
        URI uri = fileSystemUri(options, defaultFs);
        if (uri != null && "viewfs".equalsIgnoreCase(uri.getScheme()) && uri.getAuthority() != null) {
            return uri.getAuthority();
        }
        return options.get("fs.viewfs.mounttable.default.name.key");
    }

    private static boolean isViewFsMountOption(String key, String value, String table) {
        if (table == null || !key.startsWith(VIEWFS_MOUNT_PREFIX + table + ".")) {
            return isMountCandidate(key, value, false);
        }
        // Hadoop strips the whole selected table name before reading the entry type.
        Matcher entry = VIEWFS_ENTRY.matcher(key).region(VIEWFS_MOUNT_PREFIX.length() + table.length(), key.length());
        if (!entry.lookingAt()) {
            return false;
        }
        if (!validMountValue(entry.group(1), value)) {
            throw new IllegalArgumentException("Unsupported mount target for property: " + key);
        }
        return true;
    }

    private static boolean isMountCandidate(String key, String value, boolean unboundStatement) {
        Matcher entry = VIEWFS_ENTRY.matcher(key);
        if (!entry.find(VIEWFS_MOUNT_PREFIX.length())) {
            return false;
        }
        // Before binding, even a slash can be part of the decoded table name. For other
        // tables in a shared configuration, don't reinterpret tokens in a mount source.
        int slash = unboundStatement ? -1 : key.indexOf('/', entry.end());
        do {
            if (validMountValue(entry.group(1), value)) {
                return true;
            }
        } while (entry.find() && (slash < 0 || entry.start() < slash));
        throw new IllegalArgumentException("Unsupported mount target for property: " + key);
    }

    private static boolean validMountValue(String type, String value) {
        switch (type) {
            case "homedir":
                return true;
            case "linkMerge":
            case "linkNfly":
                // Hadoop's StringUtils.getStrings ignores empty fields between delimiters.
                StringTokenizer targets = new StringTokenizer(value, ",");
                if (!targets.hasMoreTokens()) {
                    return false;
                }
                while (targets.hasMoreTokens()) {
                    if (remoteUri(targets.nextToken().trim(), HDFS_SCHEMES) == null) {
                        return false;
                    }
                }
                return true;
            case "linkRegex":
                // Hadoop substitutes captures before parsing the URI. Preserve the original template.
                value = VIEWFS_CAPTURE.matcher(value).replaceAll("capture");
                break;
            default:
                // A single URI may itself contain commas.
                break;
        }
        return remoteUri(value.trim(), HDFS_SCHEMES) != null;
    }

    public static boolean isOssClientOption(String key) {
        return key.startsWith("fs.oss.") && key.equals(key.trim()) && !key.equals("fs.oss.impl");
    }

    public static Map<String, String> forStatement(Map<String, String> properties) {
        return forStatement(properties, null);
    }

    /** Direct Hadoop exports may repeat the destination filesystem as fs.defaultFS. */
    public static Map<String, String> forHdfsExport(Map<String, String> properties, String destination) {
        URI uri = remoteUri(destination, ADDITIONAL_EXPORT_SCHEMES);
        // Keep the complete authority, including the container in abfss://container@account.
        String root = uri != null && uri.getRawAuthority() != null
                ? uri.getScheme() + "://" + uri.getRawAuthority() : null;
        return forStatement(properties, root);
    }

    private static boolean validDefaultFs(String value, String exportRoot) {
        if (exportRoot != null && (value.equals(exportRoot) || value.equals(exportRoot + "/"))) {
            return true;
        }
        URI uri = remoteUri(value, REMOTE_SCHEMES);
        return uri != null && (uri.getRawAuthority() != null || "viewfs".equalsIgnoreCase(uri.getScheme()));
    }

    private static Map<String, String> forStatement(Map<String, String> properties, String exportRoot) {
        // SQL options precede path binding and resource resolution. Check that a mount has
        // a valid interpretation here. The provider validates its exact type after binding.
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
                value = value.trim();
                if (!validDefaultFs(value, name.equals("fs.defaultFS") ? exportRoot : null)) {
                    throw new IllegalArgumentException("Default filesystem must have a remote scheme and authority"
                            + " (authority is optional for ViewFS): " + name);
                }
            } else if (lower.equals("fs.default.name") || lower.equals("_hadoop_config_dir_")
                    || lower.equals("_storage_type_") || lower.endsWith(".config.resources")
                    || lower.startsWith("doris.fs.cache.key.")
                    || (lower.startsWith("fs.") && lower.endsWith(".support"))) {
                throw new IllegalArgumentException("Storage property is not allowed in this statement: " + name);
            } else if (key.startsWith(VIEWFS_MOUNT_PREFIX)) {
                if (!isMountCandidate(key, value, true)) {
                    return;
                }
            } else if (lower.startsWith("fs.") || lower.startsWith("dfs.") || lower.startsWith("hadoop.")
                    || lower.startsWith("juicefs.")) {
                if (!isHdfsOption(key, value) && !isOssClientOption(key)) {
                    return;
                }
            }
            result.put(name, value);
        });
        return result;
    }

    /** An authority-less ViewFS path selects the default mount table. */
    public static String defaultFsFromUri(URI uri) {
        if ("viewfs".equalsIgnoreCase(uri.getScheme())) {
            return uri.getRawAuthority() == null ? "viewfs:///" : uri.getScheme() + "://" + uri.getRawAuthority();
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
