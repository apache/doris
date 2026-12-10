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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.engine.Engine;
import org.apache.hadoop.fs.Path;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.regions.RegionMetadata;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Storage coordinates only: never include credentials or a catalog's logical table name. */
final class DeltaLakePhysicalLocation {
    private static final Set<String> AWS_PARTITIONS = Set.of("aws", "aws-cn", "aws-us-gov");
    // Some SDK-enumerated regions have no endpoint metadata. They must remain opaque,
    // rather than using PartitionMetadata's regex/default fallback for arbitrary text.
    private static final Map<String, String> AWS_REGIONS = Region.regions().stream().map(Region::metadata)
            .filter(Objects::nonNull).filter(region -> AWS_PARTITIONS.contains(region.partition().id()))
            .collect(Collectors.toUnmodifiableMap(RegionMetadata::id, region -> region.partition().id()));
    private static final String HA_PACKAGE = "org.apache.hadoop.hdfs.server.namenode.ha.";
    // Opaque client routing cannot establish equivalence across independently configured clients.
    // Weak identity keys neither retain closed FileIOs nor depend on credentials/configuration dumps.
    private static final Cache<FileIO, UUID> ROUTE_DOMAINS = Caffeine.newBuilder().weakKeys().build();

    private DeltaLakePhysicalLocation() {
    }

    static String of(DeltaLakeTableReference reference, DeltaLakeRuntime runtime) {
        Engine engine = runtime.engine(reference);
        // Use the actual transport configuration, including UC vended FileIO, without borrowing a grant.
        FileIO io = engine instanceof DeltaLakeEngine delta ? delta.fileIO() : runtime.fileIO();
        return of(reference.path, io);
    }

    static String of(String location, FileIO io) {
        try {
            URI uri = new Path(location).makeQualified(
                    URI.create(io.getConf("fs.defaultFS").orElse("file:///")), new Path("/")).toUri();
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            if ("file".equals(scheme)) {
                return java.nio.file.Path.of(uri).toRealPath().toUri().toString();
            }
            if (Set.of("s3", "s3a", "s3n").contains(scheme)) {
                String bucket = uri.getHost();
                if (bucket == null) {
                    throw new IllegalArgumentException("Invalid S3 bucket authority");
                }
                if ("s3n".equals(scheme) && !"org.apache.hadoop.fs.s3a.S3AFileSystem"
                        .equals(io.getConf("fs.s3n.impl").orElse(""))) {
                    throw new DorisConnectorException("Delta Lake s3n requires the S3A filesystem implementation");
                }
                String path = new URI("s3", null, bucket, uri.getPort(), uri.getPath(), null, null).toString();
                return qualified(endpoint(io, bucket), path);
            }
            // Azure's container@account is a storage coordinate, not credential userinfo.
            if (Set.of("abfs", "abfss", "wasb", "wasbs").contains(scheme)) {
                return uri.toString();
            }
            if (uri.getUserInfo() != null || (uri.getAuthority() != null && uri.getAuthority().contains("@"))) {
                throw new IllegalArgumentException("Credential-bearing filesystem location");
            }
            if ("hdfs".equals(scheme)) {
                return hdfs(uri, io);
            }
            // viewfs/webhdfs and custom schemes may route the same URI to different storage.
            return qualified(isolated(io), uri.toString());
        } catch (IOException | IllegalArgumentException | URISyntaxException failure) {
            // Malformed configuration may contain userinfo; never expose it in the error chain.
            throw new DorisConnectorException("Cannot resolve Delta Lake physical table location");
        }
    }

    private static String qualified(String domain, String path) {
        return domain.length() + ":" + domain + path;
    }

    private static String isolated(FileIO io) {
        return "client:" + ROUTE_DOMAINS.get(io, ignored -> UUID.randomUUID());
    }

    private static String s3Conf(FileIO io, String bucket, String key, String defaultValue) {
        return io.getConf("fs.s3a.bucket." + bucket + "." + key)
                .orElseGet(() -> io.getConf("fs.s3a." + key).orElse(defaultValue)).trim();
    }

    private static String endpoint(FileIO io, String bucket) throws URISyntaxException {
        String configured = s3Conf(io, bucket, "endpoint", "");
        if (configured.isEmpty()) {
            String region = s3Conf(io, bucket, "endpoint.region", "");
            // No endpoint/region is the S3A commercial default; unknown regions stay opaque.
            return region.isEmpty() ? "aws" : AWS_REGIONS.getOrDefault(region,
                    "aws-region:" + UUID.nameUUIDFromBytes(region.getBytes(StandardCharsets.UTF_8)));
        }
        boolean ssl = Boolean.parseBoolean(s3Conf(io, bucket, "connection.ssl.enabled", "true"));
        URI uri = new URI(configured.contains("://") ? configured : (ssl ? "https://" : "http://") + configured);
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        if (uri.getHost() == null || !("https".equals(scheme) || "http".equals(scheme))
                || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("Invalid S3 endpoint");
        }
        String host = uri.getHost().toLowerCase(Locale.ROOT);
        int port = uri.getPort();
        if (("https".equals(scheme) && port == 443) || ("http".equals(scheme) && port == 80)) {
            port = -1;
        }
        String path = uri.getPath();
        if (port == -1 && (path == null || path.isEmpty() || "/".equals(path))) {
            String partition = awsEndpoint(host);
            if (partition != null) {
                return partition;
            }
        }
        return new URI(scheme, null, host, port, "/".equals(path) ? null : path, null, null).toString();
    }

    private static String awsEndpoint(String host) {
        if (Set.of("s3.amazonaws.com", "s3-external-1.amazonaws.com", "s3-accelerate.amazonaws.com",
                "s3-accelerate.dualstack.amazonaws.com").contains(host)) {
            return "aws";
        }
        for (var region : AWS_REGIONS.entrySet()) {
            if (region.getKey().endsWith("global")) {
                continue;
            }
            String suffix = region.getKey() + ("aws-cn".equals(region.getValue())
                    ? ".amazonaws.com.cn" : ".amazonaws.com");
            for (String prefix : List.of("s3.", "s3-", "s3.dualstack.", "s3-fips.",
                    "s3-fips-", "s3-fips.dualstack.")) {
                if (host.equals(prefix + suffix)) {
                    return region.getValue();
                }
            }
            // Only S3 bucket interface endpoints, not accesspoint/control or arbitrary AWS hosts.
            if (host.matches("(?:bucket\\.)?vpce-[a-z0-9]+-[a-z0-9-]+\\.s3\\."
                    + Pattern.quote(region.getKey()) + "\\.vpce\\."
                    + ("aws-cn".equals(region.getValue()) ? "amazonaws\\.com\\.cn" : "amazonaws\\.com"))) {
                return region.getValue();
            }
        }
        return null;
    }

    private static String hdfs(URI uri, FileIO io) throws URISyntaxException {
        String ns = uri.getHost() == null ? uri.getAuthority() : uri.getHost();
        if (ns == null) {
            throw new DorisConnectorException("Cannot resolve Delta Lake HDFS client authority");
        }
        String provider = io.getConf("dfs.client.failover.proxy.provider." + ns).orElse("").trim();
        if (opaqueHdfs(io, ns) || (!provider.isEmpty() && !Set.of(HA_PACKAGE + "ConfiguredFailoverProxyProvider",
                HA_PACKAGE + "RequestHedgingProxyProvider").contains(provider))) {
            return qualified(isolated(io), uri.toString());
        }
        Set<String> nameservices = csv(io.getConf("dfs.nameservices").orElse(""));
        if (!provider.isEmpty() || !csv(io.getConf("dfs.ha.namenodes." + ns).orElse("")).isEmpty()) {
            if (provider.isEmpty() || !nameservices.contains(ns)
                    || (uri.getPort() != -1 && uri.getPort() != 8020)) {
                throw new DorisConnectorException("Cannot resolve Delta Lake HDFS standard HA client routing");
            }
            Set<String> ids = csv(io.getConf("dfs.ha.namenodes." + ns).orElse(""));
            Set<String> targets = new TreeSet<>();
            // Hadoop also supports the no-NN-suffix address when no alias IDs are configured.
            for (String id : ids.isEmpty() ? Set.of("") : ids) {
                String suffix = ns + (id.isEmpty() ? "" : "." + id);
                // Hadoop can replace this RPC port with a randomly chosen auxiliary port.
                if (io.getConf("dfs.namenode.rpc-address.auxiliary-ports." + suffix)
                        .filter(value -> !value.isBlank()).isPresent()) {
                    return qualified(isolated(io), uri.toString());
                }
                String address = io.getConf("dfs.namenode.rpc-address." + suffix).orElse("").trim();
                if (address.isEmpty()) {
                    throw new DorisConnectorException(
                            "Cannot resolve Delta Lake HDFS standard HA: missing RPC address");
                }
                targets.add(rpcAddress(address, -1));
            }
            return qualified("hdfs-ha:" + String.join(",", targets), uri.getRawPath());
        }
        return qualified("hdfs:" + rpcAddress(uri.getAuthority(), 8020), uri.getRawPath());
    }

    private static Set<String> csv(String value) {
        return Arrays.stream(value.split(",")).map(String::trim).filter(part -> !part.isEmpty())
                .collect(Collectors.toSet());
    }

    private static boolean opaqueHdfs(FileIO io, String ns) {
        if (!"org.apache.hadoop.hdfs.DistributedFileSystem".equals(
                io.getConf("fs.hdfs.impl").orElse("org.apache.hadoop.hdfs.DistributedFileSystem"))) {
            return true;
        }
        String socket = io.getConf("hadoop.rpc.socket.factory.class.ClientProtocol").filter(value -> !value.isBlank())
                .orElseGet(() -> io.getConf("hadoop.rpc.socket.factory.class.default")
                        .orElse("org.apache.hadoop.net.StandardSocketFactory"));
        return !"org.apache.hadoop.net.StandardSocketFactory".equals(socket)
                || io.getConf("hadoop.socks.server").filter(value -> !value.isBlank()).isPresent()
                || io.getConf("dfs.client.failover.resolver.impl." + ns).isPresent()
                || Boolean.parseBoolean(io.getConf("dfs.client.failover.resolve-needed." + ns).orElse("false"))
                || Boolean.parseBoolean(io.getConf("dfs.client.failover.lazy.resolved").orElse("false"));
    }

    private static String rpcAddress(String address, int defaultPort) throws URISyntaxException {
        URI parsed = new URI("hdfs://" + address);
        String host = parsed.getHost();
        int port = parsed.getPort();
        if (host == null && address.matches("[A-Za-z0-9_.-]+(?::[0-9]+)?")) {
            int separator = address.indexOf(':');
            host = separator < 0 ? address : address.substring(0, separator);
            port = separator < 0 ? -1 : Integer.parseInt(address.substring(separator + 1));
        }
        if (port == -1) {
            port = defaultPort;
        }
        if (host == null || port < 1 || port > 65535 || parsed.getUserInfo() != null
                || (parsed.getPath() != null && !parsed.getPath().isEmpty())
                || parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
            throw new DorisConnectorException("Cannot resolve Delta Lake HDFS client RPC address and port");
        }
        return host.toLowerCase(Locale.ROOT) + ":" + port;
    }
}
