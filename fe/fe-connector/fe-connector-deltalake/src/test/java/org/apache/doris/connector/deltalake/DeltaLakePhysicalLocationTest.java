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

import org.apache.doris.connector.metastore.deltalake.uc.UnityCatalogProperties;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakePhysicalLocationTest {
    @TempDir
    Path directory;

    private DeltaLakeFileIO io(Map<String, String> properties) {
        Configuration conf = new Configuration(false);
        properties.forEach(conf::set);
        return new DeltaLakeFileIO(conf, new RecordingConnectorContext()) {
            @Override
            org.apache.hadoop.fs.FileSystem fileSystem(org.apache.hadoop.fs.Path path) {
                throw new AssertionError("Physical coordinates must not initialize a filesystem or request a grant");
            }
        };
    }

    @Test
    void fileAliasesUseRealPathAndMissingPathsFailClosed() throws Exception {
        Path table = Files.createDirectory(directory.resolve("table with spaces"));
        Path alias = Files.createSymbolicLink(directory.resolve("alias"), table);
        try (var io = io(Map.of())) {
            String expected = DeltaLakePhysicalLocation.of(table.toString(), io);
            Assertions.assertEquals(expected, DeltaLakePhysicalLocation.of("file://" + table + "/", io));
            Assertions.assertEquals(expected, DeltaLakePhysicalLocation.of("file:" + table + "/", io));
            Assertions.assertEquals(expected, DeltaLakePhysicalLocation.of(alias.toUri().toString(), io));
            Assertions.assertEquals(expected, DeltaLakePhysicalLocation.of(table + "/../table with spaces/", io));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakePhysicalLocation.of(directory.resolve("missing").toString(), io));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3", "s3a", "s3n"})
    void supportedS3SchemesShareCoordinatesWithoutChangingObjectNames(String scheme) throws Exception {
        try (var io = io(Map.of("fs.s3n.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))) {
            String expected = DeltaLakePhysicalLocation.of("s3://bucket/A%2Fb/Case", io);
            Assertions.assertEquals(expected, DeltaLakePhysicalLocation.of(scheme + "://bucket/A%2Fb/Case/", io));
            Assertions.assertNotEquals(expected, DeltaLakePhysicalLocation.of(scheme + "://bucket/A/b/Case", io));
            Assertions.assertNotEquals(expected, DeltaLakePhysicalLocation.of(scheme + "://bucket/A%2Fb/case", io));
        }
        try (var io = io(Map.of())) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakePhysicalLocation.of("s3n://bucket/t", io));
        }
    }

    @Test
    void endpointDomainUsesEffectiveBucketSettingsAndExcludesCredentials() throws Exception {
        String path = "s3://bucket/t";
        try (var first = io(Map.of("fs.s3a.endpoint", "HTTPS://MINIO.EXAMPLE:443/", "fs.s3a.access.key", "first"));
                var same = io(Map.of("fs.s3a.endpoint", "ignored", "fs.s3a.bucket.bucket.endpoint", "minio.example",
                        "fs.s3a.secret.key", "different"));
                var other = io(Map.of("fs.s3a.endpoint", "https://other.example"));
                var bucketOverride = io(Map.of("fs.s3a.endpoint", "https://minio.example",
                        "fs.s3a.bucket.bucket.endpoint", "https://other.example"));
                var userinfo = io(Map.of("fs.s3a.endpoint", "https://user:private-token@minio.example:443/"))) {
            String key = DeltaLakePhysicalLocation.of(path, first);
            Assertions.assertEquals(key, DeltaLakePhysicalLocation.of(path, same));
            Assertions.assertEquals(key, DeltaLakePhysicalLocation.of(path, userinfo));
            Assertions.assertNotEquals(key, DeltaLakePhysicalLocation.of(path, other));
            Assertions.assertEquals(DeltaLakePhysicalLocation.of(path, other),
                    DeltaLakePhysicalLocation.of(path, bucketOverride));
            Assertions.assertFalse(key.contains("private-token"));
            Assertions.assertFalse(key.contains("user"));
        }
    }

    @Test
    void endpointProtocolPortAndPathRemainPartOfStorageDomain() throws Exception {
        try (var bare = io(Map.of("fs.s3a.endpoint", "minio.example:9000",
                "fs.s3a.bucket.bucket.connection.ssl.enabled", "false"));
                var explicit = io(Map.of("fs.s3a.endpoint", "http://MINIO.EXAMPLE:9000/"));
                var tls = io(Map.of("fs.s3a.endpoint", "https://minio.example:9000"));
                var prefixed = io(Map.of("fs.s3a.endpoint", "http://minio.example:9000/other"));
                var bad = io(Map.of("fs.s3a.endpoint", "https://private-token@bad host"))) {
            String key = DeltaLakePhysicalLocation.of("s3a://bucket/t", bare);
            Assertions.assertEquals(key, DeltaLakePhysicalLocation.of("s3://bucket/t", explicit));
            Assertions.assertNotEquals(key, DeltaLakePhysicalLocation.of("s3://bucket/t", tls));
            Assertions.assertNotEquals(key, DeltaLakePhysicalLocation.of("s3://bucket/t", prefixed));
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakePhysicalLocation.of("s3://bucket/t", bad));
            Assertions.assertFalse(failure.toString().contains("private-token"));
            Assertions.assertNull(failure.getCause());
        }
    }

    private String s3Key(Map<String, String> properties) throws Exception {
        try (var io = io(properties)) {
            return DeltaLakePhysicalLocation.of("s3://bucket/A%2Fb/Case", io);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "s3.amazonaws.com", "s3-external-1.amazonaws.com",
            "s3.us-east-1.amazonaws.com", "s3-us-west-2.amazonaws.com", "s3.dualstack.eu-west-1.amazonaws.com",
            "s3-fips.us-east-1.amazonaws.com", "s3-fips.dualstack.us-east-1.amazonaws.com",
            "s3-fips-us-east-1.amazonaws.com", "s3-accelerate.amazonaws.com", "s3-accelerate.dualstack.amazonaws.com",
            "vpce-0123456789abcdef0-abc123.s3.us-east-1.vpce.amazonaws.com",
            "bucket.vpce-0123456789abcdef0-abc123.s3.us-east-1.vpce.amazonaws.com"})
    void officialCommercialEndpointsShareOneStorageRealm(String endpoint) throws Exception {
        Assertions.assertEquals(s3Key(Map.of()), s3Key(Map.of("fs.s3a.endpoint", endpoint)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"cn-north-1", "us-gov-west-1"})
    void regionalDefaultsAndOfficialEndpointsShareTheirOwnPartition(String region) throws Exception {
        String suffix = region.startsWith("cn-") ? ".amazonaws.com.cn" : ".amazonaws.com";
        String expected = s3Key(Map.of("fs.s3a.endpoint.region", region));
        for (String service : new String[] {"s3.", "s3-", "s3.dualstack.", "s3-fips.", "s3-fips.dualstack."}) {
            Assertions.assertEquals(expected, s3Key(Map.of("fs.s3a.endpoint", service + region + suffix)));
        }
        Assertions.assertNotEquals(s3Key(Map.of()), expected);
    }

    @Test
    void unknownPartitionsAndNonServiceEndpointsNeverAliasAws() throws Exception {
        String commercial = s3Key(Map.of());
        for (String endpoint : new String[] {"ec2.us-east-1.amazonaws.com", "s3.made-up-1.amazonaws.com",
                "s3.us-iso-east-1.amazonaws.com", "s3.cn-north-1.amazonaws.com", "proxy.example",
                "https://s3.amazonaws.com:9443", "https://s3.amazonaws.com/proxy", "minio.example:9000"}) {
            Assertions.assertNotEquals(commercial, s3Key(Map.of("fs.s3a.endpoint", endpoint)), endpoint);
        }
        Assertions.assertNotEquals(commercial, s3Key(Map.of("fs.s3a.endpoint.region", "future-unknown-1")));
        Assertions.assertNotEquals(s3Key(Map.of("fs.s3a.endpoint.region", "cn-north-1")),
                s3Key(Map.of("fs.s3a.endpoint.region", "us-gov-west-1")));
        Assertions.assertEquals(commercial, s3Key(Map.of("fs.s3a.endpoint", "http://s3.amazonaws.com:80/")));
        Assertions.assertEquals(commercial, s3Key(Map.of("fs.s3a.endpoint", "https://s3.amazonaws.com:443/")));
    }

    @Test
    void bucketRegionSslAndEndpointOverrideTheirGlobalDefaults() throws Exception {
        Assertions.assertEquals(s3Key(Map.of("fs.s3a.endpoint.region", "cn-north-1")), s3Key(Map.of(
                "fs.s3a.endpoint.region", "us-east-1", "fs.s3a.bucket.bucket.endpoint.region", "cn-north-1")));
        Assertions.assertEquals(s3Key(Map.of()), s3Key(Map.of("fs.s3a.endpoint", "minio.example:9000",
                "fs.s3a.bucket.bucket.endpoint", "s3.us-east-1.amazonaws.com")));
        Assertions.assertEquals(s3Key(Map.of("fs.s3a.endpoint", "http://proxy.example:80")), s3Key(Map.of(
                "fs.s3a.endpoint", "proxy.example:80", "fs.s3a.connection.ssl.enabled", "true",
                "fs.s3a.bucket.bucket.connection.ssl.enabled", "false")));
    }

    private Map<String, String> ha(String ns, String firstId, String first, String secondId, String second) {
        return Map.of("dfs.nameservices", ns, "dfs.ha.namenodes." + ns, firstId + "," + secondId,
                "dfs.client.failover.proxy.provider." + ns,
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
                "dfs.namenode.rpc-address." + ns + "." + firstId, first,
                "dfs.namenode.rpc-address." + ns + "." + secondId, second);
    }

    private String hdfsKey(String ns, Map<String, String> properties) throws Exception {
        try (var io = io(properties)) {
            return DeltaLakePhysicalLocation.of("hdfs://" + ns + "/warehouse/t", io);
        }
    }

    @Test
    void haUsesRpcTargetsRatherThanLogicalNamesOrNamenodeAliases() throws Exception {
        String first = hdfsKey("ns", ha("ns", "nn1", "HOST-A:9000", "nn2", "host-b:9000"));
        Assertions.assertEquals(first, hdfsKey("OtherNS", ha("OtherNS", "b", "host-b:9000", "a", "host-a:9000")));
        Assertions.assertNotEquals(first, hdfsKey("ns", ha("ns", "nn1", "other-a:9000", "nn2", "other-b:9000")));
        Assertions.assertEquals(hdfsKey("host", Map.of()), hdfsKey("HOST:8020", Map.of()));
        var duplicate = new java.util.HashMap<>(ha("ns", "nn1", "HOST-A:9000", "nn2", "host-b:9000"));
        duplicate.put("dfs.ha.namenodes.ns", "nn3,nn2,nn1");
        duplicate.put("dfs.namenode.rpc-address.ns.nn3", "host-b:9000");
        duplicate.put("dfs.client.failover.proxy.provider.ns",
                "org.apache.hadoop.hdfs.server.namenode.ha.RequestHedgingProxyProvider");
        Assertions.assertEquals(first, hdfsKey("ns", duplicate));
        Assertions.assertEquals(hdfsKey("host", Map.of()), hdfsKey("HOST", Map.of(
                "fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem",
                "hadoop.rpc.socket.factory.class.default", "org.apache.hadoop.net.StandardSocketFactory")));

    }

    @Test
    void incompleteStandardHaCannotInventAStorageRealm() throws Exception {
        var conf = new java.util.HashMap<>(ha("NS", "a", "host-a:9000", "b", "host-b:9000"));
        conf.remove("dfs.namenode.rpc-address.NS.a");
        conf.put("dfs.namenode.servicerpc-address.NS.a", "host-a:9000");
        Assertions.assertThrows(DorisConnectorException.class, () -> hdfsKey("NS", conf));
        conf.put("dfs.namenode.rpc-address.NS.a", "host-a");
        Assertions.assertThrows(DorisConnectorException.class, () -> hdfsKey("NS", conf));
        // The suffix and nameservice list are case-sensitive, just like the Hadoop client.
        Assertions.assertNotEquals(hdfsKey("NS", ha("NS", "a", "host-a:9000", "b", "host-b:9000")),
                hdfsKey("ns", ha("NS", "a", "host-a:9000", "b", "host-b:9000")));
        Assertions.assertEquals(hdfsKey("ns", Map.of()), hdfsKey("ns", Map.of("dfs.internal.nameservices", "ns")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.hdfs.impl", "dfs.client.failover.proxy.provider.ns",
            "dfs.client.failover.resolver.impl.ns", "hadoop.rpc.socket.factory.class.default",
            "hadoop.rpc.socket.factory.class.ClientProtocol", "hadoop.socks.server"})
    void opaqueClientRoutingIsIsolatedWithoutInitializingIt(String key) throws Exception {
        String route = key.equals("fs.hdfs.impl")
                ? "org.apache.hadoop.hdfs.ViewDistributedFileSystem" : "private-route";
        try (var first = io(Map.of(key, route)); var second = io(Map.of(key, route))) {
            String expected = DeltaLakePhysicalLocation.of("hdfs://ns/warehouse/t", first);
            Assertions.assertEquals(expected, DeltaLakePhysicalLocation.of("hdfs://ns/warehouse/t", first));
            Assertions.assertNotEquals(expected, DeltaLakePhysicalLocation.of("hdfs://ns/warehouse/t", second));
            Assertions.assertFalse(expected.contains("private-route"));
        }
    }

    @Test
    void auxiliaryHaPortsCannotBeMistakenForThePrimaryRpcRoute() throws Exception {
        var settings = new java.util.HashMap<>(ha("ns", "a", "host-a:9000", "b", "host-b:9000"));
        String primary = hdfsKey("ns", settings);
        settings.put("dfs.namenode.rpc-address.auxiliary-ports.ns.a", "9010,9011");
        try (var first = io(settings); var second = io(settings)) {
            String key = DeltaLakePhysicalLocation.of("hdfs://ns/warehouse/t", first);
            Assertions.assertNotEquals(primary, key);
            Assertions.assertNotEquals(key, DeltaLakePhysicalLocation.of("hdfs://ns/warehouse/t", second));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"viewfs", "webhdfs", "swebhdfs"})
    void virtualFilesystemsCannotShareAnUnqualifiedGlobalRealm(String scheme) throws Exception {
        try (var first = io(Map.of()); var second = io(Map.of())) {
            String path = scheme + "://ns/warehouse/t";
            Assertions.assertNotEquals(DeltaLakePhysicalLocation.of(path, first),
                    DeltaLakePhysicalLocation.of(path, second));
        }
    }

    @Test
    void vendedLocationUsesTheActualTransportConfigurationWithoutBorrowingCredentials() throws Exception {
        Map<String, String> transport = Map.of("fs.s3a.endpoint", "http://transport.example:9000",
                "fs.s3a.bucket.bucket.endpoint", "http://unused.example:9000");
        Configuration conf = new Configuration(false);
        transport.forEach(conf::set);
        var properties = new java.util.HashMap<>(transport);
        properties.put("deltalake.catalog.type", "uc");
        properties.put(UnityCatalogProperties.URI_KEY, "http://127.0.0.1:1");
        properties.put(UnityCatalogProperties.NAMESPACE, "main");
        properties.put(UnityCatalogProperties.TOKEN, "not-used");
        AtomicInteger grants = new AtomicInteger();
        try (var runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(properties),
                new RecordingConnectorContext());
                var clients = new DeltaLakeVendedFileIO.Clients(conf, new RecordingConnectorContext());
                var vended = new DeltaLakeVendedFileIO(clients, null, () -> {
                    grants.incrementAndGet();
                    throw new AssertionError("Location resolution must not request a storage grant");
                });
                var expected = io(Map.of("fs.s3a.endpoint", "http://transport.example:9000"))) {
            var reference = new DeltaLakeTableReference("s3://bucket/t", "registration", true);
            reference.vendedEngine = DeltaLakeEngine.create(vended);
            Assertions.assertEquals(DeltaLakePhysicalLocation.of(reference.path, expected),
                    DeltaLakePhysicalLocation.of(reference, runtime));
            Assertions.assertNotEquals(DeltaLakePhysicalLocation.of(reference.path, runtime.fileIO()),
                    DeltaLakePhysicalLocation.of(reference, runtime));
            Assertions.assertEquals(0, grants.get());
        }
    }

    @Test
    void nonS3AuthoritiesPreserveContainersAndLogicalNameservices() throws Exception {
        try (var io = io(Map.of())) {
            Assertions.assertNotEquals(DeltaLakePhysicalLocation.of("abfs://first@account.dfs.core.windows.net/t", io),
                    DeltaLakePhysicalLocation.of("abfs://second@account.dfs.core.windows.net/t", io));
            Assertions.assertNotEquals(DeltaLakePhysicalLocation.of("hdfs://first_namespace/t", io),
                    DeltaLakePhysicalLocation.of("hdfs://second_namespace/t", io));
        }
    }

    @Test
    void schemeLessPathsUseTheConfiguredFilesystemAuthority() throws Exception {
        try (var io = io(Map.of("fs.defaultFS", "hdfs://first"));
                var other = io(Map.of("fs.defaultFS", "hdfs://second"))) {
            Assertions.assertEquals(DeltaLakePhysicalLocation.of("/warehouse/t", io),
                    DeltaLakePhysicalLocation.of("hdfs://first/warehouse/t", io));
            Assertions.assertNotEquals(DeltaLakePhysicalLocation.of("/warehouse/t", io),
                    DeltaLakePhysicalLocation.of("/warehouse/t", other));
        }
    }
}
