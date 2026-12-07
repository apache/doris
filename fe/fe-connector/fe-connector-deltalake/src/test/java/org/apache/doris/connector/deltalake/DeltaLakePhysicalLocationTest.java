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
