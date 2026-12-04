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

package org.apache.doris.datasource.property.metastore;

import org.apache.doris.common.Config;
import org.apache.doris.datasource.property.storage.HdfsProperties;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTSessionCatalog;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadTableResponseParser;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SerializationUtil;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class IcebergGcsXmlFileIOTest {
    @ParameterizedTest
    @ValueSource(strings = {"", "io-impl", "iceberg.rest.io-impl"})
    void effectiveXmlConfigurationReachesTheRealRestFileIO(String alias, @TempDir Path temp) throws Exception {
        Path metadata = temp.resolve("metadata.json");
        Files.write(metadata, "fixture-metadata".getBytes(StandardCharsets.UTF_8));
        Path resource = temp.resolve("gcs-site.xml");
        Configuration xml = new Configuration(false);
        xml.set("fs.gs.impl", LocalGcsFileSystem.class.getName());
        xml.setBoolean("fs.gs.impl.disable.cache", true);
        xml.set("fs.gs.fixture.identity", "fixture-xml");
        try (OutputStream output = Files.newOutputStream(resource)) {
            xml.writeXml(output);
        }
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/config", exchange -> {
            // HttpExchange is not AutoCloseable on this module's Java 8 API surface.
            try {
                byte[] body = "{\"defaults\":{},\"overrides\":{}}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.start();
        String previousConfigDir = Config.hadoop_config_dir;
        try {
            // The release loader resolves resource names relative to its configured directory.
            Config.hadoop_config_dir = temp.toString() + "/";
            Map<String, String> raw = new HashMap<>(ImmutableMap.of("iceberg.catalog.type", "rest",
                    "iceberg.rest.uri", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "warehouse", "opaque-warehouse", "rest.auth.type", "none",
                    "fs.defaultFS", "hdfs://fixture-namenode/", "hadoop.config.resources", resource.getFileName().toString()));
            if (!alias.isEmpty()) {
                raw.put(alias, ResolvingFileIO.class.getName());
            }
            HdfsProperties hdfs = new HdfsProperties(raw);
            hdfs.initNormalizeAndCheckProps();
            IcebergRestProperties properties = new IcebergRestProperties(raw);
            properties.initNormalizeAndCheckProps();
            try (RESTCatalog catalog = (RESTCatalog) properties.initializeCatalog("fixture", ImmutableList.of(hdfs))) {
                Field sessionField = RESTCatalog.class.getDeclaredField("sessionCatalog");
                sessionField.setAccessible(true);
                Object wrapper = sessionField.get(catalog);
                Field delegateField = wrapper.getClass().getDeclaredField("delegate");
                delegateField.setAccessible(true);
                RESTSessionCatalog session = (RESTSessionCatalog) delegateField.get(wrapper);
                Field ioField = RESTSessionCatalog.class.getDeclaredField("io");
                ioField.setAccessible(true);
                FileIO actual = (FileIO) ioField.get(session);
                ResolvingFileIO resolver = Assertions.assertInstanceOf(ResolvingFileIO.class, actual);
                String location = new org.apache.hadoop.fs.Path("gs", "fixture-bucket", metadata.toString()).toString();
                // Check before opening: a broken route must not consult operator ADC or a real bucket.
                Assertions.assertEquals("org.apache.iceberg.hadoop.HadoopFileIO",
                        resolver.ioClass(location).getName());
                try (FileIO restored = SerializationUtil.deserializeFromBytes(
                        SerializationUtil.serializeToBytes(actual))) {
                    HadoopInputFile input = Assertions.assertInstanceOf(HadoopInputFile.class,
                            restored.newInputFile(location));
                    try (FileSystem fs = input.getFileSystem(); SeekableInputStream stream = input.newStream()) {
                        Assertions.assertInstanceOf(LocalGcsFileSystem.class, fs);
                        Assertions.assertEquals("fixture-xml", fs.getConf().get("fs.gs.fixture.identity"));
                        Assertions.assertEquals("fixture-metadata", new String(ByteStreams.toByteArray(stream),
                                StandardCharsets.UTF_8));
                    }
                }
            }
        } finally {
            Config.hadoop_config_dir = previousConfigDir;
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"hadoop,none,none,hadoop", "hadoop,generic,none,native", "generic,hadoop,none,hadoop",
            "none,none,none,native", "generic,none,none,native", "generic,generic,hadoop,hadoop",
            "hadoop,hadoop,generic,native", "none,hadoop,none,hadoop"})
    void restConfigPrecedenceSelectsTheEffectiveFileIO(String defaults, String client, String overrides,
            String expected, @TempDir Path temp) throws Exception {
        Path metadata = temp.resolve("metadata.json");
        Files.write(metadata, "server-default-metadata".getBytes(StandardCharsets.UTF_8));
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/config", exchange -> {
            try {
                String json = "{\"defaults\":" + ioConfig(defaults) + ",\"overrides\":" + ioConfig(overrides) + "}";
                byte[] body = json.getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            Map<String, String> raw = new HashMap<>(ImmutableMap.of("iceberg.catalog.type", "rest",
                    "iceberg.rest.uri", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "warehouse", "opaque-warehouse", "rest.auth.type", "none"));
            if (!"none".equals(client)) {
                raw.put("io-impl", ioName(client));
            }
            IcebergRestProperties properties = new IcebergRestProperties(raw);
            properties.initNormalizeAndCheckProps();
            Configuration conf = new Configuration(false);
            conf.set("fs.s3a.impl", LocalS3aFileSystem.class.getName());
            conf.setBoolean("fs.s3a.impl.disable.cache", true);
            Map<String, String> options = new HashMap<>(raw);
            options.putAll(properties.getIcebergRestCatalogProperties());
            properties.toFileIOProperties(ImmutableList.of(), options, conf);
            try (RESTSessionCatalog session = properties.buildRestSessionCatalog("fixture", options, conf)) {
                Field ioField = RESTSessionCatalog.class.getDeclaredField("io");
                ioField.setAccessible(true);
                FileIO actual = (FileIO) ioField.get(session);
                if ("native".equals(expected)) {
                    Assertions.assertInstanceOf(NativeGcsResolvingFileIO.class, actual);
                } else {
                    // A server's Hadoop choice must retain its XML-only identity for s3a metadata.
                    Assertions.assertInstanceOf(HadoopFileIO.class, actual);
                    String location = new org.apache.hadoop.fs.Path("s3a", "fixture-bucket", metadata.toString()).toString();
                    HadoopInputFile input = (HadoopInputFile) actual.newInputFile(location);
                    try (FileSystem fs = input.getFileSystem(); SeekableInputStream stream = input.newStream()) {
                        Assertions.assertInstanceOf(LocalS3aFileSystem.class, fs);
                        Assertions.assertEquals("server-default-metadata", new String(ByteStreams.toByteArray(stream),
                                StandardCharsets.UTF_8));
                    }
                }
            }
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "generic", "custom"})
    void tableFileIOHonorsOverridesReceivesScopedCredentialsAndCloses(String tableChoice) throws Exception {
        TrackingResolver.closes.set(0);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        Schema schema = new Schema(Types.NestedField.required(1, "value", Types.IntegerType.get()));
        TableMetadata metadata = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), "gs://fixture-bucket/table", ImmutableMap.of());
        LoadTableResponse.Builder response = LoadTableResponse.builder().withTableMetadata(metadata)
                .addConfig("gcs.project-id", "fixture-project").addConfig("gcs.service.host", endpoint)
                .addCredential(ImmutableCredential.builder().prefix("gs://fixture-bucket/")
                        .putAllConfig(ImmutableMap.of("gcs.oauth2.token", "fixture-table-token")).build());
        if (!"none".equals(tableChoice)) {
            response.addConfig("io-impl", "generic".equals(tableChoice)
                    ? ResolvingFileIO.class.getName() : TrackingResolver.class.getName());
        }
        byte[] tableResponse = LoadTableResponseParser.toJson(response.build()).getBytes(StandardCharsets.UTF_8);
        server.createContext("/v1/config", exchange -> {
            try {
                byte[] body = ("{\"defaults\":{\"io-impl\":\"" + TrackingResolver.class.getName()
                        + "\"},\"overrides\":{}}").getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.createContext("/v1/namespaces/fixture_db/tables/fixture_table", exchange -> {
            try {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, tableResponse.length);
                exchange.getResponseBody().write(tableResponse);
            } finally {
                exchange.close();
            }
        });
        AtomicInteger reads = new AtomicInteger();
        server.createContext("/", exchange -> {
            try {
                if (!"Bearer fixture-table-token".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                reads.incrementAndGet();
                exchange.sendResponseHeaders(200, 1);
                exchange.getResponseBody().write(42);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            IcebergRestProperties properties = new IcebergRestProperties(
                    ImmutableMap.of("iceberg.rest.uri", endpoint, "rest.auth.type", "none"));
            properties.initNormalizeAndCheckProps();
            FileIO tableIO;
            Table table;
            int expectedCloses;
            try (RESTSessionCatalog session = properties.buildRestSessionCatalog("fixture",
                    properties.getIcebergRestCatalogProperties(), new Configuration(false))) {
                table = session.loadTable(SessionCatalog.SessionContext.createEmpty(),
                        TableIdentifier.of("fixture_db", "fixture_table"));
                tableIO = table.io();
                Assertions.assertEquals("generic".equals(tableChoice) ? NativeGcsResolvingFileIO.class
                        : TrackingResolver.class, tableIO.getClass());
                // The SDK must still attach table credentials after our post-merge FileIO factory runs.
                try (SeekableInputStream stream = tableIO.newInputFile("gs://fixture-bucket/object", 1).newStream()) {
                    Assertions.assertEquals(42, stream.read());
                }
                Assertions.assertEquals(1, reads.get());
                // ResolvingFileIO.initialize also calls close; count only the subsequent owner shutdowns.
                expectedCloses = TrackingResolver.closes.get() + ("generic".equals(tableChoice) ? 1 : 2);
            }
            // The SDK tracker closes table IOs through Caffeine's asynchronous removal listener.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                // Keep table operations strongly reachable until their explicit tracker shutdown completes.
                Assertions.assertSame(tableIO, table.io());
                Assertions.assertEquals(expectedCloses, TrackingResolver.closes.get());
                Assertions.assertThrows(IllegalStateException.class,
                        () -> tableIO.newInputFile("gs://fixture-bucket/object", 1));
            });
        } finally {
            server.stop(0);
        }
    }

    public static class TrackingResolver extends NativeGcsResolvingFileIO {
        private static final AtomicInteger closes = new AtomicInteger();

        @Override
        public void close() {
            super.close();
            closes.incrementAndGet();
        }
    }

    private static String ioName(String choice) {
        return "hadoop".equals(choice) ? HadoopFileIO.class.getName() : ResolvingFileIO.class.getName();
    }

    private static String ioConfig(String choice) {
        return "none".equals(choice) ? "{}" : "{\"io-impl\":\"" + ioName(choice) + "\"}";
    }

    public static class LocalS3aFileSystem extends RawLocalFileSystem {
        @Override
        public URI getUri() {
            return URI.create("s3a://fixture-bucket/");
        }
    }

    public static class LocalGcsFileSystem extends RawLocalFileSystem {
        @Override
        public URI getUri() {
            return URI.create("gs://fixture-bucket/");
        }
    }
}
