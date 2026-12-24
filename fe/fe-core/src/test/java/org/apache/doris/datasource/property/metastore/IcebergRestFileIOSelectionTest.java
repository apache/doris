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

import org.apache.doris.datasource.property.storage.StorageProperties;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

class IcebergRestFileIOSelectionTest {
    private static final String HADOOP = HadoopFileIO.class.getName();
    private static final String GENERIC = ResolvingFileIO.class.getName();
    private static final String NATIVE = NativeGcsResolvingFileIO.class.getName();
    private static final String CUSTOM = CustomFileIO.class.getName();
    private static final TableIdentifier TABLE = TableIdentifier.of("fixture_db", "fixture_table");

    @ParameterizedTest
    @MethodSource("fileIOChoices")
    void honorsRestFileIOPrecedence(String serverDefault, String client, String serverOverride, String expected)
            throws Exception {
        Map<String, String> raw = new HashMap<>();
        if (client != null) {
            raw.put("iceberg.rest.io-impl", client);
        }
        withCatalog(setting(serverDefault), setting(serverOverride), raw, ImmutableMap.of(), ImmutableList.of(), catalog -> {
            FileIO io = catalog.loadTable(TABLE).io();
            Assertions.assertEquals(expected, io.getClass().getName());
            if (io instanceof ResolvingFileIO) {
                Assertions.assertEquals("org.apache.iceberg.aws.s3.S3FileIO",
                        ((ResolvingFileIO) io).ioClass("s3a://fixture-bucket/metadata.json").getName());
            }
        });
    }

    private static Stream<Arguments> fileIOChoices() {
        return Stream.of(
                Arguments.of(HADOOP, null, null, HADOOP),
                Arguments.of(CUSTOM, null, null, CUSTOM),
                Arguments.of(GENERIC, null, null, NATIVE),
                Arguments.of(null, null, null, NATIVE),
                Arguments.of(HADOOP, GENERIC, null, NATIVE),
                Arguments.of(HADOOP, CUSTOM, null, CUSTOM),
                Arguments.of(null, GENERIC, HADOOP, HADOOP),
                Arguments.of(null, HADOOP, GENERIC, NATIVE));
    }

    @ParameterizedTest
    @MethodSource("tableFileIOChoices")
    void honorsTableFileIOConfiguration(String catalogChoice, String tableChoice, String expected) throws Exception {
        withCatalog(setting(catalogChoice), ImmutableMap.of(), ImmutableMap.of(), setting(tableChoice),
                ImmutableList.of(), catalog -> Assertions.assertEquals(expected,
                        catalog.loadTable(TABLE).io().getClass().getName()));
    }

    private static Stream<Arguments> tableFileIOChoices() {
        return Stream.of(Arguments.of(HADOOP, GENERIC, NATIVE), Arguments.of(GENERIC, HADOOP, HADOOP),
                Arguments.of(GENERIC, CUSTOM, CUSTOM));
    }

    @Test
    void forwardsTableCredentialsToTheSelectedResolver() throws Exception {
        Map<String, String> token = ImmutableMap.of("gcs.oauth2.token", "fixture-token");
        Map<String, Object> credential = ImmutableMap.of("prefix", "gs://fixture-bucket/private/", "config", token);
        withCatalog(ImmutableMap.of(), ImmutableMap.of(), ImmutableMap.of(), ImmutableMap.of(),
                ImmutableList.of(credential), catalog -> {
                    FileIO io = catalog.loadTable(TABLE).io();
                    Assertions.assertInstanceOf(NativeGcsResolvingFileIO.class, io);
                    ResolvingFileIO resolver = (ResolvingFileIO) io;
                    Assertions.assertEquals(1, resolver.credentials().size());
                    Assertions.assertEquals(token, resolver.credentials().get(0).config());
                    Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO",
                            resolver.ioClass("gs://fixture-bucket/private/metadata.json").getName());
                });
    }

    @Test
    void defaultResolverKeepsHmacOutsideVendedCredentialScopes() throws Exception {
        Map<String, String> raw = ImmutableMap.of("gs.endpoint", "https://storage.googleapis.com",
                "gs.access_key", "fixture-key", "gs.secret_key", "fixture-secret");
        Map<String, Object> credential = ImmutableMap.of("prefix", "gs://fixture-bucket/private/",
                "config", ImmutableMap.of("gcs.oauth2.token", "fixture-token"));
        withCatalog(ImmutableMap.of(), ImmutableMap.of(), raw, ImmutableMap.of(), ImmutableList.of(credential), catalog -> {
            FileIO original = catalog.loadTable(TABLE).io();
            Assertions.assertInstanceOf(NativeGcsResolvingFileIO.class, original);
            try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original))) {
                Assertions.assertEquals(HADOOP, restored.ioClass("gs://fixture-bucket/public/metadata.json").getName());
                Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO",
                        restored.ioClass("gs://fixture-bucket/private/metadata.json").getName());
            }
        });
    }

    private static Map<String, String> setting(String value) {
        return value == null ? ImmutableMap.of() : ImmutableMap.of("io-impl", value);
    }

    private static void withCatalog(Map<String, String> defaults, Map<String, String> overrides,
            Map<String, String> raw, Map<String, String> tableConfig, List<Map<String, Object>> credentials,
            Consumer<Catalog> check) throws Exception {
        Schema schema = new Schema(Types.NestedField.required(1, "value", Types.StringType.get()));
        TableMetadata metadata = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), "s3a://fixture-bucket/table", ImmutableMap.of());
        byte[] configResponse = JsonUtil.mapper().writeValueAsBytes(
                ImmutableMap.of("defaults", defaults, "overrides", overrides));
        byte[] tableResponse = JsonUtil.mapper().writeValueAsBytes(ImmutableMap.of(
                "metadata-location", "s3a://fixture-bucket/table/metadata.json",
                "metadata", JsonUtil.mapper().readTree(TableMetadataParser.toJson(metadata)),
                "config", tableConfig, "storage-credentials", credentials));
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/config", exchange -> {
            try (java.io.Closeable closer = exchange::close) {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, configResponse.length);
                exchange.getResponseBody().write(configResponse);
            }
        });
        server.createContext("/v1/namespaces/fixture_db/tables/fixture_table", exchange -> {
            try (java.io.Closeable closer = exchange::close) {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, tableResponse.length);
                exchange.getResponseBody().write(tableResponse);
            }
        });
        server.start();
        Map<String, String> properties = new HashMap<>(raw);
        properties.put("iceberg.rest.uri", "http://127.0.0.1:" + server.getAddress().getPort());
        IcebergRestProperties rest = new IcebergRestProperties(properties);
        try {
            rest.initNormalizeAndCheckProps();
            Catalog catalog = rest.initCatalog("fixture", new HashMap<>(properties), StorageProperties.createAll(raw));
            check.accept(catalog);
        } finally {
            rest.closeRestSessionCatalog();
            server.stop(0);
        }
    }

    public static class CustomFileIO extends HadoopFileIO {
    }
}
