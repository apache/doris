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

package org.apache.doris.datasource.paimon;

import com.sun.net.httpserver.HttpServer;
import org.apache.commons.io.IOUtils;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.OrcOptions;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.rest.RESTCatalog;
import org.apache.paimon.rest.requests.CreateTableRequest;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FormatTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class PaimonOrcLtzDefaultTest {
    private static final String LEGACY = OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key();
    private static final Identifier TABLE = Identifier.create("db", "events");

    @Test
    void persistPortableDefaultAndHonorOverrides(@TempDir Path warehouse) throws Exception {
        for (String catalogDefault : Arrays.asList(null, "true", "false")) {
            for (String tableOption : Arrays.asList(null, "true", "false")) {
                Options options = new Options();
                options.set("warehouse", warehouse.resolve(catalogDefault + "_" + tableOption).toUri().toString());
                if (catalogDefault != null) {
                    options.set(Catalog.TABLE_DEFAULT_OPTION_PREFIX + LEGACY, catalogDefault);
                }
                try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
                    catalog.createDatabase("db", false);
                    Schema.Builder builder = Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                            .column("local_ts", DataTypes.TIMESTAMP(3))
                            .primaryKey("id").comment("timestamp events").option("file.format", "orc");
                    if (tableOption != null) {
                        builder.option(LEGACY, tableOption);
                    }
                    Schema schema = builder.build();
                    PaimonMetadataOps.createTableWithOrcDefaults(catalog, TABLE, schema, false);
                    String expected = tableOption != null ? tableOption
                            : catalogDefault != null ? catalogDefault : "false";
                    Assertions.assertEquals(expected, storedOptions(catalog).get(LEGACY));
                    FileStoreTable table = (FileStoreTable) catalog.getTable(TABLE);
                    Assertions.assertEquals(schema.fields(), table.schema().fields());
                    Assertions.assertEquals(schema.primaryKeys(), table.schema().primaryKeys());
                    Assertions.assertEquals(schema.comment(), table.schema().comment());
                    Assertions.assertEquals("orc", storedOptions(catalog).get("file.format"));
                }
            }
        }
    }

    @Test
    void leaveExistingLegacyTablesUnchanged(@TempDir Path warehouse) throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            for (String oldOption : Arrays.asList(null, "true")) {
                Identifier id = Identifier.create("db", oldOption == null ? "implicit_legacy" : "explicit_legacy");
                Schema.Builder builder = Schema.newBuilder().column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                        .option("file.format", "orc");
                if (oldOption != null) {
                    builder.option(LEGACY, oldOption);
                }
                catalog.createTable(id, builder.build(), false);
                FileStoreTable before = (FileStoreTable) catalog.getTable(id);
                long schemaId = before.schema().id();
                PaimonMetadataOps.createTableWithOrcDefaults(catalog, id, builder.build(), true);
                Assertions.assertEquals(schemaId, ((FileStoreTable) catalog.getTable(id)).schema().id());
                catalog.alterTable(id, Collections.singletonList(
                        SchemaChange.setOption("snapshot.num-retained.max", "100")), false);
                Assertions.assertEquals(oldOption, ((FileStoreTable) catalog.getTable(id)).schema().options().get(LEGACY));
            }
        }
    }

    @Test
    void registerExistingStorageWithoutChangingEncoding(@TempDir Path warehouse) throws Exception {
        AtomicReference<String> requestBody = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestBody.set(IOUtils.toString(exchange.getRequestBody(), StandardCharsets.UTF_8));
            byte[] response = "{}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (java.io.OutputStream output = exchange.getResponseBody()) {
                output.write(response);
            }
        });
        server.start();
        try {
            Options options = new Options();
            options.set("uri", "http://127.0.0.1:" + server.getAddress().getPort());
            options.set("prefix", "test-prefix");
            options.set("token.provider", "bear");
            options.set("token", "test-token");
            try (RESTCatalog catalog = new RESTCatalog(CatalogContext.create(options), false)) {
                for (String format : Arrays.asList("orc", "parquet")) {
                    for (String legacy : Arrays.asList(null, "true", "false")) {
                        Path location = warehouse.resolve(format + "_" + legacy);
                        org.apache.paimon.fs.Path path = new org.apache.paimon.fs.Path(location.toUri());
                        FileSystemSchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
                        Schema.Builder stored = Schema.newBuilder().column("id", DataTypes.INT())
                                .option("file.format", format);
                        if (legacy != null) {
                            stored.option(LEGACY, legacy);
                        }
                        long schemaId = manager.createTable(stored.build()).id();
                        Schema supplied = Schema.newBuilder().column("id", DataTypes.INT())
                                .option("path", path.toString()).option("file.format", format).build();
                        // Exercise RESTCatalog's real existing-location validation before its HTTP request.
                        PaimonMetadataOps.createTableWithOrcDefaults(catalog,
                                Identifier.create("db", format + "_" + legacy), supplied, false);
                        Assertions.assertNotNull(requestBody.get());
                        Assertions.assertEquals(schemaId, manager.latest().get().id());
                        Assertions.assertEquals(legacy, manager.latest().get().options().get(LEGACY));
                    }
                }
                Path location = warehouse.resolve("new_external_storage");
                PaimonMetadataOps.createTableWithOrcDefaults(catalog,
                        Identifier.create("db", "new_external_storage"),
                        Schema.newBuilder().column("id", DataTypes.INT())
                                .option("path", location.toUri().toString()).build(), false);
                Assertions.assertTrue(requestBody.get().contains(LEGACY));
                Assertions.assertTrue(requestBody.get().contains("false"));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void registerInheritedPathAndHonorStatementPathPrecedence(@TempDir Path warehouse) throws Exception {
        try (RestProbe probe = new RestProbe()) {
            for (String format : Arrays.asList("orc", "parquet")) {
                Path location = warehouse.resolve("inherited_" + format);
                org.apache.paimon.fs.Path path = new org.apache.paimon.fs.Path(location.toUri());
                FileSystemSchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
                long schemaId = manager.createTable(Schema.newBuilder().column("id", DataTypes.INT())
                        .option("file.format", format).build()).id();
                try (RESTCatalog catalog = probe.catalog(Collections.singletonMap("table-default.path", path.toString()))) {
                    probe.reset();
                    PaimonMetadataOps.createTableWithOrcDefaults(catalog,
                            TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                            .option("file.format", format).build(), false);
                    Assertions.assertEquals(1, probe.posts.get());
                    Assertions.assertFalse(probe.body.get().contains(LEGACY));
                    Assertions.assertEquals(schemaId, manager.latest().get().id());
                    Assertions.assertNull(manager.latest().get().options().get(LEGACY));

                    probe.reset();
                    PaimonMetadataOps.createTableWithOrcDefaults(catalog,
                            TABLE, Schema.newBuilder().column("id", DataTypes.INT())
                            .option("file.format", format)
                            .option("path", warehouse.resolve("new_" + format).toUri().toString()).build(), false);
                    Assertions.assertEquals(1, probe.posts.get());
                    Assertions.assertTrue(probe.body.get().contains(LEGACY));
                    Assertions.assertTrue(probe.body.get().contains("false"));
                    Assertions.assertEquals(schemaId, manager.latest().get().id());
                }
            }
        }
    }

    @Test
    void schemaProbeFollowsTheEffectiveTableType(@TempDir Path warehouse) throws Exception {
        byte[] marker = "unrelated format table sidecar".getBytes(StandardCharsets.UTF_8);
        try (RestProbe probe = new RestProbe()) {
            int index = 0;
            for (String catalogType : Arrays.asList("table", "format-table")) {
                for (String statementType : Arrays.asList(null, "table", "format-table")) {
                    Path location = warehouse.resolve("type_" + index++);
                    String effectiveType = statementType == null ? catalogType : statementType;
                    Path sidecar = location.resolve("schema/schema-0");
                    if (effectiveType.equals("format-table")) {
                        Files.createDirectories(sidecar.getParent());
                        Files.write(sidecar, marker);
                    } else {
                        FileSystemSchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(),
                                new org.apache.paimon.fs.Path(location.toUri()));
                        manager.createTable(Schema.newBuilder().column("id", DataTypes.INT())
                                .option("type", "table").option("file.format", "orc").build());
                    }
                    try (RESTCatalog catalog = probe.catalog(Collections.singletonMap("table-default.type", catalogType))) {
                        Schema.Builder schema = Schema.newBuilder().column("id", DataTypes.INT())
                                .option("path", location.toUri().toString()).option("file.format", "orc");
                        if (statementType != null) {
                            schema.option("type", statementType);
                        }
                        probe.reset();
                        PaimonMetadataOps.createTableWithOrcDefaults(catalog, TABLE, schema.build(), false);
                        Assertions.assertEquals(1, probe.posts.get());
                        if (effectiveType.equals("format-table")) {
                            Assertions.assertArrayEquals(marker, Files.readAllBytes(sidecar));
                        }
                        Assertions.assertFalse(probe.body.get().contains(LEGACY));
                    }
                }
            }
        }
    }

    private static final class RestProbe implements AutoCloseable {
        private final AtomicReference<String> body = new AtomicReference<>();
        private final AtomicInteger posts = new AtomicInteger();
        private final HttpServer server;

        private RestProbe() throws Exception {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                if (exchange.getRequestMethod().equals("POST")) {
                    body.set(IOUtils.toString(exchange.getRequestBody(), StandardCharsets.UTF_8));
                    posts.incrementAndGet();
                }
                byte[] response = "{}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                try (java.io.OutputStream output = exchange.getResponseBody()) {
                    output.write(response);
                }
            });
            server.start();
        }

        private RESTCatalog catalog(Map<String, String> defaults) {
            Options options = Options.fromMap(new HashMap<>(defaults));
            options.set("uri", "http://127.0.0.1:" + server.getAddress().getPort());
            options.set("prefix", "test-prefix");
            options.set("token.provider", "bear");
            options.set("token", "test-token");
            return new RESTCatalog(CatalogContext.create(options), false);
        }

        private void reset() {
            body.set(null);
            posts.set(0);
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    @Test
    void portableDefaultPreservesInstantsAcrossJvmTimeZones(@TempDir Path warehouse) throws Exception {
        // Session time zones cannot expose the SDK's dependency on the JVM default time zone.
        runJvm(warehouse, "UTC", "write");
        runJvm(warehouse, "Asia/Shanghai", "read");
    }

    @Test
    void restFormatTablePreservesLegacyOrcInstant(@TempDir Path warehouse) throws Exception {
        runJvm(warehouse, "Asia/Shanghai", "register-legacy");
    }

    private static void verifyLegacyRegistration(Path warehouse) throws Exception {
        Path directory = Files.createDirectory(warehouse.resolve("raw"));
        FileIO io = LocalFileIO.create();
        Timestamp instant = writeLegacyOrc(directory, io);
        try (RestProbe probe = new RestProbe(); RESTCatalog catalog = probe.catalog(Collections.emptyMap())) {
            Schema schema = Schema.newBuilder().column("ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                    .option("path", directory.toUri().toString()).option("type", "format-table")
                    .option("file.format", "orc").option("format-type", "orc").build();
            PaimonMetadataOps.createTableWithOrcDefaults(catalog, TABLE, schema, false);
            Schema registered = JsonSerdeUtil.fromJson(probe.body.get(), CreateTableRequest.class).getSchema();
            FormatTable table = FormatTable.builder().fileIO(io).identifier(TABLE).rowType(registered.rowType())
                    .partitionKeys(registered.partitionKeys()).location(registered.options().get("path"))
                    .format(FormatTable.Format.ORC).options(registered.options()).build();
            assertLegacyInstant(table, instant);
        }
    }

    static Timestamp writeLegacyOrc(Path directory, FileIO io) throws Exception {
        RowType rowType = RowType.of(new DataType[] {DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)},
                new String[] {"ltz"});
        Timestamp instant = Timestamp.fromInstant(Instant.parse("2024-07-15T02:30:00.123456Z"));
        org.apache.paimon.fs.Path file = new org.apache.paimon.fs.Path(directory.resolve("events.orc").toUri());
        FileFormat legacy = FileFormat.fromIdentifier("orc", Options.fromMap(Collections.singletonMap(LEGACY, "true")));
        try (PositionOutputStream out = io.newOutputStream(file, false);
                FormatWriter writer = legacy.createWriterFactory(rowType).create(out, "NONE")) {
            writer.addElement(GenericRow.of(instant));
        }
        return instant;
    }

    static void assertLegacyInstant(FormatTable table, Timestamp instant) throws Exception {
        ReadBuilder builder = table.newReadBuilder();
        List<Split> splits = builder.newScan().plan().splits();
        Assertions.assertEquals(1, splits.size());
        try (RecordReader<InternalRow> reader = builder.newRead().createReader(splits.get(0))) {
            RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
            try {
                Assertions.assertEquals(instant.toMicros(), batch.next().getTimestamp(0, 6).toMicros());
            } finally {
                batch.releaseBatch();
            }
        }
    }

    static void runJvm(Path warehouse, String zone, String action) throws Exception {
        Path log = warehouse.resolve(action + ".log");
        Process process = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-Duser.timezone=" + zone, "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                PaimonOrcLtzDefaultTest.class.getName(), action, warehouse.toString())
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            Assertions.assertTrue(process.waitFor(60, TimeUnit.SECONDS), "ORC " + action + " timed out");
            Assertions.assertEquals(0, process.exitValue(),
                    new String(Files.readAllBytes(log), StandardCharsets.UTF_8));
        } finally {
            process.destroyForcibly();
        }
    }

    public static void main(String[] args) throws Exception {
        Path warehouse = Paths.get(args[1]);
        if ("register-legacy".equals(args[0])) {
            verifyLegacyRegistration(warehouse);
            return;
        }
        if ("register-legacy-hms".equals(args[0])) {
            PaimonHmsOrcLtzDefaultTest.verifyLegacyRegistration(warehouse);
            return;
        }
        Options catalogOptions = new Options();
        catalogOptions.set("warehouse", warehouse.resolve("catalog").toUri().toString());
        Instant[] instants = {Instant.parse("2024-01-15T02:30:00.123456Z"),
                Instant.parse("2024-07-15T02:30:00.654321Z"), Instant.parse("1969-12-31T23:59:59Z"),
                Instant.parse("2023-11-05T08:30:00.123456Z"), Instant.parse("2023-11-05T09:30:00.654321Z")};
        LocalDateTime civil = LocalDateTime.parse("2024-03-10T02:30:00.123456");
        RowType rowType = RowType.of(new DataType[] {DataTypes.INT(), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6),
                DataTypes.TIMESTAMP(6)}, new String[] {"id", "ltz", "ntz"});
        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(catalogOptions))) {
            if ("write".equals(args[0])) {
                catalog.createDatabase("db", false);
                PaimonMetadataOps.createTableWithOrcDefaults(catalog, TABLE,
                        new Schema(rowType.getFields(), Collections.emptyList(), Collections.emptyList(),
                                new HashMap<>(Collections.singletonMap("file.format", "orc")), ""), false);
            }
            FileFormat format = FileFormat.fromIdentifier("orc", Options.fromMap(storedOptions(catalog)));
            FileIO io = LocalFileIO.create();
            org.apache.paimon.fs.Path file = new org.apache.paimon.fs.Path(warehouse.resolve("events.orc").toUri());
            if ("write".equals(args[0])) {
                try (PositionOutputStream out = io.newOutputStream(file, true);
                        FormatWriter writer = format.createWriterFactory(rowType).create(out, "NONE")) {
                    for (int i = 0; i < instants.length; i++) {
                        writer.addElement(GenericRow.of(i, Timestamp.fromInstant(instants[i]),
                                Timestamp.fromLocalDateTime(civil)));
                    }
                    writer.addElement(GenericRow.of(instants.length, null, null));
                }
            } else {
                int count = 0;
                try (FileRecordReader<InternalRow> reader = format.createReaderFactory(
                        rowType, rowType, Collections.emptyList()).createReader(new FormatReaderContext(
                                io, file, io.getFileSize(file), null, new ReadBatchSizer()))) {
                    for (FileRecordIterator<InternalRow> batch; (batch = reader.readBatch()) != null;) {
                        try {
                            for (InternalRow row; (row = batch.next()) != null;) {
                                int id = row.getInt(0);
                                if (id == instants.length) {
                                    Assertions.assertTrue(row.isNullAt(1));
                                    Assertions.assertTrue(row.isNullAt(2));
                                } else {
                                    long expected = instants[id].getEpochSecond() * 1_000_000
                                            + instants[id].getNano() / 1000;
                                    Assertions.assertEquals(expected, row.getTimestamp(1, 6).toMicros());
                                    Assertions.assertEquals(civil, row.getTimestamp(2, 6).toLocalDateTime());
                                }
                                count++;
                            }
                        } finally {
                            batch.releaseBatch();
                        }
                    }
                }
                Assertions.assertEquals(instants.length + 1, count);
            }
        }
    }

    private static Map<String, String> storedOptions(Catalog catalog) throws Exception {
        FileStoreTable table = (FileStoreTable) catalog.getTable(TABLE);
        return new FileSystemSchemaManager(table.fileIO(), table.location()).latest().get().options();
    }
}
