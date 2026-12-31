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

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import com.fasterxml.jackson.databind.JsonNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.defaults.engine.DefaultParquetHandler;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class DeltaLakeV2CheckpointTest extends DeltaLakeWriteTestBase {
    private void createV2() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.checkpointPolicy", "v2", "delta.feature.domainMetadata", "supported"), null);
    }

    private JsonNode pointer() throws IOException {
        return JSON.readTree(Files.readString(table.resolve("_delta_log/_last_checkpoint")));
    }

    private static Map<String, Object> add(String name) {
        return Map.of("add", Map.of("path", name, "partitionValues", Map.of(), "size", 11L,
                "modificationTime", 1L, "dataChange", true, "stats", "{\"numRecords\":3}"));
    }

    private Set<String> active(Snapshot snapshot) throws IOException {
        Set<String> files = new HashSet<>();
        DeltaKernelCompat.visitFiles(runtime.engine, snapshot, file -> true, file -> {
            Assertions.assertTrue(files.add(file.getPath()));
            return true;
        });
        return files;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void reconstructsTransactionsDomainsAndOnlyLatestFilesWithNoOlderLogs(boolean parquet) throws Exception {
        createV2();
        log(1, add("a.parquet"), Map.of("txn", Map.of("appId", "stream", "version", 4)),
                Map.of("domainMetadata", Map.of("domain", "writer", "configuration", "old", "removed", false)));
        log(2, add("b.parquet"), Map.of("txn", Map.of("appId", "stream", "version", 5)),
                Map.of("domainMetadata", Map.of("domain", "writer", "configuration", "new", "removed", false)));
        log(3, add("c.parquet"), Map.of("remove", Map.of("path", "a.parquet", "dataChange", true,
                "deletionTimestamp", System.currentTimeMillis())));
        DeltaLakeV2Checkpoint.write(runtime.engine, latest(), 1, parquet);
        Path manifest = v2Manifest(3);
        Assertions.assertTrue(manifest.toString().endsWith(parquet ? ".parquet" : ".json"));
        if (parquet) {
            // Inspect the physical footer: a projected Kernel read synthesizes missing fields.
            try (var file = ParquetFileReader.open(HadoopInputFile.fromPath(
                    new org.apache.hadoop.fs.Path(manifest.toUri()), new Configuration()))) {
                var schema = file.getFooter().getFileMetaData().getSchema();
                Assertions.assertTrue(schema.getType("add").asGroupType().containsField("path"));
                Assertions.assertTrue(schema.getType("remove").asGroupType().containsField("path"));
            }
        }
        Assertions.assertEquals(2, pointer().get("numOfAddFiles").asLong());
        Assertions.assertEquals(Files.size(manifest), pointer().at("/v2Checkpoint/sizeInBytes").asLong());
        try (var parts = Files.list(manifest.getParent().resolve("_sidecars"))) {
            Assertions.assertEquals(2, parts.filter(path -> path.toString().endsWith(".parquet")).count());
        }
        for (int v = 0; v < 3; v++) {
            Files.delete(version(v));
        }
        Snapshot reloaded = latest();
        Assertions.assertEquals(Optional.of(3L), reloaded.getLogSegment().getCheckpointVersionOpt());
        Assertions.assertEquals(Set.of("b.parquet", "c.parquet"), active(reloaded));
        Assertions.assertEquals(Optional.of(5L), reloaded.getLatestTransactionVersion(runtime.engine, "stream"));
        Assertions.assertEquals(Optional.of("new"), reloaded.getDomainMetadata("writer"));

        log(4, add("d.parquet"));
        DeltaLakeV2Checkpoint.write(runtime.engine, latest(), 100, false);
        List<String> lines = Files.readAllLines(v2Manifest(4));
        Assertions.assertEquals(1, lines.stream().filter(line -> line.contains("\"checkpointMetadata\"")).count());
        Assertions.assertTrue(lines.stream().noneMatch(line -> line.contains("\"commitInfo\"")
                || line.contains("\"cdc\"") || line.startsWith("{\"add\"") || line.startsWith("{\"remove\"")));
        JsonNode tags = JSON.readTree(lines.get(0)).at("/checkpointMetadata/tags");
        Assertions.assertEquals("4", tags.get("sidecarNumActions").asText());
        Assertions.assertEquals("3", tags.get("numOfAddFiles").asText());
        Assertions.assertEquals(Set.of("b.parquet", "c.parquet", "d.parquet"), active(latest()));
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,true", "false,false"})
    void respectsStatisticsSwitchesAndUsesPhysicalPartitionNames(boolean json, boolean structured) throws Exception {
        StructType schema = new StructType().add("amount", new DecimalType(25, 4)).add("p", IntegerType.INTEGER);
        DeltaKernelCompat.createTable(runtime.engine, location, schema,
                DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of("delta.checkpointPolicy", "v2",
                        "delta.columnMapping.mode", "name", "delta.checkpoint.writeStatsAsStruct",
                        Boolean.toString(structured), "delta.checkpoint.writeStatsAsJson", Boolean.toString(json)),
                null);
        Snapshot base = latest();
        String amount = base.getSchema().get("amount").getMetadata().getString("delta.columnMapping.physicalName");
        String key = base.getSchema().get("p").getMetadata().getString("delta.columnMapping.physicalName");
        String stats = JSON.writeValueAsString(Map.of("numRecords", 7L, "minValues",
                Map.of(amount, new BigDecimal("1234567890123456789.1200")), "nullCount", Map.of(amount, 1)));
        log(1, Map.of("add", Map.of("path", "a.parquet", "partitionValues", Map.of(key, "42"),
                "size", 12L, "dataChange", true, "modificationTime", 5L, "stats", stats,
                "clusteringProvider", "liquid", "baseRowId", 9L, "defaultRowCommitVersion", 1L)));
        DeltaLakeV2Checkpoint.write(runtime.engine, latest(), 10, false);
        Path manifest = v2Manifest(1);
        String path = Files.readAllLines(manifest).stream().map(line -> {
            try {
                return JSON.readTree(line);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }).filter(node -> node.has("sidecar")).findFirst().orElseThrow().at("/sidecar/path").asText();
        var file = runtime.engine.getFileSystemClient().getFileStatus(
                location + "/_delta_log/_sidecars/" + path);
        StructType add = AddFile.FULL_SCHEMA.add("clusteringProvider", StringType.STRING)
                .add("stats_parsed", new StructType().add("numRecords", LongType.LONG)
                        .add("minValues", new StructType().add(amount, new DecimalType(25, 4))))
                .add("partitionValues_parsed", new StructType().add(key, IntegerType.INTEGER));
        try (var batches = runtime.engine.getParquetHandler().readParquetFiles(
                Utils.singletonCloseableIterator(file), new StructType().add("add", add), Optional.empty())) {
            Assertions.assertTrue(batches.hasNext());
            ColumnVector vector = batches.next().getData().getColumnVector(0);
            Assertions.assertEquals(9L, vector.getChild(add.indexOf("baseRowId")).getLong(0));
            Assertions.assertEquals("liquid", vector.getChild(add.indexOf("clusteringProvider")).getString(0));
            ColumnVector raw = vector.getChild(add.indexOf("stats"));
            ColumnVector parsed = vector.getChild(add.indexOf("stats_parsed"));
            ColumnVector partition = vector.getChild(add.indexOf("partitionValues_parsed"));
            Assertions.assertEquals(json, !raw.isNullAt(0));
            Assertions.assertEquals(structured, !parsed.isNullAt(0));
            Assertions.assertEquals(structured, !partition.isNullAt(0));
            if (json) {
                Assertions.assertEquals(stats, raw.getString(0));
            }
            if (structured) {
                Assertions.assertEquals(7, parsed.getChild(0).getLong(0));
                Assertions.assertEquals(new BigDecimal("1234567890123456789.1200"),
                        parsed.getChild(1).getChild(0).getDecimal(0));
                Assertions.assertEquals(42, partition.getChild(0).getInt(0));
            }
        }
        Files.delete(version(0));
        Assertions.assertEquals(Set.of("a.parquet"), active(latest()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"classic", "v2"})
    void preservesProlepticDateBoundsForMetadataDelete(String policy) throws Exception {
        StructType schema = new StructType().add("d", DateType.DATE)
                .add("nested", new StructType().add("d", DateType.DATE));
        DeltaKernelCompat.createTable(runtime.engine, location, schema, DataLayoutSpec.noDataLayout(),
                Map.of("delta.checkpointPolicy", policy, "delta.checkpoint.writeStatsAsStruct", "true",
                        "delta.checkpoint.writeStatsAsJson", "false"), null);
        String day = "1582-10-10";
        var bounds = Map.of("d", day, "nested", Map.of("d", day));
        String stats = JSON.writeValueAsString(Map.of("numRecords", 1, "minValues", bounds, "maxValues", bounds,
                "nullCount", Map.of("d", 0, "nested", Map.of("d", 0))));
        log(1, Map.of("add", Map.of("path", "a.parquet", "partitionValues", Map.of(),
                "size", 10L, "modificationTime", 1L, "dataChange", true, "stats", stats)));
        if ("classic".equals(policy)) {
            DeltaKernelCompat.writeClassicCheckpoint(runtime.engine, latest());
        } else {
            DeltaLakeV2Checkpoint.write(runtime.engine, latest());
        }
        Files.delete(version(0));
        Snapshot reloaded = latest();
        Assertions.assertEquals(Optional.of(1L), reloaded.getLogSegment().getCheckpointVersionOpt());
        var recovered = new java.util.ArrayList<String>();
        DeltaKernelCompat.visitFiles(runtime.engine, reloaded, file -> true,
                file -> recovered.add(file.getStatsJson().orElseThrow()));
        Assertions.assertEquals(1, recovered.size());
        Assertions.assertEquals(JSON.readTree(stats), JSON.readTree(recovered.get(0)));
        var column = new ConnectorColumnRef("d", ConnectorType.of("DATE"));
        for (String date : List.of(day, "1582-10-20")) {
            var equals = new ConnectorComparison(ConnectorComparison.Operator.EQ, column,
                    ConnectorLiteral.ofDate(LocalDate.parse(date)));
            var proof = new DeltaLakeMetadataDelete(reloaded, ZoneOffset.UTC, equals);
            var selection = DeltaKernelCompat.metadataDelete(runtime.engine, reloaded, proof, () -> false);
            Assertions.assertEquals(day.equals(date) ? 1L : 0L, selection.orElseThrow().affectedRows());
        }
    }

    @Test
    void emptyCheckpointHasNoSidecars() throws Exception {
        createV2();
        DeltaLakeV2Checkpoint.write(runtime.engine, latest(), 1, false);
        Path manifest = v2Manifest(0);
        // The Kernel can create the directory when the table is initialized.
        Path sidecars = manifest.getParent().resolve("_sidecars");
        if (Files.exists(sidecars)) {
            try (var entries = Files.list(sidecars)) {
                Assertions.assertTrue(entries.findAny().isEmpty());
            }
        }
        Assertions.assertTrue(Files.readAllLines(manifest).stream().noneMatch(line -> line.contains("\"sidecar\"")));
        Assertions.assertEquals(0, pointer().get("numOfAddFiles").asLong());
        Assertions.assertEquals(3, Files.readAllLines(manifest).size());
    }

    @Test
    void classicStructuredCheckpointDoesNotRequireTheV2Feature() throws Exception {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.checkpoint.writeStatsAsStruct", "true", "delta.checkpoint.writeStatsAsJson", "false"),
                null);
        log(1, add("retained.parquet"));
        DeltaKernelCompat.writeClassicCheckpoint(runtime.engine, latest());
        Assertions.assertFalse(pointer().has("v2Checkpoint"));
        Files.delete(version(0));
        Assertions.assertEquals(Set.of("retained.parquet"), active(latest()));
        Assertions.assertEquals(Optional.of(1L), latest().getLogSegment().getCheckpointVersionOpt());
    }

    @Test
    void refusesClassicProtocolBeforeWriting() throws Exception {
        Snapshot snapshot = create();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeV2Checkpoint.write(runtime.engine, snapshot));
        Assertions.assertFalse(Files.exists(table.resolve("_delta_log/_last_checkpoint")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedLaterSidecarCleansOnlyNewUnpublishedFiles(boolean parquet) throws Exception {
        createV2();
        log(1, add("a.parquet"));
        DeltaLakeV2Checkpoint.write(runtime.engine, latest(), 1, parquet);
        String previous = pointer().toString();
        Path parts = table.resolve("_delta_log/_sidecars");
        List<Path> original;
        try (var files = Files.list(parts)) {
            original = files.sorted().toList();
        }
        log(2, add("b.parquet"));
        log(3, add("c.parquet"));
        var written = new java.util.concurrent.atomic.AtomicInteger();
        Engine failing = new DeltaLakeEngine(runtime.fileIO()) {
            @Override
            public ParquetHandler getParquetHandler() {
                return new DefaultParquetHandler(runtime.fileIO()) {
                    @Override
                    public void writeParquetFileAtomically(String path, CloseableIterator<FilteredColumnarBatch> data)
                            throws IOException {
                        if (written.incrementAndGet() == 2) {
                            throw new IOException("second sidecar failed");
                        }
                        super.writeParquetFileAtomically(path, data);
                    }
                };
            }
        };
        Snapshot head = latest();
        Assertions.assertThrows(IOException.class, () -> DeltaLakeV2Checkpoint.write(failing, head, 1, parquet));
        Assertions.assertEquals(2, written.get());
        Assertions.assertEquals(previous, pointer().toString());
        try (var files = Files.list(parts)) {
            Assertions.assertEquals(original, files.sorted().toList());
        }
        Assertions.assertEquals(Set.of("a.parquet", "b.parquet", "c.parquet"), active(latest()));
        DeltaLakeV2Checkpoint.write(runtime.engine, latest(), 1, parquet);
        Assertions.assertEquals(3, pointer().get("version").asLong());
    }

    @ParameterizedTest
    @ValueSource(strings = {"sidecar", "manifest", "pointer"})
    void publicationFailureDoesNotLoseDataOrPointToPartialFiles(String stage) throws Exception {
        createV2();
        log(1, add("original.parquet"));
        DeltaLakeV2Checkpoint.write(runtime.engine, latest());
        String before = pointer().toString();
        log(2, add("more.parquet"));
        Engine engine = new DeltaLakeEngine(runtime.fileIO()) {
            @Override
            public ParquetHandler getParquetHandler() {
                return new DefaultParquetHandler(runtime.fileIO()) {
                    @Override
                    public void writeParquetFileAtomically(String path, CloseableIterator<FilteredColumnarBatch> data)
                            throws IOException {
                        if ("sidecar".equals(stage)) {
                            throw new IOException("sidecar");
                        }
                        super.writeParquetFileAtomically(path, data);
                    }
                };
            }

            @Override
            public JsonHandler getJsonHandler() {
                return new DefaultJsonHandler(runtime.fileIO()) {
                    @Override
                    public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows, boolean overwrite)
                            throws IOException {
                        if ("manifest".equals(stage) && path.endsWith(".json")
                                || "pointer".equals(stage) && path.endsWith("_last_checkpoint")) {
                            throw new IOException(stage);
                        }
                        super.writeJsonFileAtomically(path, rows, overwrite);
                    }
                };
            }
        };
        Snapshot current = latest();
        Assertions.assertThrows(IOException.class, () -> DeltaLakeV2Checkpoint.write(engine, current));
        Assertions.assertEquals(before, pointer().toString());
        try (var paths = Files.list(table.resolve("_delta_log"))) {
            long visible = paths.filter(p -> p.getFileName().toString().startsWith("00000000000000000002.checkpoint."))
                    .count();
            Assertions.assertEquals("pointer".equals(stage) ? 1 : 0, visible);
        }
        Assertions.assertEquals(Set.of("original.parquet", "more.parquet"), active(latest()));
    }
}
