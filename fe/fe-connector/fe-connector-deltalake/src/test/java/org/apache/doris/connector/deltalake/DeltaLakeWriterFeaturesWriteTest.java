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

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.thrift.TDeltaLakeColumnStats;
import org.apache.doris.thrift.TDeltaLakeTableSink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TypeChange;
import io.delta.kernel.types.VariantType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

class DeltaLakeWriterFeaturesWriteTest extends DeltaLakeWriteTestBase {
    private static final String USER_DOMAIN = "writer-fixture.domain";
    private static final String DOMAIN_CONFIG = "{\"owner\":\"fixture\",\"epoch\":7}";
    private static final String TRACKING_DOMAIN = "delta.rowTracking";

    @BeforeEach
    void useCatalogTable() {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toString()).toString();
    }

    private void create(StructType schema, DataLayoutSpec layout, Map<String, String> props) {
        DeltaKernelCompat.createTable(runtime.engine, location, schema, layout, props, null);
    }

    private void addUserDomain() {
        var update = latest().buildUpdateTableTransaction("test", Operation.MANUAL_UPDATE).build(runtime.engine);
        update.addDomainMetadata(USER_DOMAIN, DOMAIN_CONFIG);
        update.commit(runtime.engine, CloseableIterable.emptyIterable());
    }

    private void addPartitionFile(DeltaLakeConnectorTransaction writer, String query, int sequence, String value)
            throws Exception {
        String relative = "p=" + value.replace(":", "%3A") + "/" + name(query, sequence);
        writer.addCommitData(serialize(data(relative, List.of(value))));
    }

    private DeltaLakeConnectorTransaction overwrite(Snapshot base, DeltaLakeOverwrite.Mode mode,
            Map<String, String> partitions) {
        return txn(base, QUERY, new DeltaLakeOverwrite(mode, partitions, ZoneOffset.UTC));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rowTrackingDomainAndFutureIctSurviveRebaseOverwriteAndAlter(boolean enabledAtCreation) throws Exception {
        create(DATA.add("p", StringType.STRING), DataLayoutSpec.partitioned(List.of(new Column("p"))),
                Map.of("delta.enableRowTracking", "true", "delta.enableInCommitTimestamps",
                        Boolean.toString(enabledAtCreation), "delta.enableChangeDataFeed", "true",
                        "delta.dataSkippingNumIndexedCols", "0"));
        if (!enabledAtCreation) {
            Assertions.assertFalse(actions(0, "commitInfo").get(0).hasNonNull("inCommitTimestamp"));
            DeltaKernelCompat.updateProperties(runtime.engine, location, DeltaKernelCompat.tableId(latest()),
                    Map.of("delta.enableInCommitTimestamps", "true"));
        }
        addUserDomain();
        long baseVersion = latest().getVersion() + 1;
        long future = System.currentTimeMillis() + TimeUnit.DAYS.toMillis(1);
        log(baseVersion, Map.of("commitInfo", Map.of("timestamp", future, "inCommitTimestamp", future)));
        Snapshot base = latest();
        var a = txn(base, "c-d");
        var b = txn(base, "e-f");
        addPartitionFile(a, "c-d", 1, "a");
        addPartitionFile(b, "e-f", 1, "b");
        a.commit();
        b.commit(); // Stale base forces Kernel to advance both the allocated ID and the timestamp.
        JsonNode first = trackedAdd(baseVersion + 1, 0);
        JsonNode second = trackedAdd(baseVersion + 2, 1);
        var partial = overwrite(latest(), DeltaLakeOverwrite.Mode.STATIC_PARTITION, Map.of("p", "a"));
        addPartitionFile(partial, QUERY, 1, "a");
        partial.commit();
        JsonNode replacement = trackedAdd(baseVersion + 3, 2);
        JsonNode removed = actions(baseVersion + 3, "remove").get(0);
        Assertions.assertEquals(first.get("path"), removed.get("path"));
        Assertions.assertEquals(first.get("baseRowId"), removed.get("baseRowId"));
        Assertions.assertEquals(first.get("defaultRowCommitVersion"), removed.get("defaultRowCommitVersion"));

        String tableId = DeltaKernelCompat.tableId(latest());
        DeltaLakeAlterTable.addColumns(runtime.engine, location, tableId, List.of(
                new ConnectorColumn("extra", ConnectorType.of("INT"), "", true, null)), null);
        DeltaLakeAlterTable.modifyColumnComment(runtime.engine, location, tableId, ConnectorColumnPath.of("extra"),
                "after overwrite");
        var whole = overwrite(latest(), DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of());
        addPartitionFile(whole, QUERY, 2, "c");
        whole.commit();
        long finalVersion = baseVersion + 6;
        trackedAdd(finalVersion, 3);
        Set<JsonNode> overwrittenIds = Set.copyOf(actions(finalVersion, "remove").stream()
                .map(f -> f.get("baseRowId")).toList());
        Assertions.assertEquals(Set.of(second.get("baseRowId"), replacement.get("baseRowId")), overwrittenIds);
        Snapshot after = latest();
        Assertions.assertEquals(finalVersion, after.getVersion());
        Assertions.assertEquals(DOMAIN_CONFIG, after.getDomainMetadata(USER_DOMAIN).orElseThrow());
        Assertions.assertEquals(3, JSON.readTree(after.getDomainMetadata(TRACKING_DOMAIN).orElseThrow())
                .path("rowIdHighWaterMark").asLong(-2));
        for (long version = baseVersion + 1; version <= finalVersion; version++) {
            Assertions.assertEquals(future + version - baseVersion,
                    actions(version, "commitInfo").get(0).path("inCommitTimestamp").asLong());
        }
    }

    private JsonNode trackedAdd(long version, long rowId) throws Exception {
        JsonNode add = actions(version, "add").get(0);
        Assertions.assertEquals(rowId, add.path("baseRowId").asLong(-1));
        Assertions.assertEquals(version, add.path("defaultRowCommitVersion").asLong(-1));
        Assertions.assertEquals(1, JSON.readTree(add.path("stats").asText()).path("numRecords").asLong());
        return add;
    }

    @Test
    void rejectsClusteredFileWithoutRequiredColumnStatistics() throws Exception {
        create(DATA, DataLayoutSpec.clustered(List.of(new Column("id"))), Map.of());
        var writer = txn(latest(), QUERY);
        report(writer, QUERY, 1);
        var error = Assertions.assertThrows(DorisConnectorException.class, writer::commit);
        Assertions.assertTrue(error.getMessage().contains("clustering statistics"), error.getMessage());
        Assertions.assertEquals(0, latest().getVersion());
    }

    @Test
    void clusterDomainFollowsPhysicalNamesAcrossSchemaEvolutionAndWrites() throws Exception {
        create(DATA.add("payload", StringType.STRING),
                DataLayoutSpec.clustered(List.of(new Column("id"), new Column("payload"))),
                Map.of("delta.columnMapping.mode", "name"));
        addUserDomain();
        Snapshot initial = latest();
        String domain = initial.getDomainMetadata("delta.clustering").orElseThrow();
        String tableId = DeltaKernelCompat.tableId(initial);
        DeltaLakeAlterTable.renameColumn(runtime.engine, location, tableId, "id", "renamed");
        DeltaLakeAlterTable.addColumns(runtime.engine, location, tableId, List.of(
                new ConnectorColumn("extra", ConnectorType.of("INT"), null, true, null)), null);
        String id = DeltaLakePartitionValues.logKey(initial.getSchema().get("id"), true);
        String payload = DeltaLakePartitionValues.logKey(initial.getSchema().get("payload"), true);
        var stats = new TDeltaLakeColumnStats().setMinValues(Map.of(id, "17")).setMaxValues(Map.of(id, "17"))
                .setNullCounts(Map.of(id, 0L, payload, 1L));
        var writer = txn(latest(), QUERY);
        writer.addCommitData(serialize(data("ab/" + name(QUERY, 1), List.of()).setColumnStats(stats)));
        writer.commit();
        var replace = overwrite(latest(), DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of());
        replace.addCommitData(serialize(data("cd/" + name(QUERY, 2), List.of()).setColumnStats(stats)));
        replace.commit();
        Snapshot after = latest();
        Assertions.assertEquals(domain, after.getDomainMetadata("delta.clustering").orElseThrow());
        Assertions.assertEquals(DOMAIN_CONFIG, after.getDomainMetadata(USER_DOMAIN).orElseThrow());
        Assertions.assertEquals(new Column("renamed"), after.getClusteringColumnInfos().orElseThrow()
                .get(0).getLogicalColumn());
    }

    @ParameterizedTest
    @CsvSource({"typeWidening,STATIC_PARTITION", "typeWidening,DYNAMIC_PARTITION",
            "typeWidening-preview,STATIC_PARTITION", "typeWidening-preview,DYNAMIC_PARTITION"})
    void removesAStoredDatePartitionAfterWideningToTimestampNtz(String feature, String mode) throws Exception {
        create(DATA.add("p", DateType.DATE), DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of());
        var first = txn(latest(), "c-d");
        addPartitionFile(first, "c-d", 1, "2024-01-02");
        addPartitionFile(first, "c-d", 2, "2024-01-03");
        first.commit();
        StructType widened = DATA.add(new StructField("p", TimestampNTZType.TIMESTAMP_NTZ, true)
                .withTypeChanges(List.of(new TypeChange(DateType.DATE, TimestampNTZType.TIMESTAMP_NTZ))));
        ObjectNode metadata = (ObjectNode) actions(0, "metaData").get(0);
        metadata.put("schemaString", widened.toJson());
        ((ObjectNode) metadata.get("configuration")).put("delta.enableTypeWidening", "true");
        List<String> features = List.of(feature, "timestampNtz");
        log(2, Map.of("metaData", metadata), Map.of("protocol", Map.of("minReaderVersion", 3,
                "minWriterVersion", 7, "readerFeatures", features, "writerFeatures", features)));

        String replacement = "2024-01-02 00:00:00.000000";
        Snapshot base = latest();
        DeltaKernelCompat.validateAppend(base);
        var writer = overwrite(base, DeltaLakeOverwrite.Mode.valueOf(mode), Map.of("p", replacement));
        addPartitionFile(writer, QUERY, 3, replacement);
        writer.commit();
        List<JsonNode> removes = actions(3, "remove");
        Assertions.assertEquals(1, removes.size());
        Assertions.assertEquals("2024-01-02", removes.get(0).path("partitionValues").path("p").asText());
        Assertions.assertTrue(removes.get(0).path("path").asText().endsWith(name("c-d", 1)));
    }

    @Test
    void removesAnActiveSidecarFileWithItsStructuredStatsAndWritesAV2Checkpoint() throws Exception {
        create(DATA, DataLayoutSpec.noDataLayout(), Map.of("delta.checkpointPolicy", "v2",
                "delta.checkpointInterval", "2"));
        var writer = txn(latest(), "c-d");
        report(writer, "c-d", 1);
        writer.commit();
        ObjectNode add = (ObjectNode) actions(1, "add").get(0);
        add.remove("stats");
        Map<String, Object> stats = Map.of("numRecords", 1, "minValues", Map.of("id", 17),
                "maxValues", Map.of("id", 17));
        add.set("stats_parsed", JSON.valueToTree(stats));
        StructType parsed = new StructType().add("numRecords", LongType.LONG).add("minValues", DATA)
                .add("maxValues", DATA);
        StructType sidecar = new StructType().add("add", AddFile.FULL_SCHEMA.add("stats_parsed", parsed));
        Path source = warehouse.resolve("sidecar.json");
        Files.writeString(source, JSON.writeValueAsString(Map.of("add", add)) + "\n");
        String sidecarName = UUID.randomUUID() + ".parquet";
        Path file = Files.createDirectories(table.resolve("_delta_log/_sidecars")).resolve(sidecarName);
        var status = runtime.engine.getFileSystemClient().getFileStatus(source.toUri().toString());
        try (CloseableIterator<ColumnarBatch> batches = runtime.engine.getJsonHandler().readJsonFiles(
                DeltaKernelCompat.singleLogFile(status), sidecar, Optional.empty())) {
            runtime.engine.getParquetHandler().writeParquetFileAtomically(file.toUri().toString(),
                    batches.map(batch -> new FilteredColumnarBatch(batch, Optional.empty())));
        }
        String v2Name = "00000000000000000001.checkpoint." + UUID.randomUUID() + ".json";
        Path manifest = file.getParent().getParent().resolve(v2Name);
        Files.writeString(manifest, Files.readString(version(0))
                + JSON.writeValueAsString(Map.of("checkpointMetadata", Map.of("version", 1))) + "\n"
                + JSON.writeValueAsString(Map.of("sidecar", Map.of("path", sidecarName,
                        "sizeInBytes", Files.size(file),
                        "modificationTime", Files.getLastModifiedTime(file).toMillis())))
                + "\n");
        Files.delete(version(0));
        Snapshot checkpoint = latest();
        Assertions.assertEquals(Optional.of(1L), checkpoint.getLogSegment().getCheckpointVersionOpt());
        Assertions.assertTrue(checkpoint.getLogSegment().getCheckpoints().get(0).getPath().endsWith(v2Name));
        var overwrite = overwrite(checkpoint, DeltaLakeOverwrite.Mode.WHOLE_TABLE, Map.of());
        report(overwrite, QUERY, 2);
        overwrite.commit();
        JsonNode remove = actions(2, "remove").get(0);
        Assertions.assertEquals(add.get("path"), remove.get("path"));
        Assertions.assertEquals(JSON.valueToTree(stats), JSON.readTree(remove.path("stats").asText()));
        Assertions.assertTrue(Files.isRegularFile(v2Manifest(2)));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name"})
    void materializedPartitionKeepsItsNullValueButHasNoFileStats(String mapping) throws Exception {
        create(DATA.add("p", StringType.STRING), DataLayoutSpec.partitioned(List.of(new Column("p"))),
                Map.of("delta.columnMapping.mode", mapping, "delta.feature.materializePartitionColumns", "supported"));
        Snapshot base = latest();
        var binding = DeltaLakeWriteSchema.from(base);
        var sink = new TDeltaLakeTableSink();
        binding.configure(sink);
        String field = sink.getPartitionColumnPhysicalNames().get(0);
        Assertions.assertTrue(sink.isMaterializePartitionColumns());
        String id = sink.getWriteSchema().getRootField().getFields().get(0).getFieldPtr().getName();
        Assertions.assertEquals(List.of(id), sink.getStatsNullCountPaths());
        Assertions.assertEquals(List.of(id), sink.getStatsMinMaxPaths());
        var writer = txn(base, QUERY);
        String relative = ("name".equals(mapping) ? "01/" : "p=__HIVE_DEFAULT_PARTITION__/") + name(QUERY, 1);
        var data = data(relative, List.of("")).setPartitionNullMask(List.of(true));
        data.setColumnStats(new TDeltaLakeColumnStats().setNullCounts(Map.of(field, 1L, id, 0L))
                .setMinValues(Map.of(id, "17")).setMaxValues(Map.of(id, "17")));
        writer.addCommitData(serialize(data));
        writer.commit();
        JsonNode add = actions(1, "add").get(0);
        Assertions.assertTrue(add.path("partitionValues").get(field).isNull());
        JsonNode stats = JSON.readTree(add.path("stats").asText());
        Assertions.assertEquals(1, stats.path("numRecords").asLong());
        Assertions.assertEquals(0, stats.path("nullCount").path(id).asLong(-1));
        Assertions.assertFalse(stats.path("nullCount").has(field));
        for (String bounds : List.of("minValues", "maxValues")) {
            Assertions.assertEquals(17, stats.path(bounds).path(id).asInt());
            Assertions.assertFalse(stats.path(bounds).has(field));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"variantType", "variantType-preview", "variantShredding", "variantShredding-preview"})
    void writesVariantFeatureTablesWithoutVariantMinMax(String feature) throws Exception {
        List<String> features = feature.startsWith("variantShredding") ? List.of("variantType", feature)
                : List.of(feature);
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false).add("v", VariantType.VARIANT)
                .add("s", new StructType().add("child", VariantType.VARIANT, false))
                .add("a", new ArrayType(VariantType.VARIANT, false))
                .add("m", new MapType(StringType.STRING, VariantType.VARIANT, false));
        boolean shredding = feature.startsWith("variantShredding");
        DeltaLakeTestTables.commit(table, 0, "variant-fixture", schema, List.of(), Map.of("minReaderVersion", 3,
                "minWriterVersion", 7, "readerFeatures", features, "writerFeatures", features),
                Map.of("delta.enableVariantShredding", Boolean.toString(shredding)), null, null);
        Snapshot base = latest();
        DeltaKernelCompat.validateAppend(base);
        try (var cache = CatalogMetaCache.managed(1, "deltalake", runtime.properties.getRaw());
                var transaction = new DeltaLakeConnectorTransaction(42, runtime, QUERY)) {
            var planner = new DeltaLakeWritePlanProvider(runtime, cache);
            var tableHandle = new DeltaLakeTableHandle("db", "t", base);
            var session = new TestingConnectorSession(QUERY) {
                @Override
                public Optional<ConnectorTransaction> getCurrentTransaction() {
                    return Optional.of(transaction);
                }
            };
            String identity = planner.getWriteMetadataIdentity(session, tableHandle);
            var planned = planner.planWrite(session, new WriteRequest(tableHandle, identity, false))
                    .getDataSink().getDeltalakeTableSink();
            Assertions.assertEquals(shredding, planned.isEnableVariantShredding());
        }
        var binding = DeltaLakeWriteSchema.from(base);
        var sink = new TDeltaLakeTableSink();
        binding.configure(sink);
        Assertions.assertTrue(sink.getStatsNullCountPaths().containsAll(List.of("v", "s.child")));
        Assertions.assertEquals(List.of("id"), sink.getStatsMinMaxPaths());
        var fields = sink.getWriteSchema().getRootField().getFields();
        Assertions.assertFalse(fields.get(0).getFieldPtr().isIsOptional());
        Assertions.assertFalse(fields.get(2).getFieldPtr().getNestedField().getStructField()
                .getFields().get(0).getFieldPtr().isIsOptional());
        Assertions.assertFalse(fields.get(3).getFieldPtr().getNestedField().getArrayField()
                .getItemField().getFieldPtr().isIsOptional());
        Assertions.assertFalse(fields.get(4).getFieldPtr().getNestedField().getMapField()
                .getKeyField().getFieldPtr().isIsOptional());
        Assertions.assertFalse(fields.get(4).getFieldPtr().getNestedField().getMapField()
                .getValueField().getFieldPtr().isIsOptional());

        var writer = txn(base, QUERY);
        var data = data(name(QUERY, 1), List.of());
        data.setColumnStats(new TDeltaLakeColumnStats().setNullCounts(Map.of("v", 1L, "s.child", 0L))
                .setMinValues(Map.of("v", "unused")).setMaxValues(Map.of("v", "unused")));
        writer.addCommitData(serialize(data));
        writer.commit();
        JsonNode stats = JSON.readTree(actions(1, "add").get(0).path("stats").asText());
        Assertions.assertEquals(1, stats.path("nullCount").path("v").asLong());
        Assertions.assertEquals(0, stats.path("nullCount").path("s").path("child").asLong(-1));
        Assertions.assertFalse(stats.path("minValues").has("v"));
        Assertions.assertFalse(stats.path("maxValues").has("v"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"invariants", "checkConstraints", "generatedColumns", "identityColumns",
            "allowColumnDefaults", "icebergCompatV2", "icebergCompatV3", "icebergWriterCompatV1",
            "icebergWriterCompatV3", "geospatial", "checkpointProtection",
            "futureWriterFeature", "unsupportedWidening"})
    void requiresBoundGeneratedWritesAndRejectsUnsupportedWriterFeatures(String feature)
            throws Exception {
        StructType schema = DATA;
        Map<String, String> properties = Map.of();
        Map<String, Object> protocol = Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                "writerFeatures", List.of(feature));
        String diagnostic = feature;
        if ("invariants".equals(feature)) {
            FieldMetadata legacy = FieldMetadata.builder()
                    .putString("delta.invariants", "{\"expression\":{\"expression\":\"n > 0\"}}").build();
            schema = DATA.add("s", new StructType().add(new StructField("n", LongType.LONG, true, legacy)));
            protocol = Map.of("minReaderVersion", 1, "minWriterVersion", 2);
            diagnostic = "delta.invariants on column n";
        } else if ("checkConstraints".equals(feature)) {
            properties = Map.of("delta.constraints.positive_id", "id > 0");
            protocol = Map.of("minReaderVersion", 1, "minWriterVersion", 3);
        } else if ("generatedColumns".equals(feature)) {
            schema = DATA.add("derived", IntegerType.INTEGER, true, FieldMetadata.builder()
                    .putString("delta.generationExpression", "id + 1").build());
        } else if ("identityColumns".equals(feature)) {
            schema = DATA.add("auto", LongType.LONG, true, FieldMetadata.builder()
                    .putLong("delta.identity.start", 1).putLong("delta.identity.step", 1)
                    .putBoolean("delta.identity.allowExplicitInsert", false).build());
        } else if ("checkpointProtection".equals(feature)) {
            properties = Map.of("delta.requireCheckpointProtectionBeforeVersion", "-1");
        } else if ("allowColumnDefaults".equals(feature)) {
            schema = DATA.add("extra", LongType.LONG, true, FieldMetadata.builder()
                    .putString("CURRENT_DEFAULT", "unsupported_remote_function()").build());
            diagnostic = "CURRENT_DEFAULT";
        } else if ("unsupportedWidening".equals(feature)) {
            schema = DATA.add(new StructField("bad", StringType.STRING, true)
                    .withTypeChanges(List.of(new TypeChange(DateType.DATE, StringType.STRING))));
            protocol = Map.of("minReaderVersion", 3, "minWriterVersion", 7,
                    "readerFeatures", List.of("typeWidening"), "writerFeatures", List.of("typeWidening"));
            diagnostic = "Unsupported Delta Lake type widening";
        }
        DeltaLakeTestTables.commit(table, 0, "gate-fixture", schema, List.of(), protocol, properties, null, null);
        data(name("c-d", 1), List.of());
        List<Path> before = entries();
        byte[] original = Files.readAllBytes(version(0));
        Snapshot snapshot = latest();
        try (var cache = CatalogMetaCache.managed(1, "deltalake", runtime.properties.getRaw())) {
            var planner = new DeltaLakeWritePlanProvider(runtime, cache);
            var tableHandle = new DeltaLakeTableHandle("db", "t", snapshot);
            for (boolean overwrite : List.of(false, true)) {
                var session = new TestingConnectorSession(QUERY);
                var failure = Assertions.assertThrows(DorisConnectorException.class, () -> {
                    String identity = planner.getWriteMetadataIdentity(session, tableHandle);
                    planner.planWrite(session, new WriteRequest(tableHandle, identity, overwrite));
                });
                Assertions.assertTrue(failure.getMessage().contains(diagnostic), failure::getMessage);
            }
        }
        Assertions.assertEquals(before, entries());
        var added = new ConnectorColumn("additional", ConnectorType.of("INT"), null, true, null);
        String id = DeltaKernelCompat.tableId(snapshot);
        if ("generatedColumns".equals(feature) || "checkConstraints".equals(feature)) {
            DeltaLakeAlterTable.addColumns(runtime.engine, location, id, List.of(added), null);
            Assertions.assertEquals(1, latest().getVersion());
            if ("generatedColumns".equals(feature)) {
                Assertions.assertEquals(schema.get("derived"), latest().getSchema().get("derived"));
            } else {
                Assertions.assertEquals("id > 0", latest().getTableProperties().get("delta.constraints.positive_id"));
            }
            Assertions.assertNotNull(latest().getSchema().get("additional"));
        } else {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeAlterTable.addColumns(runtime.engine, location, id, List.of(added), null));
            Assertions.assertTrue(failure.getMessage().contains(diagnostic), failure::getMessage);
            Assertions.assertEquals(before, entries());
            Assertions.assertEquals(0, latest().getVersion());
        }
        Assertions.assertArrayEquals(original, Files.readAllBytes(version(0)));
    }

    private record WriteRequest(ConnectorTableHandle getTableHandle, String getBoundWriteMetadataIdentity,
            boolean isOverwrite) implements ConnectorWriteHandle {
        @Override
        public List<ConnectorColumn> getColumns() {
            return List.of();
        }

        @Override
        public Map<String, String> getStaticPartitionSpec() {
            return Map.of();
        }
    }

    private List<Path> entries() throws Exception {
        try (Stream<Path> files = Files.walk(table)) {
            return files.sorted().toList();
        }
    }
}
