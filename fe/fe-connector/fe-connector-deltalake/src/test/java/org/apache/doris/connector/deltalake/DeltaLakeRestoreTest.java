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
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.defaults.engine.DefaultFileSystemClient;
import io.delta.kernel.engine.FileSystemClient;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.StringType;
import io.delta.kernel.utils.FileStatus;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

class DeltaLakeRestoreTest extends DeltaLakeWriteTestBase {
    private Snapshot setupTable(Map<String, String> properties) {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(), properties, null);
        return latest();
    }

    private ConnectorProcedureResult restore(long version) {
        return DeltaRestoreAction.execute(runtime, new DeltaLakeTableHandle("db", "t", latest()),
                DeltaLakeProcedureOps.restoreTarget(null, Map.of("version", Long.toString(version))),
                invalidations::incrementAndGet);
    }

    private Map<String, Object> file(String name) {
        return new HashMap<>(Map.of("path", name, "size", 42L, "partitionValues", Map.of(),
                "dataChange", true, "modificationTime", 7L, "tags", Map.of("tag", "preserved")));
    }

    @Test
    void restoreChecksCollationModeOnBothSnapshotsBeforeCommitting() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        var collated = new StringType("SPARK.UTF8_LCASE");
        var properties = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString(),
                DeltaLakeCatalogProperties.COLLATION_MODE, "utf8_binary"));
        try (var binary = new DeltaLakeRuntime(properties, new RecordingConnectorContext())) {
            DeltaKernelCompat.createTable(binary.engine, location, DATA.add("label", collated),
                    DataLayoutSpec.noDataLayout(), Map.of("delta.columnMapping.mode", "name",
                            "delta.feature.domainMetadata", "supported"), null);
            DeltaLakeAlterTable.dropColumn(DeltaKernelCompat.AlterTarget.filesystem(binary.engine, location,
                    DeltaKernelCompat.tableId(latest())), ConnectorColumnPath.of("label"));
            Assertions.assertEquals(List.of("id"), latest().getSchema().fieldNames());
            var target = Assertions.assertThrows(DorisConnectorException.class, () -> restore(0));
            Assertions.assertTrue(target.getMessage().contains("collation_mode=utf8_binary"), target::getMessage);
            Assertions.assertEquals(1, latest().getVersion());
            Assertions.assertEquals(0, invalidations.get());

            DeltaRestoreAction.execute(binary, new DeltaLakeTableHandle("db", "t", latest()),
                    DeltaLakeProcedureOps.restoreTarget(null, Map.of("version", "0")), invalidations::incrementAndGet);
            Assertions.assertEquals(collated, latest().getSchema().get("label").getDataType());
            var current = Assertions.assertThrows(DorisConnectorException.class, () -> restore(1));
            Assertions.assertTrue(current.getMessage().contains("collation_mode=utf8_binary"), current::getMessage);
            Assertions.assertEquals(2, latest().getVersion());
            Assertions.assertEquals(1, invalidations.get());
        }
    }

    @Test
    void restoresExistingCheckAndKeepsItsWriterFeature() throws Exception {
        setupTable(Map.of());
        addRemoteCheck(1, "id > 0");
        log(2, Map.of("metaData", actions(0, "metaData").get(0)));
        Assertions.assertFalse(latest().getTableProperties().containsKey("delta.constraints.valid"));
        restore(1);
        Assertions.assertEquals(3L, latest().getVersion());
        Assertions.assertEquals("id > 0", latest().getTableProperties().get("delta.constraints.valid"));
        Assertions.assertTrue(DeltaLakeWriteRules.required(latest()));
        DeltaKernelCompat.validateAppend(latest());
    }

    @Test
    void restoreCannotRollBackCheckpointProtection() throws Exception {
        Snapshot target = setupTable(Map.of("delta.feature.checkpointProtection", "supported"));
        ObjectNode metadata = (ObjectNode) actions(0, "metaData").get(0);
        ((ObjectNode) metadata.get("configuration")).put("delta.requireCheckpointProtectionBeforeVersion", "1");
        log(1, Map.of("metaData", metadata));
        Snapshot head = latest();
        var restored = DeltaKernelCompat.restoreMetadata(head, target, head.getProtocol());
        Assertions.assertEquals("1", restored.getConfiguration().get("delta.requireCheckpointProtectionBeforeVersion"));
        Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeDdl.validatedProperties(
                Map.of("delta.requireCheckpointProtectionBeforeVersion", "0")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"name", "id"})
    void restoresNoneWithoutReusingMappingIds(String mode) throws Exception {
        setupTable(Map.of());
        ObjectNode metadata = (ObjectNode) actions(0, "metaData").get(0);
        ObjectNode schema = (ObjectNode) JSON.readTree(metadata.get("schemaString").asText());
        ((ObjectNode) schema.at("/fields/0/metadata")).put("delta.columnMapping.id", 1)
                .put("delta.columnMapping.physicalName", "id");
        metadata.put("schemaString", schema.toString());
        ((ObjectNode) metadata.get("configuration")).put("delta.columnMapping.mode", mode)
                .put("delta.columnMapping.maxColumnId", "12");
        log(1, Map.of("metaData", metadata), Map.of("protocol", Map.of("minReaderVersion", 2,
                "minWriterVersion", 7, "writerFeatures", List.of("invariants", "appendOnly", "columnMapping"))));
        restore(0);
        var after = latest();
        Assertions.assertEquals(7, after.getProtocol().getMinWriterVersion());
        Assertions.assertEquals(2, after.getProtocol().getMinReaderVersion());
        Assertions.assertEquals("12", after.getTableProperties().get("delta.columnMapping.maxColumnId"));
        Assertions.assertFalse(after.getTableProperties().containsKey("delta.columnMapping.mode"));
        Assertions.assertFalse(after.getMetadata().getSchemaString().contains("physicalName"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"own", "changed-dv", "cdc", "operation", "dataChange"})
    void receiptChecksBothSidesOfAVectorSwitch(String scenario) throws Exception {
        setupTable(Map.of("delta.enableDeletionVectors", "true", "delta.enableChangeDataFeed", "true"));
        var add = file("shared.parquet");
        Files.createFile(table.resolve("shared.parquet"));
        add.put("stats", "{\"numRecords\":5,\"tightBounds\":false}");
        log(1, Map.of("add", add));
        Snapshot target = latest();
        var masked = new HashMap<>(add);
        masked.put("deletionVector", Map.of("storageType", "p", "pathOrInlineDv",
                table.resolve("dv.bin").toUri().toString(), "offset", 1, "sizeInBytes", 5, "cardinality", 1));
        log(2, Map.of("remove", add), Map.of("add", masked));
        Snapshot base = latest();
        var wrapped = withCommitter(base, (engine, rows, commit) -> {
            base.getCommitter().commit(engine, rows, commit);
            throw new CommitFailedException(true, true, "lost acknowledgement");
        });
        var plan = DeltaLakeRestorePlan.build(runtime.engine, wrapped, target,
                DeltaLakeProcedureOps.restoreTarget(null, Map.of("version", "1")));
        String id = DeltaKernelCompat.tableId(base);
        // Return a modified copy to the receipt reader without touching the winning commit.
        var destination = new DeltaKernelCompat.AlterTarget(runtime.engine, location, id, this::latest,
                DeltaLakeCatalogType.FILESYSTEM, false, (engine, version) -> {
                    String text = Files.readString(version(version));
                    String evidence = switch (scenario) {
                        case "changed-dv" -> text.replace("\"offset\":1", "\"offset\":20");
                        case "operation" -> text.replace("RESTORE", "WRITE");
                        case "dataChange" -> text.replace("\"dataChange\":true", "\"dataChange\":false");
                        case "cdc" -> text + "{\"cdc\":{\"path\":\"unexpected\"}}\n";
                        default -> text;
                    };
                    var copy = Files.writeString(warehouse.resolve("evidence.json"), evidence);
                    return new DeltaLakeCommitReceipt.Located(
                            engine.getFileSystemClient().getFileStatus(copy.toUri().toString()), id);
                });
        if ("own".equals(scenario)) {
            DeltaKernelCompat.commitRestore(destination, plan);
        } else {
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaKernelCompat.commitRestore(destination, plan));
            Assertions.assertEquals("08007", ((SQLException) error.getCause()).getSQLState());
        }
        Assertions.assertTrue(Files.exists(table.resolve("shared.parquet")));
        Assertions.assertFalse(Files.exists(version(4)));
    }

    @Test
    void ioErrorsAreNotReportedAsVacuumedFiles() throws Exception {
        var engine = new DeltaLakeEngine(runtime.fileIO()) {
            @Override
            public FileSystemClient getFileSystemClient() {
                return new DefaultFileSystemClient(runtime.fileIO()) {
                    @Override
                    public FileStatus getFileStatus(String path) throws IOException {
                        throw new IOException("Access denied");
                    }
                };
            }
        };
        IOException denied = Assertions.assertThrows(IOException.class,
                () -> DeltaRestoreAction.checkFiles(runtime, engine, Set.of(location)));
        Assertions.assertTrue(denied.getMessage().contains("Access denied"));
        Assertions.assertFalse(denied.getMessage().contains("VACUUM"));
    }

    @Test
    void missingUuidVectorIsCheckedOnceForMultipleOffsets() throws Exception {
        setupTable(Map.of("delta.enableDeletionVectors", "true"));
        String uuid = Base85Codec.encodeUUID(UUID.randomUUID());
        var first = file("first.parquet");
        var second = file("second.parquet");
        int offset = 1;
        for (var add : List.of(first, second)) {
            add.put("deletionVector", Map.of("storageType", "u", "pathOrInlineDv", uuid,
                    "offset", offset, "sizeInBytes", 5, "cardinality", 1));
            add.put("stats", "{\"numRecords\":2,\"tightBounds\":false}");
            Files.createFile(table.resolve(add.get("path").toString()));
            offset += 20;
        }
        log(1, Map.of("add", first), Map.of("add", second));
        log(2, Map.of("remove", first), Map.of("remove", second));
        var failure = Assertions.assertThrows(DorisConnectorException.class, () -> restore(1));
        Assertions.assertTrue(failure.getMessage().contains("1 missing file"), failure.getMessage());
        Assertions.assertTrue(failure.getMessage().contains(".bin"));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void rejectsPartitionedRestoreWhenTheMergedProtocolRetainsClustering() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of(), null);
        // An overwrite can remove partitioning without changing the table ID. Enable clustering later.
        ObjectNode metadata = (ObjectNode) actions(0, "metaData").get(0);
        metadata.putArray("partitionColumns");
        log(1, Map.of("metaData", metadata));
        log(2, Map.of("protocol", Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                        "writerFeatures", List.of("invariants", "appendOnly", "domainMetadata", "clustering"))),
                Map.of("domainMetadata", Map.of("domain", "delta.clustering", "removed", false,
                        "configuration", "{\"clusteringColumns\":[[\"id\"]]}")));

        var failure = Assertions.assertThrows(DorisConnectorException.class, () -> restore(0));
        Assertions.assertTrue(failure.getMessage().contains("partition columns conflict"), failure::getMessage);
        Assertions.assertFalse(Files.exists(version(3)));
        Assertions.assertEquals(2L, latest().getVersion());
        Assertions.assertTrue(latest().getPartitionColumnNames().isEmpty());
        restore(1);
        Assertions.assertEquals(3L, latest().getVersion());
        Assertions.assertEquals("{\"clusteringColumns\":[]}", latest().getDomainMetadata("delta.clustering")
                .orElseThrow());
    }

    @Test
    void restoresEmptyClusteringAndKeepsIctAcrossEnablement() throws Exception {
        var original = setupTable(Map.of());
        var metadata = actions(0, "metaData").get(0);
        var config = (ObjectNode) metadata.get("configuration");
        long timestamp = System.currentTimeMillis() + 10000;
        config.put("delta.enableInCommitTimestamps", "true")
                .put("delta.inCommitTimestampEnablementVersion", "1")
                .put("delta.inCommitTimestampEnablementTimestamp", Long.toString(timestamp));
        log(1, Map.of("commitInfo", Map.of("timestamp", timestamp, "inCommitTimestamp", timestamp)),
                Map.of("metaData", metadata), Map.of("protocol", Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                        "writerFeatures", List.of("invariants", "appendOnly", "domainMetadata", "clustering",
                                "inCommitTimestamp"))),
                Map.of("domainMetadata", Map.of("domain", "delta.clustering", "removed", false,
                        "configuration", "{\"clusteringColumns\":[[\"id\"]]}")));
        Assertions.assertTrue(original.getDomainMetadata("delta.clustering").isEmpty());
        restore(0);
        var after = latest();
        Assertions.assertTrue(after.getTimestamp(runtime.engine) > timestamp);
        Assertions.assertEquals("1", after.getTableProperties().get("delta.inCommitTimestampEnablementVersion"));
        Assertions.assertEquals("{\"clusteringColumns\":[]}",
                after.getDomainMetadata("delta.clustering").orElseThrow());
    }

    @Test
    void replaysClusteringProviderAfterRowAssignmentAndRestoresDomain() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA,
                DataLayoutSpec.clustered(List.of(new Column("id"))),
                Map.of("delta.enableRowTracking", "true"), null);
        String original = latest().getDomainMetadata("delta.clustering").orElseThrow();
        var add = file("clustered.parquet");
        Files.createFile(table.resolve("clustered.parquet"));
        add.put("stats", "{\"numRecords\":2}");
        add.put("clusteringProvider", "liquid");
        log(1, Map.of("add", add));
        log(2, Map.of("remove", add), Map.of("domainMetadata", Map.of("domain", "delta.clustering",
                "removed", false, "configuration", "{\"clusteringColumns\":[]}")));
        restore(1);
        var restored = actions(3, "add").get(0);
        Assertions.assertEquals("liquid", restored.path("clusteringProvider").asText());
        Assertions.assertEquals(0L, restored.path("baseRowId").asLong(-1));
        Assertions.assertEquals(3L, restored.path("defaultRowCommitVersion").asLong(-1));
        Assertions.assertEquals(original, latest().getDomainMetadata("delta.clustering").orElseThrow());
        Assertions.assertEquals(1L, DeltaLakeDeleteConflictChecker.highWatermark(latest()));
    }

    @Test
    void preservesForeignClusteringProviderThroughSuccessiveCheckpoints() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA,
                DataLayoutSpec.clustered(List.of(new Column("id"))),
                Map.of("delta.checkpointInterval", "1"), null);
        var add = file("foreign.parquet");
        Files.createFile(table.resolve("foreign.parquet"));
        add.put("stats", "{\"numRecords\":2}");
        add.put("clusteringProvider", "other");
        log(1, Map.of("add", add));
        log(2, Map.of("commitInfo", Map.of("operation", "WRITE")));
        for (long version = 1; version <= 2; version++) {
            DeltaKernelCompat.recoveredCommitHooks(runtime.engine, latest(), version);
            Assertions.assertEquals(version, latest().getLogSegment().getCheckpointVersionOpt().orElseThrow());
        }
        log(3, Map.of("remove", add));
        restore(2);
        Assertions.assertEquals("other", actions(4, "add").get(0).path("clusteringProvider").asText());
        var restored = latest();
        Assertions.assertEquals(4L, restored.getLogSegment().getCheckpointVersionOpt().orElseThrow());
        // Restore from the checkpoint written by the normal RESTORE commit hook as well.
        log(5, Map.of("remove", add));
        restore(4);
        Assertions.assertEquals("other", actions(6, "add").get(0).path("clusteringProvider").asText());
    }

    @Test
    void refusesStalePlanEvenWhenNewVersionOnlyChangesMetadata() throws Exception {
        var target = setupTable(Map.of());
        var destination = DeltaKernelCompat.AlterTarget.filesystem(runtime.engine, location,
                DeltaKernelCompat.tableId(target));
        DeltaKernelCompat.updateProperties(destination, Map.of("delta.appendOnly", "false"));
        var plan = DeltaLakeRestorePlan.build(runtime.engine, latest(), target,
                DeltaLakeProcedureOps.restoreTarget(null, Map.of("version", "0")));
        DeltaKernelCompat.updateProperties(destination, Map.of("delta.appendOnly", "true"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.commitRestore(destination, plan)).getMessage().contains("conflict"));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void rejectsSuspendedAndOverflowingTrackingBeforePublishing() throws Exception {
        setupTable(Map.of("delta.enableRowTracking", "true"));
        var add = file("overflow.parquet");
        Files.createFile(table.resolve("overflow.parquet"));
        add.put("stats", "{\"numRecords\":2}");
        log(1, Map.of("add", add));
        log(2, Map.of("remove", add), Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                "removed", false, "configuration", "{\"rowIdHighWaterMark\":9223372036854775806}")));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, () -> restore(1))
                .getMessage().contains("overflow"));
        Assertions.assertEquals(2, latest().getVersion());
        var metadata = actions(0, "metaData").get(0);
        ((ObjectNode) metadata.get("configuration")).put("delta.rowTrackingSuspended", "true");
        log(3, Map.of("metaData", metadata));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, () -> restore(1))
                .getMessage().contains("suspended"));
        Assertions.assertEquals(3, latest().getVersion());
    }

    @Test
    void interruptedFileCheckCannotPublish() throws Exception {
        setupTable(Map.of());
        log(1, Map.of("add", file("absent.parquet")));
        log(2, Map.of("remove", file("absent.parquet")));
        Thread.currentThread().interrupt();
        try {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaRestoreAction.checkFiles(runtime, runtime.engine, Set.of(location + "/absent.parquet")));
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void protocolFloorAndImplicitFeatures() {
        Protocol legacy = new Protocol(1, 2);
        Protocol explicit = new Protocol(1, 7, Set.of(), Set.of("invariants", "appendOnly"));
        Assertions.assertEquals(2, legacy.merge(explicit).getMinWriterVersion());
        Assertions.assertEquals(explicit, DeltaKernelCompat.mergeRestoreProtocol(legacy, explicit));
        Assertions.assertEquals(explicit, DeltaKernelCompat.mergeRestoreProtocol(explicit, legacy));
        var mapping = new Protocol(2, 5);
        var merged = DeltaKernelCompat.mergeRestoreProtocol(explicit, mapping);
        Assertions.assertEquals(2, merged.getMinReaderVersion());
        Assertions.assertEquals(7, merged.getMinWriterVersion());
        Assertions.assertTrue(mapping.canUpgradeTo(merged) && explicit.canUpgradeTo(merged));
    }

    @Test
    void noOpAndHistoricalAppendOnly() throws Exception {
        var initial = setupTable(Map.of("delta.appendOnly", "true"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, () -> restore(0))
                .getMessage().contains("SET PROPERTIES"));
        DeltaKernelCompat.updateProperties(runtime.engine, location, DeltaKernelCompat.tableId(initial),
                Map.of("delta.appendOnly", "false"));
        log(2, Map.of("add", file("old.parquet")));
        Assertions.assertEquals(List.of("42", "1", "0", "0", "0", "0"), restore(2).getRows().get(0));
        Assertions.assertEquals(2, latest().getVersion());
        var result = restore(0);
        Assertions.assertEquals(6, result.getResultSchema().size());
        Assertions.assertEquals(List.of("0", "0", "1", "0", "42", "0"), result.getRows().get(0));
        Assertions.assertTrue(actions(3, "remove").get(0).get("dataChange").asBoolean());
        Assertions.assertEquals("true", latest().getTableProperties().get("delta.appendOnly"));
        Assertions.assertEquals(1, invalidations.get());
        Assertions.assertThrows(DorisConnectorException.class, () -> restore(3));
    }

    @Test
    void metadataOnlyAndIdentityFence() throws Exception {
        setupTable(Map.of());
        var metadata = actions(0, "metaData").get(0);
        ((ObjectNode) metadata.get("configuration")).put("delta.columnMapping.maxColumnId", "9")
                .put("custom", "later");
        log(1, Map.of("metaData", metadata));
        Assertions.assertEquals(List.of("0", "0", "0", "0", "0", "0"), restore(0).getRows().get(0));
        Assertions.assertEquals("9", latest().getTableProperties().get("delta.columnMapping.maxColumnId"));
        Assertions.assertFalse(latest().getTableProperties().containsKey("custom"));
        Assertions.assertEquals("RESTORE", actions(2, "commitInfo").get(0).get("operation").asText());
        ((ObjectNode) metadata).put("id", "replaced");
        log(3, Map.of("metaData", metadata));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, () -> restore(0))
                .getMessage().contains("identities"));
        Assertions.assertThrows(DorisConnectorException.class, () -> restore(4));
        Assertions.assertEquals(3, latest().getVersion());
    }

    @Test
    void checksDataAndDiskVectorBeforePublishing() throws Exception {
        setupTable(Map.of("delta.enableDeletionVectors", "true"));
        var add = file("a.parquet");
        add.put("deletionVector", Map.of("storageType", "p", "pathOrInlineDv",
                table.resolve("missing.bin").toUri().toString(), "offset", 1, "sizeInBytes", 5, "cardinality", 1));
        add.put("stats", "{\"numRecords\":2,\"tightBounds\":false}");
        log(1, Map.of("add", add));
        log(2, Map.of("remove", add));
        var failure = Assertions.assertThrows(DorisConnectorException.class, () -> restore(1));
        Assertions.assertTrue(failure.getMessage().contains("2 missing files"), failure.getMessage());
        Files.createFile(table.resolve("a.parquet"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, () -> restore(1))
                .getMessage().contains("missing.bin"));
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertEquals(0, invalidations.get());
    }

    @Test
    void samePathVectorSwitchOnCdfTable() throws Exception {
        setupTable(Map.of("delta.enableDeletionVectors", "true", "delta.enableChangeDataFeed", "true"));
        var add = file("a.parquet");
        String stats = "{ \"numRecords\": 2, \"tightBounds\": false }";
        add.put("stats", stats);
        Files.createFile(table.resolve("a.parquet"));
        log(1, Map.of("add", add));
        var vector = new HashMap<>(add);
        vector.put("deletionVector", Map.of("storageType", "p", "pathOrInlineDv",
                table.resolve("dv.bin").toUri().toString(), "offset", 1, "sizeInBytes", 5, "cardinality", 1));
        log(2, Map.of("remove", add), Map.of("add", vector));
        Assertions.assertEquals(List.of("42", "1", "1", "1", "42", "42"), restore(1).getRows().get(0));
        var old = actions(3, "remove").get(0);
        var added = actions(3, "add").get(0);
        Assertions.assertTrue(old.has("deletionVector") && old.get("dataChange").asBoolean());
        Assertions.assertTrue(old.get("extendedFileMetadata").asBoolean());
        Assertions.assertFalse(added.hasNonNull("deletionVector"));
        Assertions.assertEquals(stats, added.get("stats").asText());
        Assertions.assertEquals("preserved", added.at("/tags/tag").asText());
        Assertions.assertTrue(actions(3, "cdc").isEmpty());
        Assertions.assertEquals(6, actions(3, "commitInfo").get(0).get("operationMetrics").size());
        Assertions.assertTrue(Files.exists(table.resolve("_delta_log/00000000000000000003.crc")));
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 5, 16})
    void trackingPreservesHistoryAndAllocatesFromPhysicalRows(long baseId) throws Exception {
        setupTable(Map.of("delta.enableRowTracking", "true"));
        data("a.parquet", List.of());
        var add = file("a.parquet");
        add.put("size", Files.size(table.resolve("a.parquet")));
        if (baseId >= 0) {
            add.put("baseRowId", baseId);
            add.put("defaultRowCommitVersion", 1L);
            add.put("stats", "{\"numRecords\":1}");
        }
        log(1, Map.of("add", add));
        log(2, Map.of("remove", add), Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                "removed", false, "configuration", "{\"rowIdHighWaterMark\":15}")));
        if (baseId > 15) {
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, () -> restore(1))
                    .getMessage().contains("high watermark"));
            Assertions.assertEquals(2, latest().getVersion());
            return;
        }
        restore(1);
        var restored = actions(3, "add").get(0);
        Assertions.assertEquals(baseId < 0 ? 16 : baseId, restored.get("baseRowId").asLong());
        Assertions.assertEquals(baseId < 0 ? 3 : 1, restored.get("defaultRowCommitVersion").asLong());
        Assertions.assertEquals(baseId < 0 ? 16 : 15, DeltaLakeDeleteConflictChecker.highWatermark(latest()));
        Assertions.assertFalse(actions(3, "commitInfo").get(0).hasNonNull("tags"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"own", "other", "missing", "wrong"})
    void receiptDoesNotRetryOrCleanUpHistory(String scenario) throws Exception {
        Snapshot target = setupTable(Map.of());
        log(1, Map.of("add", file("orphan.parquet")));
        Snapshot base = latest();
        var destination = DeltaKernelCompat.AlterTarget.filesystem(runtime.engine, location,
                DeltaKernelCompat.tableId(base));
        var wrapped = withCommitter(base, (engine, rows, commit) -> {
            if (scenario.equals("own")) {
                base.getCommitter().commit(engine, rows, commit);
            } else if (!scenario.equals("missing")) {
                try {
                    String id = scenario.equals("other") ? "rival" : DeltaKernelCompat.transactionId(commit);
                    log(2, Map.of("commitInfo", Map.of("txnId", id, "operation", "RESTORE")));
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }
            throw new CommitFailedException(true, true, "lost acknowledgement");
        });
        var plan = DeltaLakeRestorePlan.build(runtime.engine, wrapped, target,
                DeltaLakeProcedureOps.restoreTarget(null, Map.of("version", "0")));
        if (scenario.equals("own")) {
            DeltaKernelCompat.commitRestore(destination, plan);
            Assertions.assertTrue(Files.exists(table.resolve("_delta_log/00000000000000000002.crc")));
        } else {
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaKernelCompat.commitRestore(destination, plan));
            if (scenario.equals("other")) {
                Assertions.assertTrue(error.getMessage().contains("conflict"));
            } else {
                Assertions.assertEquals("08007", ((SQLException) error.getCause()).getSQLState());
                Assertions.assertTrue(error.getMessage().contains("verify $history before retrying"));
            }
        }
        Assertions.assertFalse(Files.exists(version(3)));
    }
}
