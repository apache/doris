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
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.actions.RemoveFile;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

class DeltaLakeCheckpointStatsTest extends DeltaLakeWriteTestBase {
    private static final Map<String, Object> STATS = Map.of("numRecords", 1,
            "minValues", Map.of("id", 7), "maxValues", Map.of("id", 17), "nullCount", Map.of("id", 0));
    private final StructType parsed = new StructType().add("numRecords", LongType.LONG)
            .add("minValues", DATA).add("maxValues", DATA)
            .add("nullCount", new StructType().add("id", LongType.LONG));
    private final StructType projection = new StructType().add("protocol", Protocol.FULL_SCHEMA)
            .add("metaData", Metadata.FULL_SCHEMA).add("add", AddFile.FULL_SCHEMA.add("stats_parsed", parsed));
    private Path checkpoint;
    private String metadataText;
    private String addText;

    private Snapshot fixture(String format, boolean managed) throws Exception {
        create();
        ObjectNode metadata = (ObjectNode) actions(0, "metaData").get(0);
        var readers = new java.util.ArrayList<String>();
        var writers = new java.util.ArrayList<String>();
        if (managed) {
            readers.add("catalogManaged");
            writers.addAll(List.of("catalogManaged", "inCommitTimestamp"));
            ((ObjectNode) metadata.get("configuration")).put("delta.enableInCommitTimestamps", "true")
                    .put("io.unitycatalog.tableId", UUID.randomUUID().toString());
        }
        if ("v2".equals(format)) {
            readers.add("v2Checkpoint");
            writers.add("v2Checkpoint");
        }
        metadataText = JSON.writeValueAsString(Map.of("protocol", Map.of("minReaderVersion", 3,
                "minWriterVersion", 7, "readerFeatures", readers, "writerFeatures", writers))) + "\n"
                + JSON.writeValueAsString(Map.of("metaData", metadata)) + "\n";
        var file = data(name(QUERY, 1), List.of());
        ObjectNode add = JSON.createObjectNode().put("path", name(QUERY, 1)).put("size", file.getFileSize())
                .put("modificationTime", file.getModificationTime()).put("dataChange", true);
        add.putObject("partitionValues");
        add.putNull("stats");
        add.set("stats_parsed", JSON.valueToTree(STATS));
        addText = JSON.writeValueAsString(Map.of("add", add)) + "\n";
        log(1, Map.of("add", add), Map.of("commitInfo", Map.of("inCommitTimestamp", 1)));
        checkpoint = table.resolve("_delta_log/00000000000000000001.checkpoint.parquet");
        if ("multipart".equals(format)) {
            checkpoint = table.resolve("_delta_log/00000000000000000001.checkpoint.0000000002.0000000002.parquet");
            parquet(table.resolve("_delta_log/00000000000000000001.checkpoint.0000000001.0000000002.parquet"),
                    addText);
            parquet(checkpoint, metadataText);
            Files.writeString(table.resolve("_delta_log/_last_checkpoint"), "{\"version\":1,\"size\":3,\"parts\":2}");
        } else if ("v2".equals(format)) {
            String sidecar = UUID.randomUUID() + ".parquet";
            Path filePath = Files.createDirectories(table.resolve("_delta_log/_sidecars")).resolve(sidecar);
            parquet(filePath, addText);
            checkpoint = table.resolve("_delta_log/00000000000000000001.checkpoint." + UUID.randomUUID() + ".json");
            Files.writeString(checkpoint, metadataText
                    + JSON.writeValueAsString(Map.of("checkpointMetadata", Map.of("version", 1))) + "\n"
                    + JSON.writeValueAsString(Map.of("sidecar", Map.of("path", sidecar,
                            "sizeInBytes", Files.size(filePath), "modificationTime", 1))) + "\n");
        } else {
            parquet(checkpoint, ("missing".equals(format) ? metadataText.lines().findFirst().orElseThrow() + "\n"
                    : metadataText) + addText);
            Files.writeString(table.resolve("_delta_log/_last_checkpoint"), "{\"version\":1,\"size\":3}");
        }
        metadata.put("schemaString", new StructType().add("renamed", StringType.STRING).toJson());
        log(2, Map.of("metaData", metadata), Map.of("commitInfo", Map.of("inCommitTimestamp", 2)));
        Files.delete(version(0));
        var builder = TableManager.loadSnapshot(location).atVersion(2);
        return (managed ? builder.withMaxCatalogVersion(2) : builder).build(runtime.engine);
    }

    private void parquet(Path target, String text) throws Exception {
        Path source = warehouse.resolve("actions.json");
        Files.writeString(source, text);
        var status = runtime.engine.getFileSystemClient().getFileStatus(source.toUri().toString());
        try (CloseableIterator<ColumnarBatch> batches = runtime.engine.getJsonHandler().readJsonFiles(
                DeltaKernelCompat.singleLogFile(status), projection, Optional.empty())) {
            runtime.engine.getParquetHandler().writeParquetFileAtomically(new org.apache.hadoop.fs.Path("file", null, target.toString()).toString(),
                    batches.map(batch -> new FilteredColumnarBatch(batch, Optional.empty())));
        }
    }

    @ParameterizedTest
    @CsvSource({"single,false", "multipart,false", "v2,false", "single,true", "multipart,true", "v2,true"})
    void recoversHistoricalSchemaFromTheSelectedCheckpoint(String format, boolean managed) throws Exception {
        Snapshot snapshot = fixture(format, managed);
        Assertions.assertEquals(Optional.of(1L), snapshot.getLogSegment().getCheckpointVersionOpt());
        var removals = new DeltaKernelCompat.OverwriteFiles(snapshot, true, ignored -> true);
        removals.collect(runtime.engine, snapshot, Set.of());
        Assertions.assertEquals(1, removals.actions.size());
        Row remove = removals.actions.get(0).getStruct(SingleAction.REMOVE_FILE_ORDINAL);
        JsonNode stats = JSON.readTree(remove.getString(RemoveFile.FULL_SCHEMA.indexOf("stats")));
        Assertions.assertEquals(JSON.valueToTree(STATS), stats);
        var proof = new DeltaLakeMetadataDelete(snapshot, ZoneOffset.UTC, ConnectorLiteral.ofBoolean(true));
        var delete = DeltaKernelCompat.metadataDelete(runtime.engine, snapshot, proof, () -> false).orElseThrow();
        Assertions.assertEquals(1, delete.affectedRows());
        Row erased = delete.actions.get(0).getStruct(SingleAction.REMOVE_FILE_ORDINAL);
        Assertions.assertEquals(stats, JSON.readTree(erased.getString(RemoveFile.FULL_SCHEMA.indexOf("stats"))));
    }

    @ParameterizedTest
    @CsvSource({"single", "multipart", "v2"})
    void restoreRecoversParsedStatisticsFromHistoricalCheckpoint(String format) throws Exception {
        fixture(format, false);
        var target = TableManager.loadSnapshot(location).atVersion(1).build(runtime.engine);
        log(3, Map.of("remove", Map.of("path", name(QUERY, 1), "dataChange", true,
                "deletionTimestamp", System.currentTimeMillis())));
        Snapshot head = latest();
        var plan = DeltaLakeRestorePlan.build(runtime.engine, head, target,
                DeltaLakeProcedureOps.restoreTarget(null, Map.of("version", "1")));
        Assertions.assertEquals(1, plan.additions().size());
        Row restored = plan.additions().iterator().next();
        Assertions.assertEquals(JSON.valueToTree(STATS), JSON.readTree(new AddFile(restored).getStatsJson()
                .orElseThrow()));
    }

    @Test
    void rejectsCheckpointWithoutMetadataRatherThanUsingTheLatestSchema() throws Exception {
        Snapshot snapshot = fixture("missing", false);
        var removals = new DeltaKernelCompat.OverwriteFiles(snapshot, true, ignored -> true);
        var failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> removals.collect(runtime.engine, snapshot, Set.of()));
        Assertions.assertTrue(failure.getMessage().contains("has no metadata schema"));
    }
}
