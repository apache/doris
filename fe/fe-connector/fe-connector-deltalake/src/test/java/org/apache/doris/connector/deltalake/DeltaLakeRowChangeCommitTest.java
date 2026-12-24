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

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;
import org.apache.doris.thrift.TDeltaLakeDeleteTargetFile;

import com.fasterxml.jackson.databind.JsonNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.StringType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

class DeltaLakeRowChangeCommitTest extends DeltaLakeWriteTestBase {
    private static final String SOURCE = "p=old/source.parquet";
    private Snapshot base;
    private Map<String, TDeltaLakeDeleteTargetFile> candidates;
    private int sequence;

    private void prepare(boolean cdf) throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))),
                Map.of("delta.enableDeletionVectors", "false", "delta.enableChangeDataFeed", Boolean.toString(cdf)),
                null);
        var source = data(SOURCE, List.of("old"));
        log(1, Map.of("add", Map.of("path", SOURCE, "size", source.getFileSize(), "modificationTime", 1L,
                "stats", "{\"numRecords\":1}", "partitionValues", Map.of("p", "old"), "dataChange", true)));
        base = latest();
        candidates = Map.of(SOURCE, new TDeltaLakeDeleteTargetFile().setOriginalFilePath(SOURCE)
                .setFileSize(source.getFileSize()).setNumRecords(1)
                .setPartitionValues(List.of("old")).setPartitionNullMask(List.of(false)));
    }

    private DeltaLakeConnectorTransaction begin(Snapshot snapshot, WriteOperation operation) {
        return begin(snapshot, operation, null);
    }

    private DeltaLakeConnectorTransaction begin(Snapshot snapshot, WriteOperation operation,
            DeltaKernelCompat.MergeEvolution evolution) {
        var reports = new DeltaLakeRowChangeReports(base.getPath(), QUERY, candidates, 0,
                DeltaLakeWriteSchema.from(base, evolution), DeltaKernelCompat.changeDataFeedEnabled(base),
                operation, false);
        var txn = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        txn.beginRowChange(snapshot, null, new DeltaLakeUnityCatalog.WriteStorage(
                runtime.engine, runtime.fileIO(), Map.of()), null, DeltaLakeStatementScope.ReadFence.NONE,
                reports, invalidations::incrementAndGet);
        return txn;
    }

    private TDeltaLakeCommitData retire(long updates) {
        return new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE)
                .setReferencedDataFilePath(SOURCE).setSourceNumRecords(1).setAffectedRows(1).setUpdatedRows(updates);
    }

    // The commit layer consumes the worker envelope. Content and row identities are verified with
    // the BE writer and Spark. Use a real Parquet file here to exercise ownership and size checks.
    private TDeltaLakeCommitData image(String partition, boolean cdc, long updates) throws Exception {
        String dir = partition == null ? "__HIVE_DEFAULT_PARTITION__" : partition.replace("/", "%2F");
        String name = name(QUERY, ++sequence);
        String relative = (cdc ? "_change_data/" : "") + "p=" + dir + "/"
                + (cdc ? name.replace("part-", "cdc-") : name);
        return data(relative, List.of(partition == null ? "" : partition))
                .setFilePath(base.getPath() + "/" + relative).setPartitionNullMask(List.of(partition == null))
                .setUpdatedRows(updates).setEntryType(cdc ? TDeltaLakeCommitEntryType.ADD_CDC_FILE
                        : TDeltaLakeCommitEntryType.ADD_DATA_FILE);
    }

    private static Path path(TDeltaLakeCommitData report) {
        return Path.of(new org.apache.hadoop.fs.Path(report.getFilePath()).toUri());
    }

    private Set<String> partitions(String key) throws Exception {
        return actions(2, key).stream().map(item -> item.at("/partitionValues/p").asText())
                .collect(Collectors.toSet());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void movingUpdateAndIndependentInsertCountOnceAcrossLostResponses(boolean merge) throws Exception {
        prepare(true);
        var attempts = new AtomicInteger();
        var txn = begin(withCommitter(base, (engine, actions, metadata) -> {
            attempts.incrementAndGet();
            base.getCommitter().commit(engine, actions, metadata);
            throw new CommitFailedException(true, true, "lost response");
        }), merge ? WriteOperation.MERGE : WriteOperation.UPDATE);
        var newRow = image("new/part", false, 1);
        var after = image("new/part", true, 1);
        var before = image("old", true, 1).setReferencedDataFilePath(SOURCE);
        for (var file : List.of(after, newRow, before, newRow, after)) {
            txn.addCommitData(serialize(file));
        }
        Assertions.assertEquals(0, txn.getUpdateCnt());
        if (merge) {
            var inserted = image(null, false, 0);
            txn.addCommitData(serialize(inserted));
            txn.addCommitData(serialize(inserted));
            txn.addCommitData(serialize(image(null, true, 0)));
            Assertions.assertEquals(1, txn.getUpdateCnt());
        }
        txn.addCommitData(serialize(retire(1)));
        txn.addCommitData(serialize(retire(1)));
        Assertions.assertEquals(merge ? 2 : 1, txn.getUpdateCnt());
        txn.commit();
        txn.commit();
        txn.rollback();
        Assertions.assertEquals(1, attempts.get());
        Assertions.assertEquals(1, invalidations.get());
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertEquals(SOURCE, actions(2, "remove").get(0).get("path").asText());
        Assertions.assertEquals(merge ? 2 : 1, actions(2, "add").size());
        Assertions.assertEquals(merge ? Set.of("new/part", "null") : Set.of("new/part"), partitions("add"));
        Assertions.assertEquals(merge ? 3 : 2, actions(2, "cdc").size());
        Assertions.assertEquals(merge ? Set.of("old", "new/part", "null") : Set.of("old", "new/part"),
                partitions("cdc"));
        for (var event : actions(2, "cdc")) {
            Assertions.assertFalse(event.get("dataChange").asBoolean());
        }
        var info = actions(2, "commitInfo").get(0);
        Assertions.assertEquals(merge ? "MERGE" : "UPDATE", info.get("operation").asText());
        Assertions.assertEquals(1L, info.get("readVersion").asLong());
        Assertions.assertFalse(info.get("isBlindAppend").asBoolean());
        JsonNode metrics = info.get("operationMetrics");
        if (merge) {
            Assertions.assertEquals("1", metrics.get("numTargetRowsUpdated").asText());
            Assertions.assertEquals("1", metrics.get("numTargetRowsInserted").asText());
            Assertions.assertEquals("0", metrics.get("numTargetRowsDeleted").asText());
        } else {
            Assertions.assertEquals("1", metrics.get("numUpdatedRows").asText());
        }
    }

    @Test
    void metadataImagesAndRowsCommitTogetherAndRecoverOneLostConfirmation() throws Exception {
        prepare(true);
        var evolution = DeltaKernelCompat.planMergeEvolution(runtime.engine, base, DeltaLakeCatalogType.FILESYSTEM,
                List.of(new ConnectorColumn("extra", ConnectorType.of("STRING"), "", false, null))).orElseThrow();
        var calls = new AtomicInteger();
        var txn = begin(withCommitter(base, (engine, actions, metadata) -> {
            calls.incrementAndGet();
            base.getCommitter().commit(engine, actions, metadata);
            throw new CommitFailedException(true, true, "lost confirmation");
        }), WriteOperation.MERGE, evolution);
        txn.addCommitData(serialize(retire(1)));
        txn.addCommitData(serialize(image("new", false, 1)));
        txn.addCommitData(serialize(image("new", true, 1)));
        txn.addCommitData(serialize(image("old", true, 1).setReferencedDataFilePath(SOURCE)));
        Assertions.assertEquals(1, latest().getVersion());
        txn.commit();
        txn.commit();
        txn.rollback();
        Assertions.assertEquals(1, calls.get());
        Assertions.assertEquals(1, txn.getUpdateCnt());
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertEquals(evolution.schema(), latest().getSchema());
        Assertions.assertEquals(1, actions(2, "metaData").size());
        Assertions.assertEquals(1, actions(2, "remove").size());
        Assertions.assertEquals(1, actions(2, "add").size());
        Assertions.assertEquals(2, actions(2, "cdc").size());
        Assertions.assertEquals("MERGE", actions(2, "commitInfo").get(0).get("operation").asText());
        Assertions.assertTrue(Files.isRegularFile(table.resolve(SOURCE)));
    }

    @Test
    void schemaCompetitionCleansAnUnpublishedImageAndNeverAltersTheWinner() throws Exception {
        prepare(false);
        var evolution = DeltaKernelCompat.planMergeEvolution(runtime.engine, base, DeltaLakeCatalogType.FILESYSTEM,
                List.of(new ConnectorColumn("lost", ConnectorType.of("INT"), "", true, null))).orElseThrow();
        var txn = begin(base, WriteOperation.MERGE, evolution);
        var pending = image("p", false, 0);
        txn.addCommitData(serialize(pending));
        DeltaKernelCompat.updateSchema(runtime.engine, location, DeltaKernelCompat.tableId(base),
                snapshot -> snapshot.getSchema().add("winner", StringType.STRING));
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("MERGE conflicts"), failure::getMessage);
        Assertions.assertFalse(Files.exists(path(pending)));
        Assertions.assertEquals(List.of("id", "p", "winner"), latest().getSchema().fieldNames());
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertTrue(Files.isRegularFile(table.resolve(SOURCE)));
    }

    @Test
    void recoversInsertOnlyMergeByItsDataAndCdcFiles() throws Exception {
        prepare(true);
        candidates = Map.of();
        var calls = new AtomicInteger();
        var txn = begin(withCommitter(base, (engine, actions, metadata) -> {
            calls.incrementAndGet();
            base.getCommitter().commit(engine, actions, metadata);
            throw unknown(metadata.getVersion());
        }), WriteOperation.MERGE);
        txn.addCommitData(serialize(image("b", false, 0)));
        txn.addCommitData(serialize(image("b", true, 0)));
        txn.commit();
        Assertions.assertEquals(1, calls.get());
        Assertions.assertEquals(1, txn.getUpdateCnt());
        Assertions.assertEquals(2L, latest().getVersion());
        Assertions.assertEquals(List.of(), actions(2, "remove"));
        Assertions.assertEquals(Set.of("b"), partitions("add"));
        Assertions.assertEquals(Set.of("b"), partitions("cdc"));
        Assertions.assertFalse(actions(2, "commitInfo").get(0).get("isBlindAppend").asBoolean());
    }

    @Test
    void newMatchAfterAReadOfAbsenceAbortsInsteadOfBlindAppending() throws Exception {
        prepare(false);
        candidates = Map.of();
        var txn = begin(base, WriteOperation.MERGE);
        var pending = image("b", false, 0);
        txn.addCommitData(serialize(pending));
        var other = txn(base, "e-f");
        var winner = data("p=b/" + name("e-f", 0), List.of("b")).setFilePath(
                base.getPath() + "/p=b/" + name("e-f", 0));
        other.addCommitData(serialize(winner));
        other.commit();
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("MERGE conflicts with target version 2"),
                failure.getMessage());
        Assertions.assertEquals(2L, latest().getVersion());
        Assertions.assertFalse(Files.exists(path(pending)));
        Assertions.assertTrue(Files.exists(path(winner)));
        Assertions.assertTrue(Files.exists(table.resolve(SOURCE)));
    }

    @Test
    void unknownOutcomeRetainsTheDataAndBothCdcImages() throws Exception {
        prepare(true);
        var txn = begin(withCommitter(base, (engine, actions, metadata) -> {
            throw unknown(metadata.getVersion());
        }), WriteOperation.UPDATE);
        var outputs = List.of(image("new", false, 1), image("new", true, 1),
                image("old", true, 1).setReferencedDataFilePath(SOURCE));
        txn.addCommitData(serialize(retire(1)));
        for (var item : outputs) {
            txn.addCommitData(serialize(item));
        }
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("UPDATE commit state is unknown"), failure.getMessage());
        txn.rollback();
        for (var item : outputs) {
            Assertions.assertTrue(Files.exists(path(item)));
        }
        Assertions.assertTrue(Files.exists(table.resolve(SOURCE)));
        Assertions.assertEquals(1L, latest().getVersion());
    }

    @ParameterizedTest
    @ValueSource(strings = {"missingNew", "wrongAfter", "wrongPreimage", "wrongPartition", "missingBefore",
            "missingAfter", "missingSource", "duplicatePath", "negative", "absent", "tooMany"})
    void refusesHalfUpdatesAndReclaimsOnlyNewFiles(String fault) throws Exception {
        prepare(true);
        var txn = begin(base, WriteOperation.MERGE);
        var written = image("moved", false, 1);
        if (!"missingNew".equals(fault)) {
            txn.addCommitData(serialize(written));
        }
        if (!"missingAfter".equals(fault)) {
            txn.addCommitData(serialize(image("wrongPartition".equals(fault) ? "wrong" : "moved",
                    true, "wrongAfter".equals(fault) ? 0 : 1)));
        }
        if (!"missingBefore".equals(fault)) {
            txn.addCommitData(serialize(image("old", true, "wrongPreimage".equals(fault) ? 0 : 1)
                    .setReferencedDataFilePath(SOURCE)));
        }
        var change = retire(1);
        switch (fault) {
            case "missingSource" -> { }
            case "duplicatePath" -> {
                txn.addCommitData(serialize(change));
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> txn.addCommitData(serialize(written.setUpdatedRows(0))));
            }
            case "negative", "absent", "tooMany" -> {
                if ("absent".equals(fault)) {
                    change.unsetUpdatedRows();
                } else {
                    change.setUpdatedRows("negative".equals(fault) ? -1 : 2);
                }
                Assertions.assertThrows(DorisConnectorException.class, () -> txn.addCommitData(serialize(change)));
            }
            default -> txn.addCommitData(serialize(change));
        }
        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertFalse(Files.exists(version(2)));
        Assertions.assertTrue(Files.isRegularFile(table.resolve(SOURCE)));
        Assertions.assertEquals("missingNew".equals(fault), Files.exists(path(written)));
    }

    @Test
    void noActionCreatesNoVersionAndUpdateRejectsAnInsertOrDelete() throws Exception {
        prepare(false);
        for (WriteOperation operation : List.of(WriteOperation.UPDATE, WriteOperation.MERGE)) {
            var txn = begin(base, operation);
            txn.commit();
            Assertions.assertEquals(0, txn.getUpdateCnt());
        }
        for (var item : List.of(retire(0), image("wrong", false, 0))) {
            var txn = begin(base, WriteOperation.UPDATE);
            Assertions.assertThrows(DorisConnectorException.class, () -> txn.addCommitData(serialize(item)));
            Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        }
        Assertions.assertEquals(1L, latest().getVersion());
    }
}
