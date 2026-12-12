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
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;
import org.apache.doris.thrift.TDeltaLakeDeleteTargetFile;
import org.apache.doris.thrift.TDeltaLakeWriteMode;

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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeCowDeleteTest extends DeltaLakeWriteTestBase {
    private static final String SOURCE = "p=old/original.parquet";
    private Snapshot base;
    private TDeltaLakeDeleteTargetFile target;
    private TDeltaLakeCommitData remove;
    private String dir;

    private void fixture(String partition) throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA.add("p", StringType.STRING),
                DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of("delta.enableDeletionVectors", "false"),
                null);
        dir = "p=" + (partition == null || partition.isEmpty() ? "__HIVE_DEFAULT_PARTITION__" : partition) + "/";
        String value = partition == null ? null : partition.replace("%2F", "/");
        log(1, Map.of("add", Map.of("path", SOURCE, "size", 35, "partitionValues", Collections.singletonMap("p", value),
                "modificationTime", 1, "stats", "{\"numRecords\":3}", "dataChange", true)));
        base = latest();
        target = new TDeltaLakeDeleteTargetFile().setOriginalFilePath(SOURCE).setNumRecords(3).setFileSize(35)
                .setPartitionValues(List.of(value == null ? "" : value))
                .setPartitionNullMask(List.of(value == null));
        remove = new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE)
                .setReferencedDataFilePath(SOURCE).setSourceNumRecords(3).setAffectedRows(1);
    }

    private DeltaLakeConnectorTransaction transaction(Snapshot snapshot) throws Exception {
        var txn = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        var reports = new DeltaLakeDeleteReports(base.getPath(), QUERY, Map.of(SOURCE, target), 0,
                DeltaLakeWriteSchema.from(base));
        txn.beginRowDelete(snapshot, null, new DeltaLakeUnityCatalog.WriteStorage(
                        runtime.engine, runtime.fileIO(), Map.of()),
                DeltaLakeStatementScope.ReadFence.NONE, reports, invalidations::incrementAndGet);
        return txn;
    }

    private TDeltaLakeCommitData survivor(int sequence) throws Exception {
        String relative = dir + name(QUERY, sequence);
        return data(relative, target.getPartitionValues())
                .setFilePath(base.getPath() + "/" + relative)
                .setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE)
                .setReferencedDataFilePath(SOURCE).setPartitionNullMask(target.getPartitionNullMask());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "a%2Fb", "NULL"})
    void rollingOutputsKeepTheOriginalPartitionAndCountOnlyRemovedRows(String text) throws Exception {
        String value = "NULL".equals(text) ? null : text;
        fixture(value);
        AtomicInteger attempts = new AtomicInteger();
        var txn = transaction(withCommitter(base, (engine, actions, metadata) -> {
            attempts.incrementAndGet();
            base.getCommitter().commit(engine, actions, metadata);
            throw new CommitFailedException(true, true, "lost response");
        }));
        var one = survivor(1);
        txn.addCommitData(serialize(one));
        txn.addCommitData(serialize(one));
        Assertions.assertEquals(0, txn.getUpdateCnt());
        txn.addCommitData(serialize(remove));
        txn.addCommitData(serialize(survivor(2)));
        Assertions.assertEquals(1, txn.getUpdateCnt());
        txn.commit();
        txn.commit();
        Assertions.assertEquals(1, attempts.get());
        Assertions.assertEquals(1, actions(2, "remove").size());
        Assertions.assertEquals(SOURCE, actions(2, "remove").get(0).path("path").asText());
        Assertions.assertEquals(2, actions(2, "add").size());
        for (var add : actions(2, "add")) {
            Assertions.assertEquals(actions(1, "add").get(0).get("partitionValues"), add.get("partitionValues"));
            Assertions.assertEquals(1, JSON.readTree(add.get("stats").asText()).path("numRecords").asLong());
            String actual = DeltaKernelCompat.dataPath(base.getPath(), add.get("path").asText());
            Assertions.assertTrue(Files.exists(Path.of(new org.apache.hadoop.fs.Path(actual).toUri())));
        }
        Assertions.assertEquals("1", actions(2, "commitInfo").get(0).at("/operationMetrics/numDeletedRows").asText());
    }

    @ParameterizedTest
    @ValueSource(strings = {"orphan", "missing", "short", "extra", "wrongPartition", "unknownSource", "vector"})
    void rejectsIncompleteOrContradictoryRewritesBeforePublication(String scenario) throws Exception {
        fixture("home");
        var txn = transaction(base);
        Path old = Files.createDirectories(table.resolve("p=old")).resolve("original.parquet");
        Files.write(old, new byte[35]);
        if (!"orphan".equals(scenario)) {
            txn.addCommitData(serialize(remove));
        }
        switch (scenario) {
            case "orphan", "short" -> txn.addCommitData(serialize(survivor(1)));
            case "extra" -> txn.addCommitData(serialize(survivor(1).setRowCount(3)));
            case "wrongPartition" -> {
                dir = "p=other/";
                var file = survivor(1).setPartitionValues(List.of("other"));
                Assertions.assertThrows(DorisConnectorException.class, () -> txn.addCommitData(serialize(file)));
            }
            case "unknownSource" -> Assertions.assertThrows(DorisConnectorException.class, () ->
                    txn.addCommitData(serialize(survivor(1).setReferencedDataFilePath("other.parquet"))));
            case "vector" -> Assertions.assertThrows(DorisConnectorException.class, () ->
                    txn.addCommitData(serialize(survivor(1).setDvOffset(1))));
            case "missing" -> { }
            default -> throw new AssertionError(scenario);
        }
        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertFalse(Files.exists(version(2)));
        Assertions.assertEquals(35, Files.size(old));
        if (List.of("orphan", "short", "extra").contains(scenario)) {
            Assertions.assertFalse(Files.exists(table.resolve(dir + name(QUERY, 1))));
        }
    }

    @Test
    void cowHasADedicatedFullSchemaAndNeverLeaksThePointLookupFilter() throws Exception {
        fixture("p");
        var handle = new DeltaLakeTableHandle("db", "t", base);
        var txn = new DeltaLakeConnectorTransaction(10, runtime, QUERY);
        var session = new TestingConnectorSession(QUERY) {
            @Override
            public Optional<ConnectorTransaction> getCurrentTransaction() {
                return Optional.of(txn);
            }
        };
        try (var connector = new DeltaLakeConnector(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext()); var metadata = connector.getMetadata(session)) {
            metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
            var writes = connector.getWritePlanProvider();
            connector.getScanPlanProvider(handle).planScan(session, ConnectorScanRequest.builder(handle,
                    List.of(DeltaLakeDeleteScan.Locator.INSTANCE)).build());
            String identity = writes.getWriteMetadataIdentity(session, handle);
            var request = new DeltaLakeDeleteCommitTest.Request(handle, identity);
            var plan = writes.planWrite(session, request).getDataSink();
            Assertions.assertEquals("deltalake-delete-cow", plan.getRequiredWorkerCapability());
            var sink = plan.getDeltalakeTableSink();
            Assertions.assertEquals(TDeltaLakeWriteMode.DELETE_COW, sink.getWriteMode());
            Assertions.assertFalse(sink.isSetWriteSchema());
            Assertions.assertEquals(2, sink.getCowWriteSchema().getRootField().getFieldsSize());
            Assertions.assertEquals(List.of(1), sink.getPartitionColumnIndices());
            Assertions.assertFalse(sink.getCowScanParams().isSetRequiredSlots());
            Assertions.assertEquals(List.of("p"), sink.getDeleteTargetFiles().get(SOURCE).getPartitionValues());
            txn.rollback();
        }
    }
}
