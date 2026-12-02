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
import org.apache.doris.thrift.TDeltaLakeCommitData;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeTransactionTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String QUERY = "a-b";
    private static final StructType DATA = new StructType().add("id", IntegerType.INTEGER);
    @TempDir
    Path warehouse;
    private Path table;
    private DeltaLakeRuntime runtime;
    private String location;
    private final AtomicInteger invalidations = new AtomicInteger();

    @BeforeEach
    void setUp() {
        table = warehouse.resolve("table with spaces");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                new RecordingConnectorContext());
    }

    @AfterEach
    void tearDown() throws Exception {
        runtime.close();
    }

    private Snapshot create() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(), Map.of(), null);
        return latest();
    }

    private Snapshot latest() {
        return TableManager.loadSnapshot(location).build(runtime.engine);
    }

    private DeltaLakeConnectorTransaction txn(Snapshot base, String query) {
        DeltaLakeConnectorTransaction transaction = new DeltaLakeConnectorTransaction(1, runtime, query);
        transaction.beginWrite(base, DeltaLakeWriteSchema.from(base), base.getPath(), invalidations::incrementAndGet);
        return transaction;
    }

    private String name(String query, int sequence) {
        return "part-00000-" + query + "-c-d-" + sequence + ".c000.snappy.parquet";
    }

    private byte[] serialize(TDeltaLakeCommitData data) throws Exception {
        return new TSerializer(new TBinaryProtocol.Factory()).serialize(data);
    }

    private TDeltaLakeCommitData data(String relative, List<String> partition) throws Exception {
        Path file = table.resolve(relative);
        Files.createDirectories(file.getParent());
        var values = VectorUtils.buildColumnVector(List.of(17), IntegerType.INTEGER);
        var batch = new FilteredColumnarBatch(new DefaultColumnarBatch(1, DATA, new ColumnVector[] {values}),
                Optional.empty());
        runtime.engine.getParquetHandler().writeParquetFileAtomically(location + "/" + relative,
                Utils.singletonCloseableIterator(batch));
        return new TDeltaLakeCommitData().setFilePath(location + "/" + relative)
                .setFileSize(Files.size(file)).setModificationTime(Files.getLastModifiedTime(file).toMillis())
                .setRowCount(1).setPartitionValues(partition)
                .setPartitionNullMask(partition.stream().map(value -> false).toList());
    }

    private void report(DeltaLakeConnectorTransaction txn, String query, int sequence) throws Exception {
        txn.addCommitData(serialize(data(name(query, sequence), List.of())));
    }

    private CommitStateUnknownException unknown(long version) {
        return new CommitStateUnknownException(version, 1, new CommitFailedException(true, true, "injected unknown"));
    }

    private Snapshot withCommitter(Snapshot base, Committer committer) {
        return TableManager.loadSnapshot(location).atVersion(base.getVersion()).withCommitter(committer)
                .build(runtime.engine);
    }

    @Test
    void emptyAppendAndDuplicateReportsDoNotInflateCountsOrCreateVersions() throws Exception {
        Snapshot base = create();
        var empty = txn(base, QUERY);
        empty.commit();
        Assertions.assertEquals(0, latest().getVersion());
        Assertions.assertEquals("DELTALAKE", empty.profileLabel());
        var tx = txn(base, QUERY);
        byte[] data = serialize(data(name(QUERY, 1), List.of()));
        tx.addCommitData(data);
        tx.addCommitData(data);
        Assertions.assertEquals(1, tx.getUpdateCnt());
        tx.commit();
        tx.commit();
        tx.close();
        Assertions.assertEquals(1, latest().getVersion());
        Assertions.assertEquals(2, invalidations.get());
    }

    @Test
    void lateUnknownAfterPublicationRecoversSuccessAndPostCommitHooks() throws Exception {
        Snapshot base = create();
        var tx = txn(withCommitter(base, (engine, actions, metadata) -> {
            base.getCommitter().commit(engine, actions, metadata);
            throw unknown(metadata.getVersion());
        }), QUERY);
        report(tx, QUERY, 1);
        tx.commit();
        tx.rollback();
        tx.close();
        Assertions.assertEquals(1, latest().getVersion());
        Assertions.assertTrue(Files.isRegularFile(table.resolve(name(QUERY, 1))));
        Assertions.assertTrue(Files.isRegularFile(table.resolve("_delta_log/00000000000000000001.crc")));
        Assertions.assertEquals(1, invalidations.get());
    }

    @Test
    void occupiedAttemptAbortsAllFilesAndKeepsWinningAppend() throws Exception {
        Snapshot base = create();
        var other = txn(base, "e-f");
        report(other, "e-f", 1);
        var tx = txn(withCommitter(base, (engine, actions, metadata) -> {
            other.commit();
            throw unknown(metadata.getVersion());
        }), QUERY);
        report(tx, QUERY, 1);
        report(tx, QUERY, 2);
        Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        tx.rollback();
        tx.close();
        Assertions.assertFalse(Files.exists(table.resolve(name(QUERY, 1))));
        Assertions.assertFalse(Files.exists(table.resolve(name(QUERY, 2))));
        Assertions.assertTrue(Files.isRegularFile(table.resolve(name("e-f", 1))));
        Assertions.assertEquals(2, invalidations.get());
    }

    @Test
    void rechecksOnlyTheUncertainVersionAfterRebase() throws Exception {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.checkpointInterval", "3"), null);
        Snapshot base = latest();
        for (int i = 1; i <= 2; i++) {
            var other = txn(latest(), "e-f");
            report(other, "e-f", i);
            other.commit();
        }
        var winner = txn(latest(), "e-f");
        report(winner, "e-f", 3);
        List<Long> attempts = new ArrayList<>();
        var tx = txn(withCommitter(base, (engine, actions, metadata) -> {
            long version = metadata.getVersion();
            boolean retry = attempts.contains(version);
            attempts.add(version);
            if (version == 1 || retry) {
                // v1 conflicts cleanly. The retry of v3 conflicts after our response was lost.
                return base.getCommitter().commit(engine, actions, metadata);
            }
            winner.commit();
            // The winner's v3 checkpoint still serves the complete table after older logs expire.
            Path log = table.resolve("_delta_log");
            Assertions.assertTrue(Files.isRegularFile(log.resolve("00000000000000000003.checkpoint.parquet")));
            Assertions.assertDoesNotThrow(() -> {
                Files.delete(log.resolve("00000000000000000001.json"));
                Files.delete(log.resolve("00000000000000000002.json"));
            });
            throw new CommitFailedException(true, false, "storage response lost", new IOException("timed out"));
        }), QUERY);
        report(tx, QUERY, 1);

        var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertEquals(List.of(1L, 3L, 3L), attempts);
        Assertions.assertTrue(failure.getMessage().contains("Other transactions occupied"), failure::getMessage);
        Assertions.assertFalse(Files.exists(table.resolve(name(QUERY, 1))));
        Assertions.assertTrue(Files.isRegularFile(table.resolve(name("e-f", 3))));
        Assertions.assertEquals(3, latest().getVersion());
    }

    @Test
    void missingLastAttemptAfterRebaseCannotBeProvedAborted() throws Exception {
        Snapshot base = create();
        for (int i = 0; i < 12; i++) {
            var winner = txn(latest(), "e-f");
            report(winner, "e-f", i);
            winner.commit();
        }
        List<Long> attempts = new ArrayList<>();
        var tx = txn(withCommitter(base, (engine, actions, metadata) -> {
            attempts.add(metadata.getVersion());
            if (metadata.getVersion() == 1) {
                return base.getCommitter().commit(engine, actions, metadata);
            }
            throw unknown(metadata.getVersion());
        }), QUERY);
        report(tx, QUERY, 1);
        report(tx, QUERY, 2);
        var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertEquals(List.of(1L, 13L), attempts);
        Assertions.assertEquals("08007", ((SQLException) failure.getCause()).getSQLState());
        Assertions.assertTrue(failure.getMessage().contains("$history"));
        tx.rollback();
        tx.close();
        Assertions.assertTrue(Files.exists(table.resolve(name(QUERY, 1))));
        Assertions.assertTrue(Files.exists(table.resolve(name(QUERY, 2))));
        Assertions.assertEquals(13, invalidations.get());
        Assertions.assertTrue(Files.exists(table.resolve("_delta_log/00000000000000000010.checkpoint.parquet")));
    }

    @Test
    void rejectsForeignPathsAndReclaimsOnlyUncommittedQueryFiles() throws Exception {
        Snapshot base = create();
        var tx = txn(base, QUERY);
        TDeltaLakeCommitData owned = data(name(QUERY, 1), List.of());
        for (String invalid : List.of(location + "/../" + name(QUERY, 1),
                location + "2/" + name(QUERY, 1), location + "/" + name("e-f", 1),
                location + "/other.parquet", location + "/_delta_log/" + name(QUERY, 1))) {
            byte[] fragment = serialize(owned.deepCopy().setFilePath(invalid));
            Assertions.assertThrows(DorisConnectorException.class, () -> tx.addCommitData(fragment));
        }
        byte[] valid = serialize(owned);
        tx.addCommitData(valid);
        tx.rollback();
        tx.close();
        Assertions.assertFalse(Files.exists(table.resolve(name(QUERY, 1))));
        Assertions.assertEquals(1, invalidations.get());
        Assertions.assertEquals(0, latest().getVersion());
    }

    @Test
    void writesOneUriEncodingOfActualHiveDirectoryAndReadsPhysicalFile() throws Exception {
        var schema = DATA.add("p", StringType.STRING);
        DeltaKernelCompat.createTable(runtime.engine, location, schema,
                DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of(), null);
        var tx = txn(latest(), QUERY);
        String name = name(QUERY, 7);
        String relative = "p=a%2Fb%25 space/" + name;
        tx.addCommitData(serialize(data(relative, List.of("a/b% space"))));
        tx.commit();
        JsonNode add = Files.readAllLines(table.resolve("_delta_log/00000000000000000001.json")).stream()
                .map(line -> {
                    try {
                        return JSON.readTree(line);
                    } catch (IOException e) {
                        throw new IllegalArgumentException(e);
                    }
                }).filter(node -> node.has("add")).findFirst().orElseThrow().get("add");
        Assertions.assertEquals("p=a%252Fb%2525%20space/" + name, add.get("path").asText());
        Assertions.assertEquals("a/b% space", add.get("partitionValues").get("p").asText());
        Scan scan = latest().getScanBuilder().build();
        try (var batches = scan.getScanFiles(runtime.engine); var rows = batches.next().getRows()) {
            Row file = rows.next();
            var status = DeltaKernelCompat.fileStatus(file);
            try (var data = runtime.engine.getParquetHandler().readParquetFiles(
                    Utils.singletonCloseableIterator(status), DATA, Optional.empty())) {
                Assertions.assertTrue(data.hasNext());
                try (var records = data.next().getData().getRows()) {
                    Assertions.assertTrue(records.hasNext());
                    Assertions.assertEquals(17, records.next().getInt(0));
                }
            }
        }
    }

    @Test
    void concurrentBlindAppendsRebaseAndReturnFreshVersions() throws Exception {
        Snapshot base = create();
        var first = txn(base, QUERY);
        var second = txn(base, "e-f");
        report(first, QUERY, 1);
        report(second, "e-f", 1);
        CyclicBarrier start = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            List<Future<Void>> results = new ArrayList<>();
            for (var transaction : List.of(first, second)) {
                results.add(pool.submit((Callable<Void>) () -> {
                    start.await();
                    transaction.commit();
                    return null;
                }));
            }
            for (var result : results) {
                result.get();
            }
        } finally {
            pool.shutdownNow();
        }
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertEquals(2, invalidations.get());
    }

    @Test
    void replayedReportForActiveFileNeverAuthorizesItsDeletion() throws Exception {
        var original = txn(create(), QUERY);
        byte[] fragment = serialize(data(name(QUERY, 1), List.of()));
        original.addCommitData(fragment);
        original.commit();
        var replay = txn(latest(), QUERY);
        replay.addCommitData(fragment);
        replay.rollback();
        replay.close();
        Assertions.assertTrue(Files.isRegularFile(table.resolve(name(QUERY, 1))));
        Assertions.assertEquals(1, latest().getVersion());
    }

    @Test
    void replayedTombstonedFileRemainsAvailableForTimeTravel() throws Exception {
        var original = txn(create(), QUERY);
        String file = name(QUERY, 1);
        byte[] fragment = serialize(data(file, List.of()));
        original.addCommitData(fragment);
        original.commit();
        Files.writeString(table.resolve("_delta_log/00000000000000000002.json"), JSON.writeValueAsString(
                Map.of("remove", Map.of("path", file, "deletionTimestamp", System.currentTimeMillis(),
                        "dataChange", true))) + "\n");
        var replay = txn(latest(), QUERY);
        replay.addCommitData(fragment);
        replay.rollback();
        Assertions.assertTrue(Files.isRegularFile(table.resolve(file)));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void nonConflictIoRetryLimitIsNotProofOfAbort() throws Exception {
        Snapshot base = create();
        AtomicInteger attempted = new AtomicInteger();
        var tx = txn(withCommitter(base, (engine, actions, metadata) -> {
            attempted.incrementAndGet();
            throw new CommitFailedException(true, false, "lost storage response", new IOException("unavailable"));
        }), QUERY);
        report(tx, QUERY, 3);
        var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertEquals("08007", ((SQLException) failure.getCause()).getSQLState());
        Assertions.assertEquals(11, attempted.get());
        tx.close();
        Assertions.assertTrue(Files.isRegularFile(table.resolve(name(QUERY, 3))));
    }

    @Test
    void metadataChangeConflictsWithoutPublishingOrDeletingOtherFiles() throws Exception {
        Snapshot base = create();
        var tx = txn(base, QUERY);
        report(tx, QUERY, 1);
        DeltaKernelCompat.updateSchema(runtime.engine, location, DeltaKernelCompat.tableId(base),
                snapshot -> snapshot.getSchema().add("new_column", StringType.STRING));
        var failure = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        Assertions.assertTrue(failure.getMessage().contains("aborted"), failure::getMessage);
        Assertions.assertFalse(Files.exists(table.resolve(name(QUERY, 1))));
        Assertions.assertEquals(1, latest().getVersion());
    }

    @Test
    void rejectsFileUnderLinkedPartitionAndLeavesOutsideFileAlone() throws Exception {
        var struct = DATA.add("p", StringType.STRING);
        DeltaKernelCompat.createTable(runtime.engine, location, struct,
                DataLayoutSpec.partitioned(List.of(new Column("p"))), Map.of(), null);
        var tx = txn(latest(), QUERY);
        Path other = Files.createDirectory(warehouse.resolve("outside"));
        Files.createSymbolicLink(table.resolve("p=test"), other);
        String relative = "p=test/" + name(QUERY, 1);
        Files.writeString(other.resolve(name(QUERY, 1)), "foreign");
        var report = new TDeltaLakeCommitData().setFilePath(location + "/" + relative).setRowCount(1)
                .setModificationTime(1).setFileSize(7).setPartitionValues(List.of("test"))
                .setPartitionNullMask(List.of(false));
        tx.addCommitData(serialize(report));
        Assertions.assertThrows(DorisConnectorException.class, tx::commit);
        tx.rollback();
        tx.close();
        Assertions.assertEquals("foreign", Files.readString(other.resolve(name(QUERY, 1))));
        Assertions.assertEquals(0, latest().getVersion());
    }

    @Test
    void mappedAppendWithV2PolicyPublishesClassicCheckpointAndPhysicalPartition() throws Exception {
        var struct = DATA.add("part", StringType.STRING);
        DeltaKernelCompat.createTable(runtime.engine, location, struct,
                DataLayoutSpec.partitioned(List.of(new Column("part"))),
                Map.of("delta.columnMapping.mode", "name", "delta.checkpointPolicy", "v2",
                        "delta.checkpointInterval", "2"), null);
        for (int i = 1; i <= 2; i++) {
            var tx = txn(latest(), QUERY);
            String relative = "af/" + name(QUERY, i);
            tx.addCommitData(serialize(data(relative, List.of("v"))));
            tx.commit();
        }
        String physical = latest().getSchema().get("part").getMetadata().getString("delta.columnMapping.physicalName");
        String commit = Files.readString(table.resolve("_delta_log/00000000000000000002.json"));
        Assertions.assertTrue(commit.contains("\"" + physical + "\":\"v\""), commit);
        Assertions.assertTrue(Files.isRegularFile(table.resolve("_delta_log/00000000000000000002.checkpoint.parquet")));
        Assertions.assertTrue(Files.isRegularFile(table.resolve("_delta_log/00000000000000000002.crc")));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void checksumFailureAfterAppendCannotCauseSecondCommit() throws Exception {
        Snapshot base = create();
        runtime.close();
        AtomicInteger hooks = new AtomicInteger();
        runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                new RecordingConnectorContext(), io -> new DefaultEngine(io) {
                    @Override
                    public JsonHandler getJsonHandler() {
                        return new DefaultJsonHandler(io) {
                            @Override
                            public void writeJsonFileAtomically(String path, CloseableIterator<Row> actions,
                                    boolean overwrite) throws IOException {
                                if (path.endsWith(".crc")) {
                                    hooks.incrementAndGet();
                                    try (actions) {
                                        throw new IOException("injected checksum write failure");
                                    }
                                }
                                super.writeJsonFileAtomically(path, actions, overwrite);
                            }
                        };
                    }
                });
        var tx = txn(base, QUERY);
        report(tx, QUERY, 1);
        tx.commit();
        tx.close();
        Assertions.assertEquals(1, hooks.get());
        Assertions.assertEquals(1, latest().getVersion());
        Assertions.assertEquals(1, invalidations.get());
    }
}
