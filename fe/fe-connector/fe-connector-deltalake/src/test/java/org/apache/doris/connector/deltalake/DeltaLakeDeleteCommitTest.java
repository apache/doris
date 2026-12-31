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
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;
import org.apache.doris.thrift.TDeltaLakeDeleteTargetFile;
import org.apache.doris.thrift.TDeltaLakeDeletionVectorDesc;
import org.apache.doris.thrift.TDeltaLakeWriteMode;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.checksum.CRCInfo;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.internal.deletionvectors.DeletionVectorStoredBitmap;
import io.delta.kernel.transaction.DataLayoutSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeDeleteCommitTest extends DeltaLakeWriteTestBase {
    // Portable payload and frames from Delta's log-replay-dv-key-cases golden table.
    private static final byte[] OLD = HexFormat.of().parseHex(
            "d1d339640100000000000000000000003a3000000100000000000000100000000000");
    private static final byte[] PACK = HexFormat.of().parseHex(
            "0100000024d1d339640100000000000000000000003a30000001000000000001001000000000000700b4e435c8"
            + "00000026d1d339640100000000000000000000003a300000010000000000020010000000000007000e00fd54c000");
    private static final String A = "a%20b.parquet";
    private static final String B = "b.parquet";
    private static final String PREFIX = "fe7";
    private static final String STATS = "{\"numRecords\":50,\"tightBounds\":true,"
            + "\"minValues\":{\"id\":0},\"maxValues\":{\"id\":49},\"nullCount\":{\"id\":0},\"extra\":true}";
    private Snapshot base;
    private Map<String, TDeltaLakeDeleteTargetFile> targets;
    private Path vector;
    private String encoded;
    private TDeltaLakeCommitData first;
    private TDeltaLakeCommitData second;

    private void fixture() throws Exception {
        fixture(50, 1, 99);
    }

    private void fixture(long baseId, long commitVersion, long watermark) throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.enableDeletionVectors", "true", "delta.enableChangeDataFeed", "true",
                        "delta.enableRowTracking", "true"), null);
        // Spark stores these settings in metadata. Kernel 4.4.1 reads but cannot set them via its DDL builder.
        var metadata = actions(0, "metaData").get(0);
        ((ObjectNode) metadata.get("configuration")).put("delta.randomizeFilePrefixes", "true")
                .put("delta.randomPrefixLength", "3");
        var old = Map.of("storageType", "i", "pathOrInlineDv", Base85Codec.encodeBytes(OLD),
                "sizeInBytes", OLD.length, "cardinality", 1);
        log(1, Map.of("metaData", metadata),
                Map.of("add", Map.of("path", A, "size", 42, "partitionValues", Map.of(), "dataChange", false,
                        "modificationTime", 7, "baseRowId", 0, "defaultRowCommitVersion", 1,
                        "tags", Map.of("test", "keep"), "deletionVector", old, "stats", STATS)),
                Map.of("add", Map.of("path", B, "size", 42, "partitionValues", Map.of(), "dataChange", true,
                        "modificationTime", 8, "baseRowId", baseId, "defaultRowCommitVersion", commitVersion,
                        "stats", STATS)),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking", "removed", false,
                        "configuration", "{\"rowIdHighWaterMark\":" + watermark + "}")));
        base = latest();
        targets = Map.of(A, target(A).setExistingDeletionVector(new TDeltaLakeDeletionVectorDesc()
                        .setInlineData(OLD).setSizeInBytes(OLD.length).setCardinality(1)),
                B, target(B));
        UUID uuid = ownerUuid(QUERY);
        encoded = PREFIX + Base85Codec.encodeUUID(uuid);
        vector = Files.createDirectories(table.resolve(PREFIX)).resolve("deletion_vector_" + uuid + ".bin");
        Files.write(vector, PACK);
        String path = base.getPath() + "/" + PREFIX + "/" + vector.getFileName();
        first = update(A, path, 1, 36, 1, 2);
        second = update(B, path, 45, 38, 3, 3);
    }

    private static UUID ownerUuid(String query) throws Exception {
        UUID uuid = UUID.randomUUID();
        byte[] raw = ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits()).array();
        var hash = MessageDigest.getInstance("SHA-256");
        hash.update(query.getBytes(StandardCharsets.US_ASCII));
        hash.update(raw, 6, 10);
        System.arraycopy(hash.digest(), 0, raw, 0, 6);
        ByteBuffer bytes = ByteBuffer.wrap(raw);
        return new UUID(bytes.getLong(), bytes.getLong());
    }

    private TDeltaLakeDeleteTargetFile target(String path) {
        return new TDeltaLakeDeleteTargetFile().setOriginalFilePath(path)
                .setPhysicalFilePath(DeltaKernelCompat.dataPath(base.getPath(), path))
                .setFileSize(42).setNumRecords(50);
    }

    private TDeltaLakeCommitData update(String source, String path, int offset, int size, int hits, int total) {
        return new TDeltaLakeCommitData().setEntryType(TDeltaLakeCommitEntryType.UPDATE_DELETION_VECTOR)
                .setReferencedDataFilePath(source).setAffectedRows(hits).setSourceNumRecords(50)
                .setFilePath(path).setFileSize(PACK.length).setDvUuidEncoded(encoded).setDvOffset(offset)
                .setDvSizeInBytes(size).setDvCardinality(total);
    }

    private DeltaLakeRowChangeReports reports() {
        return new DeltaLakeRowChangeReports(base.getPath(), QUERY, targets, 3);
    }

    private DeltaLakeConnectorTransaction transaction(Snapshot snapshot) throws Exception {
        var txn = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        txn.beginRowChange(snapshot, null, new DeltaLakeUnityCatalog.WriteStorage(
                        runtime.engine, runtime.fileIO(), Map.of()), null,
                DeltaLakeStatementScope.ReadFence.NONE, reports(), invalidations::incrementAndGet);
        return txn;
    }

    private void receive(DeltaLakeConnectorTransaction txn) throws Exception {
        txn.addCommitData(serialize(second));
        txn.addCommitData(serialize(first));
        txn.addCommitData(serialize(first));
        Assertions.assertEquals(4, txn.getUpdateCnt());
    }

    @Test
    void unsupportedCheckDoesNotPreventDeletionVectorCommit() throws Exception {
        fixture();
        addRemoteCheck(2, "id >= 0 OR id IN (-1, -2)");
        base = latest();
        DeltaKernelCompat.validateRowChange(base, DeltaLakeCatalogType.FILESYSTEM, WriteOperation.DELETE);
        try (var txn = transaction(base)) {
            receive(txn);
            txn.commit();
        }
        Assertions.assertEquals(3, latest().getVersion());
        Assertions.assertEquals(2, actions(3, "remove").size());
        Assertions.assertEquals(2, actions(3, "add").size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updatesTwoLogicalFilesAndRecoversAnAmbiguousCommitOnlyOnce(boolean loseResponse) throws Exception {
        fixture();
        var calls = new AtomicInteger();
        var txn = transaction(withCommitter(base, (engine, actions, metadata) -> {
            calls.incrementAndGet();
            var response = base.getCommitter().commit(engine, actions, metadata);
            if (loseResponse) {
                throw new CommitFailedException(true, true, "response lost");
            }
            return response;
        }));
        receive(txn);
        txn.commit();
        txn.commit();
        txn.rollback();
        Assertions.assertEquals(1, calls.get());
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertEquals(1, invalidations.get());
        Assertions.assertTrue(Files.exists(vector));
        Assertions.assertEquals(2, actions(2, "remove").size());
        Assertions.assertEquals(2, actions(2, "add").size());
        Assertions.assertTrue(actions(2, "cdc").isEmpty());
        var info = actions(2, "commitInfo").get(0);
        Assertions.assertEquals("DELETE", info.get("operation").asText());
        Assertions.assertEquals("4", info.path("operationMetrics").path("numDeletedRows").asText());
        for (var add : actions(2, "add")) {
            boolean a = A.equals(add.get("path").asText());
            Assertions.assertTrue(add.get("dataChange").asBoolean());
            Assertions.assertEquals(a ? 0 : 50, add.get("baseRowId").asLong());
            Assertions.assertEquals(1, add.get("defaultRowCommitVersion").asLong());
            Assertions.assertEquals(a ? 7 : 8, add.get("modificationTime").asLong());
            if (a) {
                Assertions.assertEquals("keep", add.path("tags").path("test").asText());
            }
            var stats = JSON.readTree(add.get("stats").asText());
            Assertions.assertEquals(50, stats.get("numRecords").asLong());
            Assertions.assertFalse(stats.get("tightBounds").asBoolean());
            Assertions.assertTrue(stats.get("extra").asBoolean());
            var dv = add.get("deletionVector");
            Assertions.assertEquals(encoded, dv.get("pathOrInlineDv").asText());
            Assertions.assertEquals(a ? 1 : 45, dv.get("offset").asInt());
            var descriptor = new DeletionVectorDescriptor("u", encoded, Optional.of(dv.get("offset").asInt()),
                    dv.get("sizeInBytes").asInt(), dv.get("cardinality").asLong());
            var bitmap = new DeletionVectorStoredBitmap(descriptor, Optional.of(base.getPath()));
            Assertions.assertArrayEquals(a ? new long[] {0, 7} : new long[] {0, 7, 14},
                    bitmap.load(runtime.engine.getFileSystemClient()).toArray());
        }
        var crc = JSON.readTree(Files.readString(version(2).resolveSibling("00000000000000000002.crc")));
        Assertions.assertEquals(2, crc.get("numDeletionVectorsOpt").asLong());
        Assertions.assertEquals(5, crc.get("numDeletedRecordsOpt").asLong());
        Assertions.assertEquals(2, crc.get("numFiles").asLong());
        Assertions.assertEquals(84, crc.get("tableSizeBytes").asLong());
        Assertions.assertTrue(crc.path("domainMetadata").toString().contains("99"));
        Assertions.assertEquals(2, crc.path("allFiles").size());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 20, 21})
    void preserveKernelFileListPolicyForOrdinaryFiles(int count) throws Exception {
        create();
        Object[] adds = new Object[count];
        for (int i = 0; i < count; i++) {
            adds[i] = Map.of("add", Map.of("path", name(QUERY, i), "size", 42, "partitionValues", Map.of(),
                    "dataChange", true, "modificationTime", 7, "stats", STATS));
        }
        log(1, adds);
        DeltaKernelCompat.recoveredCommitHooks(runtime.engine, latest(), 1);
        var crc = JSON.readTree(Files.readString(version(1).resolveSibling("00000000000000000001.crc")));
        Assertions.assertEquals(count, crc.get("numFiles").asLong());
        Assertions.assertEquals(42L * count, crc.get("tableSizeBytes").asLong());
        if (count <= CRCInfo.DEFAULT_ALL_FILES_IN_CRC_THRESHOLD) {
            Assertions.assertEquals(count, crc.path("allFiles").size());
        } else {
            Assertions.assertFalse(crc.hasNonNull("allFiles"));
        }
    }

    @Test
    void recoverChecksumForFilesWithAndWithoutVectors() throws Exception {
        fixture();
        DeltaKernelCompat.recoveredCommitHooks(runtime.engine, base, 1);
        Path path = version(1).resolveSibling("00000000000000000001.crc");
        String original = Files.readString(path);
        var crc = JSON.readTree(original);
        Assertions.assertEquals(2, crc.get("numFiles").asLong());
        Assertions.assertEquals(84, crc.get("tableSizeBytes").asLong());
        Assertions.assertEquals(1, crc.get("numDeletionVectorsOpt").asLong());
        Assertions.assertEquals(1, crc.get("numDeletedRecordsOpt").asLong());
        Assertions.assertTrue(crc.path("domainMetadata").toString().contains("99"));
        Assertions.assertFalse(crc.hasNonNull("allFiles"));
        DeltaKernelCompat.recoveredCommitHooks(runtime.engine, base, 1);
        Assertions.assertEquals(original, Files.readString(path));
    }

    @Test
    void mergeCommitsSharedVectorsAlongsideNewDataAndCompleteChanges() throws Exception {
        fixture();
        targets.values().forEach(target -> target.setPartitionValues(List.of()).setPartitionNullMask(List.of()));
        var transaction = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        var reports = new DeltaLakeRowChangeReports(base.getPath(), QUERY, targets, 3,
                DeltaLakeWriteSchema.from(base), true, WriteOperation.MERGE, true);
        transaction.beginRowChange(base, null, new DeltaLakeUnityCatalog.WriteStorage(
                runtime.engine, runtime.fileIO(), Map.of()), null, DeltaLakeStatementScope.ReadFence.NONE,
                reports, invalidations::incrementAndGet);
        // A updates one row, B deletes three, a new source row is inserted.
        for (int i = 0; i < 6; i++) {
            String relative = "_change_data/" + name(QUERY, i).replace("part-", "cdc-");
            var cdc = data(relative, List.of()).setFilePath(base.getPath() + "/" + relative)
                    .setEntryType(TDeltaLakeCommitEntryType.ADD_CDC_FILE).setUpdatedRows(i == 0 || i == 4 ? 1 : 0);
            if (i < 4) {
                cdc.setReferencedDataFilePath(i == 0 ? A : B);
            }
            transaction.addCommitData(serialize(cdc));
        }
        transaction.addCommitData(serialize(first.setUpdatedRows(1)));
        transaction.addCommitData(serialize(second.setUpdatedRows(0)));
        for (int i = 0; i < 2; i++) {
            var image = data(name(QUERY, i), List.of()).setFilePath(base.getPath() + "/" + name(QUERY, i))
                    .setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE).setUpdatedRows(i);
            transaction.addCommitData(serialize(image));
        }
        transaction.addCommitData(serialize(first));
        Assertions.assertEquals(5, transaction.getUpdateCnt());
        transaction.commit();
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertEquals(2, actions(2, "remove").size());
        Assertions.assertEquals(4, actions(2, "add").size());
        Assertions.assertEquals(6, actions(2, "cdc").size());
        var metrics = actions(2, "commitInfo").get(0).get("operationMetrics");
        Assertions.assertEquals("1", metrics.get("numTargetRowsUpdated").asText());
        Assertions.assertEquals("3", metrics.get("numTargetRowsDeleted").asText());
        Assertions.assertEquals("1", metrics.get("numTargetRowsInserted").asText());
        Assertions.assertTrue(actions(2, "domainMetadata").get(0).get("configuration").asText().contains("101"));
        var crc = JSON.readTree(Files.readString(version(2).resolveSibling("00000000000000000002.crc")));
        Assertions.assertEquals(4, crc.get("numFiles").asLong());
        Assertions.assertEquals(2, crc.get("numDeletionVectorsOpt").asLong());
        Assertions.assertEquals(5, crc.get("numDeletedRecordsOpt").asLong());
        Assertions.assertEquals(actions(2, "add").stream().mapToLong(a -> a.get("size").asLong()).sum(),
                crc.get("tableSizeBytes").asLong());
        Assertions.assertTrue(crc.path("domainMetadata").toString().contains("101"));
        Assertions.assertFalse(crc.hasNonNull("allFiles"));
    }

    @Test
    void replayedOrOverlappingFramesAndMalformedSourcesCannotPublish() throws Exception {
        fixture();
        var accepted = reports();
        accepted.add(first);
        accepted.add(first.deepCopy());
        Assertions.assertEquals(1, accepted.affectedRows());
        Assertions.assertThrows(DorisConnectorException.class, accepted::validateComplete);
        for (var bad : List.of(first.deepCopy().setAffectedRows(3), second.deepCopy().setDvOffset(44),
                second.deepCopy().setDvOffset(1), second.deepCopy().setFileSize(101),
                second.deepCopy().setFilePath(first.getFilePath() + "/../other"),
                second.deepCopy().setReferencedDataFilePath("other"), second.deepCopy().setAffectedRows(0),
                second.deepCopy().setDvSizeInBytes(Integer.MAX_VALUE), second.deepCopy().setSourceNumRecords(3),
                second.deepCopy().setDvCardinality(4), second.deepCopy().setDvUuidEncoded("abc"),
                second.deepCopy().setDvOffset(0), second.deepCopy().setDvOffset(Integer.MAX_VALUE),
                second.deepCopy().setColumnStats(new org.apache.doris.thrift.TDeltaLakeColumnStats()),
                second.deepCopy().setEntryType(TDeltaLakeCommitEntryType.ADD_DATA_FILE))) {
            Assertions.assertThrows(DorisConnectorException.class, () -> accepted.add(bad), bad.toString());
        }
        var wrongOwner = new DeltaLakeRowChangeReports(base.getPath(), "e-f", targets, 3);
        Assertions.assertThrows(DorisConnectorException.class, () -> wrongOwner.add(first));
        accepted.add(second);
        accepted.validateComplete();
        Assertions.assertEquals(1, accepted.vectors().size());
        Assertions.assertEquals(4, accepted.affectedRows());
        var txn = transaction(base);
        receive(txn);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.addCommitData(serialize(first.deepCopy().setDvOffset(4))));
        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertFalse(Files.exists(version(2)));
        Assertions.assertFalse(Files.exists(vector));
    }

    @Test
    void oneReferencedFrameProtectsTheWholeFileEvenAfterAReplay() throws Exception {
        fixture();
        var txn = transaction(base);
        receive(txn);
        log(2, Map.of("add", Map.of("path", "other.parquet", "size", 22, "partitionValues", Map.of(),
                "modificationTime", 7, "dataChange", true, "stats", STATS,
                "deletionVector", Map.of("storageType", "p", "pathOrInlineDv", vector.toUri().toString(),
                        "sizeInBytes", 36, "offset", 1, "cardinality", 2))));
        txn.rollback();
        Assertions.assertTrue(Files.exists(vector));
        // A later statement cannot reuse a previously committed DV as one of its new outputs.
        var replay = transaction(latest());
        receive(replay);
        var failure = Assertions.assertThrows(DorisConnectorException.class, replay::commit);
        Assertions.assertTrue(failure.getMessage().contains("already belongs to a live file"));
        Assertions.assertTrue(Files.exists(vector));
        Assertions.assertFalse(Files.exists(version(3)));
        var candidates = new java.util.HashSet<>(Set.of(vector.toUri()));
        DeltaKernelCompat.excludeHistoricalFiles(runtime.engine, base.getPath(),
                DeltaKernelCompat.filesystemCommitRange(runtime.engine, base.getPath(), 0, 2), 0, 2, candidates);
        Assertions.assertTrue(candidates.isEmpty());
    }

    @Test
    void recoveryNeedsTheNewFrameAndTreatsAnyOtherReferenceToTheBinAsUnknown() throws Exception {
        fixture();
        var accepted = reports();
        accepted.add(first);
        accepted.add(second);
        var changes = DeltaKernelCompat.rowChanges(runtime.engine, base, accepted, Map.of(), Map.of(),
                path -> path, () -> false);
        var receipt = new DeltaLakeCommitReceipt(DeltaKernelCompat.filesystemCommitSource(base.getPath()),
                DeltaKernelCompat.commitProbe(null, changes, Set.of()));
        var old = Map.of("storageType", "i", "pathOrInlineDv", Base85Codec.encodeBytes(OLD),
                "sizeInBytes", OLD.length, "cardinality", 1);
        var removeA = Map.of("remove", Map.of("path", A, "deletionTimestamp", changes.timestamp,
                "deletionVector", old, "dataChange", true));
        var removeB = Map.of("remove", Map.of("path", B, "deletionTimestamp", changes.timestamp,
                "dataChange", true));
        var info = Map.of("commitInfo", Map.of("txnId", "ours"));
        var wrong = Map.of("storageType", "u", "pathOrInlineDv", encoded,
                "sizeInBytes", 36, "offset", 2, "cardinality", 2);
        var correct = Map.of("storageType", "u", "pathOrInlineDv", encoded,
                "sizeInBytes", 38, "offset", 45, "cardinality", 3);
        log(2, info, removeA, removeB, replacement(A, wrong), replacement(B, correct));
        log(3, Map.of("commitInfo", Map.of("txnId", "other")), removeA, replacement(A, old));
        String id = DeltaKernelCompat.tableId(base);
        Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.UNKNOWN,
                receipt.verify(runtime.engine, 2, "ours", id).verdict());
        Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.UNKNOWN,
                receipt.verify(runtime.engine, 2, "other", id).verdict());
        Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.OTHER,
                receipt.verify(runtime.engine, 3, "ours", id).verdict());
    }

    private Map<String, Object> replacement(String path, Map<String, ?> vector) {
        return Map.of("add", Map.of("path", path, "size", 42, "partitionValues", Map.of(), "dataChange", true,
                "modificationTime", 7, "stats", STATS, "deletionVector", vector));
    }

    @Test
    void unknownCommitDoesNotAuthorizeCleanup() throws Exception {
        fixture();
        var txn = transaction(withCommitter(base, (engine, actions, metadata) -> {
            throw unknown(metadata.getVersion());
        }));
        receive(txn);
        var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(failure.getMessage().contains("state is unknown"));
        txn.rollback();
        Assertions.assertTrue(Files.exists(vector));
    }

    @Test
    void missingHistoryWithoutCheckpointDoesNotAuthorizeCleanup() throws Exception {
        fixture();
        var aborted = transaction(base);
        receive(aborted);
        Files.delete(version(0));
        aborted.rollback();
        Assertions.assertTrue(Files.exists(vector));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reclaimsAbortedVectorAfterCheckpointRetention(boolean expireCheckpointCommit) throws Exception {
        fixture();
        base.writeCheckpoint(runtime.engine);
        var pinned = latest();
        Assertions.assertEquals(1L, pinned.getLogSegment().getCheckpointVersionOpt().orElseThrow());
        log(2, Map.of("commitInfo", Map.of("txnId", "later")));
        if (expireCheckpointCommit) {
            // Kernel 4.4.1 needs the JSON at its selected checkpoint to open the latest snapshot.
            latest().writeCheckpoint(runtime.engine);
        }
        Files.delete(version(0));
        if (expireCheckpointCommit) {
            Files.delete(version(1));
        }
        var reloaded = latest();
        Assertions.assertEquals(2, reloaded.getVersion());
        Assertions.assertEquals(expireCheckpointCommit ? 2 : 1,
                DeltaKernelCompat.earliestHistoryVersion(runtime.engine, reloaded).orElseThrow());
        var txn = transaction(expireCheckpointCommit ? pinned : reloaded);
        receive(txn);
        txn.rollback();
        Assertions.assertFalse(Files.exists(vector));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void missingCheckpointCommitWithoutALoadableHeadRetainsVector() throws Exception {
        fixture();
        base.writeCheckpoint(runtime.engine);
        var txn = transaction(latest());
        receive(txn);
        log(2, Map.of("commitInfo", Map.of("txnId", "later")));
        Files.delete(version(0));
        Files.delete(version(1));
        txn.rollback();
        Assertions.assertTrue(Files.exists(vector));
    }

    @Test
    void expiredInterveningCommitDoesNotAuthorizeCleanup() throws Exception {
        fixture();
        base.writeCheckpoint(runtime.engine);
        var txn = transaction(latest());
        receive(txn);
        log(2, Map.of("commitInfo", Map.of("txnId", "missing")));
        log(3, Map.of("commitInfo", Map.of("txnId", "later")));
        latest().writeCheckpoint(runtime.engine);
        Files.delete(version(0));
        Files.delete(version(1));
        Files.delete(version(2));
        Assertions.assertEquals(3, latest().getVersion());
        txn.rollback();
        Assertions.assertTrue(Files.exists(vector));
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "empty", "malformed"})
    void gapBeforeTheLatestCheckpointDoesNotAuthorizeCleanup(String problem) throws Exception {
        fixture();
        base.writeCheckpoint(runtime.engine);
        log(2, Map.of("commitInfo", Map.of("txnId", "missing")));
        log(3, Map.of("commitInfo", Map.of("txnId", "later")));
        latest().writeCheckpoint(runtime.engine);
        Files.delete(version(0));
        if ("missing".equals(problem)) {
            Files.delete(version(2));
        } else {
            Files.writeString(version(2), "empty".equals(problem) ? "" : "{");
        }
        var reloaded = latest();
        Assertions.assertEquals(3, reloaded.getVersion());
        var txn = transaction(reloaded);
        receive(txn);
        txn.rollback();
        Assertions.assertTrue(Files.exists(vector));
    }

    @Test
    void historicalFrameBeforeBaseProtectsTheWholeVectorAfterRetention() throws Exception {
        fixture();
        base.writeCheckpoint(runtime.engine);
        var dv = Map.of("storageType", "p", "pathOrInlineDv", vector.toUri().toString(),
                "sizeInBytes", 36, "offset", 1, "cardinality", 2);
        log(2, Map.of("add", Map.of("path", "other.parquet", "size", 22, "partitionValues", Map.of(),
                "modificationTime", 7, "dataChange", true, "stats", STATS, "deletionVector", dv)));
        log(3, Map.of("remove", Map.of("path", "other.parquet", "deletionTimestamp", 1,
                "dataChange", true, "deletionVector", dv)));
        latest().writeCheckpoint(runtime.engine);
        Files.delete(version(0));
        var reloaded = latest();
        // The expired tombstone is absent from the new checkpoint. Only history protects the shared bin.
        var candidates = new java.util.HashSet<>(Set.of(vector.toUri()));
        DeltaKernelCompat.excludeReferencedFiles(runtime.engine, reloaded, candidates);
        Assertions.assertFalse(candidates.isEmpty());
        var txn = transaction(reloaded);
        receive(txn);
        txn.rollback();
        Assertions.assertTrue(Files.exists(vector));
    }

    @Test
    void missingFrameAndTruncatedPhysicalFileAbortAndRemoveOnlyOurBin() throws Exception {
        fixture();
        var original = Files.write(table.resolve("b.parquet"), new byte[42]);
        var txn = transaction(base);
        txn.addCommitData(serialize(first));
        Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertFalse(Files.exists(vector));
        Files.write(vector, Arrays.copyOf(PACK, 42));
        var truncated = transaction(base);
        receive(truncated);
        Assertions.assertThrows(DorisConnectorException.class, truncated::commit);
        Assertions.assertFalse(Files.exists(vector));
        Assertions.assertEquals(42, Files.size(original));
        Assertions.assertFalse(Files.exists(version(2)));
    }

    @ParameterizedTest
    @CsvSource({
            "-1, 1, 99", "50, -1, 99", "50, 1, 98", "9223372036854775807, 1, 9223372036854775807"
    })
    void rejectsInvalidTrackedVectorSourceBeforeCommit(long baseId, long commitVersion, long watermark)
            throws Exception {
        fixture(baseId, commitVersion, watermark);
        var txn = transaction(base);
        receive(txn);
        var error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(error.getMessage().contains("row identity"), error::getMessage);
        Assertions.assertFalse(Files.exists(version(2)));
        Assertions.assertFalse(Files.exists(vector));
    }

    @Test
    void wholeFileRemovalAndNoMatchNeedNoNewOutputs() throws Exception {
        fixture();
        transaction(base).commit();
        Assertions.assertEquals(1, latest().getVersion());
        var txn = transaction(base);
        var remove = new TDeltaLakeCommitData().setReferencedDataFilePath(A).setSourceNumRecords(50)
                .setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE).setAffectedRows(49);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> reports().add(remove.deepCopy().setAffectedRows(1)));
        txn.addCommitData(serialize(remove));
        txn.addCommitData(serialize(remove));
        Assertions.assertEquals(49, txn.getUpdateCnt());
        txn.commit();
        Assertions.assertEquals(1, actions(2, "remove").size());
        Assertions.assertTrue(actions(2, "add").isEmpty());
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void onlyTightAllNullCountsBecomeThePhysicalCount() throws Exception {
        String tight = "{\"tightBounds\":true,\"numRecords\":50,\"nullCount\":{\"s\":{\"n\":48,\"m\":1},\"k\":0}}";
        var stats = JSON.readTree(DeltaLakeRowChangeReports.widenStats(tight, 50, 2));
        Assertions.assertEquals(50, stats.at("/nullCount/s/n").asInt());
        Assertions.assertEquals(1, stats.at("/nullCount/s/m").asInt());
        Assertions.assertEquals(0, stats.at("/nullCount/k").asInt());
        Assertions.assertFalse(stats.get("tightBounds").asBoolean());
        var wide = JSON.readTree(DeltaLakeRowChangeReports.widenStats(tight.replace("true", "false"), 50, 2));
        Assertions.assertEquals(48, wide.at("/nullCount/s/n").asInt());
        // A second DV update must not reinterpret a wide count as an exact live count.
        var again = JSON.readTree(DeltaLakeRowChangeReports.widenStats(stats.toString(), 50, 49));
        Assertions.assertEquals(stats, again);
        var absent = JSON.readTree(DeltaLakeRowChangeReports.widenStats(
                tight.replace("\"tightBounds\":true,", ""), 50, 2));
        Assertions.assertEquals(wide, absent);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeRowChangeReports.widenStats(tight.replace("48", "49"), 50, 2));
        Assertions.assertEquals(JSON.readTree("{\"numRecords\":50,\"tightBounds\":false}"),
                JSON.readTree(DeltaLakeRowChangeReports.widenStats(null, 50, 2)));
    }

    record Request(ConnectorTableHandle getTableHandle, String getBoundWriteMetadataIdentity)
            implements ConnectorWriteHandle {
        @Override
        public List<ConnectorColumn> getColumns() {
            return List.of();
        }

        @Override
        public boolean isOverwrite() {
            return false;
        }

        @Override
        public WriteOperation getWriteOperation() {
            return WriteOperation.DELETE;
        }

        @Override
        public Map<String, String> getStaticPartitionSpec() {
            return Map.of();
        }
    }

    @Test
    void sinkBindsOnlyPlannedTargetsAndDoesNotSupplyALegacyAppendSchema() throws Exception {
        fixture();
        var txn = new DeltaLakeConnectorTransaction(10, runtime, QUERY);
        var session = new TestingConnectorSession(QUERY, Map.of("enable_strict_consistency_dml", "true")) {
            @Override
            public Optional<ConnectorTransaction> getCurrentTransaction() {
                return Optional.of(txn);
            }
        };
        var handle = new DeltaLakeTableHandle("db", "t", base);
        try (var connector = new DeltaLakeConnector(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext()); var metadata = connector.getMetadata(session)) {
            metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
            var writes = connector.getWritePlanProvider();
            var request = new Request(handle, writes.getWriteMetadataIdentity(session, handle));
            Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, request));
            connector.getScanPlanProvider(handle).planScan(session, ConnectorScanRequest.builder(handle,
                    List.of(DeltaLakeDeleteScan.Locator.INSTANCE)).build());
            var plan = writes.planWrite(session, request).getDataSink();
            var sink = plan.getDeltalakeTableSink();
            Assertions.assertFalse(sink.isSetWriteSchema());
            Assertions.assertEquals(TDeltaLakeWriteMode.DELETE_DV, sink.getWriteMode());
            Assertions.assertEquals(3, sink.getDvRandomPrefixLength());
            Assertions.assertEquals(Set.of(A, B), sink.getDeleteTargetFiles().keySet());
            receive(txn);
            txn.rollback();
            Assertions.assertFalse(Files.exists(vector));
        }
    }
}
