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
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

class DeltaLakeVacuumTest extends DeltaLakeWriteTestBase {

    private Snapshot setupTable(StructType schema, DataLayoutSpec layout, Map<String, String> properties,
            long creationTimeMillis) throws Exception {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        DeltaKernelCompat.createTable(runtime.engine, location, schema, layout, properties, null);
        Files.setLastModifiedTime(version(0), FileTime.fromMillis(creationTimeMillis));
        return latest();
    }

    private ConnectorProcedureResult vacuum(Map<String, String> args) {
        var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
        return DeltaVacuumAction.execute(runtime, props,
                new DeltaLakeTableHandle("db", "t", latest()),
                DeltaLakeProcedureOps.vacuumRequest(args));
    }

    private Path touch(String relative, String content, long mtimeMillis) throws Exception {
        Path target = table.resolve(relative);
        Files.createDirectories(target.getParent());
        Files.writeString(target, content);
        Files.setLastModifiedTime(target, FileTime.fromMillis(mtimeMillis));
        return target;
    }

    private Map<String, Object> addEntry(String path, long size, long mtime) {
        return new HashMap<>(Map.of(
                "path", path,
                "size", size,
                "partitionValues", Map.of(),
                "dataChange", true,
                "modificationTime", mtime));
    }

    private Map<String, Object> removeEntry(String path, long size, long deletionTs) {
        return new HashMap<>(Map.of(
                "path", path,
                "size", size,
                "partitionValues", Map.of(),
                "dataChange", true,
                "deletionTimestamp", deletionTs));
    }

    @Test
    void enforces168HourSafetyGateAndAllowsExplicitRetentionAtOrAbove168HoursBelowTableProperty() throws Exception {
        long now = System.currentTimeMillis();
        long twentyDaysAgo = now - TimeUnit.DAYS.toMillis(20);
        long fiveDaysAgo = now - TimeUnit.DAYS.toMillis(5);

        setupTable(DATA, DataLayoutSpec.noDataLayout(),
                Map.of("delta.deletedFileRetentionDuration", "interval 30 days"), twentyDaysAgo);
        Path oldRemoved = touch("old-removed.parquet", "old-data", twentyDaysAgo);
        Path recentRemoved = touch("recent-removed.parquet", "recent-data", fiveDaysAgo);
        Path active = touch("active.parquet", "active-data", twentyDaysAgo);

        log(1, Map.of("add", addEntry("old-removed.parquet", 8L, twentyDaysAgo)),
                Map.of("add", addEntry("recent-removed.parquet", 11L, fiveDaysAgo)),
                Map.of("add", addEntry("active.parquet", 11L, twentyDaysAgo)));
        Files.setLastModifiedTime(version(1), FileTime.fromMillis(twentyDaysAgo));

        log(2, Map.of("remove", removeEntry("old-removed.parquet", 8L, twentyDaysAgo)));
        Files.setLastModifiedTime(version(2), FileTime.fromMillis(twentyDaysAgo));

        log(3, Map.of("remove", removeEntry("recent-removed.parquet", 11L, fiveDaysAgo)));
        Files.setLastModifiedTime(version(3), FileTime.fromMillis(fiveDaysAgo));

        // Safety gate rejects < 168h by default.
        var rejected = Assertions.assertThrows(DorisConnectorException.class,
                () -> vacuum(Map.of("retain_hours", "24")));
        Assertions.assertTrue(rejected.getMessage().contains("168-hour safety threshold"));

        // Omitting retain_hours honors the 30-day table property, so 20-day-old removal is still retained.
        var defaultDryRun = vacuum(Map.of("dry_run", "true"));
        Assertions.assertTrue(defaultDryRun.getRows().isEmpty());
        Assertions.assertTrue(defaultDryRun.isPreserveEmptyResultSet());
        Assertions.assertTrue(Files.exists(oldRemoved));

        // Explicit retain_hours = 240 (10 days >= 168h) is allowed even though 10 days < 30 days table config.
        var tenDayRun = vacuum(Map.of("retain_hours", "240"));
        Assertions.assertEquals("1", tenDayRun.getRows().get(0).get(1));
        Assertions.assertEquals("8", tenDayRun.getRows().get(0).get(2));
        Assertions.assertFalse(Files.exists(oldRemoved));
        Assertions.assertTrue(Files.exists(recentRemoved));
        Assertions.assertTrue(Files.exists(active));
    }

    @Test
    void unconditionalVacuumProtocolCheckFailsBeforeDeletingFiles() throws Exception {
        long oldTs = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(15);
        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of(), oldTs);
        Path orphan = touch("orphan.parquet", "untouched", oldTs);

        log(1, Map.of("protocol", Map.of(
                "minReaderVersion", 3,
                "minWriterVersion", 7,
                "readerFeatures", List.of("vacuumProtocolCheck"),
                "writerFeatures", List.of("vacuumProtocolCheck", "unknownFutureWriterFeature"))));

        var err = Assertions.assertThrows(DorisConnectorException.class, () -> vacuum(Map.of()));
        Assertions.assertTrue(err.getMessage().contains("unknownFutureWriterFeature"));
        Assertions.assertTrue(Files.exists(orphan));
    }

    @Test
    void retainsInferredCdfInputsByCommitTimeEvenWhenTheTombstoneExpired() throws Exception {
        long now = System.currentTimeMillis();
        long old = now - TimeUnit.DAYS.toMillis(12);
        long prepared = now - TimeUnit.DAYS.toMillis(8);
        long committed = now - TimeUnit.DAYS.toMillis(6);
        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of("delta.enableChangeDataFeed", "true",
                "delta.enableDeletionVectors", "true"), old);
        Path data = touch("source.parquet", "old-data", old);
        Path vector = touch("source.bin", "old-vector", old);
        var dv = Map.of("storageType", "p", "pathOrInlineDv", vector.toUri().toASCIIString(),
                "offset", 1, "sizeInBytes", 8, "cardinality", 1);
        var add = addEntry("source.parquet", Files.size(data), old);
        add.put("deletionVector", dv);
        var firstRemove = removeEntry("source.parquet", Files.size(data), old + 2);
        firstRemove.put("deletionVector", dv);
        // A prior removal makes both paths LITE candidates even while v4 is retained.
        log(1, Map.of("add", add));
        log(2, Map.of("remove", firstRemove));
        log(3, Map.of("add", add));
        for (int v = 1; v <= 3; v++) {
            Files.setLastModifiedTime(version(v), FileTime.fromMillis(old + v));
        }
        var remove = removeEntry("source.parquet", Files.size(data), prepared);
        remove.put("deletionVector", dv);
        log(4, Map.of("commitInfo", Map.of("operation", "RESTORE", "timestamp", committed)),
                Map.of("remove", remove));
        Files.setLastModifiedTime(version(4), FileTime.fromMillis(committed));

        for (String mode : List.of("LITE", "FULL")) {
            Assertions.assertTrue(vacuum(Map.of("mode", mode, "dry_run", "true")).getRows().isEmpty());
            Assertions.assertEquals("0", vacuum(Map.of("mode", mode)).getRows().get(0).get(1));
        }
        Assertions.assertTrue(Files.exists(data));
        Assertions.assertTrue(Files.exists(vector));

        // Once the same commit falls outside the window, its inferred CDF inputs can be reclaimed.
        Files.setLastModifiedTime(version(4), FileTime.fromMillis(prepared));
        Assertions.assertEquals("2", vacuum(Map.of()).getRows().get(0).get(1));
        Assertions.assertFalse(Files.exists(data));
        Assertions.assertFalse(Files.exists(vector));
    }

    @Test
    void protectsSharedDeletionVectorContainerUntilAllFramesExpire() throws Exception {
        long now = System.currentTimeMillis();
        long expiredTs = now - TimeUnit.DAYS.toMillis(14);

        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of("delta.enableDeletionVectors", "true"), expiredTs);

        UUID sharedUuid = UUID.randomUUID();
        String sharedEncoded = Base85Codec.encodeUUID(sharedUuid);
        Path sharedBin = touch("deletion_vector_" + sharedUuid + ".bin", "shared-dv-frames", expiredTs);

        UUID exclusiveUuid = UUID.randomUUID();
        String exclusiveEncoded = Base85Codec.encodeUUID(exclusiveUuid);
        Path exclusiveBin = touch("deletion_vector_" + exclusiveUuid + ".bin", "exclusive-dv", expiredTs);

        Path activeData = touch("active.parquet", "active-payload", expiredTs);
        Path removedSharedData = touch("removed-shared.parquet", "removed-1", expiredTs);
        Path removedExclusiveData = touch("removed-exclusive.parquet", "removed-2", expiredTs);

        var addActive = addEntry("active.parquet", Files.size(activeData), expiredTs);
        addActive.put("deletionVector", Map.of("storageType", "u", "pathOrInlineDv", sharedEncoded,
                "offset", 1, "sizeInBytes", 8, "cardinality", 1));

        var addRemovedShared = addEntry("removed-shared.parquet", Files.size(removedSharedData), expiredTs);
        addRemovedShared.put("deletionVector", Map.of("storageType", "u", "pathOrInlineDv", sharedEncoded,
                "offset", 32, "sizeInBytes", 8, "cardinality", 2));

        var addRemovedExclusive = addEntry("removed-exclusive.parquet", Files.size(removedExclusiveData), expiredTs);
        addRemovedExclusive.put("deletionVector", Map.of("storageType", "u", "pathOrInlineDv", exclusiveEncoded,
                "offset", 1, "sizeInBytes", 8, "cardinality", 1));

        log(1, Map.of("add", addActive), Map.of("add", addRemovedShared), Map.of("add", addRemovedExclusive));
        Files.setLastModifiedTime(version(1), FileTime.fromMillis(expiredTs));

        var remShared = removeEntry("removed-shared.parquet", Files.size(removedSharedData), expiredTs);
        remShared.put("deletionVector", addRemovedShared.get("deletionVector"));
        var remExclusive = removeEntry("removed-exclusive.parquet", Files.size(removedExclusiveData), expiredTs);
        remExclusive.put("deletionVector", addRemovedExclusive.get("deletionVector"));

        log(2, Map.of("remove", remShared), Map.of("remove", remExclusive));
        Files.setLastModifiedTime(version(2), FileTime.fromMillis(expiredTs));

        // First VACUUM: sharedBin is still referenced by active.parquet (offset=1) so it MUST survive!
        var first = vacuum(Map.of("retain_hours", "168"));
        Assertions.assertEquals("3", first.getRows().get(0).get(1));
        Assertions.assertTrue(Files.exists(activeData));
        Assertions.assertTrue(Files.exists(sharedBin));
        Assertions.assertFalse(Files.exists(removedSharedData));
        Assertions.assertFalse(Files.exists(removedExclusiveData));
        Assertions.assertFalse(Files.exists(exclusiveBin));

        // Once active.parquet is also removed and expires, sharedBin becomes unreferenced and is cleaned up.
        var remActive = removeEntry("active.parquet", Files.size(activeData), expiredTs);
        remActive.put("deletionVector", addActive.get("deletionVector"));
        log(3, Map.of("remove", remActive));
        Files.setLastModifiedTime(version(3), FileTime.fromMillis(expiredTs));

        var second = vacuum(Map.of("retain_hours", "168"));
        Assertions.assertEquals("2", second.getRows().get(0).get(1));
        Assertions.assertFalse(Files.exists(activeData));
        Assertions.assertFalse(Files.exists(sharedBin));
    }

    @Test
    void protectsRetainedCdcInFlightFilesSpecialPartitionsAndHiddenMetadataDirs() throws Exception {
        long now = System.currentTimeMillis();
        long expiredTs = now - TimeUnit.DAYS.toMillis(10);
        long retainedTs = now - TimeUnit.DAYS.toMillis(2);

        StructType schema = new StructType()
                .add("id", IntegerType.INTEGER)
                .add("_part", StringType.STRING);
        setupTable(schema, DataLayoutSpec.partitioned(List.of(new io.delta.kernel.expressions.Column("_part"))),
                Map.of("delta.enableChangeDataFeed", "true", "delta.columnMapping.mode", "name",
                        "delta.enableIcebergCompatV2", "true"), expiredTs);
        ObjectNode metadata = (ObjectNode) actions(0, "metaData").get(0);
        ((ObjectNode) metadata.withObject("/configuration"))
                .put("delta.universalFormat.enabledFormats", "iceberg");

        Path expiredCdc = touch("_change_data/_part=a b/cdc-expired.parquet", "old-cdc", expiredTs);
        Path retainedCdc = touch("_change_data/_part=a b/cdc-retained.parquet", "new-cdc", expiredTs);
        Path encodedActive = touch("_part=a b/part-space.parquet", "space-active", expiredTs);
        Path percentActive = touch("_part=a%2Fb/part-pct.parquet", "pct-active", expiredTs);
        Path expiredInUnderscorePart = touch("_part=old/part-expired.parquet", "old-part-file", expiredTs);
        Path inFlightOrphan = touch("_part=inflight/uncommitted.parquet", "in-flight", now);
        Path hiddenTmp = touch(".tmp/staging.parquet", "hidden-dot", expiredTs);
        Path hiddenSys = touch("_temporary/job.parquet", "hidden-underscore", expiredTs);
        Path uniformMeta = touch("metadata/v1.metadata.json", "iceberg-uniform", expiredTs);

        log(1, Map.of("metaData", metadata),
                Map.of("add", addEntry("_part=a%20b/part-space.parquet", Files.size(encodedActive), expiredTs)),
                Map.of("add", addEntry("_part=a%252Fb/part-pct.parquet", Files.size(percentActive), expiredTs)),
                Map.of("cdc", Map.of("path", "_change_data/_part=a%20b/cdc-expired.parquet",
                        "partitionValues", Map.of("_part", "a b"), "size", Files.size(expiredCdc),
                        "dataChange", false)));
        Files.setLastModifiedTime(version(1), FileTime.fromMillis(expiredTs));

        // Commit 2 is inside the 7-day retention window, even though retainedCdc file mtime was artificially old.
        log(2, Map.of("cdc", Map.of("path", "_change_data/_part=a%20b/cdc-retained.parquet",
                "partitionValues", Map.of("_part", "a b"), "size", Files.size(retainedCdc),
                "dataChange", false)));
        Files.setLastModifiedTime(version(2), FileTime.fromMillis(retainedTs));

        var dryRun = vacuum(Map.of("retain_hours", "168", "dry_run", "true"));
        Assertions.assertEquals(2, dryRun.getRows().size());
        Assertions.assertTrue(Files.exists(expiredCdc));
        Assertions.assertTrue(Files.exists(expiredInUnderscorePart));

        var executed = vacuum(Map.of("retain_hours", "168"));
        Assertions.assertEquals("2", executed.getRows().get(0).get(1));
        Assertions.assertFalse(Files.exists(expiredCdc));
        Assertions.assertFalse(Files.exists(expiredInUnderscorePart));
        Assertions.assertFalse(Files.exists(expiredInUnderscorePart.getParent()));

        // All active, retained CDC, in-flight, and hidden/UniForm directories remain untouched.
        Assertions.assertTrue(Files.exists(retainedCdc));
        Assertions.assertTrue(Files.exists(encodedActive));
        Assertions.assertTrue(Files.exists(percentActive));
        Assertions.assertTrue(Files.exists(inFlightOrphan));
        Assertions.assertTrue(Files.exists(hiddenTmp));
        Assertions.assertTrue(Files.exists(hiddenSys));
        Assertions.assertTrue(Files.exists(uniformMeta));
        Assertions.assertTrue(Files.exists(table.resolve("_delta_log")));
    }

    @Test
    void liteModeCleansLoggedExpirationsProtectsRestoredFilesAndFailsClosedOnCorruptInfoOrGap() throws Exception {
        long now = System.currentTimeMillis();
        long v1Ts = now - TimeUnit.DAYS.toMillis(20);
        long v2Ts = now - TimeUnit.DAYS.toMillis(15);
        long v3Ts = now - TimeUnit.DAYS.toMillis(12);
        long v4Ts = now - TimeUnit.DAYS.toMillis(10);

        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of("delta.enableChangeDataFeed", "true"), v1Ts);

        Path f1 = touch("f1-restored.parquet", "restored-later", v1Ts);
        Path f2 = touch("f2-expired.parquet", "truly-expired", v1Ts);
        Path cdc2 = touch("_change_data/cdc-v2.parquet", "expired-cdc", v2Ts);
        Path untrackedOrphan = touch("untracked-orphan.parquet", "not-in-log", v1Ts);
        Path outsideSibling = warehouse.resolve("outside-sibling.parquet");
        Files.writeString(outsideSibling, "outside-table");
        Files.setLastModifiedTime(outsideSibling, FileTime.fromMillis(v1Ts));

        log(1, Map.of("add", addEntry("f1-restored.parquet", Files.size(f1), v1Ts)),
                Map.of("add", addEntry("f2-expired.parquet", Files.size(f2), v1Ts)));
        Files.setLastModifiedTime(version(1), FileTime.fromMillis(v1Ts));

        // v2 removes f1, f2, and paths attempting to target _delta_log or escape outside table root, plus cdc-v2.
        log(2, Map.of("remove", removeEntry("f1-restored.parquet", Files.size(f1), v2Ts)),
                Map.of("remove", removeEntry("f2-expired.parquet", Files.size(f2), v2Ts)),
                Map.of("remove", removeEntry("../outside-sibling.parquet", 13L, v2Ts)),
                Map.of("remove", removeEntry("_delta_log/00000000000000000000.json", 10L, v2Ts)),
                Map.of("cdc", Map.of("path", "_change_data/cdc-v2.parquet",
                        "partitionValues", Map.of(), "size", Files.size(cdc2), "dataChange", false)));
        Files.setLastModifiedTime(version(2), FileTime.fromMillis(v2Ts));

        // v3 restores f1-restored.parquet (simulating M6.1 RESTORE).
        log(3, Map.of("add", addEntry("f1-restored.parquet", Files.size(f1), v1Ts)));
        Files.setLastModifiedTime(version(3), FileTime.fromMillis(v3Ts));

        log(4, Map.of("commitInfo", Map.of("timestamp", v4Ts, "operation", "MANUAL UPDATE")));
        Files.setLastModifiedTime(version(4), FileTime.fromMillis(v4Ts));

        // LITE starts from v0 when _last_vacuum_info does not exist yet and v0 is present.
        var liteResult = vacuum(Map.of("mode", "LITE", "retain_hours", "168"));
        Assertions.assertEquals("2", liteResult.getRows().get(0).get(1));
        Assertions.assertFalse(Files.exists(f2));
        Assertions.assertFalse(Files.exists(cdc2));
        // f1 was restored in v3 -> protected; outsideSibling is outside tableRoot -> untouched;
        // untrackedOrphan was never logged -> untouched by LITE!
        Assertions.assertTrue(Files.exists(f1));
        Assertions.assertTrue(Files.exists(outsideSibling));
        Assertions.assertTrue(Files.exists(version(0)));
        Assertions.assertTrue(Files.exists(untrackedOrphan));
        Assertions.assertTrue(Files.exists(table.resolve("_delta_log/_last_vacuum_info")));

        // Corrupted _last_vacuum_info fails closed in LITE mode, while FULL recovers and cleans untrackedOrphan.
        Files.writeString(table.resolve("_delta_log/_last_vacuum_info"), "{corrupt");
        var corruptErr = Assertions.assertThrows(DorisConnectorException.class,
                () -> vacuum(Map.of("mode", "LITE", "retain_hours", "168")));
        Assertions.assertTrue(corruptErr.getMessage().contains("FULL"));

        var fullRecovery = vacuum(Map.of("mode", "FULL", "retain_hours", "168"));
        Assertions.assertEquals("1", fullRecovery.getRows().get(0).get(1));
        Assertions.assertFalse(Files.exists(untrackedOrphan));
        Assertions.assertTrue(Files.exists(f1));
        Assertions.assertTrue(Files.exists(outsideSibling));

        // After FULL repairs _last_vacuum_info, subsequent LITE runs succeed again and do not regress watermark.
        var liteAfterRepair = vacuum(Map.of("mode", "LITE", "retain_hours", "720", "dry_run", "true"));
        Assertions.assertTrue(liteAfterRepair.getRows().isEmpty());
        var liteIdempotent = vacuum(Map.of("mode", "LITE", "retain_hours", "168"));
        Assertions.assertEquals("0", liteIdempotent.getRows().get(0).get(1));
    }

    @ParameterizedTest
    @CsvSource({"FULL,false", "FULL,true", "LITE,false", "LITE,true"})
    void vacuumSkipsCurrentAndHistoricalManifestsAndSidecars(String mode, boolean parquet) throws Exception {
        long old = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(20);
        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of("delta.checkpointPolicy", "v2"), old);
        Path logDir = table.resolve("_delta_log");
        List<Path> retained = new ArrayList<>();
        for (int v = 1; v <= 2; v++) {
            String name = "live-" + v + ".parquet";
            Path live = touch(name, "live", old);
            log(v, Map.of("add", addEntry(name, Files.size(live), old)));
            Files.setLastModifiedTime(version(v), FileTime.fromMillis(old + v));
            DeltaLakeV2Checkpoint.write(runtime.engine, latest(), 1, parquet);
            retained.add(v2Manifest(v));
        }
        retained.add(logDir.resolve("_last_checkpoint"));
        try (var parts = Files.list(logDir.resolve("_sidecars"))) {
            retained.addAll(parts.filter(p -> p.toString().endsWith(".parquet")).toList());
        }
        Assertions.assertTrue(retained.size() >= 5);
        Path expired = touch("expired.parquet", "expired", old);
        List<Object> removals = new ArrayList<>();
        removals.add(Map.of("remove", removeEntry("expired.parquet", Files.size(expired), old)));
        for (Path path : retained) {
            Files.setLastModifiedTime(path, FileTime.fromMillis(old));
            // LITE enumerates remove actions, whereas FULL enumerates the filesystem.
            removals.add(Map.of("remove", removeEntry(table.relativize(path).toString(), Files.size(path), old)));
        }
        log(3, removals.toArray());
        Files.setLastModifiedTime(version(3), FileTime.fromMillis(old + 3));
        var candidates = vacuum(Map.of("mode", mode, "retain_hours", "168", "dry_run", "true")).getRows();
        Assertions.assertEquals(1, candidates.size());
        Assertions.assertTrue(candidates.get(0).get(0).endsWith("expired.parquet"));
        vacuum(Map.of("mode", mode, "retain_hours", "168"));
        Assertions.assertFalse(Files.exists(expired));
        retained.forEach(path -> Assertions.assertTrue(Files.isRegularFile(path), path::toString));
        for (int v = 1; v <= 2; v++) {
            Snapshot historical = TableManager.loadSnapshot(location).atVersion(v).build(runtime.engine);
            List<String> files = new ArrayList<>();
            DeltaKernelCompat.visitFiles(runtime.engine, historical, file -> true, file -> files.add(file.getPath()));
            Assertions.assertEquals(v, files.size());
            files.forEach(path -> Assertions.assertTrue(Files.exists(table.resolve(path))));
        }
    }

    @Test
    void liteRetriesFilesWithYoungModificationTimesAfterFull() throws Exception {
        checkDeferredFile("FULL");
    }

    @Test
    void liteRetriesFilesWithYoungModificationTimesAfterLite() throws Exception {
        checkDeferredFile("LITE");
    }

    private void checkDeferredFile(String mode) throws Exception {
        long now = System.currentTimeMillis();
        long old = now - TimeUnit.DAYS.toMillis(20);
        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of(), old);
        Path file = touch("copy.parquet", "data", now);
        log(1, Map.of("add", addEntry("copy.parquet", Files.size(file), old)));
        log(2, Map.of("remove", removeEntry("copy.parquet", Files.size(file), old + 2)));
        log(3, Map.of("commitInfo", Map.of("operation", "MANUAL UPDATE", "timestamp", old + 3)));
        for (int i = 1; i <= 3; i++) {
            Files.setLastModifiedTime(version(i), FileTime.fromMillis(old + i));
        }
        Assertions.assertEquals("0", vacuum(Map.of("mode", mode, "retain_hours", "168")).getRows().get(0).get(1));
        Assertions.assertTrue(Files.exists(file));
        Files.setLastModifiedTime(file, FileTime.fromMillis(old));
        Assertions.assertEquals("1", vacuum(Map.of("mode", "LITE", "retain_hours", "168")).getRows().get(0).get(1));
        Assertions.assertFalse(Files.exists(file));
        Assertions.assertEquals(3L, JSON.readTree(table.resolve("_delta_log/_last_vacuum_info").toFile())
                .required("latestCommitVersionOutsideOfRetentionWindow").asLong());
    }

    @Test
    void fullMatchesAbsoluteLogUrisToListedNamesWithoutDecodingLiteralEscapesTwice() throws Exception {
        long oldTs = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(14);
        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of("delta.enableDeletionVectors", "true"), oldTs);
        String root = table.toUri().toASCIIString();
        Path active = touch("p=west/a+b.parquet", "keep", oldTs);
        Path literal = touch("p=a%2Fb/part.parquet", "keep", oldTs);
        Path unicode = touch("p=雪/part.parquet", "keep", oldTs);
        Path vector = touch("dv%2Fpart.bin", "keep-vector", oldTs);
        Path orphan = touch("p=a/b/part.parquet", "orphan", oldTs);
        var add = addEntry(root + "p%3Dwest/a%2Bb.parquet", Files.size(active), oldTs);
        add.put("deletionVector", Map.of("storageType", "p", "pathOrInlineDv", vector.toUri().toASCIIString(),
                "offset", 1, "sizeInBytes", 8, "cardinality", 1));
        log(1, Map.of("add", add),
                Map.of("add", addEntry(root + "p=a%252Fb/part.parquet", Files.size(literal), oldTs)),
                Map.of("add", addEntry(unicode.toUri().toASCIIString(), Files.size(unicode), oldTs)));
        Files.setLastModifiedTime(version(1), FileTime.fromMillis(oldTs));

        var preview = vacuum(Map.of("mode", "FULL", "dry_run", "true"));
        Assertions.assertEquals(1, preview.getRows().size());
        Assertions.assertTrue(preview.getRows().get(0).get(0).endsWith("/p=a/b/part.parquet"));
        Assertions.assertTrue(Files.exists(orphan));
        Assertions.assertEquals("1", vacuum(Map.of("mode", "FULL")).getRows().get(0).get(1));
        Assertions.assertFalse(Files.exists(orphan));
        Assertions.assertTrue(Files.exists(active));
        Assertions.assertTrue(Files.exists(literal));
        Assertions.assertTrue(Files.exists(unicode));
        Assertions.assertTrue(Files.exists(vector));
    }

    @Test
    void liteProtectsReaddedFileAcrossUriSpellingsAndCleansEncodedDirectory() throws Exception {
        long oldTs = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(14);
        setupTable(DATA, DataLayoutSpec.noDataLayout(), Map.of(), oldTs);
        Path restored = touch("p=west/a.parquet", "restored", oldTs);
        Path expired = touch("p=a%2Fb dir/b.parquet", "expired", oldTs);
        String oldUri = table.toUri().toASCIIString() + "p%3Dwest/a.parquet";
        String expiredUri = expired.toUri().toASCIIString();
        log(1, Map.of("add", addEntry(oldUri, Files.size(restored), oldTs)),
                Map.of("add", addEntry(expiredUri, Files.size(expired), oldTs)));
        log(2, Map.of("remove", removeEntry(oldUri, Files.size(restored), oldTs)),
                Map.of("remove", removeEntry(expiredUri, Files.size(expired), oldTs)));
        log(3, Map.of("add", addEntry("p=west/a.parquet", Files.size(restored), oldTs)));
        for (int v = 1; v <= 3; v++) {
            Files.setLastModifiedTime(version(v), FileTime.fromMillis(oldTs + v));
        }

        var preview = vacuum(Map.of("mode", "LITE", "dry_run", "true"));
        Assertions.assertEquals(1, preview.getRows().size());
        Assertions.assertTrue(preview.getRows().get(0).get(0).endsWith("/p=a%2Fb dir/b.parquet"));
        Assertions.assertEquals("1", vacuum(Map.of("mode", "LITE")).getRows().get(0).get(1));
        Assertions.assertTrue(Files.exists(restored));
        Assertions.assertFalse(Files.exists(expired));
        Assertions.assertFalse(Files.exists(expired.getParent()));
    }

    @Test
    void handlesTableRootDirectoryWithSpaces() throws Exception {
        long oldTs = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(14);
        table = warehouse.resolve("db with spaces/table with spaces");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(), Map.of(), null);
        Files.setLastModifiedTime(version(0), FileTime.fromMillis(oldTs));
        Path active = touch("active file.parquet", "keep", oldTs);
        Path orphan = touch("expired orphan.parquet", "drop", oldTs);
        log(1, Map.of("add", addEntry("active%20file.parquet", Files.size(active), oldTs)));
        Files.setLastModifiedTime(version(1), FileTime.fromMillis(oldTs));

        var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
        var res = DeltaVacuumAction.execute(runtime, props,
                new DeltaLakeTableHandle("db with spaces", "table with spaces", latest()),
                DeltaLakeProcedureOps.vacuumRequest(Map.of("retain_hours", "168")));
        Assertions.assertEquals("1", res.getRows().get(0).get(1));
        Assertions.assertTrue(Files.exists(active));
        Assertions.assertFalse(Files.exists(orphan));
    }

    @Test
    void zeroHourVacuumFullAndLiteProtectLatestCommitCdcWhileDeletingExpiredData() throws Exception {
        for (String mode : List.of("FULL", "LITE")) {
            long pastTs = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(5);
            long latestTs = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(1);
            String tableName = "zero_cdc_" + mode.toLowerCase(java.util.Locale.ROOT);
            table = warehouse.resolve("db/" + tableName);
            location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
            DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(),
                    Map.of("delta.enableChangeDataFeed", "true"), null);
            Files.setLastModifiedTime(version(0), FileTime.fromMillis(pastTs));

            Path removedOld = touch("v1-old.parquet", "old-data", pastTs);
            Path liveNew = touch("v2-new.parquet", "new-data", latestTs);
            Path latestCdc = touch("_change_data/cdc-v2.parquet", "latest-cdc-payload", latestTs);

            log(1, Map.of("add", addEntry("v1-old.parquet", Files.size(removedOld), pastTs)));
            Files.setLastModifiedTime(version(1), FileTime.fromMillis(pastTs));
            log(2, Map.of("remove", removeEntry("v1-old.parquet", Files.size(removedOld), latestTs)),
                    Map.of("add", addEntry("v2-new.parquet", Files.size(liveNew), latestTs)),
                    Map.of("cdc", Map.of("path", "_change_data/cdc-v2.parquet",
                            "partitionValues", Map.of(), "size", Files.size(latestCdc), "dataChange", false)));
            Files.setLastModifiedTime(version(2), FileTime.fromMillis(latestTs));

            var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
            var res = DeltaVacuumAction.execute(runtime, props,
                    new DeltaLakeTableHandle("db", tableName, latest()),
                    DeltaLakeProcedureOps.vacuumRequest(Map.of(
                            "retain-hours", "0",
                            "retention-check-enabled", "false",
                            "mode", mode)));
            Assertions.assertEquals("1", res.getRows().get(0).get(1), "mode=" + mode);
            Assertions.assertFalse(Files.exists(removedOld), "Expired tombstone must be deleted in " + mode);
            Assertions.assertTrue(Files.exists(liveNew), "Live data file must remain in " + mode);
            Assertions.assertTrue(Files.exists(latestCdc), "Latest commit CDC file must be protected in " + mode);
            Assertions.assertEquals("latest-cdc-payload", Files.readString(latestCdc));
        }
    }
}
