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
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.procedure.ConnectorProcedureResult;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison.Operator;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorPredicate;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.fasterxml.jackson.databind.JsonNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

class DeltaLakeOptimizeTest extends DeltaLakeWriteTestBase {

    private static final StructType PART_SCHEMA = new StructType()
            .add("id", IntegerType.INTEGER)
            .add("pt", StringType.STRING);

    private Snapshot setupOptimizeTable(StructType schema, DataLayoutSpec layout, Map<String, String> properties) {
        table = warehouse.resolve("db/t");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        DeltaKernelCompat.createTable(runtime.engine, location, schema, layout, properties, null);
        return latest();
    }

    private DeltaLakeProcedureOps newOps() {
        var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
        return new DeltaLakeProcedureOps(runtime, props, null);
    }

    private static TestingConnectorSession newSession(String queryId) {
        return new TestingConnectorSession(queryId) {
            @Override
            public long allocateTransactionId() {
                return 1L;
            }
        };
    }

    private Map<String, Object> addFileEntry(String path, long size, Map<String, String> partitions,
            long numRecords, Long baseRowId, Long defaultCommitVersion) throws Exception {
        Path disk = table.resolve(path);
        Files.createDirectories(disk.getParent());
        if (!Files.exists(disk)) {
            Files.write(disk, new byte[(int) Math.min(size, 64L)]);
        }
        Map<String, Object> entry = new HashMap<>();
        entry.put("path", path);
        entry.put("size", size);
        entry.put("partitionValues", partitions);
        entry.put("dataChange", true);
        entry.put("modificationTime", 1_700_000_000_000L);
        entry.put("stats", "{\"numRecords\":" + numRecords + ",\"tightBounds\":true}");
        if (baseRowId != null) {
            entry.put("baseRowId", baseRowId);
        }
        if (defaultCommitVersion != null) {
            entry.put("defaultRowCommitVersion", defaultCommitVersion);
        }
        return entry;
    }

    @Test
    void plansBinPackGroupsSkipsLoneNoDvSmallFileAndRewritesSingleHighDvFile() throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))),
                Map.of("delta.enableDeletionVectors", "true"));

        // Partition p1: two 10 MiB small files -> packed into 1 group (20 MiB).
        // Partition p2: one lone 10 MiB small file without DV -> skipped (idempotent!).
        // Partition p3: one 140 MiB large file with 10% DV (> 5%) -> selected as 1 single-file DV purge group!
        // Partition p4: one 140 MiB large file with 2% DV (<= 5%) -> skipped!
        long tenMb = 10L << 20;
        long largeMb = 140L << 20;
        var p1a = addFileEntry("pt=p1/f1.parquet", tenMb, Map.of("pt", "p1"), 100L, null, null);
        var p1b = addFileEntry("pt=p1/f2.parquet", tenMb, Map.of("pt", "p1"), 150L, null, null);
        var p2Lone = addFileEntry("pt=p2/f3.parquet", tenMb, Map.of("pt", "p2"), 80L, null, null);
        var p3HighDv = addFileEntry("pt=p3/f4.parquet", largeMb, Map.of("pt", "p3"), 1000L, null, null);
        p3HighDv.put("deletionVector", Map.of("storageType", "u",
                "pathOrInlineDv", Base85Codec.encodeUUID(UUID.randomUUID()),
                "offset", 1, "sizeInBytes", 12, "cardinality", 100));
        var p4LowDv = addFileEntry("pt=p4/f5.parquet", largeMb, Map.of("pt", "p4"), 1000L, null, null);
        p4LowDv.put("deletionVector", Map.of("storageType", "u",
                "pathOrInlineDv", Base85Codec.encodeUUID(UUID.randomUUID()),
                "offset", 1, "sizeInBytes", 12, "cardinality", 20));

        log(1, Map.of("add", p1a), Map.of("add", p1b), Map.of("add", p2Lone),
                Map.of("add", p3HighDv), Map.of("add", p4LowDv));

        var ops = newOps();
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        // Dry run returns 2 preview rows (p1 2-file bin + p3 1-file high-DV bin).
        var drySession = new TestingConnectorSession("dry-1");
        List<ConnectorRewriteGroup> dryGroups = ops.planRewrite(
                drySession, handle, "optimize", Map.of("dry_run", "true"), null, List.of());
        Assertions.assertTrue(dryGroups.isEmpty());
        ConnectorProcedureResult preview = ops.buildSessionRewriteResult(
                drySession, handle, "optimize", null, null).orElseThrow();
        Assertions.assertEquals(6, preview.getResultSchema().size());
        Assertions.assertEquals(2, preview.getRows().size());
        Assertions.assertEquals(List.of("group-0", "{pt=p1}", "BIN_PACK", "2",
                Long.toString(2 * tenMb), "0"), preview.getRows().get(0));
        Assertions.assertEquals(List.of("group-1", "{pt=p3}", "BIN_PACK", "1",
                Long.toString(largeMb), "1"), preview.getRows().get(1));

        // WHERE predicate on partition column scopes strictly to pt = 'p3'; non-partition WHERE fails closed.
        var whereP3 = new ConnectorPredicate(new ConnectorComparison(Operator.EQ,
                new ConnectorColumnRef("pt", ConnectorType.of("STRING")),
                ConnectorLiteral.ofString("p3")));
        var scopedSession = new TestingConnectorSession("scoped-1");
        List<ConnectorRewriteGroup> scopedGroups = ops.planRewrite(
                scopedSession, handle, "optimize", Map.of(), whereP3, List.of());
        Assertions.assertEquals(1, scopedGroups.size());
        Assertions.assertEquals(Set.of("pt=p3/f4.parquet"), scopedGroups.get(0).getDataFilePaths());

        var badDataWhere = new ConnectorPredicate(new ConnectorComparison(Operator.EQ,
                new ConnectorColumnRef("id", ConnectorType.of("INT")),
                ConnectorLiteral.ofInt(1)));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.planRewrite(new TestingConnectorSession("bad-where"), handle, "optimize",
                        Map.of(), badDataWhere, List.of()))
                .getMessage().contains("partition columns"));
    }

    @Test
    void commitsAtomicMultiGroupOptimizeOnAppendOnlyRowTrackingCdfTableAndRebasesAcrossConcurrentInsert()
            throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))),
                Map.of("delta.appendOnly", "true",
                        "delta.enableChangeDataFeed", "true",
                        "delta.enableDeletionVectors", "true",
                        "delta.enableRowTracking", "true"));

        var f1 = addFileEntry("pt=p1/f1.parquet", 1024L, Map.of("pt", "p1"), 3L, 0L, 1L);
        f1.put("deletionVector", Map.of("storageType", "u",
                "pathOrInlineDv", Base85Codec.encodeUUID(UUID.randomUUID()),
                "offset", 1, "sizeInBytes", 8, "cardinality", 1));
        var f2 = addFileEntry("pt=p1/f2.parquet", 1024L, Map.of("pt", "p1"), 2L, 3L, 1L);
        var f3 = addFileEntry("pt=p2/f3.parquet", 1024L, Map.of("pt", "p2"), 4L, 5L, 1L);
        var f4 = addFileEntry("pt=p2/f4.parquet", 1024L, Map.of("pt", "p2"), 5L, 9L, 1L);
        log(1, Map.of("add", f1), Map.of("add", f2), Map.of("add", f3), Map.of("add", f4),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                        "configuration", "{\"rowIdHighWaterMark\":13}", "removed", false)));

        var ops = newOps();
        var meta = new DeltaLakeConnectorMetadata(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                null, null, null, CatalogMetaCache.managed(0L, "deltalake", Map.of()));
        var session = newSession("11-22");
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        List<ConnectorRewriteGroup> groups = ops.planRewrite(session, handle, "optimize", Map.of(), null, List.of());
        Assertions.assertEquals(2, groups.size());
        Assertions.assertTrue(groups.get(0).isIncludeSyntheticPassthrough());

        DeltaLakeConnectorTransaction tx = (DeltaLakeConnectorTransaction) meta.beginTransaction(session);
        Assertions.assertTrue(tx.isOptimize());
        Assertions.assertTrue(tx.optimizeRowTracking());

        // Simulate a concurrent INSERT landing at v2 AFTER planRewrite & beginTransaction!
        var concurrentInsert = addFileEntry("pt=p3/concurrent.parquet", 2048L, Map.of("pt", "p3"), 10L, 14L, 2L);
        log(2, Map.of("add", concurrentInsert),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                        "configuration", "{\"rowIdHighWaterMark\":23}", "removed", false)));

        // Group 0 ("a1-b1") writes 4 surviving rows (3 - 1 + 2 = 4) for pt=p1;
        // Group 1 ("a2-b2") writes 9 surviving rows (4 + 5 = 9) for pt=p2.
        var storage = runtime.writeStorage(handle.reference());
        var writeSchema = DeltaLakeWriteSchema.from(tx.pinnedSnapshot());
        tx.registerOptimizeGroupExecution("group-0", "a1-b1", writeSchema, storage);
        tx.registerOptimizeGroupExecution("group-1", "a2-b2", writeSchema, storage);

        TDeltaLakeCommitData out0 = data("pt=p1/" + name("a1-b1", 0), List.of("p1")).setRowCount(4);
        TDeltaLakeCommitData out1 = data("pt=p2/" + name("a2-b2", 1), List.of("p2")).setRowCount(9);
        tx.addCommitData(serialize(out0));
        tx.addCommitData(serialize(out1));

        Set<String> unionSources = new LinkedHashSet<>();
        groups.forEach(g -> unionSources.addAll(g.getDataFilePaths()));
        tx.registerRewriteSourceFiles(unionSources);
        tx.commit();

        Assertions.assertEquals(2, tx.getRewriteAddedDataFilesCount());
        var rendered = ops.buildSessionRewriteResult(session, handle, "optimize", null, tx).orElseThrow();
        List<String> row = rendered.getRows().get(0);
        // (path, added=2, removed=4, bytes_added, bytes_removed=4096, partitions=2, dvs=1, del_rows=1)
        Assertions.assertEquals("2", row.get(1));
        Assertions.assertEquals("4", row.get(2));
        Assertions.assertEquals("4096", row.get(4));
        Assertions.assertEquals("2", row.get(5));
        Assertions.assertEquals("1", row.get(6));
        Assertions.assertEquals("1", row.get(7));

        // Verify v3 rebased cleanly on top of v2!
        Snapshot committed = latest();
        Assertions.assertEquals(3L, committed.getVersion());
        JsonNode commitInfo = actions(3, "commitInfo").get(0);
        Assertions.assertEquals("OPTIMIZE", commitInfo.path("operation").asText());
        Assertions.assertEquals("true", commitInfo.path("tags").path("delta.rowTracking.preserved").asText());
        for (JsonNode addNode : actions(3, "add")) {
            Assertions.assertFalse(addNode.path("dataChange").asBoolean());
        }
        for (JsonNode remNode : actions(3, "remove")) {
            Assertions.assertFalse(remNode.path("dataChange").asBoolean());
        }
        Assertions.assertTrue(actions(3, "cdc").isEmpty());
    }

    @Test
    void abortsAndCleansOutputFilesOnRowCountMismatchOrConcurrentSourceRemoval() throws Exception {
        setupOptimizeTable(DATA, DataLayoutSpec.noDataLayout(), Map.of());
        var f1 = addFileEntry("f1.parquet", 512L, Map.of(), 5L, null, null);
        var f2 = addFileEntry("f2.parquet", 512L, Map.of(), 7L, null, null);
        log(1, Map.of("add", f1), Map.of("add", f2));

        var ops = newOps();
        var meta = new DeltaLakeConnectorMetadata(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                null, null, null, CatalogMetaCache.managed(0L, "deltalake", Map.of()));

        // Case 1: Surviving row count conservation failure cleans up written Parquet file without committing.
        var s1 = newSession("21-22");
        var h1 = new DeltaLakeTableHandle("db", "t", latest());
        var g1 = ops.planRewrite(s1, h1, "optimize", Map.of(), null, List.of());
        Assertions.assertEquals(1, g1.size());
        DeltaLakeConnectorTransaction tx1 = (DeltaLakeConnectorTransaction) meta.beginTransaction(s1);
        tx1.registerOptimizeGroupExecution("group-0", "b1-b2",
                DeltaLakeWriteSchema.from(tx1.pinnedSnapshot()), runtime.writeStorage(h1.reference()));
        String badRel = name("b1-b2", 0);
        tx1.addCommitData(serialize(data(badRel, List.of()).setRowCount(11))); // expected 5 + 7 = 12!
        tx1.registerRewriteSourceFiles(g1.get(0).getDataFilePaths());
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, tx1::commit)
                .getMessage().contains("row count conservation mismatch"));
        Assertions.assertFalse(Files.exists(table.resolve(badRel)));
        Assertions.assertEquals(1L, latest().getVersion());

        // Case 2: Concurrent commit removing f1 causes OCC conflict abort and cleans up written Parquet file.
        var s2 = newSession("31-32");
        var h2 = new DeltaLakeTableHandle("db", "t", latest());
        var g2 = ops.planRewrite(s2, h2, "optimize", Map.of(), null, List.of());
        DeltaLakeConnectorTransaction tx2 = (DeltaLakeConnectorTransaction) meta.beginTransaction(s2);
        tx2.registerOptimizeGroupExecution("group-0", "c1-c2",
                DeltaLakeWriteSchema.from(tx2.pinnedSnapshot()), runtime.writeStorage(h2.reference()));
        String conflictRel = name("c1-c2", 0);
        tx2.addCommitData(serialize(data(conflictRel, List.of()).setRowCount(12)));
        tx2.registerRewriteSourceFiles(g2.get(0).getDataFilePaths());

        // Concurrent DELETE removes f1 at v2 before tx2 commits!
        log(2, Map.of("remove", Map.of("path", "f1.parquet", "size", 512L, "partitionValues", Map.of(),
                "dataChange", true, "deletionTimestamp", 1_700_000_001_000L)));
        Assertions.assertThrows(DorisConnectorException.class, tx2::commit);
        Assertions.assertFalse(Files.exists(table.resolve(conflictRel)));
        Assertions.assertEquals(2L, latest().getVersion());
    }

    @Test
    void schemaMetadataIdentityMatchesWriteBindingAndOptimizesNullPartitions() throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))), Map.of());
        Map<String, String> nullPart = new HashMap<>();
        nullPart.put("pt", null);
        var f1 = addFileEntry("pt=__HIVE_DEFAULT_PARTITION__/f1.parquet", 1024L, nullPart, 4L, null, null);
        var f2 = addFileEntry("pt=__HIVE_DEFAULT_PARTITION__/f2.parquet", 1024L, nullPart, 6L, null, null);
        log(1, Map.of("add", f1), Map.of("add", f2));

        var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
        var metaCache = CatalogMetaCache.managed(0L, "deltalake", Map.of());
        var meta = new DeltaLakeConnectorMetadata(runtime, props, null, null, null, metaCache);
        var writer = new DeltaLakeWritePlanProvider(runtime, metaCache);
        var session = newSession("41-42");
        var handle = new DeltaLakeTableHandle("db", "t", latest());

        var schema = meta.getTableSchema(session, handle);
        String schemaIdentity = schema.getWriteMetadataIdentity();
        Assertions.assertNotNull(schemaIdentity);
        Assertions.assertEquals(writer.getWriteMetadataIdentity(session, handle), schemaIdentity);
        DeltaLakeWritePlanProvider.verifyBinding(handle, latest(), schemaIdentity);
        DeltaLakeWritePlanProvider.verifyOptimizeBinding(handle, latest(), schemaIdentity);

        // Data-only v2 commit keeps the same write fingerprint so cached v1 schema identity remains valid.
        var f3 = addFileEntry("pt=__HIVE_DEFAULT_PARTITION__/f3.parquet", 1024L, nullPart, 5L, null, null);
        log(2, Map.of("add", f3));
        var h2 = new DeltaLakeTableHandle("db", "t", latest());
        DeltaLakeWritePlanProvider.verifyOptimizeBinding(h2, latest(), schemaIdentity);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeWritePlanProvider.verifyOptimizeBinding(h2, latest(), null));

        // Plan OPTIMIZE over NULL partition values without NPE.
        var ops = newOps();
        var groups = ops.planRewrite(session, h2, "optimize", Map.of(), null, List.of());
        Assertions.assertEquals(1, groups.size());
        Assertions.assertEquals(3, groups.get(0).getDataFilePaths().size());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsCompactionEvenWhenClusteringKeysHaveBeenCleared(boolean clearKeys) throws Exception {
        setupOptimizeTable(DATA, DataLayoutSpec.clustered(List.of(new Column("id"))), Map.of());
        var first = addFileEntry("one.parquet", 100L, Map.of(), 1, null, null);
        first.put("clusteringProvider", "other");
        log(1, Map.of("add", first),
                Map.of("add", addFileEntry("two.parquet", 100L, Map.of(), 1, null, null)));
        if (clearKeys) {
            log(2, Map.of("domainMetadata", Map.of("domain", "delta.clustering",
                    "configuration", "{\"clusteringColumns\":[]}", "removed", false)));
        }
        var snapshot = latest();
        var handle = new DeltaLakeTableHandle("db", "t", snapshot);
        for (boolean dryRun : List.of(false, true)) {
            var session = newSession(QUERY);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> newOps().planRewrite(session, handle, "optimize",
                            Map.of("dry_run", Boolean.toString(dryRun)), null, List.of()));
            Assertions.assertTrue(failure.getMessage().contains("clustering feature"), failure::getMessage);
            Assertions.assertTrue(DeltaOptimizePlanner.consumeStashedPlan(session).isEmpty());
            Assertions.assertTrue(DeltaOptimizePlanner.consumeStashedResult(session).isEmpty());
            Assertions.assertEquals(snapshot.getVersion(), latest().getVersion());
        }
    }

    @Test
    void rejectsGlobalRowIdPhysicalNameBeforePlanningRewriteGroups() throws Exception {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        var physical = FieldMetadata.builder().putLong("delta.columnMapping.id", 1)
                .putString("delta.columnMapping.physicalName", "__DORIS_GLOBAL_ROWID_COL__old").build();
        var schema = new StructType().add(new StructField("renamed", StringType.STRING, true, physical));
        DeltaLakeTestTables.commit(table, 0, "mapped-id", schema, List.of(),
                Map.of("minReaderVersion", 2, "minWriterVersion", 5),
                Map.of("delta.columnMapping.mode", "name", "delta.columnMapping.maxColumnId", "1"), null, null);
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        var session = newSession("aa-bb");
        var failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> newOps().planRewrite(session, handle, "optimize", Map.of(), null, List.of()));
        Assertions.assertTrue(failure.getMessage().contains("renamed"), failure::getMessage);
        Assertions.assertTrue(failure.getMessage().contains("Doris global row ID"), failure::getMessage);
        Assertions.assertTrue(DeltaOptimizePlanner.consumeStashedPlan(session).isEmpty());
    }

    @Test
    void plansOnlyPinnedGroupFilesWithoutReplayingTheLogForRangesOrTracking() throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))),
                Map.of("delta.enableRowTracking", "true", "delta.enableDeletionVectors", "true"));
        var first = addFileEntry("pt=a/one.parquet", 100, Map.of("pt", "a"), 3, 0L, 1L);
        first.put("deletionVector", Map.of("storageType", "u", "pathOrInlineDv",
                Base85Codec.encodeUUID(UUID.randomUUID()), "offset", 1, "sizeInBytes", 8, "cardinality", 1L));
        log(1, Map.of("add", first),
                Map.of("add", addFileEntry("pt=a/two.parquet", 100, Map.of("pt", "a"), 1, 3L, 1L)),
                Map.of("add", addFileEntry("pt=b/three.parquet", 100, Map.of("pt", "b"), 1, 4L, 1L)),
                Map.of("add", addFileEntry("pt=b/four.parquet", 100, Map.of("pt", "b"), 1, 5L, 1L)),
                Map.of("domainMetadata", Map.of("domain", "delta.rowTracking",
                        "configuration", "{\"rowIdHighWaterMark\":5}", "removed", false)));
        var props = DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString()));
        var cache = CatalogMetaCache.managed(0L, "deltalake", Map.of());
        var meta = new DeltaLakeConnectorMetadata(runtime, props, null, null, null, cache);
        var session = newSession(QUERY);
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        var groups = newOps().planRewrite(session, handle, "optimize", Map.of(), null, List.of());
        Assertions.assertEquals(2, groups.size());
        try (var tx = meta.beginTransaction(session)) {
            var scanSession = new TestingConnectorSession("ab-cd") {
                @Override
                public Optional<ConnectorTransaction> getCurrentTransaction() {
                    return Optional.of(tx);
                }
            };
            // Any scan of the pinned log now fails, even a pass that discards all out-of-group rows.
            var statistics = new DeltaLakeStatisticsCache(cache, props.getRaw());
            Files.move(version(1), table.resolve("saved.json"));
            for (var group : groups) {
                var paths = group.getDataFilePaths();
                var scoped = (DeltaLakeTableHandle) meta.applyRewriteFileScope(scanSession, handle, paths);
                var provider = new DeltaLakeScanPlanProvider(runtime, statistics, false, scoped);
                var ranges = provider.planScan(scanSession, ConnectorScanRequest.builder(scoped, List.of()).build());
                var properties = provider.getScanNodeProperties(scanSession, scoped, List.of(), Optional.empty());
                Assertions.assertEquals(2, ranges.size());
                Set<String> seen = new LinkedHashSet<>();
                for (var range : ranges) {
                    var format = new TTableFormatFileDesc();
                    range.populateRangeParams(format, new TFileRangeDesc());
                    var desc = format.getDeltalakeParams();
                    String path = desc.getOriginalFilePath();
                    seen.add(path);
                    Assertions.assertEquals(1_700_000_000_000L, range.getModificationTime());
                    Assertions.assertEquals("1", properties.get("deltalake.rewrite.default_version." + path));
                    Assertions.assertEquals("pt=a/one.parquet".equals(path), desc.isSetDeletionVector());
                    if (desc.isSetDeletionVector()) {
                        Assertions.assertEquals(1L, desc.getDeletionVector().getCardinality());
                        Assertions.assertEquals(0L, desc.getBaseRowId());
                    }
                }
                Assertions.assertEquals(paths, seen);
            }
        }
    }

    @Test
    void preservesMetricsAfterLosingTheOptimizeCommitResponse() throws Exception {
        setupOptimizeTable(DATA, DataLayoutSpec.noDataLayout(), Map.of());
        log(1, Map.of("add", addFileEntry("one.parquet", 100L, Map.of(), 1, null, null)),
                Map.of("add", addFileEntry("two.parquet", 200L, Map.of(), 1, null, null)));
        var ops = newOps();
        var session = newSession(QUERY);
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        var groups = ops.planRewrite(session, handle, "optimize", Map.of(), null, List.of());
        var plan = DeltaOptimizePlanner.consumeStashedPlan(session).orElseThrow();
        var base = plan.pinnedSnapshot();
        var injected = withCommitter(base, (engine, actions, metadata) -> {
            base.getCommitter().commit(engine, actions, metadata);
            throw unknown(metadata.getVersion());
        });
        var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        var storage = runtime.writeStorage(handle.reference());
        tx.beginOptimize(new DeltaOptimizePlanner.OptimizePlan(plan.qualifiedPath(), handle, injected,
                plan.targetFileSizeBytes(), plan.rowTrackingEnabled(), plan.predicateText(), plan.groups(),
                plan.sourceFilesByRawPath(), plan.groupsById()), storage, invalidations::incrementAndGet);
        tx.registerOptimizeGroupExecution("group-0", "a1-b1", DeltaLakeWriteSchema.from(injected), storage);
        var out = data(name("a1-b1", 0), List.of()).setRowCount(2);
        tx.addCommitData(serialize(out));
        tx.registerRewriteSourceFiles(groups.get(0).getDataFilePaths());
        tx.commit();
        Assertions.assertEquals(2L, latest().getVersion());
        Assertions.assertEquals(1, actions(2, "add").size());
        Assertions.assertEquals(2, actions(2, "remove").size());
        Assertions.assertEquals(1, tx.getRewriteAddedDataFilesCount());
        var result = ops.buildSessionRewriteResult(session, handle, "optimize", null, tx).orElseThrow();
        Assertions.assertEquals(List.of("1", "2", Long.toString(out.getFileSize()), "300"),
                result.getRows().get(0).subList(1, 5));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keepsExplicitEmptyMaterializedPartitionOnOptimize(boolean normalizedByOldWriter) throws Exception {
        setupOptimizeTable(PART_SCHEMA, DataLayoutSpec.partitioned(List.of(new Column("pt"))),
                Map.of("delta.feature.materializePartitionColumns", "supported"));
        log(1, Map.of("add", addFileEntry("one.parquet", 100, Map.of("pt", ""), 1, null, null)),
                Map.of("add", addFileEntry("two.parquet", 200, Map.of("pt", ""), 1, null, null)));
        var session = newSession(QUERY);
        var handle = new DeltaLakeTableHandle("db", "t", latest());
        var groups = newOps().planRewrite(session, handle, "optimize", Map.of(), null, List.of());
        var tx = new DeltaLakeConnectorTransaction(1, runtime, QUERY);
        var storage = runtime.writeStorage(handle.reference());
        tx.beginOptimize(DeltaOptimizePlanner.consumeStashedPlan(session).orElseThrow(),
                storage, invalidations::incrementAndGet);
        tx.registerOptimizeGroupExecution("group-0", "a1-b1", DeltaLakeWriteSchema.from(tx.pinnedSnapshot()), storage);
        var out = data("pt=__HIVE_DEFAULT_PARTITION__/" + name("a1-b1", 0), List.of("")).setRowCount(2)
                .setPartitionNullMask(List.of(normalizedByOldWriter));
        tx.addCommitData(serialize(out));
        tx.registerRewriteSourceFiles(groups.get(0).getDataFilePaths());
        if (normalizedByOldWriter) {
            var error = Assertions.assertThrows(DorisConnectorException.class, tx::commit);
            Assertions.assertTrue(error.getMessage().contains("empty partition as NULL"), error.getMessage());
            Assertions.assertEquals(1L, latest().getVersion());
            return;
        }
        tx.commit();
        Assertions.assertEquals("", actions(2, "add").get(0).path("partitionValues").required("pt").textValue());
    }

    @Test
    void preservesInstantTypesForLegacyCatalogProperties() throws Exception {
        StructType schema = DATA.add("ts", TimestampType.TIMESTAMP)
                .add("nested", new StructType().add("t", TimestampType.TIMESTAMP))
                .add("wall", TimestampNTZType.TIMESTAMP_NTZ);
        setupOptimizeTable(schema, DataLayoutSpec.noDataLayout(), Map.of());
        log(1, Map.of("add", addFileEntry("first.parquet", 1024, Map.of(), 2, null, null)),
                Map.of("add", addFileEntry("second.parquet", 1024, Map.of(), 1, null, null)));
        var instant = ConnectorType.of("TIMESTAMPTZ", 6, 0);
        for (var raw : List.of(Map.of("warehouse", warehouse.toString()),
                Map.of("warehouse", warehouse.toString(), "enable.mapping.timestamp_tz", "false"))) {
            var session = new TestingConnectorSession("aa-bb", "America/Los_Angeles");
            try (var connector = new DeltaLakeConnectorProvider().create(raw, new RecordingConnectorContext());
                    var metadata = connector.getMetadata(session)) {
                var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
                var columns = metadata.getTableSchema(session, handle).getColumns();
                Assertions.assertEquals(instant, columns.get(1).getType());
                Assertions.assertEquals(instant, columns.get(2).getType().getChildren().get(0));
                Assertions.assertEquals(ConnectorType.of("DATETIMEV2", 6, 0), columns.get(3).getType());

                var groups = connector.getProcedureOps(handle).planRewrite(
                        session, handle, "optimize", Map.of(), null, List.of());
                Assertions.assertEquals(Set.of("first.parquet", "second.parquet"), groups.get(0).getDataFilePaths());
            }
        }
    }
}
