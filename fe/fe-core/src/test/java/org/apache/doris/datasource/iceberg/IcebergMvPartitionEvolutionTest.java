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

package org.apache.doris.datasource.iceberg;

import org.apache.doris.blockrule.SqlBlockRule;
import org.apache.doris.blockrule.SqlBlockRuleMgr;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.lock.MonitoredReentrantReadWriteLock;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.iceberg.source.IcebergTableQueryInfo;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

class IcebergMvPartitionEvolutionTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "event_date", Types.DateType.get()));
    private static final ExecutionAuthenticator AUTHENTICATOR = new ExecutionAuthenticator() { };

    private static Table table(PartitionSpec spec) {
        return table(SCHEMA, spec);
    }

    private static Table table(Schema schema, PartitionSpec spec) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("mv_partition_evolution", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        return catalog.createTable(TableIdentifier.of("db", "events"), schema, spec,
                Collections.singletonMap("format-version", "2"));
    }

    private static DataFile append(Table table, String path, Integer value) {
        PartitionData partition = new PartitionData(table.spec().partitionType());
        if (!table.spec().fields().isEmpty()) {
            partition.set(0, value);
        }
        DataFile file = DataFiles.builder(table.spec()).withPath(path).withFormat(FileFormat.PARQUET)
                .withPartition(partition).withFileSizeInBytes(100).withRecordCount(1).build();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private static IcebergPartitionInfo partitions(Table table) throws Exception {
        return IcebergUtils.loadPartitionInfo("db.events", table, table.currentSnapshot().snapshotId(),
                table.schema().schemaId(), AUTHENTICATOR, false, false);
    }

    private static IcebergSnapshotCacheValue explicit(Table table, long snapshotId) {
        IcebergTableCacheValue generation = new IcebergTableCacheValue(table);
        generation.bindAuthenticator(AUTHENTICATOR);
        return IcebergUtils.newExplicitSnapshotValue(
                new IcebergTableQueryInfo(snapshotId, "main", table.schema().schemaId()), table, generation);
    }

    @Test
    void ordinaryBindingDoesNotLoadTheMvPartitionView() {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        StatementContext statement = Mockito.mock(StatementContext.class);
        Mockito.when(statement.getCandidateMTMVs()).thenReturn(Collections.emptySet());
        context.setStatementContext(statement);
        Env env = Mockito.mock(Env.class);
        InternalCatalog internal = Mockito.mock(InternalCatalog.class);
        Mockito.when(internal.getName()).thenReturn("internal");
        Mockito.when(env.getInternalCatalog()).thenReturn(internal);
        SqlBlockRuleMgr policies = new SqlBlockRuleMgr();
        Mockito.when(env.getSqlBlockRuleMgr()).thenReturn(policies);
        context.setEnv(env);
        context.setThreadLocalInfo();
        IcebergExternalTable table = Mockito.mock(IcebergExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(table).isView();
        try {
            Assertions.assertFalse(table.supportInternalPartitionPruned());
            table.initSelectedPartitions(Optional.empty());
            Mockito.verify(table, Mockito.never()).getPartitionColumns(Mockito.any());
            Mockito.verify(table, Mockito.never()).getNameToPartitionItems(Mockito.any());
            policies.getNameToSqlBlockRuleMap().put("partition_policy", new SqlBlockRule(
                    "partition_policy", "NULL", "NULL", 1L, 0L, 0L, false, true, true));
            Assertions.assertTrue(table.supportInternalPartitionPruned());
            policies.getNameToSqlBlockRuleMap().clear();
            // A candidate needs the full projection to detect new source partitions outside the MV.
            Mockito.when(statement.getCandidateMTMVs()).thenReturn(Collections.singleton(Mockito.mock(MTMV.class)));
            Assertions.assertTrue(table.supportInternalPartitionPruned());
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @Test
    void maximumIdentityDateHasAnUnboundedUpperEnd() throws Exception {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        append(table, "maximum.parquet", Math.toIntExact(ChronoUnit.DAYS.between(
                LocalDate.of(1970, 1, 1), LocalDate.of(9999, 12, 31))));
        IcebergPartitionInfo info = partitions(table);
        Assertions.assertEquals(1, info.getNameToPartitionItem().size());
        RangePartitionItem item = (RangePartitionItem) info.getNameToPartitionItem().values().iterator().next();
        Assertions.assertEquals("9999-12-31", item.getItems().lowerEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertTrue(item.getItems().upperEndpoint().isMaxValue());
    }

    @Test
    void nullTimestampDoesNotEncloseTheRestOfTheFirstDay() throws Exception {
        for (Types.TimestampType type : Arrays.asList(
                Types.TimestampType.withoutZone(), Types.TimestampType.withZone())) {
            Schema schema = new Schema(Types.NestedField.optional(1, "ts", type));
            Table table = table(schema, PartitionSpec.unpartitioned());
            table.updateSpec().addField(Expressions.hour("ts")).commit();
            append(table, "null.parquet", null);
            int midnight = Math.toIntExact(ChronoUnit.DAYS.between(LocalDate.of(1970, 1, 1),
                    LocalDate.of(0, 1, 1)) * 24);
            append(table, "noon.parquet", midnight + 12);
            Assertions.assertEquals(2, IcebergUtils.loadPartitionInfo("db.events", table,
                    table.currentSnapshot().snapshotId(), schema.schemaId(), AUTHENTICATOR, false, true)
                    .getNameToPartitionItem().size(), type.toString());
            append(table, "midnight.parquet", midnight);
            Assertions.assertEquals(2, IcebergUtils.loadPartitionInfo("db.events", table,
                    table.currentSnapshot().snapshotId(), schema.schemaId(), AUTHENTICATOR, false, true)
                    .getNameToPartitionItem().size(), type.toString());
        }
    }

    @Test
    void unusedHistoricalSpecsDoNotRejectAnEmptyDayTable() {
        Table table = table(PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.ref("event_date")).commit();
        table.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
        Assertions.assertTrue(IcebergUtils.isValidRelatedTable(table));
    }

    @Test
    void rewrittenDayFilesKeepMetadataAndSnapshots() throws Exception {
        Table table = table(PartitionSpec.unpartitioned());
        DataFile oldFile = append(table, "unpartitioned.parquet", null);
        long oldSnapshotId = table.currentSnapshot().snapshotId();
        table.updateSpec().addField(Expressions.ref("event_date")).commit();
        table.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        table.newDelete().deleteFile(oldFile).commit();
        Assertions.assertTrue(IcebergUtils.isValidRelatedTable(table));
        Assertions.assertEquals(3, table.specs().size());
        Assertions.assertNotNull(table.snapshot(oldSnapshotId));
        Assertions.assertEquals(1, partitions(table).getNameToPartitionItem().size());
    }

    @Test
    void identityDateAndDayRangesMergeIncludingNull() throws Exception {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        append(table, "identity.parquet", 100);
        append(table, "identity-null.parquet", null);
        table.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        append(table, "day-null.parquet", null);
        IcebergPartitionInfo info = Assertions.assertDoesNotThrow(() -> partitions(table));
        Assertions.assertEquals(2, info.getNameToPartitionItem().size());
        for (String name : info.getNameToPartitionItem().keySet()) {
            Assertions.assertEquals(table.currentSnapshot().snapshotId(), info.getLatestSnapshotId(name));
        }
    }

    @Test
    void liveUnpartitionedFilesRemainUnsupported() {
        Table table = table(PartitionSpec.unpartitioned());
        append(table, "unpartitioned.parquet", null);
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        Assertions.assertFalse(IcebergUtils.isValidRelatedTable(table));
    }

    @Test
    void removingAnOlderRangeMemberChangesRefreshToken() throws Exception {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        DataFile oldFile = append(table, "identity.parquet", 100);
        table.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        IcebergPartitionInfo before = Assertions.assertDoesNotThrow(() -> partitions(table));
        table.newDelete().deleteFile(oldFile).commit();
        IcebergPartitionInfo after = Assertions.assertDoesNotThrow(() -> partitions(table));
        String beforeName = before.getNameToPartitionItem().keySet().iterator().next();
        String afterName = after.getNameToPartitionItem().keySet().iterator().next();
        Assertions.assertNotEquals(before.getLatestSnapshotId(beforeName), after.getLatestSnapshotId(afterName));
    }

    @Test
    void relatedTableValidityUsesThePinnedGeneration() {
        Table table = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        append(table, "identity.parquet", 100);
        long snapshotId = table.currentSnapshot().snapshotId();
        IcebergSnapshotCacheValue valid = explicit(table, snapshotId);
        table.updateSpec().removeField("event_date").commit();
        IcebergSnapshotCacheValue invalid = explicit(table, snapshotId);
        IcebergExternalTable related = Mockito.mock(IcebergExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(related).isView();
        Assertions.assertEquals(PartitionType.RANGE,
                related.getPartitionType(Optional.of(new IcebergMvccSnapshot(valid))));
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        Assertions.assertFalse(related.isValidRelatedTable(Optional.of(new IcebergMvccSnapshot(invalid))));
    }

    @Test
    void emptyPinsClassifyTheFrozenDefaultWithoutRequiringASnapshot() {
        Table identity = table(PartitionSpec.builderFor(SCHEMA).identity("event_date").build());
        Assertions.assertTrue(explicit(identity, -1).isValidRelatedTable());
        Table evolved = table(PartitionSpec.unpartitioned());
        evolved.updateSpec().addField(Expressions.ref("event_date")).commit();
        evolved.updateSpec().removeField("event_date").addField(Expressions.day("event_date")).commit();
        Assertions.assertTrue(explicit(evolved, -1).isValidRelatedTable());
        Assertions.assertFalse(explicit(table(PartitionSpec.unpartitioned()), -1).isValidRelatedTable());
    }

    @Test
    void ordinaryExplicitPinDoesNotEnumerateMvManifests() {
        Table table = table(PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        IcebergTableCacheValue generation = new IcebergTableCacheValue(table);
        generation.bindAuthenticator(AUTHENTICATOR);
        Assertions.assertDoesNotThrow(() -> IcebergUtils.newExplicitSnapshotValue(
                new IcebergTableQueryInfo(table.currentSnapshot().snapshotId(), "main", table.schema().schemaId()),
                noManifestIo(table), generation));
    }

    private static Table noManifestIo(Table table) {
        return (Table) java.lang.reflect.Proxy.newProxyInstance(Table.class.getClassLoader(),
                new Class<?>[] {Table.class}, (proxy, method, args) -> {
                    if ("io".equals(method.getName())) {
                        throw new AssertionError("Ordinary pin must not enumerate MV manifests");
                    }
                    try {
                        return method.invoke(table, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Test
    void explicitHistoricalSnapshotDoesNotBorrowLatestEligibility() {
        Table table = table(PartitionSpec.unpartitioned());
        DataFile oldFile = append(table, "unpartitioned.parquet", null);
        long oldSnapshot = table.currentSnapshot().snapshotId();
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        table.newDelete().deleteFile(oldFile).commit();
        Assertions.assertTrue(explicit(table, table.currentSnapshot().snapshotId()).isValidRelatedTable());
        Assertions.assertFalse(explicit(table, oldSnapshot).isValidRelatedTable());
    }

    @Test
    void refreshMaterializesAPrivateViewBeforeTakingTableLocks() throws Exception {
        Table table = table(PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        IcebergPartitionInfo info = partitions(table);
        IcebergExternalCatalog catalog = Mockito.mock(IcebergExternalCatalog.class);
        IcebergExternalTable related = Mockito.spy(new IcebergExternalTable(1, "events", "events", catalog,
                new IcebergExternalDatabase(catalog, 1L, "db", "db")));
        Mockito.doReturn(false).when(related).isView();
        // External table locks are no-ops; refresh also holds real locks on internal MV/table objects.
        OlapTable internalTable = new OlapTable();
        MonitoredReentrantReadWriteLock lock = Deencapsulation.getField(internalTable, "rwLock");
        AtomicInteger loads = new AtomicInteger();
        IcebergSnapshotCacheValue shared = new IcebergSnapshotCacheValue(IcebergPartitionInfo.empty(),
                new IcebergSnapshot(table.currentSnapshot().snapshotId(), table.schema().schemaId()),
                Optional.empty(), table).withPartitionInfoLoader(() -> {
                    Assertions.assertEquals(0, lock.getReadHoldCount(), "Partition IO must precede internal table locks");
                    loads.incrementAndGet();
                    return info;
                });
        IcebergMvccSnapshot warmed = (IcebergMvccSnapshot) related.materializePartitionViewForMtmv(
                new IcebergMvccSnapshot(shared));
        Assertions.assertEquals(1, loads.get());
        internalTable.readLock();
        try {
            Assertions.assertTrue(related.isValidRelatedTable(Optional.of(warmed)));
            Assertions.assertEquals(info.getNameToPartitionItem(),
                    related.getNameToPartitionItems(Optional.of(warmed)));
        } finally {
            internalTable.readUnlock();
        }
        Assertions.assertEquals(1, loads.get());
        Assertions.assertSame(IcebergPartitionInfo.empty(), shared.getRetainedPartitionInfo());
        shared.getPartitionInfo();
        Assertions.assertEquals(2, loads.get(), "The shared projection must not retain an unadmitted full view");
    }

    @Test
    void ordinaryLatestProjectionDoesNotEnumerateMvManifests() throws Exception {
        Table table = table(PartitionSpec.unpartitioned());
        table.updateSpec().addField(Expressions.day("event_date")).commit();
        append(table, "day.parquet", 100);
        Table noIo = noManifestIo(table);
        java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newSingleThreadExecutor();
        IcebergExternalMetaCache cache = new IcebergExternalMetaCache(executor);
        IcebergExternalTable related = Mockito.mock(IcebergExternalTable.class);
        IcebergExternalCatalog catalog = Mockito.mock(IcebergExternalCatalog.class);
        Mockito.when(related.getCatalog()).thenReturn(catalog);
        Mockito.when(related.getDbName()).thenReturn("db");
        Mockito.when(related.getName()).thenReturn("events");
        Mockito.when(related.getOrBuildNameMapping()).thenReturn(
                org.apache.doris.datasource.NameMapping.createForTest(1L, "db", "events"));
        java.lang.reflect.Method loader = IcebergExternalMetaCache.class.getDeclaredMethod(
                "loadSnapshotProjection", org.apache.doris.datasource.ExternalTable.class,
                Table.class, Table.class, String.class, boolean.class, ExecutionAuthenticator.class,
                boolean.class, boolean.class);
        loader.setAccessible(true);
        try {
            Assertions.assertDoesNotThrow(() -> loader.invoke(cache, related, noIo, noIo,
                    null, false, AUTHENTICATOR, false, false));
        } finally {
            cache.close();
            executor.shutdownNow();
        }
    }
}
