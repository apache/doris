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

package org.apache.doris.datasource.mvcc;

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.blockrule.SqlBlockRule;
import org.apache.doris.blockrule.SqlBlockRuleMgr;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.connector.spi.mvcc.ConnectorTableFreshness;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.FilterApplicationResult;
import org.apache.doris.connector.spi.scan.ConnectorPartitionValues;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenSchemaCacheValue;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVMaxTimestampSnapshot;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVRefreshContext;
import org.apache.doris.mtmv.MTMVRefreshContext.PreparedPartitionSnapshots;
import org.apache.doris.mtmv.MTMVRefreshPartitionSnapshot;
import org.apache.doris.mtmv.MTMVRefreshSnapshot;
import org.apache.doris.mtmv.MTMVSnapshotIdSnapshot;
import org.apache.doris.mtmv.MTMVSnapshotIf;
import org.apache.doris.mtmv.MTMVTimestampSnapshot;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.ExternalTablePreloadInfo;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.rewrite.PruneFileScanPartition;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.DateV2Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Tests for {@link PluginDrivenMvccExternalTable}, the generic MVCC/MTMV-capable plugin table.
 *
 * <p><b>Why these matter:</b> this class is the fe-core MTMV/MvccTable bridge for snapshot-capable
 * connectors (Paimon first; later Iceberg/Hudi). It must (1) pin the REAL connector snapshot id for
 * incremental MTMV change-detection — a constant would make every refresh see "no change" or "always
 * changed"; (2) honor a supplied pin so the whole query reads ONE consistent partition set with no
 * extra connector round-trip (single-pin invariant); (3) build partition keys from the RENDERED
 * partition name the connector produced (date already a string), not a raw epoch; (4) fall back to
 * UNPARTITIONED when a partition fails to build rather than silently pruning to a partial set; and
 * (5) dispatch explicit time-travel (FOR VERSION/TIME, tag/branch/incr scan params) source-agnostically
 * into a {@link ConnectorTimeTravelSpec}, translate not-found into a user error, and pin the
 * schema-AS-OF the snapshot so reads under schema evolution see the historical columns. The class is
 * source-agnostic: it is constructed directly here against a mocked connector.</p>
 */
public class PluginDrivenMvccExternalTableTest {

    private static final long PINNED_SNAPSHOT_ID = 4242L;
    private static final long TS_2024_01_01 = 1_700_000_000_000L;
    private static final long TS_2024_02_02 = 1_800_000_000_000L;

    @Test
    public void transformedBinaryPartitionTypesPreserveCounts() {
        ConnectorPartitionInfo bucket = new ConnectorPartitionInfo("dt_bucket=3",
                Collections.singletonMap("dt", "3"), Collections.emptyMap(), -1, -1, -1, -1,
                Collections.singletonList("3"), Collections.singletonList(false),
                Collections.singletonList(ConnectorType.of("INT")));
        Fixture f = Fixture.with(Collections.singletonList(bucket), Type.VARBINARY);
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());
        Assertions.assertEquals(1, pin.getNameToPartitionItem().size());
        ListPartitionItem item = (ListPartitionItem) pin.getNameToPartitionItem().get("dt_bucket=3");
        Assertions.assertEquals(PrimitiveType.INT, item.getItems().get(0).getKeys().get(0).getType().getPrimitiveType());
    }

    @Test
    public void unpartitionedViewDoesNotPruneTransformedValuesAsSourceColumns() {
        Fixture f = Fixture.rangeView(ConnectorMvccPartitionView.unpartitioned());
        Optional<MvccSnapshot> pin = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        withContextSnapshot(f.table, pin.get(), () -> {
            SlotReference slot = new SlotReference("dt", DateV2Type.INSTANCE);
            LogicalFileScan scan = new LogicalFileScan(new RelationId(1), f.table,
                    Collections.singletonList("db"), Collections.emptyList(), Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.of(Collections.singletonList(slot)));
            LogicalFilter<?> filter = new LogicalFilter<>(
                    Collections.singleton(new EqualTo(slot, new DateV2Literal(2024, 1, 1))), scan);
            CascadesContext context = CascadesContext.initContext(
                    ConnectContext.get().getStatementContext(), filter,
                    PhysicalProperties.ANY);
            Plan rewritten = new PruneFileScanPartition().build().transform(filter, context).get(0);
            LogicalFileScan result = (LogicalFileScan) rewritten.child(0);
            // Enumeration is for counts; the connector must receive the original predicate for pruning.
            Assertions.assertFalse(result.getSelectedPartitions().isPruned);
            Assertions.assertEquals(2, result.getSelectedPartitions().totalPartitionNum);
            Assertions.assertEquals(2, result.getSelectedPartitions().selectedPartitions.size());
        });
    }

    @Test
    public void repeatedFileScanPruningPreservesPartitionPredicateEvidence() {
        Fixture f = Fixture.partitioned();
        MvccSnapshot pin = f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Map<String, PartitionItem> pinnedPartitions = f.table.getNameToPartitionItems(Optional.of(pin));
        withContextSnapshot(f.table, pin, () -> {
            SlotReference slot = new SlotReference("dt", DateV2Type.INSTANCE);
            DateV2Literal predicateDate = new DateV2Literal(2024, 1, 1);
            LogicalFileScan scan = new LogicalFileScan(new RelationId(12), f.table,
                    Collections.singletonList("db"), Collections.emptyList(), Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.of(Collections.singletonList(slot)));
            Map<String, PartitionItem> retained = Collections.singletonMap(
                    "dt=2024-01-01", pinnedPartitions.get("dt=2024-01-01"));
            scan = scan.withSelectedPartitions(new SelectedPartitions(
                    scan.getSelectedPartitions().totalPartitionNum, retained, false, true));
            LogicalFilter<?> filter = new LogicalFilter<>(
                    Collections.singleton(new EqualTo(slot, predicateDate)), scan);
            CascadesContext context = CascadesContext.initContext(
                    ConnectContext.get().getStatementContext(), filter, PhysicalProperties.ANY);

            Plan rewritten = new PruneFileScanPartition().build().transform(filter, context).get(0);
            LogicalFileScan result = (LogicalFileScan) rewritten.child(0);

            Assertions.assertEquals(Collections.singleton("dt=2024-01-01"),
                    result.getSelectedPartitions().selectedPartitions.keySet());
            Assertions.assertTrue(result.hasPartitionPredicate());
            Assertions.assertEquals(2, result.getSelectedPartitions().totalPartitionNum);
        });
    }

    @Test
    public void repeatedFileScanPruningRestrictsIndexToRetainedSelection() {
        Fixture f = Fixture.with(Arrays.asList(
                cpi("dt=2024-01-01", TS_2024_01_01),
                cpi("dt=2024-01-02", TS_2024_01_01 + 1),
                cpi("dt=2024-02-02", TS_2024_02_02)));
        MvccSnapshot pin = f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Map<String, PartitionItem> pinnedPartitions = f.table.getNameToPartitionItems(Optional.of(pin));
        withContextSnapshot(f.table, pin, () -> {
            ConnectContext.get().getSessionVariable().enableBinarySearchFilteringPartitions = true;
            SlotReference slot = new SlotReference("dt", DateV2Type.INSTANCE);
            LogicalFileScan scan = new LogicalFileScan(new RelationId(13), f.table,
                    Collections.singletonList("db"), Collections.emptyList(), Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.of(Collections.singletonList(slot)));
            Map<String, PartitionItem> retained = new HashMap<>();
            retained.put("dt=2024-01-01", pinnedPartitions.get("dt=2024-01-01"));
            retained.put("dt=2024-02-02", pinnedPartitions.get("dt=2024-02-02"));
            scan = scan.withSelectedPartitions(new SelectedPartitions(
                    scan.getSelectedPartitions().totalPartitionNum, retained, false, true));
            Expression predicate = new Or(
                    new EqualTo(slot, new DateV2Literal(2024, 1, 2)),
                    new EqualTo(slot, new DateV2Literal(2024, 2, 2)));
            LogicalFilter<?> filter = new LogicalFilter<>(Collections.singleton(predicate), scan);
            CascadesContext context = CascadesContext.initContext(
                    ConnectContext.get().getStatementContext(), filter, PhysicalProperties.ANY);

            Plan rewritten = new PruneFileScanPartition().build().transform(filter, context).get(0);
            LogicalFileScan result = (LogicalFileScan) rewritten.child(0);

            Assertions.assertEquals(Collections.singleton("dt=2024-02-02"),
                    result.getSelectedPartitions().selectedPartitions.keySet());
            Assertions.assertEquals(3, result.getSelectedPartitions().totalPartitionNum);

            LogicalFileScan secondCopy = result.withPartitionPruned(false);
            Expression secondPredicate = new Or(
                    new EqualTo(slot, new DateV2Literal(2024, 1, 1)),
                    new EqualTo(slot, new DateV2Literal(2024, 1, 2)));
            LogicalFilter<?> secondFilter = new LogicalFilter<>(
                    Collections.singleton(secondPredicate), secondCopy);
            CascadesContext secondContext = CascadesContext.initContext(
                    ConnectContext.get().getStatementContext(), secondFilter, PhysicalProperties.ANY);
            Plan secondRewritten =
                    new PruneFileScanPartition().build().transform(secondFilter, secondContext).get(0);
            LogicalFileScan secondResult = (LogicalFileScan) secondRewritten.child(0);

            Assertions.assertTrue(secondResult.getSelectedPartitions().selectedPartitions.isEmpty());
            Assertions.assertEquals(3, secondResult.getSelectedPartitions().totalPartitionNum);
        });
    }

    @Test
    public void repeatedFileScanPruningPreservesUniverseForEmptySelection() {
        Fixture f = Fixture.partitioned();
        MvccSnapshot pin = f.table.loadSnapshot(Optional.empty(), Optional.empty());
        withContextSnapshot(f.table, pin, () -> {
            SlotReference slot = new SlotReference("dt", DateV2Type.INSTANCE);
            LogicalFileScan scan = new LogicalFileScan(new RelationId(14), f.table,
                    Collections.singletonList("db"), Collections.emptyList(), Optional.empty(),
                    Optional.empty(), Optional.empty(), Optional.of(Collections.singletonList(slot)));
            scan = scan.withSelectedPartitions(new SelectedPartitions(
                    scan.getSelectedPartitions().totalPartitionNum, Collections.emptyMap(), false, true));
            LogicalFilter<?> filter = new LogicalFilter<>(
                    Collections.singleton(new EqualTo(slot, new DateV2Literal(2024, 1, 1))), scan);
            CascadesContext context = CascadesContext.initContext(
                    ConnectContext.get().getStatementContext(), filter, PhysicalProperties.ANY);

            Plan rewritten = new PruneFileScanPartition().build().transform(filter, context).get(0);
            LogicalFileScan result = (LogicalFileScan) rewritten.child(0);

            Assertions.assertTrue(result.getSelectedPartitions().selectedPartitions.isEmpty());
            Assertions.assertEquals(2, result.getSelectedPartitions().totalPartitionNum);
            Assertions.assertTrue(result.hasPartitionPredicate());
        });
    }

    @Test
    public void sourceColumnPruningUsesTheRetainedPartitionView() {
        Fixture f = Fixture.partitioned();
        Optional<MvccSnapshot> listPin = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Mockito.when(f.metadata.getMvccPartitionView(f.session, f.pinnedHandle))
                .thenReturn(Optional.of(ConnectorMvccPartitionView.unpartitioned()));
        Optional<MvccSnapshot> rawPin = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Assertions.assertTrue(f.table.supportInternalPartitionPruned(listPin));
        Assertions.assertFalse(f.table.supportInternalPartitionPruned(rawPin));
        Fixture range = Fixture.rangeView(rangeView(rangePart("p1", "2024-01-01", "2024-01-02", FRESH_555)));
        Optional<MvccSnapshot> rangePin = Optional.of(range.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Assertions.assertTrue(range.table.supportInternalPartitionPruned(rangePin));
    }

    @Test
    public void sqlCacheVersionUsesTheSuppliedScalarPinWithoutMaterializingPartitions() {
        Fixture f = Fixture.partitioned();
        ConnectorMvccSnapshot scalar = ConnectorMvccSnapshot.builder().snapshotId(7L).build();
        PluginDrivenMvccSnapshot pin = new PluginDrivenMvccSnapshot(scalar,
                Collections.emptyMap(), Collections.emptyMap());
        ConnectorSqlCacheVersion version = new ConnectorSqlCacheVersion("uuid:7:schema1:metadata1", 1000L);
        Mockito.when(f.metadata.getSqlCacheVersion(f.session, f.pinnedHandle)).thenReturn(Optional.of(version));
        Assertions.assertSame(version, f.table.getSqlCacheVersion(Optional.of(pin)).orElseThrow());
        Mockito.verify(f.metadata).applySnapshot(f.session, f.handle, scalar);
        Mockito.verify(f.metadata, Mockito.never()).beginQuerySnapshot(Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never()).getMvccPartitionView(Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void sqlCacheLookupResolvesLatestScalarVersionWithoutPartitionView() {
        Fixture f = Fixture.partitioned();
        ConnectorSqlCacheVersion version = new ConnectorSqlCacheVersion("uuid:latest:schema1:metadata1", 1000L);
        Mockito.when(f.metadata.getSqlCacheVersion(f.session, f.pinnedHandle)).thenReturn(Optional.of(version));
        Assertions.assertSame(version, f.table.getSqlCacheVersion(Optional.empty()).orElseThrow());
        Mockito.verify(f.metadata).beginQuerySnapshot(f.session, f.handle);
        Mockito.verify(f.metadata, Mockito.never()).getMvccPartitionView(Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    private static ConnectContext nativeContext(Fixture f, SqlBlockRuleMgr rules) {
        ConnectContext ctx = new ConnectContext();
        Env env = Mockito.mock(Env.class);
        Mockito.when(env.getSqlBlockRuleMgr()).thenReturn(rules);
        InternalCatalog internal = Mockito.mock(InternalCatalog.class);
        Mockito.when(internal.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
        Mockito.when(env.getInternalCatalog()).thenReturn(internal);
        ctx.setEnv(env);
        ctx.setStatementContext(new StatementContext(ctx, null));
        ctx.setThreadLocalInfo();
        Mockito.when(f.metadata.supportsNativePartitionPlanning(f.session, f.pinnedHandle)).thenReturn(true);
        return ctx;
    }

    @Test
    public void ordinaryNativePlanningDoesNotEnumeratePartitions() {
        Fixture f = Fixture.partitioned();
        nativeContext(f, new SqlBlockRuleMgr());
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Assertions.assertTrue(pin.hasDeferredPartitions());
        Assertions.assertEquals(PINNED_SNAPSHOT_ID, pin.getConnectorSnapshot().getSnapshotId());
        Assertions.assertSame(f.latestCacheValue, pin.getPinnedSchema());
        Assertions.assertEquals(1, f.table.getPartitionColumns(Optional.of(pin)).size());
        Assertions.assertSame(LogicalFileScan.SelectedPartitions.NATIVE,
                f.table.initSelectedPartitions(Optional.of(pin)));
        Mockito.verify(f.metadata, Mockito.never()).getMvccPartitionView(Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void nativeSelectionKeepsTheFilterAndSkipsInternalPruning() {
        Fixture f = Fixture.partitioned();
        ConnectContext ctx = nativeContext(f, new SqlBlockRuleMgr());
        MvccSnapshot pin = f.table.loadSnapshot(Optional.empty(), Optional.empty());
        ctx.getStatementContext().setSnapshot(new MvccTableInfo(f.table), pin);
        SlotReference slot = new SlotReference("dt", DateV2Type.INSTANCE);
        LogicalFileScan scan = new LogicalFileScan(new RelationId(11), f.table,
                Collections.singletonList("db"), Collections.emptyList(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of(Collections.singletonList(slot)));
        LogicalFilter<?> filter = new LogicalFilter<>(
                Collections.singleton(new EqualTo(slot, new DateV2Literal(2024, 1, 1))), scan);
        Assertions.assertSame(LogicalFileScan.SelectedPartitions.NATIVE, scan.getSelectedPartitions());
        // The rewrite framework checks this pattern before invoking transform.
        Assertions.assertFalse(new PruneFileScanPartition().build().getPattern().matchPlanTree(filter));
        Assertions.assertEquals(Collections.singleton(new EqualTo(slot, new DateV2Literal(2024, 1, 1))),
                filter.getConjuncts());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void deferredViewLoadsOnceOnThePinnedHandleAcrossThreads() throws Exception {
        Fixture f = Fixture.partitioned();
        nativeContext(f, new SqlBlockRuleMgr());
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        // A later latest generation must not change what the deferred loader enumerates.
        Mockito.when(f.metadata.beginQuerySnapshot(f.session, f.handle)).thenReturn(Optional.of(
                ConnectorMvccSnapshot.builder().snapshotId(PINNED_SNAPSHOT_ID + 1).build()));
        Mockito.when(f.metadata.listPartitions(Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any()))
                .thenReturn(Collections.singletonList(cpi("dt=2025-01-01", 1L)));
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<Map<String, PartitionItem>>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(pool.submit(pin::getNameToPartitionItem));
            }
            Map<String, PartitionItem> first = results.get(0).get();
            Assertions.assertEquals(2, first.size());
            for (Future<Map<String, PartitionItem>> result : results) {
                Assertions.assertSame(first, result.get());
            }
            Assertions.assertEquals(PINNED_SNAPSHOT_ID, pin.getConnectorSnapshot().getSnapshotId());
            Mockito.verify(f.metadata, Mockito.times(1)).listPartitions(
                    Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any());
            Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                    Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void deferredViewFailureDoesNotPublishPartialData() {
        Fixture f = Fixture.partitioned();
        nativeContext(f, new SqlBlockRuleMgr());
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.when(f.metadata.listPartitions(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenThrow(new IllegalStateException("manifest unavailable"))
                .thenReturn(Collections.singletonList(cpi("dt=2024-01-01", TS_2024_01_01)));
        Assertions.assertThrows(IllegalStateException.class, pin::getNameToPartitionItem);
        Assertions.assertEquals(1, pin.getNameToPartitionItem().size());
    }

    @Test
    public void candidateMvKeepsTheExistingPartitionViewAndPruning() {
        Fixture f = Fixture.partitioned();
        ConnectContext ctx = nativeContext(f, new SqlBlockRuleMgr());
        ctx.getStatementContext().getCandidateMTMVs().add(Mockito.mock(MTMV.class));
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Assertions.assertFalse(pin.hasDeferredPartitions());
        Assertions.assertEquals(2, pin.getNameToPartitionItem().size());
        Assertions.assertFalse(f.table.initSelectedPartitions(Optional.of(pin)).isNativePlanning());
    }

    @Test
    public void partitionRuleKeepsExactPartitionMetadata() {
        Fixture f = Fixture.partitioned();
        SqlBlockRuleMgr rules = new SqlBlockRuleMgr();
        rules.getNameToSqlBlockRuleMap().put("part_limit", new SqlBlockRule(
                "part_limit", "NULL", "NULL", 1L, 0L, 0L, false, true, true));
        nativeContext(f, rules);
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Assertions.assertFalse(pin.hasDeferredPartitions());
        Assertions.assertEquals(2, f.table.initSelectedPartitions(Optional.of(pin)).totalPartitionNum);
    }

    @Test
    public void explicitTimeTravelDefersOnlyItsOwnPinnedListing() {
        Fixture f = Fixture.timeTravel();
        nativeContext(f, new SqlBlockRuleMgr());
        Mockito.when(f.metadata.listsPartitionsAtSnapshot(f.session, f.pinnedHandle)).thenReturn(true);
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.of(TableSnapshot.versionOf("7")), Optional.empty());
        Assertions.assertTrue(pin.hasDeferredPartitions());
        Assertions.assertEquals(Fixture.TT_SCHEMA_ID, pin.getSchemaId());
        Assertions.assertEquals(Type.STRING, f.table.getPartitionColumns(Optional.of(pin)).get(0).getType());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
        Assertions.assertEquals(2, pin.getNameToPartitionItem().size());
        Mockito.verify(f.metadata).listPartitions(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any());
    }

    @AfterEach
    public void cleanup() {
        ConnectContext.remove();
    }

    // ==================== getTableSnapshot: REAL pinned id ====================

    @Test
    public void testGetTableSnapshotReturnsRealPinnedId() throws AnalysisException {
        Fixture f = Fixture.partitioned();
        MTMVSnapshotIdSnapshot snap =
                (MTMVSnapshotIdSnapshot) f.table.getTableSnapshot(Optional.empty());
        // MUTATION: returning a constant -1 (or any other id) makes this red. The pinned id is what
        // MTMV uses to decide whether the base table changed since last refresh.
        Assertions.assertEquals(PINNED_SNAPSHOT_ID, snap.getSnapshotVersion(),
                "getTableSnapshot must carry the REAL connector snapshot id");
    }

    // ==================== getPartitionSnapshot: timestamp + missing throws ====================

    @Test
    public void testGetPartitionSnapshotReturnsLastModifiedMillis() throws AnalysisException {
        Fixture f = Fixture.partitioned();
        MTMVTimestampSnapshot ts = (MTMVTimestampSnapshot) f.table.getPartitionSnapshot(
                "dt=2024-01-01", null, Optional.empty());
        // MUTATION: returning the wrong partition's millis (or 0) makes this red.
        Assertions.assertEquals(TS_2024_01_01, ts.getSnapshotVersion(),
                "partition snapshot must be that partition's lastModifiedMillis");
    }

    @Test
    public void testGetPartitionSnapshotMissingThrows() {
        Fixture f = Fixture.partitioned();
        // MUTATION: returning a default snapshot instead of throwing makes this red.
        Assertions.assertThrows(AnalysisException.class,
                () -> f.table.getPartitionSnapshot("dt=1999-12-31", null, Optional.empty()),
                "an unknown partition name must raise AnalysisException, not silently succeed");
    }

    // ==================== last-modified freshness (e.g. hive): table + partition snapshots ====================

    /**
     * Re-stubs {@code beginQuerySnapshot} so the query-begin pin advertises last-modified freshness (the flag a
     * hive connector sets). fe-core reads this off the pin to decide whether to serve MTMV freshness from the
     * on-demand SPI (hive) vs the snapshot id (paimon/iceberg).
     */
    private static void flagPinLastModified(Fixture f) {
        Mockito.when(f.metadata.beginQuerySnapshot(f.session, f.handle))
                .thenReturn(Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(-1L).lastModifiedFreshness(true).build()));
    }

    @Test
    public void testGetTableSnapshotLastModifiedEmitsMaxTimestampSnapshot() throws AnalysisException {
        // A last-modified connector (hive) flags its pin and reports whole-table freshness via getTableFreshness;
        // fe-core must wrap it in MTMVMaxTimestampSnapshot (byte-parity with legacy HiveDlaTable.getTableSnapshot),
        // NOT the snapshot-id token. Without this a plain-hive empty pin's snapshot id is a constant -1, so an MV
        // over a hive base table would compare equal forever and never refresh.
        Fixture f = Fixture.partitioned();
        flagPinLastModified(f);
        Mockito.when(f.metadata.getTableFreshness(Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(new ConnectorTableFreshness("dt=2024-02-02", TS_2024_02_02)));

        // MUTATION: keeping the hardcoded MTMVSnapshotIdSnapshot (ignoring getTableFreshness) makes this cast
        // throw ClassCastException -> red.
        MTMVMaxTimestampSnapshot snap =
                (MTMVMaxTimestampSnapshot) f.table.getTableSnapshot(Optional.empty());
        // MTMVMaxTimestampSnapshot.equals compares BOTH the partition name and the timestamp (the name guards
        // against dropping the partition that owns the max time). MUTATION: dropping the name or the millis makes
        // this red.
        Assertions.assertEquals(new MTMVMaxTimestampSnapshot("dt=2024-02-02", TS_2024_02_02), snap,
                "a last-modified connector's table snapshot must carry (max-partition-name, max-modify-millis)");
    }

    @Test
    public void testGetTableSnapshotContextOverloadAlsoLastModified() throws AnalysisException {
        // The MTMVRefreshContext overload (used by MTMVPartitionUtil.getTableSnapshotFromContext) must route to
        // the same freshness-aware path, not a separate hardcoded one.
        Fixture f = Fixture.partitioned();
        flagPinLastModified(f);
        Mockito.when(f.metadata.getTableFreshness(Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(new ConnectorTableFreshness("t", 4242L)));
        MTMVMaxTimestampSnapshot snap =
                (MTMVMaxTimestampSnapshot) f.table.getTableSnapshot(null, Optional.empty());
        Assertions.assertEquals(new MTMVMaxTimestampSnapshot("t", 4242L), snap);
    }

    @Test
    public void testGetPartitionSnapshotLastModifiedUsesOnDemandNotPin() throws AnalysisException {
        // A last-modified connector withholds per-partition modify time from listPartitions (names-only hot
        // path), so the pin carries the -1 UNKNOWN sentinel; getPartitionSnapshot must take the REAL time from
        // the on-demand getPartitionFreshnessMillis, not the pin.
        Fixture f = Fixture.with(Collections.singletonList(
                cpi("dt=2024-01-01", ConnectorPartitionInfo.UNKNOWN)));
        flagPinLastModified(f);
        Mockito.when(f.metadata.getPartitionFreshnessMillis(Mockito.any(), Mockito.any(),
                Mockito.eq("dt=2024-01-01"))).thenReturn(OptionalLong.of(TS_2024_01_01));

        MTMVTimestampSnapshot ts = (MTMVTimestampSnapshot) f.table.getPartitionSnapshot(
                "dt=2024-01-01", null, Optional.empty());
        // MUTATION: reading the pin value (-1) instead of the on-demand fetch makes this red (would be -1),
        // which would make every partition compare equal forever (stale MV at partition granularity).
        Assertions.assertEquals(TS_2024_01_01, ts.getSnapshotVersion(),
                "a last-modified connector's partition snapshot must use the on-demand millis, not the pin's -1");
    }

    @Test
    public void testGetPartitionSnapshotsUsesOneBulkFreshnessCall() throws AnalysisException {
        Fixture f = Fixture.partitioned();
        flagPinLastModified(f);
        Set<String> names = new LinkedHashSet<>(Arrays.asList("dt=2024-01-01", "dt=2024-02-02"));
        Map<String, Long> freshness = new HashMap<>();
        freshness.put("dt=2024-01-01", TS_2024_01_01);
        freshness.put("dt=2024-02-02", TS_2024_02_02);
        Mockito.when(f.metadata.getPartitionsFreshnessMillis(
                Mockito.any(), Mockito.any(), Mockito.anyList())).thenReturn(freshness);

        Map<String, MTMVSnapshotIf> snapshots =
                f.table.getPartitionSnapshots(names, null, Optional.empty());

        Assertions.assertEquals(names, snapshots.keySet());
        Mockito.verify(f.metadata).getPartitionsFreshnessMillis(
                Mockito.any(), Mockito.any(), Mockito.eq(new ArrayList<>(names)));
        Mockito.verify(f.metadata, Mockito.never())
                .getPartitionFreshnessMillis(Mockito.any(), Mockito.any(), Mockito.anyString());
    }

    @Test
    public void testGetPartitionSnapshotsReturnsPresentSubsetWhenOnePartitionVanished()
            throws AnalysisException {
        Fixture f = Fixture.partitioned();
        flagPinLastModified(f);
        Set<String> names = new LinkedHashSet<>(Arrays.asList("dt=2024-01-01", "dt=2024-02-02"));
        Mockito.when(f.metadata.getPartitionsFreshnessMillis(
                Mockito.any(), Mockito.any(), Mockito.anyList())).thenReturn(
                        Collections.singletonMap("dt=2024-02-02", TS_2024_02_02));

        Map<String, MTMVSnapshotIf> snapshots =
                f.table.getPartitionSnapshots(names, null, Optional.empty());

        Assertions.assertEquals(Collections.singleton("dt=2024-02-02"), snapshots.keySet());
    }

    @Test
    public void testGetPartitionSnapshotLastModifiedMissingStillThrows() {
        // Existence is validated against the materialized partition set BEFORE the on-demand fetch, so even a
        // last-modified connector raises AnalysisException for an unknown partition (parity legacy
        // HiveDlaTable.getPartitionSnapshot -> checkPartitionExists).
        Fixture f = Fixture.partitioned();
        flagPinLastModified(f);
        Mockito.when(f.metadata.getPartitionFreshnessMillis(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(OptionalLong.of(TS_2024_01_01));
        Assertions.assertThrows(AnalysisException.class,
                () -> f.table.getPartitionSnapshot("dt=1999-12-31", null, Optional.empty()),
                "an unknown partition must throw even for a last-modified connector (existence checked first)");
    }

    @Test
    public void testGetPartitionSnapshotLastModifiedVanishedThrows() {
        // The partition IS in the materialized set (existence check passes) but VANISHED before the on-demand
        // fetch (a refresh-time race), so getPartitionFreshnessMillis returns empty -> fe-core must raise the
        // legacy "can not find partition", NOT emit a bogus MTMVTimestampSnapshot(0). MUTATION: falling back to
        // MTMVTimestampSnapshot(0) instead of throwing makes this red.
        Fixture f = Fixture.with(Collections.singletonList(
                cpi("dt=2024-01-01", ConnectorPartitionInfo.UNKNOWN)));
        flagPinLastModified(f);
        Mockito.when(f.metadata.getPartitionFreshnessMillis(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(OptionalLong.empty());
        Assertions.assertThrows(AnalysisException.class,
                () -> f.table.getPartitionSnapshot("dt=2024-01-01", null, Optional.empty()),
                "a vanished partition (on-demand empty) must throw, not return a bogus 0 timestamp");
    }

    // ==================== snapshot-id connectors (paimon/iceberg): NO extra freshness probe ====================

    @Test
    public void testGetTableSnapshotSnapshotIdConnectorSkipsFreshnessProbe() throws AnalysisException {
        // A snapshot-id connector (paimon/iceberg) leaves the pin flag false, so getTableSnapshot must take the
        // exact pre-change path: read the snapshot id off the pin and NEVER fire the freshness probe (an extra
        // getTableHandle round-trip + a new throw surface on the live MTMV path). This guards the regression the
        // adversarial review caught.
        Fixture f = Fixture.partitioned();   // build() pin has lastModifiedFreshness=false
        MTMVSnapshotIdSnapshot snap = (MTMVSnapshotIdSnapshot) f.table.getTableSnapshot(Optional.empty());
        Assertions.assertEquals(PINNED_SNAPSHOT_ID, snap.getSnapshotVersion());
        // MUTATION: dropping the pin-flag gate (probing unconditionally) makes this verify red.
        Mockito.verify(f.metadata, Mockito.never()).getTableFreshness(Mockito.any(), Mockito.any());
    }

    @Test
    public void testGetPartitionSnapshotSnapshotIdConnectorSkipsFreshnessProbe() throws AnalysisException {
        // Same guard at partition granularity: a pin-timestamp connector (paimon) must read the pin value and
        // NEVER call getPartitionFreshnessMillis (which, per-partition in the isSyncWithPartitions loop, would be
        // an O(partitions) metadata regression).
        Fixture f = Fixture.partitioned();
        MTMVTimestampSnapshot ts = (MTMVTimestampSnapshot) f.table.getPartitionSnapshot(
                "dt=2024-01-01", null, Optional.empty());
        Assertions.assertEquals(TS_2024_01_01, ts.getSnapshotVersion());
        // MUTATION: probing unconditionally (no pin-flag gate) makes this verify red.
        Mockito.verify(f.metadata, Mockito.never())
                .getPartitionFreshnessMillis(Mockito.any(), Mockito.any(), Mockito.any());
    }

    // ==================== getNameToPartitionItems: render-from-name parity ====================

    @Test
    public void testGetNameToPartitionItemsBuildsKeyFromRenderedDateName() {
        Fixture f = Fixture.partitioned();
        Map<String, PartitionItem> items = f.table.getNameToPartitionItems(Optional.empty());

        Assertions.assertEquals(2, items.size());
        PartitionItem item = items.get("dt=2024-01-01");
        Assertions.assertTrue(item instanceof ListPartitionItem, "expected a ListPartitionItem");
        PartitionKey key = ((ListPartitionItem) item).getItems().get(0);
        // MUTATION: if the connector had returned a raw epoch "19723" and we built from that, the
        // DATEV2 key would be a different date (or fail to parse). The connector renders the date to
        // a string in getPartitionName(), so the key must be 2024-01-01.
        Assertions.assertEquals("2024-01-01", key.getKeys().get(0).getStringValue(),
                "partition key must be built from the RENDERED date name, not a raw epoch");
    }

    @Test
    public void testDefaultSentinelWithoutFlagBuildsNonNullStringKey() {
        // NO-FLAG DEFAULT path: a connector that supplies NO per-value null flags leaves every value non-null
        // (isNull=false), so a __HIVE_DEFAULT_PARTITION__ value on a VARCHAR column builds a plain StringLiteral,
        // NOT a NullLiteral. This is the unchanged default for connectors that do not opt in (hudi/maxcompute/
        // iceberg). NB: hive and paimon DO opt in now (variant B) and would supply isNull=true here — see the two
        // ...BuildsGenuineNullPartition tests below. VARCHAR keeps the sentinel parseable; a non-string column
        // without the flag throws+drops (per-partition catch) — see testDefaultSentinelWithoutFlagStillDrops.
        Fixture f = Fixture.with(Collections.singletonList(
                cpi("dt=" + ConnectorPartitionValues.NULL_PARTITION_NAME, TS_2024_01_01)), Type.VARCHAR);
        Map<String, PartitionItem> items = f.table.getNameToPartitionItems(Optional.empty());

        Assertions.assertEquals(1, items.size());
        PartitionItem item = items.get("dt=" + ConnectorPartitionValues.NULL_PARTITION_NAME);
        Assertions.assertTrue(item instanceof ListPartitionItem, "expected a ListPartitionItem");
        PartitionKey key = ((ListPartitionItem) item).getItems().get(0);
        // MUTATION: defaulting the absent flag to isNull=true -> the key is a NullLiteral -> red.
        Assertions.assertFalse(key.getKeys().get(0).isNullLiteral(),
                "no-flag default: a __HIVE_DEFAULT_PARTITION__ value must build a NON-null literal key (isNull=false)");
        Assertions.assertEquals(ConnectorPartitionValues.NULL_PARTITION_NAME,
                key.getKeys().get(0).getStringValue(),
                "the no-flag partition key must carry the sentinel string verbatim (a plain StringLiteral)");
    }

    @Test
    public void testDefaultSentinelWithNullFlagOnIntColumnBuildsGenuineNullPartition() {
        // RED before the fix (fe-core hardcoded isNull=false): the sentinel on an INT column parses via
        // IntLiteral("__HIVE_DEFAULT_PARTITION__") -> NumberFormatException -> the partition is dropped -> the
        // snapshot is invalid -> the table mis-reports UNPARTITIONED (partition=0/0). With the connector-supplied
        // isNull=true flag the value builds a typed NullLiteral (no parse), so the table stays LIST-partitioned
        // with a genuine-NULL partition (legacy HiveExternalMetaCache:309 parity; hive/paimon variant B).
        Fixture f = Fixture.with(Collections.singletonList(
                cpiNull("dt=" + ConnectorPartitionValues.NULL_PARTITION_NAME, TS_2024_01_01, true)), Type.INT);

        Assertions.assertEquals(PartitionType.LIST, f.table.getPartitionType(Optional.empty()),
                "a genuine-NULL INT partition must NOT collapse the table to UNPARTITIONED");
        Assertions.assertFalse(f.table.getPartitionColumns(Optional.empty()).isEmpty(),
                "partition columns must survive (not emptied by an invalid partition set)");
        Map<String, PartitionItem> items = f.table.getNameToPartitionItems(Optional.empty());
        Assertions.assertEquals(1, items.size(), "the null partition must be present, not dropped");
        PartitionKey key = ((ListPartitionItem) items.get(
                "dt=" + ConnectorPartitionValues.NULL_PARTITION_NAME)).getItems().get(0);
        // MUTATION: ignoring the flag (hardcoded false) -> IntLiteral parse throws -> 0 items / UNPARTITIONED -> red.
        Assertions.assertTrue(key.getKeys().get(0).isNullLiteral(),
                "the connector-supplied NULL flag must build a typed NullLiteral for the INT column");
    }

    @Test
    public void testDefaultSentinelWithNullFlagOnDateColumnBuildsGenuineNullPartition() {
        // Second non-string family (DATEV2 also throws on the sentinel pre-fix). Same expectation as the INT case.
        Fixture f = Fixture.with(Collections.singletonList(
                cpiNull("dt=" + ConnectorPartitionValues.NULL_PARTITION_NAME, TS_2024_01_01, true)), Type.DATEV2);

        Assertions.assertEquals(PartitionType.LIST, f.table.getPartitionType(Optional.empty()));
        Map<String, PartitionItem> items = f.table.getNameToPartitionItems(Optional.empty());
        Assertions.assertEquals(1, items.size());
        PartitionKey key = ((ListPartitionItem) items.get(
                "dt=" + ConnectorPartitionValues.NULL_PARTITION_NAME)).getItems().get(0);
        Assertions.assertTrue(key.getKeys().get(0).isNullLiteral(),
                "the connector-supplied NULL flag must build a typed NullLiteral for the DATE column");
    }

    @Test
    public void testDefaultSentinelWithoutFlagStillDrops() {
        // Locks the fix as OPT-IN: a connector that does NOT supply the flag keeps the pre-fix behavior on a
        // non-string column — the sentinel throws on IntLiteral, the partition is dropped, the table degrades to
        // UNPARTITIONED. (Compile-independent guard: uses only the pre-existing no-flag cpi helper.)
        Fixture f = Fixture.with(Collections.singletonList(
                cpi("dt=" + ConnectorPartitionValues.NULL_PARTITION_NAME, TS_2024_01_01)), Type.INT);

        Assertions.assertEquals(PartitionType.UNPARTITIONED, f.table.getPartitionType(Optional.empty()),
                "without the connector flag, an INT sentinel still drops the partition (UNPARTITIONED)");
        Assertions.assertTrue(f.table.getNameToPartitionItems(Optional.empty()).isEmpty());
    }

    // ==================== no-cache schema: bypass the name-keyed cache and read fresh ====================

    @Test
    public void testSchemaCacheDisabledByConnectorTtl() {
        // ttl-second = 0 (the no-cache catalog) -> the generic name-keyed schema cache (no schemaId) must be
        // bypassed and the schema read fresh; an absent/positive override, or -1 (no expiration), keeps the cached
        // path.
        Connector noCache = Mockito.mock(Connector.class);
        Mockito.when(noCache.schemaCacheTtlSecondOverride()).thenReturn(OptionalLong.of(0));
        Assertions.assertTrue(PluginDrivenMvccExternalTable.schemaCacheDisabled(noCache),
                "ttl-second=0 (no-cache catalog) must disable the schema cache");

        // DDL rejects a TTL below -1, but a catalog created before that check can still carry one.
        Connector invalid = Mockito.mock(Connector.class);
        Mockito.when(invalid.schemaCacheTtlSecondOverride()).thenReturn(OptionalLong.of(-2));
        Assertions.assertTrue(PluginDrivenMvccExternalTable.schemaCacheDisabled(invalid),
                "a TTL below -1 reads the schema live, like 0");

        Connector noExpiry = Mockito.mock(Connector.class);
        Mockito.when(noExpiry.schemaCacheTtlSecondOverride()).thenReturn(OptionalLong.of(-1));
        Assertions.assertFalse(PluginDrivenMvccExternalTable.schemaCacheDisabled(noExpiry),
                "ttl-second=-1 means no expiration, so the schema stays cached");

        Connector withCache = Mockito.mock(Connector.class);
        Mockito.when(withCache.schemaCacheTtlSecondOverride()).thenReturn(OptionalLong.empty());
        Assertions.assertFalse(PluginDrivenMvccExternalTable.schemaCacheDisabled(withCache),
                "an absent override (the cached catalog) keeps the schema cache");

        Connector positive = Mockito.mock(Connector.class);
        Mockito.when(positive.schemaCacheTtlSecondOverride()).thenReturn(OptionalLong.of(3600));
        Assertions.assertFalse(PluginDrivenMvccExternalTable.schemaCacheDisabled(positive),
                "a positive ttl-second keeps the schema cache");

        Assertions.assertFalse(PluginDrivenMvccExternalTable.schemaCacheDisabled(null),
                "a null connector (uninitialized) keeps the engine default");
    }

    @Test
    public void testNoCacheReadsFreshSchemaElseCached() {
        // The no-cache catalog must serve the FRESH (initSchema) schema, bypassing the cached (super) path;
        // the cached catalog serves the cached value. This restores master's meta.cache.paimon.table
        // .ttl-second=0 -> always-fresh-schema after an external ALTER (regression test_paimon_table_meta_cache
        // line 112, no-cache desc expected 3 cols but got the stale 2).
        SchemaCacheValue cached = new PluginDrivenSchemaCacheValue(
                Collections.singletonList(new Column("c", Type.INT)),
                Collections.emptyList(), Collections.emptyList());
        SchemaCacheValue fresh = new PluginDrivenSchemaCacheValue(
                Arrays.asList(new Column("c", Type.INT), new Column("c2", Type.INT)),
                Collections.emptyList(), Collections.emptyList());

        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        TestablePluginCatalog catalog = new TestablePluginCatalog(metadata, session);
        Connector connector = catalog.getConnector();
        ExternalDatabase<PluginDrivenExternalTable> db = mockDb("REMOTE_DB");

        PluginDrivenMvccExternalTable table =
                new PluginDrivenMvccExternalTable(1L, "tbl", "REMOTE_TBL", catalog, db) {
                    @Override
                    protected synchronized void makeSureInitialized() {
                    }

                    @Override
                    public Optional<SchemaCacheValue> initSchema() {
                        return Optional.of(fresh);
                    }

                    @Override
                    protected Optional<SchemaCacheValue> cachedSchemaCacheValue() {
                        return Optional.of(cached);
                    }
                };

        // no-cache (ttl=0): bypass the cache -> fresh
        Mockito.when(connector.schemaCacheTtlSecondOverride()).thenReturn(OptionalLong.of(0));
        Assertions.assertSame(fresh, table.getLatestSchemaCacheValue().orElse(null),
                "no-cache catalog must read the fresh schema (initSchema), not the cached value");

        // with-cache (override absent): cached
        Mockito.when(connector.schemaCacheTtlSecondOverride()).thenReturn(OptionalLong.empty());
        Assertions.assertSame(cached, table.getLatestSchemaCacheValue().orElse(null),
                "cached catalog must read the cached schema value");
    }

    // ==================== single-pin invariant: no re-query when pin supplied ====================

    @Test
    public void testSuppliedPinIsNotReQueried() throws AnalysisException {
        Fixture f = Fixture.partitioned();
        // Materialize ONCE (no pin) -> this is the single round-trip we allow.
        PluginDrivenMvccSnapshot pin =
                (PluginDrivenMvccSnapshot) f.table.loadSnapshot(Optional.empty(), Optional.empty());
        // Reset interaction counters so the verify below only counts post-pin calls.
        Mockito.clearInvocations(f.metadata);

        Optional<MvccSnapshot> pinOpt = Optional.of(pin);
        MTMVSnapshotIdSnapshot snap = (MTMVSnapshotIdSnapshot) f.table.getTableSnapshot(pinOpt);
        Map<String, PartitionItem> items = f.table.getNameToPartitionItems(pinOpt);

        Assertions.assertEquals(PINNED_SNAPSHOT_ID, snap.getSnapshotVersion());
        Assertions.assertEquals(2, items.size());
        // MUTATION: if getOrMaterialize re-listed when a pin is present, these verifies (zero calls)
        // would fail. The whole query must read the SAME materialized view passed in.
        Mockito.verify(f.metadata, Mockito.never())
                .beginQuerySnapshot(Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never())
                .listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    // ==================== isPartitionInvalid -> UNPARTITIONED ====================

    @Test
    public void testValueCountMismatchDegradesToUnpartitioned() {
        // A value/column count mismatch is LEGITIMATE under iceberg partition spec evolution: the column
        // list comes from the CURRENT spec while a row's values come from the spec its data file was
        // written under. It must degrade to UNPARTITIONED (parity master / PaimonUtil.generatePartitionInfo)
        // rather than fail the query -- cfb0958e607 hoisted the size check out of the per-partition
        // try/catch to "fail loud", and every real-world hit turned out to be a legitimate evolution,
        // taking down 6 suites (CI 996541).
        Fixture f = Fixture.with(Arrays.asList(
                cpi("dt=2024-01-01/region=cn", TS_2024_01_01)));
        // MUTATION: hoisting the checkState back out of the per-partition try/catch makes this red.
        Assertions.assertEquals(PartitionType.UNPARTITIONED, f.table.getPartitionType(Optional.empty()),
                "a value/column count mismatch must degrade to UNPARTITIONED, not fail the query");
    }

    @Test
    public void testZeroValuesFromUnpartitionedOriginDegradeToUnpartitioned() {
        // The spec-0 shape: rows written before the table's first ADD PARTITION KEY render to an empty
        // partition name and carry ZERO values while the table now has 1 partition column. This is the
        // shape behind test_iceberg_table_cache / _partition_evolution_ddl / _partition_evolution_query_write.
        // Supplied explicitly (not via cpi()) because orderedValuesOf("") derives [""] -- size 1 -- which
        // would exercise the type-parse degrade instead of the arity one.
        Fixture f = Fixture.with(Arrays.asList(
                cpiValues("", TS_2024_01_01, Collections.emptyList())));
        // MUTATION: hoisting the checkState back out of the per-partition try/catch makes this red.
        Assertions.assertEquals(PartitionType.UNPARTITIONED, f.table.getPartitionType(Optional.empty()),
                "a zero-value partition from an unpartitioned-origin spec must degrade, not fail the query");
    }

    @Test
    public void testValidPartitionSetIsList() {
        Fixture f = Fixture.partitioned();
        Assertions.assertEquals(PartitionType.LIST, f.table.getPartitionType(Optional.empty()),
                "a fully-built partitioned table must report LIST");
    }

    @Test
    public void testDuplicateRenderedNamesCollapseAndStayValid() {
        // Two connector partitions that RENDER to the SAME partition name collapse into one entry in
        // BOTH name-keyed maps (item + lastModified). isPartitionInvalid compares those two like-keyed
        // maps (1 == 1 -> valid), matching legacy PaimonPartitionInfo which keys both maps by name.
        Fixture f = Fixture.with(Arrays.asList(
                cpi("dt=2024-01-01", TS_2024_01_01),
                cpi("dt=2024-01-01", TS_2024_02_02)));
        // MUTATION: basing the invalid check on the RAW listed count (parts.size()=2) instead of the
        // de-duplicated name-keyed size (1) makes this red — it would falsely force UNPARTITIONED and
        // drop the table's partitioning even though every listed partition built successfully.
        Assertions.assertEquals(PartitionType.LIST, f.table.getPartitionType(Optional.empty()),
                "partitions rendering to the same name must collapse, not force UNPARTITIONED");
        Assertions.assertEquals(1, f.table.getNameToPartitionItems(Optional.empty()).size(),
                "the duplicate rendered name must collapse to a single partition item");
    }

    // ==================== loadSnapshot: B5a latest materialize ====================

    @Test
    public void testViewSnapshotDoesNotUseTableMetadata() {
        Fixture f = Fixture.partitioned();
        PluginDrivenMvccExternalTable view = Mockito.spy(f.table);
        Mockito.doReturn(true).when(view).isView();
        // A catalog may support the view endpoint but reject table loads for this name. Query binding
        // must not depend on whether the unrelated table request returns 404 or another error.
        Mockito.when(f.metadata.getTableHandle(f.session, "REMOTE_DB", "REMOTE_TBL"))
                .thenThrow(new IllegalStateException("table endpoint is unavailable for this view"));
        PluginDrivenMvccSnapshot fence = new PluginDrivenMvccSnapshot(
                ConnectorMvccSnapshot.builder().snapshotId(PINNED_SNAPSHOT_ID).build(),
                Collections.emptyMap(), Collections.emptyMap());

        List<MvccSnapshot> snapshots = Arrays.asList(
                view.loadSnapshot(Optional.empty(), Optional.empty()),
                view.loadSnapshot(Optional.empty(), Optional.empty(), Optional.empty()),
                view.loadSnapshot(Optional.empty(), Optional.empty(), Optional.of(fence)));

        for (MvccSnapshot snapshot : snapshots) {
            PluginDrivenMvccSnapshot pin = Assertions.assertInstanceOf(PluginDrivenMvccSnapshot.class, snapshot);
            Assertions.assertEquals(-1L, pin.getConnectorSnapshot().getSnapshotId());
            Assertions.assertNull(pin.getPinnedSchema());
            Assertions.assertTrue(pin.getNameToPartitionItem().isEmpty());
            Assertions.assertTrue(pin.getNameToLastModifiedMillis().isEmpty());
            Assertions.assertSame(f.latestCacheValue, view.getSchemaCacheValue(Optional.of(pin)).get());
        }
        Mockito.verifyNoInteractions(f.metadata);
    }

    @Test
    public void testViewSnapshotRejectsScanParamsWithoutTableMetadata() {
        Fixture f = Fixture.partitioned();
        PluginDrivenMvccExternalTable view = Mockito.spy(f.table);
        Mockito.doReturn(true).when(view).isView();
        PluginDrivenMvccSnapshot fence = new PluginDrivenMvccSnapshot(
                ConnectorMvccSnapshot.builder().snapshotId(PINNED_SNAPSHOT_ID).build(),
                Collections.emptyMap(), Collections.emptyMap());
        Map<String, String> incrementalParams = new HashMap<>();
        incrementalParams.put("startSnapshotId", "1");
        incrementalParams.put("endSnapshotId", "5");
        List<TableScanParams> selectors = Arrays.asList(
                new TableScanParams(TableScanParams.BRANCH,
                        Collections.emptyMap(), Collections.singletonList("b1")),
                new TableScanParams(TableScanParams.BRANCH,
                        Collections.singletonMap(TableScanParams.PARAMS_NAME, "b1"), Collections.emptyList()),
                new TableScanParams(TableScanParams.TAG,
                        Collections.emptyMap(), Collections.singletonList("t1")),
                new TableScanParams(TableScanParams.TAG,
                        Collections.singletonMap(TableScanParams.PARAMS_NAME, "t1"), Collections.emptyList()),
                new TableScanParams(TableScanParams.INCREMENTAL_READ, incrementalParams, Collections.emptyList()),
                new TableScanParams(TableScanParams.OPTIONS,
                        Collections.singletonMap("scan.snapshot-id", "7"), Collections.emptyList()));

        for (TableScanParams selector : selectors) {
            List<UnsupportedOperationException> errors = Arrays.asList(
                    Assertions.assertThrows(UnsupportedOperationException.class,
                            () -> view.loadSnapshot(Optional.empty(), Optional.of(selector))),
                    Assertions.assertThrows(UnsupportedOperationException.class,
                            () -> view.loadSnapshot(Optional.empty(), Optional.of(selector), Optional.empty())),
                    Assertions.assertThrows(UnsupportedOperationException.class,
                            () -> view.loadSnapshot(Optional.empty(), Optional.of(selector), Optional.of(fence))));
            for (UnsupportedOperationException error : errors) {
                Assertions.assertEquals("view not supported with scan params: @" + selector.getParamType(),
                        error.getMessage());
            }
        }
        Mockito.verifyNoInteractions(f.metadata);
    }

    @Test
    public void testLoadSnapshotEmptyMaterializes() {
        Fixture f = Fixture.partitioned();
        MvccSnapshot snap = f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Assertions.assertNotNull(snap);
        Assertions.assertTrue(snap instanceof PluginDrivenMvccSnapshot);
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) snap;
        Assertions.assertEquals(PINNED_SNAPSHOT_ID, pin.getConnectorSnapshot().getSnapshotId());
        // B5a latest pin must NOT carry a pinned schema (callers fall back to latest) and must
        // materialize the partition maps. MUTATION: pinning a schema or dropping the partition maps
        // on the latest path makes this red.
        Assertions.assertNull(pin.getPinnedSchema(),
                "the B5a latest pin must have a null pinnedSchema (use latest schema)");
        Assertions.assertEquals(2, pin.getNameToPartitionItem().size(),
                "the latest pin must carry the materialized partition view");
    }

    @Test
    public void testLatestSchemaIdDoesNotOptIntoSchemaPublication() {
        Fixture f = Fixture.timeTravel();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).build();
        Mockito.when(f.metadata.beginQuerySnapshot(f.session, f.handle)).thenReturn(Optional.of(snapshot));
        Mockito.when(f.metadata.applySnapshot(f.session, f.handle, snapshot)).thenReturn(f.pinnedHandle);

        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());

        Assertions.assertNull(pin.getPinnedSchema(),
                "a schema ID alone must not change ordinary schema or SHOW CREATE publication");
        Assertions.assertSame(f.latestCacheValue, f.table.getSchemaCacheValue(Optional.of(pin)).get());
        Mockito.verify(f.metadata, Mockito.never())
                .getTableSchema(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testLatestSnapshotCarriesConnectorBoundSchema() {
        Fixture f = Fixture.timeTravel();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).retainSchema(true).build();
        Mockito.when(f.metadata.beginQuerySnapshot(f.session, f.handle))
                .thenReturn(Optional.of(snapshot));
        Mockito.when(f.metadata.applySnapshot(f.session, f.handle, snapshot))
                .thenReturn(f.pinnedHandle);

        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());

        Assertions.assertNotNull(pin.getPinnedSchema());
        Assertions.assertEquals("v1", pin.getPinnedSchema().getSchema().get(0).getName(),
                "a connector's latest schema generation must survive the data fence materialization");
    }

    @Test
    public void testDeferredPruningPinRetainsLatestSchemaThroughMtmvWarmup() {
        Fixture fixture = Fixture.timeTravelConnectorPartitionPruning();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).retainSchema(true).build();
        Mockito.when(fixture.metadata.beginQuerySnapshot(fixture.session, fixture.handle))
                .thenReturn(Optional.of(snapshot));

        PluginDrivenMvccSnapshot deferred = (PluginDrivenMvccSnapshot)
                fixture.table.loadSnapshot(Optional.empty(), Optional.empty());

        Assertions.assertTrue(deferred.isPartitionViewDeferred());
        Assertions.assertEquals("v1", deferred.getPinnedSchema().getSchema().get(0).getName());
        Assertions.assertSame(deferred.getPinnedSchema(),
                fixture.table.getSchemaCacheValue(Optional.of(deferred)).orElseThrow());
        Mockito.verify(fixture.metadata, Mockito.never()).listPartitions(
                Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(fixture.metadata).getTableSchema(fixture.session, fixture.pinnedHandle, snapshot);

        PluginDrivenMvccSnapshot materialized = (PluginDrivenMvccSnapshot)
                fixture.table.materializePartitionViewForMtmv(deferred);

        Assertions.assertTrue(materialized.isPartitionViewMaterialized());
        Assertions.assertSame(deferred.getPinnedSchema(), materialized.getPinnedSchema());
        Assertions.assertSame(materialized.getPinnedSchema(),
                fixture.table.getSchemaCacheValue(Optional.of(materialized)).orElseThrow());
        ListPartitionItem item = (ListPartitionItem) materialized.getNameToPartitionItem().get("dt=2024-01-01");
        Assertions.assertEquals(PrimitiveType.STRING,
                item.getItems().get(0).getKeys().get(0).getType().getPrimitiveType());
        Mockito.verify(fixture.metadata).listPartitions(
                fixture.session, fixture.pinnedHandle, Optional.empty());
    }

    @Test
    public void testDeferredPruningPinRetainsSchemaWhenMtmvHandleDisappears() {
        Fixture fixture = Fixture.timeTravelConnectorPartitionPruning();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).retainSchema(true).build();
        Mockito.when(fixture.metadata.beginQuerySnapshot(fixture.session, fixture.handle))
                .thenReturn(Optional.of(snapshot));
        PluginDrivenMvccSnapshot deferred = (PluginDrivenMvccSnapshot)
                fixture.table.loadSnapshot(Optional.empty(), Optional.empty());
        Mockito.when(fixture.metadata.getTableHandle(fixture.session, "REMOTE_DB", "REMOTE_TBL"))
                .thenReturn(Optional.empty());

        PluginDrivenMvccSnapshot unavailable = (PluginDrivenMvccSnapshot)
                fixture.table.materializePartitionViewForMtmv(deferred);

        Assertions.assertTrue(unavailable.isPartitionViewUnavailable());
        Assertions.assertSame(deferred.getPinnedSchema(), unavailable.getPinnedSchema());
        Assertions.assertFalse(fixture.table.getNameToPartitionItemsForScan(Optional.of(unavailable)).isPresent());
        Assertions.assertThrows(AnalysisException.class,
                () -> fixture.table.getAndCopyPartitionItems(Optional.of(unavailable)));
    }

    @Test
    public void testDeferredPruningPinDoesNotRetainSchemaWithoutOptIn() {
        Fixture fixture = Fixture.timeTravelConnectorPartitionPruning();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).build();
        Mockito.when(fixture.metadata.beginQuerySnapshot(fixture.session, fixture.handle))
                .thenReturn(Optional.of(snapshot));

        PluginDrivenMvccSnapshot deferred = (PluginDrivenMvccSnapshot)
                fixture.table.loadSnapshot(Optional.empty(), Optional.empty());

        Assertions.assertTrue(deferred.isPartitionViewDeferred());
        Assertions.assertNull(deferred.getPinnedSchema());
        Assertions.assertSame(fixture.latestCacheValue,
                fixture.table.getSchemaCacheValue(Optional.of(deferred)).orElseThrow());
        Mockito.verify(fixture.metadata, Mockito.never()).applySnapshot(
                Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(fixture.metadata, Mockito.never()).getTableSchema(
                Mockito.any(), Mockito.any(), Mockito.any(ConnectorMvccSnapshot.class));
    }

    @Test
    public void testDeferredPruningPinWithUnknownSchemaIdKeepsLatestSchema() {
        Fixture fixture = Fixture.timeTravelConnectorPartitionPruning();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).retainSchema(true).build();
        Mockito.when(fixture.metadata.beginQuerySnapshot(fixture.session, fixture.handle))
                .thenReturn(Optional.of(snapshot));

        PluginDrivenMvccSnapshot deferred = (PluginDrivenMvccSnapshot)
                fixture.table.loadSnapshot(Optional.empty(), Optional.empty());

        Assertions.assertTrue(deferred.isPartitionViewDeferred());
        Assertions.assertNull(deferred.getPinnedSchema());
        Assertions.assertSame(fixture.latestCacheValue,
                fixture.table.getSchemaCacheValue(Optional.of(deferred)).orElseThrow());
        Mockito.verify(fixture.metadata, Mockito.never()).getTableSchema(
                Mockito.any(), Mockito.any(), Mockito.any(ConnectorMvccSnapshot.class));
    }

    @Test
    public void testDeferredPruningPinRejectsDuplicateRetainedSchemaColumns() {
        Fixture fixture = Fixture.timeTravelConnectorPartitionPruning();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).retainSchema(true).build();
        ConnectorTableSchema schema = new ConnectorTableSchema("REMOTE_TBL", Arrays.asList(
                new ConnectorColumn("id", ConnectorType.of("INT"), "", true, null),
                new ConnectorColumn("ID", ConnectorType.of("INT"), "", true, null)),
                "", Collections.emptyMap());
        Mockito.when(fixture.metadata.beginQuerySnapshot(fixture.session, fixture.handle))
                .thenReturn(Optional.of(snapshot));
        Mockito.when(fixture.metadata.getTableSchema(fixture.session, fixture.pinnedHandle, snapshot))
                .thenReturn(schema);

        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> fixture.table.loadSnapshot(Optional.empty(), Optional.empty()));

        Assertions.assertEquals("Duplicate column name found: ID", error.getMessage());
        Mockito.verify(fixture.metadata, Mockito.never()).listPartitions(
                Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testLatestRangeUsesPinnedPartitionTypeAndArity() {
        Fixture f = pinnedPartitionFixture();
        Mockito.when(f.metadata.getMvccPartitionView(f.session, f.pinnedHandle))
                .thenReturn(Optional.of(rangeView(rangePart("p1", "10", "20", FRESH_555))));
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        RangePartitionItem item = (RangePartitionItem) pin.getNameToPartitionItem().get("p1");
        Assertions.assertEquals(1, item.getItems().lowerEndpoint().getKeys().size());
        Assertions.assertEquals(Type.INT, item.getItems().lowerEndpoint().getKeys().get(0).getType());
        Assertions.assertEquals("10", item.getItems().lowerEndpoint().getKeys().get(0).getStringValue());
    }

    @Test
    public void testPartitionViewReuseStillChecksConnectorAndPinsSnapshot() {
        Fixture f = pinnedPartitionFixture();
        List<ConnectorPartitionInfo> parts = Collections.singletonList(cpi("key=10", TS_2024_01_01));
        Mockito.when(f.metadata.listPartitions(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(parts);
        PluginDrivenMvccSnapshot first = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        PluginDrivenMvccSnapshot second = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Assertions.assertNotSame(first, second);
        Assertions.assertSame(first.getNameToPartitionItem(), second.getNameToPartitionItem());
        Mockito.verify(f.metadata, Mockito.times(2)).beginQuerySnapshot(f.session, f.handle);
        Mockito.verify(f.metadata, Mockito.times(2))
                .listPartitions(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any());
        Mockito.when(f.metadata.listPartitions(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenThrow(new IllegalStateException("listing denied"));
        Assertions.assertThrows(IllegalStateException.class,
                () -> f.table.loadSnapshot(Optional.empty(), Optional.empty()));
    }

    @Test
    public void testLatestListUsesPinnedPartitionTypeAndArity() {
        checkLatestPinnedList(false);
    }

    @Test
    public void testLatestUnpartitionedViewUsesPinnedListColumns() {
        checkLatestPinnedList(true);
    }

    private void checkLatestPinnedList(boolean unpartitionedView) {
        Fixture f = pinnedPartitionFixture();
        if (unpartitionedView) {
            // The ambient schema has no partition columns, but this pin still owns a LIST partition.
            f.latestCacheValue.getPartitionColumns().clear();
            Mockito.when(f.metadata.getMvccPartitionView(f.session, f.pinnedHandle))
                    .thenReturn(Optional.of(ConnectorMvccPartitionView.unpartitioned()));
        }
        Mockito.when(f.metadata.listPartitions(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(Collections.singletonList(cpi("key=10", TS_2024_01_01)));
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());
        Assertions.assertEquals(1, pin.getNameToPartitionItem().size());
        PartitionKey key = ((ListPartitionItem) pin.getNameToPartitionItem().get("key=10")).getItems().get(0);
        Assertions.assertEquals(1, key.getKeys().size());
        Assertions.assertEquals(Type.INT, key.getKeys().get(0).getType());
        Assertions.assertEquals("10", key.getKeys().get(0).getStringValue());
    }

    @Test
    public void testLatestPinnedSchemaRejectsCaseInsensitiveDuplicateColumns() {
        checkLatestPinnedDuplicateColumns(false);
    }

    @Test
    public void testLatestPinnedSchemaRejectsIdentifierMappingCollisions() {
        checkLatestPinnedDuplicateColumns(true);
    }

    private void checkLatestPinnedDuplicateColumns(boolean mappedCollision) {
        Fixture f = pinnedPartitionFixture();
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).retainSchema(true).build();
        ConnectorTableSchema schema = new ConnectorTableSchema("REMOTE_TBL", Arrays.asList(
                new ConnectorColumn("id", ConnectorType.of("INT"), "", true, null),
                new ConnectorColumn(mappedCollision ? "remote_id" : "ID", ConnectorType.of("INT"), "", true, null)),
                "", Collections.emptyMap());
        Mockito.when(f.metadata.getTableSchema(f.session, f.pinnedHandle, snapshot)).thenReturn(schema);
        if (mappedCollision) {
            Mockito.when(f.metadata.fromRemoteColumnName(f.session, "REMOTE_DB", "REMOTE_TBL", "remote_id"))
                    .thenReturn("ID");
        }
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Assertions.assertEquals("Duplicate column name found: ID", error.getMessage());
        Mockito.verify(f.metadata, Mockito.never()).getMvccPartitionView(Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    private Fixture pinnedPartitionFixture() {
        Fixture f = Fixture.timeTravel();
        // The local pin predates a partition type/arity change in the ambient latest schema.
        f.latestCacheValue.getPartitionColumns().clear();
        f.latestCacheValue.getPartitionColumns().add(new Column("key", Type.DATEV2));
        f.latestCacheValue.getPartitionColumns().add(new Column("added", Type.INT));
        ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(PINNED_SNAPSHOT_ID).schemaId(Fixture.TT_SCHEMA_ID).retainSchema(true).build();
        Mockito.when(f.metadata.beginQuerySnapshot(f.session, f.handle)).thenReturn(Optional.of(snapshot));
        ConnectorTableSchema schema = new ConnectorTableSchema("REMOTE_TBL",
                Collections.singletonList(new ConnectorColumn("key", ConnectorType.of("INT"), "", true, null)),
                "", Collections.singletonMap(ConnectorTableSchema.PARTITION_COLUMNS_KEY, "key"));
        Mockito.when(f.metadata.getTableSchema(f.session, f.pinnedHandle, snapshot)).thenReturn(schema);
        return f;
    }

    @Test
    public void testConnectorPartitionPruningLatestSnapshotDefersPartitionEnumeration() {
        Fixture f = Fixture.connectorPartitionPruning();

        Assertions.assertTrue(f.table.supportsLatestSnapshotPreload(),
                "the lightweight connector snapshot must be preloaded before internal table locks are taken");
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());

        Assertions.assertEquals(PINNED_SNAPSHOT_ID, pin.getConnectorSnapshot().getSnapshotId());
        Assertions.assertTrue(pin.isPartitionViewDeferred());
        Assertions.assertTrue(pin.getNameToPartitionItem().isEmpty(),
                "a connector-filtered table must not enumerate every partition while binding the latest snapshot");
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testQueryTimeMvConsumersReuseThePreLockPartitionView() throws AnalysisException {
        Fixture f = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());
        Map<String, PartitionItem> preloadedView = Collections.singletonMap(
                "dt=2024-01-01", Mockito.mock(PartitionItem.class));

        ExternalTablePreloadInfo preloadInfo = new ExternalTablePreloadInfo(f.table);
        preloadInfo.markLatestRelation();
        preloadInfo.markUnfilteredLatestRelation();
        preloadInfo.setScanPartitionView(Optional.of(preloadedView));
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(statementContext.getExternalTablePreloadInfo(1L)).thenReturn(Optional.of(preloadInfo));
        Mockito.when(statementContext.getSnapshot(f.table)).thenReturn(Optional.of(lightweight));
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        Mockito.doCallRealMethod().when(connectContext).setThreadLocalInfo();
        Mockito.when(connectContext.getStatementContext()).thenReturn(statementContext);

        ConnectContext previousContext = ConnectContext.get();
        connectContext.setThreadLocalInfo();
        try {
            // These are the two query-time async-MV consumers: candidate validation copies the full map, and
            // union compensation later looks individual partitions up by name.
            Map<String, PartitionItem> validationView =
                    f.table.getAndCopyPartitionItems(Optional.of(lightweight));
            Map<String, PartitionItem> compensationView =
                    f.table.getNameToPartitionItems(Optional.of(lightweight));

            Assertions.assertEquals(preloadedView, validationView);
            Assertions.assertSame(preloadedView, compensationView);
        } finally {
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }

        Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testQueryTimeMvValidationRejectsUnavailablePreLockPartitionView() {
        Fixture f = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());

        ExternalTablePreloadInfo preloadInfo = new ExternalTablePreloadInfo(f.table);
        preloadInfo.markLatestRelation();
        preloadInfo.setMtmvPartitionView(Optional.empty());
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(statementContext.getExternalTablePreloadInfo(1L)).thenReturn(Optional.of(preloadInfo));
        Mockito.when(statementContext.getSnapshot(f.table)).thenReturn(Optional.of(lightweight));
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        Mockito.doCallRealMethod().when(connectContext).setThreadLocalInfo();
        Mockito.when(connectContext.getStatementContext()).thenReturn(statementContext);

        ConnectContext previousContext = ConnectContext.get();
        connectContext.setThreadLocalInfo();
        try {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> f.table.getAndCopyPartitionItems(Optional.of(lightweight)));

            Assertions.assertEquals("Partition view is unavailable for table tbl", error.getDetailMessage());
            Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                    Mockito.any(), Mockito.any(), Mockito.any());
        } finally {
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testFilteredQueryMvMappingUsesFullPreLockViewWithoutWarmingScanView() throws AnalysisException {
        Fixture f = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());
        Map<String, PartitionItem> fullMappingView = Collections.singletonMap(
                "dt=2024-01-01", Mockito.mock(PartitionItem.class));

        ExternalTablePreloadInfo preloadInfo = new ExternalTablePreloadInfo(f.table);
        preloadInfo.markLatestRelation();
        preloadInfo.setMtmvPartitionView(Optional.of(fullMappingView));
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(statementContext.getExternalTablePreloadInfo(1L)).thenReturn(Optional.of(preloadInfo));
        Mockito.when(statementContext.getSnapshot(f.table)).thenReturn(Optional.of(lightweight));
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        Mockito.doCallRealMethod().when(connectContext).setThreadLocalInfo();
        Mockito.when(connectContext.getStatementContext()).thenReturn(statementContext);

        ConnectContext previousContext = ConnectContext.get();
        connectContext.setThreadLocalInfo();
        try {
            Map<String, PartitionItem> mappingView =
                    f.table.getAndCopyPartitionItems(Optional.of(lightweight));

            Assertions.assertEquals(fullMappingView, mappingView);
            Assertions.assertFalse(preloadInfo.hasScanPartitionView(),
                    "the filtered scan must still materialize its predicate-pruned view independently");
            Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                    Mockito.any(), Mockito.any(), Mockito.any());
        } finally {
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testQueryTimeMvValidationPreservesAuthoritativeEmptyFullView() throws AnalysisException {
        Fixture f = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());

        ExternalTablePreloadInfo preloadInfo = new ExternalTablePreloadInfo(f.table);
        preloadInfo.markLatestRelation();
        preloadInfo.setMtmvPartitionView(Optional.of(Collections.emptyMap()));
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(statementContext.getExternalTablePreloadInfo(1L)).thenReturn(Optional.of(preloadInfo));
        Mockito.when(statementContext.getSnapshot(f.table)).thenReturn(Optional.of(lightweight));
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        Mockito.doCallRealMethod().when(connectContext).setThreadLocalInfo();
        Mockito.when(connectContext.getStatementContext()).thenReturn(statementContext);

        ConnectContext previousContext = ConnectContext.get();
        connectContext.setThreadLocalInfo();
        try {
            Map<String, PartitionItem> mappingView =
                    f.table.getAndCopyPartitionItems(Optional.of(lightweight));

            Assertions.assertTrue(mappingView.isEmpty(),
                    "an authoritative empty view must not be mistaken for an unavailable one");
            Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                    Mockito.any(), Mockito.any(), Mockito.any());
        } finally {
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testMtmvCreationMaterializesPartitionViewWithoutAnExistingCandidate() throws AnalysisException {
        Fixture fixture = Fixture.connectorPartitionPruning(Type.DATEV2, Collections.singletonList(
                cpiWithPartitionValueMap("dt=2024-01-01", TS_2024_01_01)));
        Mockito.when(((PluginDrivenExternalCatalog) fixture.table.getCatalog()).getConnector().getCapabilities())
                .thenReturn(Collections.singleton(ConnectorCapability.SUPPORTS_METADATA_PRELOAD));
        MvccSnapshot lightweight = fixture.table.loadSnapshot(Optional.empty(), Optional.empty());
        MTMVPartitionInfo partitionInfo = Mockito.mock(MTMVPartitionInfo.class);
        Mockito.when(partitionInfo.getPctTables()).thenReturn(Collections.singleton(fixture.table));
        withContextSnapshot(fixture.table, lightweight, () -> {
            StatementContext statement = ConnectContext.get().getStatementContext();
            statement.registerExternalTableForPreload(fixture.table, Optional.empty(), Optional.empty());
            Assertions.assertTrue(statement.getExternalTablePreloadInfo(fixture.table.getId()).isPresent());
            Assertions.assertTrue(statement.getCandidateMTMVs().isEmpty());

            Deencapsulation.invoke(CreateMTMVInfo.class, "preloadCreationPartitionViews",
                    ConnectContext.get(), partitionInfo);
            MvccSnapshot materialized = statement.getSnapshot(fixture.table).get();
            Assertions.assertTrue(((PluginDrivenMvccSnapshot) materialized).isPartitionViewMaterialized());
            Assertions.assertSame(((PluginDrivenMvccSnapshot) lightweight).getConnectorSnapshot(),
                    ((PluginDrivenMvccSnapshot) materialized).getConnectorSnapshot());

            try {
                Assertions.assertEquals(Collections.singleton("dt=2024-01-01"),
                        fixture.table.getAndCopyPartitionItems(Optional.of(materialized)).keySet());
            } catch (AnalysisException exception) {
                throw new AssertionError(exception);
            }
            Mockito.verify(fixture.metadata, Mockito.times(1)).listPartitions(
                    Mockito.eq(fixture.session), Mockito.eq(fixture.pinnedHandle), Mockito.eq(Optional.empty()));
        });
    }

    @Test
    public void testConnectorPartitionPruningMaterializesFullViewForExplicitConsumer() {
        Fixture f = Fixture.connectorPartitionPruning();
        f.table.loadSnapshot(Optional.empty(), Optional.empty());

        Map<String, PartitionItem> partitions = f.table.getNameToPartitionItems(Optional.empty());

        Assertions.assertEquals(2, partitions.size());
        Mockito.verify(f.metadata).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.eq(Optional.empty()));
    }

    @Test
    public void testConnectorPartitionPruningMaterializesMtmvSnapshotBeforeLock() {
        Fixture f = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());

        PluginDrivenMvccSnapshot materialized = (PluginDrivenMvccSnapshot)
                f.table.materializePartitionViewForMtmv(lightweight);

        Assertions.assertEquals(2, materialized.getNameToPartitionItem().size());
        Assertions.assertEquals(materialized.getNameToPartitionItem(),
                f.table.getNameToPartitionItems(Optional.of(materialized)));
        Assertions.assertSame(materialized.getNameToPartitionItem(),
                f.table.getNameToPartitionItemsForScan(Optional.of(materialized)).get(),
                "a valid materialized scan view must reuse the pin without another listing");
        // The full view must be enumerated from the SNAPSHOT-PINNED handle: the MTMV alignment then sees the
        // generation this statement pinned, not whatever the latest handle happens to list.
        Mockito.verify(f.metadata).applySnapshot(Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
        Mockito.verify(f.metadata).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.eq(Optional.empty()));
    }

    @Test
    public void testMaterializedEmptyMtmvSnapshotIsNotRehydrated() {
        Fixture f = Fixture.connectorPartitionPruning(Type.DATEV2, Collections.emptyList());
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());

        PluginDrivenMvccSnapshot materialized = (PluginDrivenMvccSnapshot)
                f.table.materializePartitionViewForMtmv(lightweight);

        org.junit.jupiter.api.Assertions.assertTrue(materialized.getNameToPartitionItem().isEmpty(),
                "a real zero-partition table must keep its authoritative empty view");
        org.junit.jupiter.api.Assertions.assertTrue(materialized.isPartitionViewMaterialized());
        org.junit.jupiter.api.Assertions.assertTrue(
                f.table.getNameToPartitionItems(Optional.of(materialized)).isEmpty(),
                "the materialized-empty pin must not be mistaken for the lightweight deferred pin");
        Optional<Map<String, PartitionItem>> scanView =
                f.table.getNameToPartitionItemsForScan(Optional.of(materialized));
        Assertions.assertTrue(scanView.isPresent(), "a real empty view is available, not invalid");
        Assertions.assertSame(materialized.getNameToPartitionItem(), scanView.get());
        Assertions.assertFalse(f.table.applyPartitionFilterForScan(Optional.of(materialized),
                new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-01")).isPresent());
        Mockito.verify(f.metadata, Mockito.never()).applyFilter(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata).applySnapshot(Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
        Mockito.verify(f.metadata, Mockito.times(1)).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.eq(Optional.empty()));
    }

    @Test
    public void testMtmvWarmupDegradesOnUnrepresentableTypedPartition() {
        // A scheduled SELF_MANAGE MTMV refresh warms the partitioned Hive base before it takes its base-table
        // locks. An HMS/API-created DATE partition `dt=not-a-date` cannot be represented in the DATE column, so
        // the LIST path's per-partition contract must hold here: skip that partition, leave the item map short
        // of the listed names, and let isPartitionInvalid() degrade the base table to UNPARTITIONED so the
        // whole-MV refresh continues as a scan-all. Failing loud (the eager MTMV-alignment build) would abort
        // the task instead.
        Fixture f = Fixture.connectorPartitionPruning(Type.DATEV2, Arrays.asList(
                cpiWithPartitionValueMap("dt=2024-01-01", TS_2024_01_01),
                cpiWithPartitionValueMap("dt=not-a-date", TS_2024_02_02)));
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());

        PluginDrivenMvccSnapshot materialized = (PluginDrivenMvccSnapshot)
                f.table.materializePartitionViewForMtmv(lightweight);

        Assertions.assertTrue(materialized.isPartitionViewMaterialized());
        Assertions.assertEquals(1, materialized.getNameToPartitionItem().size(),
                "the unrepresentable partition is skipped, not thrown");
        Assertions.assertTrue(materialized.isPartitionInvalid(),
                "the short item map must mark the pin invalid so the base degrades to UNPARTITIONED");
        Assertions.assertEquals(PartitionType.UNPARTITIONED,
                f.table.getPartitionType(Optional.of(materialized)));
        Assertions.assertTrue(f.table.getPartitionColumns(Optional.of(materialized)).isEmpty());
        Assertions.assertSame(lightweight.getConnectorSnapshot(), materialized.getConnectorSnapshot());
        Assertions.assertFalse(f.table.getNameToPartitionItemsForScan(Optional.of(materialized)).isPresent(),
                "an invalid materialized pin must not expose its partial item map to scan finalization");
        Assertions.assertTrue(f.table.initSelectedPartitions(Optional.of(materialized)).isNotPruned());
        Assertions.assertThrows(IllegalStateException.class,
                () -> f.table.getNameToPartitionItems(Optional.of(materialized)));
        Assertions.assertThrows(AnalysisException.class,
                () -> f.table.getAndCopyPartitionItems(Optional.of(materialized)));
        Assertions.assertFalse(f.table.applyPartitionFilterForScan(Optional.of(materialized),
                new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-01")).isPresent());
        Mockito.verify(f.metadata, Mockito.never()).applyFilter(Mockito.any(), Mockito.any(), Mockito.any());
        // Enumerated from the SNAPSHOT-PINNED handle, exactly as the data scan reads it.
        Mockito.verify(f.metadata).applySnapshot(Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
        Mockito.verify(f.metadata).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.eq(Optional.empty()));
    }

    @Test
    public void testConnectorPartitionPruningPinsSnapshotBeforeFilteredMaterialization() {
        Fixture f = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());
        Mockito.when(f.metadata.applyFilter(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(Optional.empty());

        Optional<PluginDrivenExternalTable.ConnectorFilteredPartitionView> view =
                f.table.applyPartitionFilterForScan(Optional.of(pin),
                        new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-01"));

        // A declined filter falls back to the unfiltered view, and the predicate must have been applied to the
        // SNAPSHOT-PINNED handle: pruning against the freshly resolved base handle could describe a generation
        // the data scan will never read (e.g. list nothing after a partition was dropped).
        Assertions.assertFalse(view.isPresent(), "a declined filter falls back to the unfiltered view");
        Mockito.verify(f.metadata).applySnapshot(Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
        Mockito.verify(f.metadata).applyFilter(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never()).applyFilter(
                Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
    }

    @Test
    public void testMaterializedMtmvPinDeclinesLiveConnectorFilter() {
        Fixture fixture = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot deferred = (PluginDrivenMvccSnapshot)
                fixture.table.loadSnapshot(Optional.empty(), Optional.empty());
        PluginDrivenMvccSnapshot materialized = (PluginDrivenMvccSnapshot)
                fixture.table.materializePartitionViewForMtmv(deferred);
        ConnectorLiteral predicate = new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-01");

        Assertions.assertFalse(fixture.table.applyPartitionFilterForScan(Optional.of(materialized), predicate)
                .isPresent());
        Assertions.assertSame(materialized.getNameToPartitionItem(),
                fixture.table.getNameToPartitionItemsForScan(Optional.of(materialized)).orElseThrow());
        Mockito.verify(fixture.metadata, Mockito.never()).applyFilter(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(fixture.metadata, Mockito.times(1)).listPartitions(
                fixture.session, fixture.pinnedHandle, Optional.empty());
    }

    @Test
    public void testDeferredPruningPinStillAllowsConnectorFilter() {
        Fixture fixture = Fixture.connectorPartitionPruning();
        PluginDrivenMvccSnapshot deferred = (PluginDrivenMvccSnapshot)
                fixture.table.loadSnapshot(Optional.empty(), Optional.empty());
        ConnectorLiteral predicate = new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-01");
        FilterApplicationResult<ConnectorTableHandle> result =
                new FilterApplicationResult<>(fixture.pinnedHandle, predicate, false);
        Mockito.when(fixture.metadata.applyFilter(
                Mockito.eq(fixture.session), Mockito.eq(fixture.pinnedHandle), Mockito.any()))
                .thenReturn(Optional.of(result));

        PluginDrivenExternalTable.ConnectorFilteredPartitionView view =
                fixture.table.applyPartitionFilterForScan(Optional.of(deferred), predicate).orElseThrow();

        Assertions.assertSame(result, view.getFilterResult());
        Assertions.assertEquals(2, view.getItems().size());
        Mockito.verify(fixture.metadata).applyFilter(
                Mockito.eq(fixture.session), Mockito.eq(fixture.pinnedHandle), Mockito.any());
        Mockito.verify(fixture.metadata).listPartitions(
                fixture.session, fixture.pinnedHandle, Optional.of(predicate));
    }

    @Test
    public void testScanPartitionViewDegradesWhenATypedValueIsUnrepresentable() {
        // A value that cannot be represented in its partition column type must NOT abort the query: the scan
        // view becomes UNAVAILABLE so the caller reads every partition (pruning is only an optimization).
        Fixture f = Fixture.connectorPartitionPruning(Type.DATEV2, Arrays.asList(
                cpiWithPartitionValueMap("dt=2024-01-01", TS_2024_01_01),
                cpiWithPartitionValueMap("dt=not-a-date", TS_2024_02_02)));

        Optional<Map<String, PartitionItem>> view = f.table.getNameToPartitionItemsForScan(Optional.empty());

        Assertions.assertFalse(view.isPresent(), "an unrepresentable entry disables pruning instead of failing");
    }

    @Test
    public void testScanPartitionViewKeepsExplicitlyNonNullSentinelValue() {
        // A connector-supplied sentinel string marked NOT NULL is a real value, so the view stays available.
        // (The same string flagged NULL would instead become a typed NullLiteral.)
        Fixture f = Fixture.connectorPartitionPruning(Type.STRING, Collections.singletonList(
                cpiNull("dt=__HIVE_DEFAULT_PARTITION__", TS_2024_01_01, false)));

        Optional<Map<String, PartitionItem>> view = f.table.getNameToPartitionItemsForScan(Optional.empty());

        Assertions.assertTrue(view.isPresent(), "an explicitly non-NULL sentinel is a representable value");
        Assertions.assertEquals(1, view.get().size());
    }

    // Another engine re-created the table with the partition keys (q, p) instead of (p, q). The connector has already
    // reloaded its table and lists the partitions with the new keys; FE's schema cache is reloaded later.

    @Test
    public void testScanPartitionViewBindsReorderedKeysByName() {
        // MUTATION: binding the values by position -> p=20 and q=10, so WHERE p = 10 prunes the partition -> red.
        String nullPartition = "q=" + ConnectorPartitionValues.NULL_PARTITION_NAME + "/p=30";
        Fixture f = Fixture.connectorPartitionPruning(Type.INT, Arrays.asList(
                cpiKeyed("q=20/p=10", Arrays.asList(false, false), Collections.emptyList()),
                cpiKeyed(nullPartition, Arrays.asList(true, false), Collections.emptyList())));
        cachePartitionColumns(f, new Column("p", Type.INT), new Column("q", Type.INT));
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty());
        ConnectorLiteral predicate = new ConnectorLiteral(ConnectorType.of("INT"), 10);
        Mockito.when(f.metadata.applyFilter(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(Optional.of(new FilterApplicationResult<>(f.pinnedHandle, predicate, false)));

        for (Map<String, PartitionItem> view : Arrays.asList(
                f.table.getNameToPartitionItemsForScan(Optional.of(pin)).orElseThrow(),
                f.table.applyPartitionFilterForScan(Optional.of(pin), predicate).orElseThrow().getItems())) {
            Assertions.assertEquals(Arrays.asList("10", "20"), keyValues(view, "q=20/p=10"));
            Assertions.assertEquals(Arrays.asList("30", null), keyValues(view, nullPartition));
        }
    }

    @Test
    public void testEagerPartitionViewFollowsTheOrderOfTheColumns() {
        // Both listings hold the same values and the columns the same types. MUTATION: ordering the values after the
        // view cache was asked -> the view built for the old columns is served to the new ones -> red.
        Fixture f = Fixture.with(Collections.singletonList(
                cpiKeyed("q=20/p=10", Collections.emptyList(), Collections.emptyList())), Type.INT);
        cachePartitionColumns(f, new Column("p", Type.INT), new Column("q", Type.INT));
        Assertions.assertEquals(Arrays.asList("10", "20"),
                keyValues(f.table.getNameToPartitionItems(Optional.empty()), "q=20/p=10"));

        cachePartitionColumns(f, new Column("q", Type.INT), new Column("p", Type.INT));
        Assertions.assertEquals(Arrays.asList("20", "10"),
                keyValues(f.table.getNameToPartitionItems(Optional.empty()), "q=20/p=10"));
    }

    @Test
    public void testReorderedValuesKeepTheirOwnTypes() {
        // MUTATION: leaving the types in the listed order -> "x" is parsed as an INT and the partition is lost -> red.
        Fixture f = Fixture.with(Collections.singletonList(cpiKeyed("q=x/p=10", Collections.emptyList(),
                Arrays.asList(ConnectorType.of("STRING"), ConnectorType.of("INT")))), Type.INT);
        cachePartitionColumns(f, new Column("p", Type.INT), new Column("q", Type.STRING));

        Assertions.assertEquals(Arrays.asList("10", "x"),
                keyValues(f.table.getNameToPartitionItems(Optional.empty()), "q=x/p=10"));
    }

    @Test
    public void testListedOrderIsKeptWhenTheValueMapHasAnotherOrder() {
        // The keys of a map that does not list the values in their order tell no positions, and the values are in the
        // order of the columns already. MUTATION: trusting the order of the map -> p=20, q=10 -> red.
        Map<String, String> otherOrder = new LinkedHashMap<>();
        otherOrder.put("q", "20");
        otherOrder.put("p", "10");
        Fixture f = Fixture.with(Collections.singletonList(new ConnectorPartitionInfo("p=10/q=20", otherOrder,
                Collections.emptyMap(), Arrays.asList("10", "20"), Collections.emptyList())), Type.INT);
        cachePartitionColumns(f, new Column("p", Type.INT), new Column("q", Type.INT));

        Assertions.assertEquals(Arrays.asList("10", "20"),
                keyValues(f.table.getNameToPartitionItems(Optional.empty()), "p=10/q=20"));
    }

    @Test
    public void testConnectorPartitionPruningUsesOnDemandMtmvFreshness() throws AnalysisException {
        Fixture f = Fixture.connectorPartitionPruning();
        flagPinLastModified(f);
        Mockito.when(f.metadata.getPartitionFreshnessMillis(Mockito.any(), Mockito.any(),
                Mockito.eq("dt=2024-01-01"))).thenReturn(OptionalLong.of(TS_2024_01_01));

        MTMVTimestampSnapshot snapshot = (MTMVTimestampSnapshot) f.table.getPartitionSnapshot(
                "dt=2024-01-01", null, Optional.empty());

        Assertions.assertEquals(TS_2024_01_01, snapshot.getSnapshotVersion());
    }

    @Test
    public void testInitialLatestPartitionAccountingUsesPinnedHandle() {
        Fixture f = Fixture.partitioned();
        Mockito.when(f.metadata.listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any()))
                .thenReturn(Collections.singletonList(
                        cpi("dt=2024-02-02", TS_2024_02_02)));

        PluginDrivenMvccSnapshot projection = (PluginDrivenMvccSnapshot)
                f.table.loadSnapshot(Optional.empty(), Optional.empty());

        Assertions.assertEquals(2, projection.getNameToPartitionItem().size(),
                "partition accounting must describe the snapshot captured at query begin");
        Mockito.verify(f.metadata).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any());
    }

    @Test
    public void testLatestFenceDefersPartitionMaterializationUntilPinnedHydration() {
        Fixture f = Fixture.partitioned();
        Mockito.when(f.metadata.applySnapshot(
                Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any()))
                .thenReturn(f.pinnedHandle);
        Mockito.when(f.metadata.listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(Arrays.asList(
                        cpi("dt=2024-01-01", TS_2024_01_01),
                        cpi("dt=2024-02-02", TS_2024_02_02)));

        PluginDrivenMvccSnapshot fence =
                (PluginDrivenMvccSnapshot) f.table.loadLatestSnapshotFence();
        Assertions.assertTrue(fence.getNameToPartitionItem().isEmpty());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                Mockito.any(), Mockito.any(), Mockito.any());

        PluginDrivenMvccSnapshot projection = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.empty(), Optional.of(fence));
        Assertions.assertEquals(PINNED_SNAPSHOT_ID,
                projection.getConnectorSnapshot().getSnapshotId());
        Assertions.assertEquals(2, projection.getNameToPartitionItem().size());
        Mockito.verify(f.metadata).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any());
    }

    @Test
    public void testLoadSnapshotNoHandleLatestDegradesToEmptyPin() {
        // No connector handle (e.g. table dropped) on the LATEST path: materializeLatest must DEGRADE
        // to a valid empty pin (snapshot id -1, empty partition maps) so downstream callers fall back
        // to UNPARTITIONED instead of NPE-ing on a null handle.
        Fixture f = Fixture.noHandle();
        PluginDrivenMvccSnapshot pin =
                (PluginDrivenMvccSnapshot) f.table.loadSnapshot(Optional.empty(), Optional.empty());
        // MUTATION: NPE-ing instead of degrading (dropping the !handleOpt.isPresent() guard) makes this
        // red; a wrong sentinel id makes the -1 assertion red.
        Assertions.assertEquals(-1L, pin.getConnectorSnapshot().getSnapshotId(),
                "the no-handle latest pin must carry the -1 snapshot sentinel");
        Assertions.assertTrue(pin.getNameToPartitionItem().isEmpty(),
                "the no-handle latest pin must have an empty partition-item map");
        Assertions.assertTrue(pin.getNameToLastModifiedMillis().isEmpty(),
                "the no-handle latest pin must have an empty last-modified map");
    }

    @Test
    public void testMaterializeLatestNullConnectorDegradesToEmptyPin() {
        // A concurrently-DROPPED catalog: onClose() nulled the (transient) connector but left objectCreated
        // true, so makeSureInitialized() does not re-create it and getConnector() returns null. A stale
        // metadata-table access (mv_infos()/jobs() scan -> isMTMVSync -> materializeLatest) must DEGRADE to a
        // valid empty pin instead of NPE-ing and aborting the whole metadata query (CI 973411 test_mysql_mtmv
        // collateral). MUTATION: dropping the null-connector guard in materializeLatest -> NPE -> red.
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        PluginDrivenExternalCatalog droppedCatalog = new TestablePluginCatalog((Connector) null, session);
        ExternalDatabase<PluginDrivenExternalTable> db = mockDb("REMOTE_DB");
        PluginDrivenMvccExternalTable table =
                new PluginDrivenMvccExternalTable(1L, "tbl", "REMOTE_TBL", droppedCatalog, db) {
                    @Override
                    protected synchronized void makeSureInitialized() {
                        // no-op: skip Env-backed catalog/db init (mirror the Fixture table)
                    }
                };

        PluginDrivenMvccSnapshot pin =
                (PluginDrivenMvccSnapshot) table.loadSnapshot(Optional.empty(), Optional.empty());

        Assertions.assertEquals(-1L, pin.getConnectorSnapshot().getSnapshotId(),
                "the null-connector (dropped-catalog) latest pin must carry the -1 snapshot sentinel");
        Assertions.assertTrue(pin.getNameToPartitionItem().isEmpty(),
                "the null-connector latest pin must have an empty partition-item map");
        Assertions.assertTrue(pin.getNameToLastModifiedMillis().isEmpty(),
                "the null-connector latest pin must have an empty last-modified map");
    }

    @Test
    public void testLoadSnapshotNoHandleTimeTravelThrows() {
        // No connector handle on a TIME-TRAVEL request: unlike the latest path it must FAIL LOUD (a
        // time-travel read against a missing table cannot degrade to "latest empty").
        Fixture f = Fixture.noHandle();
        RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> f.table.loadSnapshot(Optional.of(TableSnapshot.versionOf("7")), Optional.empty()));
        // MUTATION: dropping the time-travel no-handle guard (lines ~206-208) makes this red.
        Assertions.assertEquals("can not find table for time travel: REMOTE_DB.REMOTE_TBL",
                e.getMessage());
    }

    // ==================== loadSnapshot: B5b time-travel spec dispatch ====================

    @Test
    public void testForTimeAsOfDigitalMillisDispatchesTimestampDigital() {
        Fixture f = Fixture.timeTravel();
        f.table.loadSnapshot(Optional.of(TableSnapshot.timeOf("1700000000000")), Optional.empty());
        ConnectorTimeTravelSpec spec = f.captureSpec();
        // MUTATION: dispatching VERSION instead of TIME, or digital=false, makes this red — the
        // connector would parse epoch-millis as a datetime string.
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.TIMESTAMP, spec.getKind());
        Assertions.assertTrue(spec.isDigital(), "an all-digits FOR TIME value is epoch millis");
        Assertions.assertEquals("1700000000000", spec.getStringValue());
    }

    @Test
    public void testForTimeAsOfDatetimeStringDispatchesTimestampNonDigital() {
        Fixture f = Fixture.timeTravel();
        f.table.loadSnapshot(Optional.of(TableSnapshot.timeOf("2024-01-01 00:00:00")), Optional.empty());
        ConnectorTimeTravelSpec spec = f.captureSpec();
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.TIMESTAMP, spec.getKind());
        // MUTATION: marking a datetime string digital makes this red — the connector would treat it
        // as epoch millis instead of parsing it with the session time zone.
        Assertions.assertFalse(spec.isDigital(), "a datetime string is NOT epoch millis");
        Assertions.assertEquals("2024-01-01 00:00:00", spec.getStringValue());
    }

    @Test
    public void testForVersionAsOfDigitalDispatchesSnapshotId() {
        Fixture f = Fixture.timeTravel();
        f.table.loadSnapshot(Optional.of(TableSnapshot.versionOf("123")), Optional.empty());
        ConnectorTimeTravelSpec spec = f.captureSpec();
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.SNAPSHOT_ID, spec.getKind());
        Assertions.assertEquals("123", spec.getStringValue());
    }

    @Test
    public void testForVersionAsOfNonDigitalDispatchesVersionRef() {
        Fixture f = Fixture.timeTravel();
        f.table.loadSnapshot(Optional.of(TableSnapshot.versionOf("my_ref")), Optional.empty());
        ConnectorTimeTravelSpec spec = f.captureSpec();
        // MUTATION: always picking SNAPSHOT_ID (ignoring the isDigitalString branch) makes this red.
        // A non-digital FOR VERSION AS OF is a source-resolved ref (VERSION_REF), NOT @tag (TAG): the
        // connector decides branch-vs-tag (iceberg accepts a branch OR a tag; paimon resolves a tag).
        // MUTATION: dispatching TAG here (the old paimon-only assumption) would re-introduce H-7 (a
        // branch ref rejected) — keep VERSION_REF so the connector owns the semantics.
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.VERSION_REF, spec.getKind(),
                "a non-digital FOR VERSION AS OF is a source-resolved ref (VERSION_REF), not @tag");
        Assertions.assertEquals("my_ref", spec.getStringValue());
    }

    @Test
    public void testScanParamsTagDispatchesTag() {
        Fixture f = Fixture.timeTravel();
        TableScanParams params = new TableScanParams(TableScanParams.TAG,
                Collections.singletonMap(TableScanParams.PARAMS_NAME, "t1"), Collections.emptyList());
        f.table.loadSnapshot(Optional.empty(), Optional.of(params));
        ConnectorTimeTravelSpec spec = f.captureSpec();
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.TAG, spec.getKind());
        Assertions.assertEquals("t1", spec.getStringValue());
    }

    @Test
    public void testScanParamsBranchDispatchesBranchFromListParams() {
        Fixture f = Fixture.timeTravel();
        TableScanParams params = new TableScanParams(TableScanParams.BRANCH,
                Collections.emptyMap(), Collections.singletonList("b1"));
        f.table.loadSnapshot(Optional.empty(), Optional.of(params));
        ConnectorTimeTravelSpec spec = f.captureSpec();
        // MUTATION: ignoring the listParams extraction path makes this red.
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.BRANCH, spec.getKind());
        Assertions.assertEquals("b1", spec.getStringValue());
    }

    @Test
    public void testScanParamsIncrementalDispatchesIncrementalWithParams() {
        Fixture f = Fixture.timeTravel();
        Map<String, String> incr = new HashMap<>();
        incr.put("startSnapshotId", "1");
        incr.put("endSnapshotId", "5");
        TableScanParams params = new TableScanParams(TableScanParams.INCREMENTAL_READ,
                incr, Collections.emptyList());
        f.table.loadSnapshot(Optional.empty(), Optional.of(params));
        ConnectorTimeTravelSpec spec = f.captureSpec();
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.INCREMENTAL, spec.getKind());
        // MUTATION: dropping the params (or passing list/empty) makes this red — the connector needs
        // the raw window arguments to validate and interpret the incremental read.
        Assertions.assertEquals(incr, spec.getIncrementalParams());
    }

    @Test
    public void testIncrementalPinListsLatestPartitionsAndUsesLatestSchema() {
        // RD-2 (B5b-4): @incr is NOT a point-in-time pin. Legacy PaimonExternalTable.getPaimonSnapshotCacheValue
        // falls through (neither tag/branch nor FOR VERSION/TIME AS OF) to getLatestSnapshotCacheValue — the
        // LATEST partition view + LATEST schema — and applies the incremental window at scan time. The bridge
        // must mirror that: POPULATE the partition maps (unlike snapshot/tag/timestamp/branch, which stay
        // EMPTY) and use the LATEST schema (pinnedSchema == null).
        Fixture f = Fixture.timeTravel();
        Map<String, String> incr = new HashMap<>();
        incr.put("startSnapshotId", "1");
        incr.put("endSnapshotId", "5");
        TableScanParams params = new TableScanParams(TableScanParams.INCREMENTAL_READ,
                incr, Collections.emptyList());

        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.empty(), Optional.of(params));

        // The pin carries the connector-resolved snapshot (which holds the incremental-between scan options
        // threaded onto the handle at scan time via applySnapshot).
        Assertions.assertSame(f.resolvedSnapshot, pin.getConnectorSnapshot());

        // MUTATION: routing @incr through the EMPTY-map time-travel path (like snapshot/tag) leaves these
        // empty -> red. @incr must list the LATEST partitions (the two fixture partitions).
        Assertions.assertEquals(2, pin.getNameToPartitionItem().size(),
                "@incr must list the LATEST partitions (parity legacy getLatestSnapshotCacheValue)");
        Assertions.assertEquals(TS_2024_01_01, pin.getNameToLastModifiedMillis().get("dt=2024-01-01"));
        Assertions.assertEquals(TS_2024_02_02, pin.getNameToLastModifiedMillis().get("dt=2024-02-02"));
        Assertions.assertFalse(pin.isPartitionInvalid(),
                "a fully-built latest partition set must not be flagged invalid");
        Mockito.verify(f.metadata).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());

        // @incr uses the LATEST schema, NOT an at-snapshot schema: pinnedSchema must be null so
        // getSchemaCacheValue() falls back to latest. MUTATION: resolving a schema-at-snapshot for @incr
        // (the snapshot/tag/branch path) sets a non-null pinnedSchema and invokes applySnapshot/getTableSchema
        // -> these go red.
        Assertions.assertNull(pin.getPinnedSchema(),
                "@incr reads the LATEST schema; pinnedSchema must be null");
        Mockito.verify(f.metadata, Mockito.never()).getTableSchema(Mockito.any(), Mockito.any(),
                Mockito.any(ConnectorMvccSnapshot.class));
        Mockito.verify(f.metadata, Mockito.never()).applySnapshot(Mockito.any(), Mockito.any(),
                Mockito.any());
    }

    @Test
    public void testExtractBranchOrTagNameErrors() {
        Fixture f = Fixture.timeTravel();
        // Non-empty mapParams missing the 'name' key.
        TableScanParams missingName = new TableScanParams(TableScanParams.TAG,
                Collections.singletonMap("other", "x"), Collections.emptyList());
        IllegalArgumentException e1 = Assertions.assertThrows(IllegalArgumentException.class,
                () -> f.table.loadSnapshot(Optional.empty(), Optional.of(missingName)));
        Assertions.assertEquals("must contain key 'name' in params", e1.getMessage());

        // Empty mapParams AND empty listParams.
        TableScanParams empty = new TableScanParams(TableScanParams.TAG,
                Collections.emptyMap(), Collections.emptyList());
        IllegalArgumentException e2 = Assertions.assertThrows(IllegalArgumentException.class,
                () -> f.table.loadSnapshot(Optional.empty(), Optional.of(empty)));
        Assertions.assertEquals("must contain a branch/tag name in params", e2.getMessage());
    }

    @Test
    public void testMutualExclusionBothPresentThrows() {
        Fixture f = Fixture.timeTravel();
        RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> f.table.loadSnapshot(Optional.of(TableSnapshot.versionOf("1")),
                        Optional.of(new TableScanParams(TableScanParams.TAG,
                                Collections.singletonMap(TableScanParams.PARAMS_NAME, "t1"),
                                Collections.emptyList()))));
        // MUTATION: silently choosing one over the other makes this red.
        Assertions.assertEquals("Can not specify scan params and table snapshot at same time.",
                e.getMessage());
    }

    @Test
    public void testBranchWithSnapshotIsQualifiedOnlyForAConnectorThatDeclaresIt() {
        TableScanParams dev = new TableScanParams(TableScanParams.BRANCH,
                Collections.emptyMap(), Collections.singletonList("dev"));
        // Without SUPPORTS_BRANCH_TIME_TRAVEL the connector would read its main chain: rejected as before.
        Fixture plain = Fixture.timeTravel();
        RuntimeException rejected = Assertions.assertThrows(RuntimeException.class,
                () -> plain.table.loadSnapshot(Optional.of(TableSnapshot.versionOf("2")), Optional.of(dev)));
        Assertions.assertEquals("Can not specify scan params and table snapshot at same time.",
                rejected.getMessage());
        Mockito.verify(plain.metadata, Mockito.never()).resolveTimeTravel(Mockito.any(), Mockito.any(),
                Mockito.any());

        Fixture f = Fixture.timeTravel();
        Mockito.when(((PluginDrivenExternalCatalog) f.table.getCatalog()).getConnector().getCapabilities())
                .thenReturn(Collections.singleton(ConnectorCapability.SUPPORTS_BRANCH_TIME_TRAVEL));
        f.table.loadSnapshot(Optional.of(TableSnapshot.versionOf("2")), Optional.of(dev));
        // MUTATION: dropping the branch (the bare snapshot spec) reads version 2 of the main chain -> red.
        Assertions.assertEquals(ConnectorTimeTravelSpec.snapshotId("2").withinBranch("dev"), f.captureSpec());

        Fixture timed = Fixture.timeTravel();
        Mockito.when(((PluginDrivenExternalCatalog) timed.table.getCatalog()).getConnector().getCapabilities())
                .thenReturn(Collections.singleton(ConnectorCapability.SUPPORTS_BRANCH_TIME_TRAVEL));
        timed.table.loadSnapshot(Optional.of(TableSnapshot.timeOf("2026-09-19 13:06:10")),
                Optional.of(new TableScanParams(TableScanParams.BRANCH,
                        Collections.singletonMap(TableScanParams.PARAMS_NAME, "dev"), Collections.emptyList())));
        Assertions.assertEquals(ConnectorTimeTravelSpec.timestamp("2026-09-19 13:06:10", false).withinBranch("dev"),
                timed.captureSpec());
    }

    @Test
    public void testOnlyABranchCombinesWithASnapshotEvenForAConnectorThatDeclaresIt() {
        Fixture f = Fixture.timeTravel();
        Mockito.when(((PluginDrivenExternalCatalog) f.table.getCatalog()).getConnector().getCapabilities())
                .thenReturn(Collections.singleton(ConnectorCapability.SUPPORTS_BRANCH_TIME_TRAVEL));
        RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> f.table.loadSnapshot(Optional.of(TableSnapshot.versionOf("1")),
                        Optional.of(new TableScanParams(TableScanParams.TAG,
                                Collections.singletonMap(TableScanParams.PARAMS_NAME, "t1"),
                                Collections.emptyList()))));
        Assertions.assertEquals("Can not specify scan params and table snapshot at same time.", e.getMessage());
        Mockito.verify(f.metadata, Mockito.never()).resolveTimeTravel(Mockito.any(), Mockito.any(), Mockito.any());
    }

    // ==================== loadSnapshot: not-found translation ====================

    @Test
    public void testNotFoundTranslationSnapshotId() {
        assertNotFound(TableSnapshot.versionOf("999"), Optional.empty(),
                "can't find snapshot by id: 999");
    }

    @Test
    public void testNotFoundTranslationVersionRef() {
        // Non-numeric FOR VERSION AS OF (VERSION_REF) renders "can't find snapshot by tag" — the
        // source-agnostic wording must not claim a branch lookup a tag-only source (paimon) never did, and
        // "no such tag" is never false. Byte-identical to legacy paimon (paimon_time_travel.groovy pins it).
        // MUTATION: a default/other-kind message, or "tag or branch" (which breaks paimon parity), makes
        // this red.
        assertNotFound(TableSnapshot.versionOf("no_such_ref"), Optional.empty(),
                "can't find snapshot by tag: no_such_ref");
    }

    @Test
    public void testNotFoundTranslationScanParamTag() {
        // @tag('x') (explicit scan param, Kind.TAG) -> "can't find snapshot by tag" — covers the scan-param
        // tag path (the FOR VERSION path above is Kind.VERSION_REF; both share the TAG wording by design).
        TableScanParams params = new TableScanParams(TableScanParams.TAG,
                Collections.singletonMap(TableScanParams.PARAMS_NAME, "no_such_tag"), Collections.emptyList());
        assertNotFound(null, Optional.of(params), "can't find snapshot by tag: no_such_tag");
    }

    @Test
    public void testNotFoundTranslationBranch() {
        TableScanParams params = new TableScanParams(TableScanParams.BRANCH,
                Collections.emptyMap(), Collections.singletonList("no_such_branch"));
        assertNotFound(null, Optional.of(params), "can't find branch: no_such_branch");
    }

    @Test
    public void testNotFoundTranslationTimestamp() {
        // The TIMESTAMP branch of notFoundMessage carries a DOCUMENTED intentional divergence from
        // legacy's detailed "...the earliest snapshot's timestamp is [...]" text (the connector owns
        // the parsed millis + earliest snapshot, which fe-core cannot see). Pin its exact text.
        // MUTATION: relabeling the TIMESTAMP case to another kind's text (or the default) makes this red.
        assertNotFound(TableSnapshot.timeOf("2024-01-01 00:00:00"), Optional.empty(),
                "can't find snapshot earlier than or equal to time: 2024-01-01 00:00:00");
    }

    @Test
    public void testNotFoundTranslationNamesTheBranchASnapshotWasResolvedIn() {
        // A spec qualified with an @branch was resolved on the branch's own chain, whose versions and times are
        // not the main chain's, so the message names the branch.
        // MUTATION: leaving the branch out of the message makes this red.
        TableScanParams dev = new TableScanParams(TableScanParams.BRANCH,
                Collections.emptyMap(), Collections.singletonList("dev"));
        assertNotFoundInBranch(TableSnapshot.versionOf("9"), dev, "can't find snapshot by id: 9 in branch dev");
        assertNotFoundInBranch(TableSnapshot.versionOf("no_such_ref"), dev,
                "can't find snapshot by tag: no_such_ref in branch dev");
        assertNotFoundInBranch(TableSnapshot.timeOf("2024-01-01 00:00:00"), dev,
                "can't find snapshot earlier than or equal to time: 2024-01-01 00:00:00 in branch dev");
    }

    private void assertNotFoundInBranch(TableSnapshot ts, TableScanParams branch, String expectedMsg) {
        Fixture f = Fixture.timeTravel();
        Mockito.when(((PluginDrivenExternalCatalog) f.table.getCatalog()).getConnector().getCapabilities())
                .thenReturn(Collections.singleton(ConnectorCapability.SUPPORTS_BRANCH_TIME_TRAVEL));
        Mockito.when(f.metadata.resolveTimeTravel(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.empty());
        RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> f.table.loadSnapshot(Optional.of(ts), Optional.of(branch)));
        Assertions.assertEquals(expectedMsg, e.getMessage());
    }

    private void assertNotFound(TableSnapshot ts, Optional<TableScanParams> sp, String expectedMsg) {
        Fixture f = Fixture.timeTravel();
        // Connector resolves the spec to "not found".
        Mockito.when(f.metadata.resolveTimeTravel(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(Optional.empty());
        Optional<TableSnapshot> tsOpt = ts == null ? Optional.empty() : Optional.of(ts);
        RuntimeException e = Assertions.assertThrows(RuntimeException.class,
                () -> f.table.loadSnapshot(tsOpt, sp));
        // MUTATION: a generic / wrong-kind message makes this red — the user error must name the
        // exact missing target.
        Assertions.assertEquals(expectedMsg, e.getMessage());
    }

    // ==================== loadSnapshot: successful time-travel pin ====================

    @Test
    public void testSuccessfulTimeTravelPinsSnapshotAndAtSnapshotSchemaNoPartitions() {
        Fixture f = Fixture.timeTravelConnectorPartitionPruning();
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.of(TableSnapshot.versionOf("7")), Optional.empty());

        // The returned pin carries the connector-resolved snapshot.
        Assertions.assertSame(f.resolvedSnapshot, pin.getConnectorSnapshot());
        Assertions.assertEquals(Fixture.TT_SCHEMA_ID, pin.getSchemaId());
        // The fixture's connector does not claim listsPartitionsAtSnapshot, so the maps stay empty:
        // listing at LATEST would be the wrong universe for a pinned read, and an empty one means
        // scan-all. MUTATION: listing partitions for a snapshot-blind connector makes these maps
        // non-empty (red) and the verify(never) below catches the listPartitions call.
        Assertions.assertTrue(pin.getNameToPartitionItem().isEmpty(),
                "a connector that cannot list AT the pin must not have its partitions listed");
        Assertions.assertTrue(pin.getNameToLastModifiedMillis().isEmpty(),
                "a connector that cannot list AT the pin must not have its partitions listed");
        Assertions.assertTrue(pin.isPartitionViewUnavailable(),
                "a snapshot-blind historical pin must be distinguished from a deferred latest view");
        Assertions.assertEquals(PartitionType.UNPARTITIONED, f.table.getPartitionType(Optional.of(pin)));
        Assertions.assertTrue(f.table.initSelectedPartitions(Optional.of(pin)).isNotPruned());
        Assertions.assertThrows(AnalysisException.class,
                () -> f.table.getAndCopyPartitionItems(Optional.of(pin)));
        Assertions.assertFalse(f.table.getNameToPartitionItemsForScan(Optional.of(pin)).isPresent(),
                "an unavailable historical partition view must force scan-all without re-listing latest");
        Assertions.assertTrue(f.table.getNameToPartitionItems(Optional.of(pin)).isEmpty(),
                "an unavailable historical partition view must not be re-enumerated by map consumers");
        Assertions.assertSame(pin, f.table.materializePartitionViewForMtmv(pin),
                "MTMV materialization must preserve an unavailable historical view");
        Mockito.verify(f.metadata, Mockito.never())
                .listPartitions(Mockito.any(), Mockito.any(), Mockito.any());

        // The pinned schema must be the AT-SNAPSHOT schema, NOT the latest fixture schema: it
        // carries "v1", which the latest schema does not have, and its "dt" is STRING where the
        // latest one is DATEV2. MUTATION: pinning the latest schema instead of the at-snapshot one
        // makes this red.
        PluginDrivenSchemaCacheValue pinned = (PluginDrivenSchemaCacheValue) pin.getPinnedSchema();
        Assertions.assertNotNull(pinned);
        Assertions.assertEquals(Arrays.asList("v1", "dt"),
                pinned.getSchema().stream().map(Column::getName).collect(Collectors.toList()),
                "the pinned schema must reflect getTableSchema(..., snapshot), not the latest schema");
        Assertions.assertEquals(Collections.singletonList("dt"),
                pinned.getPartitionColumns().stream().map(Column::getName)
                        .collect(Collectors.toList()));
    }

    @Test
    public void testSnapshotBlindHistoricalFilterDeclinesBeforeEmptyLatestListing() {
        assertSnapshotBlindHistoricalFilterDeclined(Collections.emptyList());
    }

    @Test
    public void testSnapshotBlindHistoricalFilterDeclinesBeforeNonEmptyLatestListing() {
        assertSnapshotBlindHistoricalFilterDeclined(
                Collections.singletonList(cpi("dt=2024-02-02", TS_2024_02_02)));
    }

    private void assertSnapshotBlindHistoricalFilterDeclined(List<ConnectorPartitionInfo> latestPartitions) {
        Fixture f = Fixture.timeTravelConnectorPartitionPruning(latestPartitions);
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.of(TableSnapshot.versionOf("7")), Optional.empty());
        ConnectorLiteral predicate = new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-01");
        Mockito.when(f.metadata.applyFilter(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(Optional.of(new FilterApplicationResult<>(f.pinnedHandle, predicate, false)));

        Assertions.assertFalse(f.table.applyPartitionFilterForScan(Optional.of(pin), predicate).isPresent(),
                "a snapshot-blind historical pin must decline connector-filtered materialization");
        Mockito.verify(f.metadata, Mockito.never()).applyFilter(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    /**
     * The other half of the same decision: a connector whose listing IS snapshot-exact gets its real
     * partition set into the pin, listed on the SNAPSHOT-APPLIED handle. Without this the pin would carry
     * an empty set for a connector that can do better, every time-travel query would read every partition,
     * and EXPLAIN would report partition=0/0 - which is indistinguishable from "pruned to nothing".
     */
    @Test
    public void testTimeTravelPinsTheRealPartitionSetOfASnapshotAwareConnector() {
        Fixture f = Fixture.timeTravelConnectorPartitionPruning();
        Mockito.when(f.metadata.listsPartitionsAtSnapshot(Mockito.any(), Mockito.eq(f.pinnedHandle)))
                .thenReturn(true);
        // What the table held AT the pin: one partition, where it has two today. Listing the unpinned
        // handle would produce both, so the assertion below is also what proves which handle was used.
        Mockito.when(f.metadata.listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(Collections.singletonList(cpi("dt=2024-01-01", TS_2024_01_01)));

        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) f.table.loadSnapshot(
                Optional.of(TableSnapshot.versionOf("7")), Optional.empty());

        Assertions.assertEquals(Collections.singleton("dt=2024-01-01"),
                pin.getNameToPartitionItem().keySet(),
                "the pin must carry the partition set listed at the snapshot");
        Assertions.assertEquals(Collections.singleton("dt=2024-01-01"),
                pin.getNameToLastModifiedMillis().keySet());
        Assertions.assertTrue(pin.isPartitionViewMaterialized());
        Assertions.assertEquals(Collections.singleton("dt=2024-01-01"),
                f.table.getNameToPartitionItemsForScan(Optional.of(pin)).orElseThrow().keySet(),
                "scan pruning must reuse the snapshot-consistent materialized view");
        ConnectorLiteral predicate = new ConnectorLiteral(ConnectorType.of("STRING"), "2024-01-01");
        Assertions.assertFalse(f.table.applyPartitionFilterForScan(Optional.of(pin), predicate).isPresent(),
                "a materialized historical pin must be pruned from its captured partition view");
        Mockito.verify(f.metadata, Mockito.never()).applyFilter(Mockito.any(), Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.eq(Optional.empty()));
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.eq(Optional.of(predicate)));
        Mockito.verify(f.metadata, Mockito.never()).listPartitions(
                Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
        // The pinned schema is unaffected by which listing was used.
        Assertions.assertEquals(Fixture.TT_SCHEMA_ID, pin.getSchemaId());

        // ...and the items are TYPED by the pinned schema, not by the latest one. The fixture's
        // at-snapshot "dt" is STRING and its latest "dt" is DATEV2, so the literal in the built key
        // says which schema did the typing. MUTATION: typing this listing with getPartitionColumns()
        // - the latest schema, which is what this branch used to do - makes the literal DATEV2.
        //
        // This is load-bearing beyond the type. The two schemas do not have to agree on WHICH
        // columns partition the table, and when they disagree the arity check inside
        // toListPartitionItem throws per partition, is caught, and the pin comes back empty - a
        // silent degrade to UNPARTITIONED with one WARN per partition as the only signal.
        ListPartitionItem item = (ListPartitionItem) pin.getNameToPartitionItem().get("dt=2024-01-01");
        Assertions.assertEquals(1, item.getItems().size());
        Assertions.assertEquals(PrimitiveType.STRING,
                item.getItems().get(0).getKeys().get(0).getType().getPrimitiveType(),
                "the pinned listing must be typed by the PINNED schema's partition columns");
    }

    @Test
    public void testBranchAppliesSnapshotBeforeResolvingSchema() {
        Fixture f = Fixture.timeTravel();
        TableScanParams params = new TableScanParams(TableScanParams.BRANCH,
                Collections.emptyMap(), Collections.singletonList("b1"));
        f.table.loadSnapshot(Optional.empty(), Optional.of(params));

        // applySnapshot was invoked, and getTableSchema(...,snapshot) was called with the handle
        // RETURNED by applySnapshot (the branch-aware handle), not the base handle. MUTATION: calling
        // getTableSchema with the base handle resolves the branch schemaId against the base table's
        // schemaManager = wrong schema, and makes this red.
        Mockito.verify(f.metadata).applySnapshot(Mockito.any(), Mockito.eq(f.handle),
                Mockito.eq(f.resolvedSnapshot));
        Mockito.verify(f.metadata).getTableSchema(Mockito.any(), Mockito.eq(f.pinnedHandle),
                Mockito.eq(f.resolvedSnapshot));
        // Make the apply-BEFORE-getTableSchema ordering explicit (not just implied by data-flow):
        // applySnapshot must thread the pin onto the handle FIRST, so the branch-aware pinnedHandle is
        // what getTableSchema resolves the schema against. MUTATION: resolving the schema before/without
        // applySnapshot (or swapping the order) makes this red.
        InOrder ord = Mockito.inOrder(f.metadata);
        ord.verify(f.metadata).applySnapshot(Mockito.any(), Mockito.eq(f.handle),
                Mockito.eq(f.resolvedSnapshot));
        ord.verify(f.metadata).getTableSchema(Mockito.any(), Mockito.eq(f.pinnedHandle),
                Mockito.eq(f.resolvedSnapshot));
    }

    // ==================== getSchemaCacheValue: schema-at-snapshot override ====================

    @Test
    public void testGetSchemaCacheValueReturnsPinnedSchemaWhenContextPinned() {
        Fixture f = Fixture.timeTravel();
        PluginDrivenSchemaCacheValue pinnedSchema = new PluginDrivenSchemaCacheValue(
                Collections.singletonList(new Column("v1", Type.INT)),
                Collections.emptyList(), Collections.emptyList());
        PluginDrivenMvccSnapshot pin = new PluginDrivenMvccSnapshot(f.resolvedSnapshot,
                Collections.emptyMap(), Collections.emptyMap(), pinnedSchema);

        withContextSnapshot(f.table, pin, () -> {
            Optional<SchemaCacheValue> got = f.table.getSchemaCacheValue();
            // MUTATION: ignoring the context pin (returning latest) makes this red.
            Assertions.assertTrue(got.isPresent());
            Assertions.assertSame(pinnedSchema, got.get(),
                    "a context pin with a pinnedSchema must yield the schema AS OF the snapshot");
        });
    }

    @Test
    public void testGetSchemaCacheValueBindsOwnVersionWhenTwoVersionsPinned() {
        Fixture f = Fixture.timeTravel();
        PluginDrivenSchemaCacheValue schemaV5 = new PluginDrivenSchemaCacheValue(
                Collections.singletonList(new Column("c1", Type.INT)),
                Collections.emptyList(), Collections.emptyList());
        PluginDrivenSchemaCacheValue schemaV6 = new PluginDrivenSchemaCacheValue(
                Arrays.asList(new Column("c1", Type.INT), new Column("c2", Type.INT)),
                Collections.emptyList(), Collections.emptyList());
        PluginDrivenMvccSnapshot pinV5 = new PluginDrivenMvccSnapshot(f.resolvedSnapshot,
                Collections.emptyMap(), Collections.emptyMap(), schemaV5);
        PluginDrivenMvccSnapshot pinV6 = new PluginDrivenMvccSnapshot(f.resolvedSnapshot,
                Collections.emptyMap(), Collections.emptyMap(), schemaV6);

        ConnectContext ctx = new ConnectContext();
        StatementContext stmtCtx = new StatementContext(ctx, null);
        ctx.setStatementContext(stmtCtx);
        ctx.setThreadLocalInfo();
        try {
            // ONE table, TWO version selectors, NO bare reference: exactly the shape a self-join of two
            // @tag/FOR-VERSION references produces, and the only shape where the version-BLIND lookup
            // gives up (StatementContext.getSnapshot(TableIf): two non-default pins and no default).
            stmtCtx.setSnapshot(new MvccTableInfo(f.table, "v:VERSION:5"), pinV5);
            stmtCtx.setSnapshot(new MvccTableInfo(f.table, "v:VERSION:6"), pinV6);

            // Each reference must bind ITS OWN schema, resolved from the snapshot IT pinned. This is the
            // whole point: a reference's schema may not depend on what OTHER references the statement has.
            // MUTATION: dropping the snapshot-aware override (so this re-enters the ambient lookup) makes
            // both of these red by returning f.latestCacheValue.
            Assertions.assertSame(schemaV5, f.table.getSchemaCacheValue(Optional.of(pinV5)).orElse(null),
                    "a reference pinned at v5 must bind v5's schema regardless of what else is pinned");
            Assertions.assertSame(schemaV6, f.table.getSchemaCacheValue(Optional.of(pinV6)).orElse(null),
                    "a reference pinned at v6 must bind v6's schema regardless of what else is pinned");

            // ...and the version-BLIND path still degrades to LATEST here. That degradation is WHY the
            // per-reference overload exists: LATEST is a schema NO reference asked for, so handing it to
            // the binding layer manufactures a schema skew the scan-time guard then reports on a column
            // the query never referenced. Kept as an assertion (not a comment) so that if the blind
            // fallback is ever changed, this test says so instead of silently agreeing.
            Assertions.assertSame(f.latestCacheValue, f.table.getSchemaCacheValue().orElse(null),
                    "the version-blind lookup is ambiguous with two versions pinned and still yields LATEST");
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testGetSchemaCacheValueFallsBackToLatestWhenPinHasNullSchema() {
        Fixture f = Fixture.timeTravel();
        // A B5a latest pin (pinnedSchema == null).
        PluginDrivenMvccSnapshot pin = new PluginDrivenMvccSnapshot(f.resolvedSnapshot,
                Collections.emptyMap(), Collections.emptyMap(), null);

        withContextSnapshot(f.table, pin, () -> {
            Optional<SchemaCacheValue> got = f.table.getSchemaCacheValue();
            // MUTATION: returning the (null) pinned schema instead of falling back to latest makes
            // this red; a B5a latest pin must read the latest schema.
            Assertions.assertTrue(got.isPresent());
            Assertions.assertSame(f.latestCacheValue, got.get(),
                    "a pin with a null pinnedSchema must fall back to the latest schema");
        });
    }

    @Test
    public void testGetSchemaCacheValueFallsBackToLatestWhenNoPin() {
        Fixture f = Fixture.timeTravel();
        // No ConnectContext at all -> no pin -> latest.
        Optional<SchemaCacheValue> got = f.table.getSchemaCacheValue();
        Assertions.assertTrue(got.isPresent());
        Assertions.assertSame(f.latestCacheValue, got.get(),
                "with no context pin getSchemaCacheValue must return the latest schema");
    }

    // ==================== getNewestUpdateVersionOrTime: max, bypass pin ====================

    @Test
    public void testGetNewestUpdateVersionOrTimeMaxAndBypassesPin() throws AnalysisException {
        Fixture f = Fixture.partitioned();
        // Pin a CONTEXT snapshot whose nameToLastModifiedMillis carries a max (Long.MAX_VALUE) that is
        // strictly LARGER than the fresh LATEST listing's max (TS_2024_02_02). getNewestUpdateVersionOrTime
        // takes no snapshot arg and must NOT read this pin: it calls materializeLatest() directly,
        // re-listing live.
        PluginDrivenMvccSnapshot contextPin = new PluginDrivenMvccSnapshot(
                ConnectorMvccSnapshot.builder().snapshotId(PINNED_SNAPSHOT_ID).build(),
                Collections.emptyMap(),
                Collections.singletonMap("dt=2099-12-31", Long.MAX_VALUE));

        long[] newest = new long[1];
        withContextSnapshot(f.table, contextPin, () -> {
            newest[0] = f.table.getNewestUpdateVersionOrTime();
        });

        // MUTATION: returning min instead of max makes this red. MUTATION: reading the CONTEXT pin
        // instead of re-listing would return Long.MAX_VALUE (the pinned max), not the fresh-listing max
        // — proving the pin is bypassed.
        Assertions.assertEquals(TS_2024_02_02, newest[0],
                "must return max(lastModifiedMillis) from a fresh LATEST listing, NOT the context pin's max");
        // MUTATION: reading a context pin instead of re-listing would skip this call (zero
        // interactions), making the verify red. Proves the pin is bypassed.
        Mockito.verify(f.metadata).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testGetNewestUpdateVersionOrTimeAllUnknownReturnsZeroNotSentinel() {
        // Every partition advertises UNKNOWN(-1) lastModifiedMillis (connector did not collect a
        // modified time). Legacy used Paimon's lastFileCreationTime() which has no -1 sentinel and
        // reduced to 0 when empty; the bridge must match that, not leak -1 into MTMV staleness.
        Fixture f = Fixture.with(Arrays.asList(
                cpi("dt=2024-01-01", ConnectorPartitionInfo.UNKNOWN),
                cpi("dt=2024-02-02", ConnectorPartitionInfo.UNKNOWN)));
        // MUTATION: without the `filter(v -> v >= 0)`, max() over {-1,-1} returns -1, not 0 -> red.
        Assertions.assertEquals(0L, f.table.getNewestUpdateVersionOrTime(),
                "an all-UNKNOWN table must reduce to the legacy 0, never the -1 sentinel");
    }

    @Test
    public void testGetNewestUpdateVersionOrTimeIgnoresUnknownAmongReal() throws AnalysisException {
        // A mix of a real modified time and an UNKNOWN(-1) sentinel: the sentinel must be ignored so
        // the max is the REAL value, not -1 (and not skewed by -1 participating in the reduction).
        Fixture f = Fixture.with(Arrays.asList(
                cpi("dt=2024-01-01", ConnectorPartitionInfo.UNKNOWN),
                cpi("dt=2024-02-02", TS_2024_02_02)));
        // MUTATION: the real value already wins over -1 in a plain max(), so this is a weak guard on
        // its own; the all-UNKNOWN==0 test above is the primary sentinel-leak catcher.
        Assertions.assertEquals(TS_2024_02_02, f.table.getNewestUpdateVersionOrTime(),
                "the UNKNOWN sentinel must be filtered, leaving the max of the REAL values");
    }

    // ==================== getNewestUpdateVersionOrTime: last-modified (hive) freshness ====================

    private static final long TS_TABLE_FRESH = 1_888_000_000_000L; // distinct from the partition maxes above

    @Test
    public void testGetNewestUpdateVersionLastModifiedUsesTableFreshness() {
        // A last-modified connector (hive) lists partitions names-only (all lastModifiedMillis == -1), so the
        // legacy max-over-partitions path would collapse to a CONSTANT 0 and an MV / SQL dictionary over a hive
        // base table would never auto-refresh. The pin flags last-modified freshness, so
        // getNewestUpdateVersionOrTime must return the connector's whole-table freshness millis instead.
        Fixture f = Fixture.partitioned();
        flagPinLastModified(f);
        Mockito.when(f.metadata.getTableFreshness(Mockito.any(), Mockito.any()))
                .thenReturn(Optional.of(new ConnectorTableFreshness("dt=2024-02-02", TS_TABLE_FRESH)));

        // MUTATION: taking the max-over-partitions path (ignoring the pin flag) would return the partition max
        // TS_2024_02_02, not the freshness value TS_TABLE_FRESH -> red (the values are deliberately distinct).
        Assertions.assertEquals(TS_TABLE_FRESH, f.table.getNewestUpdateVersionOrTime(),
                "a last-modified connector must surface the whole-table freshness millis, not a constant 0");
    }

    @Test
    public void testGetNewestUpdateVersionLastModifiedEmptyFreshnessReturnsZero() {
        // A dropped catalog/table, or a genuinely empty partition set, makes getTableFreshness empty; fe-core must
        // degrade to 0 (parity legacy getNewestUpdateVersionOrTime), NOT throw or leak a sentinel.
        Fixture f = Fixture.partitioned();
        flagPinLastModified(f);
        Mockito.when(f.metadata.getTableFreshness(Mockito.any(), Mockito.any()))
                .thenReturn(Optional.empty());
        // MUTATION: mapping an empty freshness to anything but 0 (e.g. throwing, or leaking -1) makes this red.
        Assertions.assertEquals(0L, f.table.getNewestUpdateVersionOrTime(),
                "an empty whole-table freshness (dropped/empty) must reduce to the legacy 0");
    }

    @Test
    public void testGetNewestUpdateVersionSnapshotIdConnectorSkipsFreshnessProbe() {
        // Byte/cost-neutrality guard: a snapshot-id connector (paimon/iceberg) leaves the pin flag false, so
        // getNewestUpdateVersionOrTime must take the EXACT pre-change max-over-partitions path and NEVER fire the
        // freshness probe (an added metadata round-trip on the live dictionary poll).
        Fixture f = Fixture.partitioned();   // build() pin has lastModifiedFreshness=false
        Assertions.assertEquals(TS_2024_02_02, f.table.getNewestUpdateVersionOrTime(),
                "a snapshot-id connector must keep the max-partition-modify path");
        // MUTATION: dropping the pin-flag gate (probing unconditionally) makes this verify red.
        Mockito.verify(f.metadata, Mockito.never()).getTableFreshness(Mockito.any(), Mockito.any());
    }

    @Test
    public void testIsPartitionColumnAllowNullTrue() {
        Assertions.assertTrue(Fixture.partitioned().table.isPartitionColumnAllowNull());
    }

    // ==================== connector range-view path (e.g. iceberg) ====================

    private static final long FRESH_555 = 555L;
    private static final long FRESH_777 = 777L;
    private static final long NEWEST_UPDATE_TIME = 1_900_000_000_000L;

    private static ConnectorMvccPartition rangePart(String name, String low, String high, long freshness) {
        return new ConnectorMvccPartition(name, Collections.singletonList(low),
                high == null ? Collections.emptyList() : Collections.singletonList(high), freshness);
    }

    private static ConnectorMvccPartitionView rangeView(ConnectorMvccPartition... parts) {
        return new ConnectorMvccPartitionView(ConnectorMvccPartitionView.Style.RANGE,
                ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID, Arrays.asList(parts), NEWEST_UPDATE_TIME);
    }

    @Test
    public void testRangeViewBuildsRangePartitionTypeAndItems() {
        Fixture f = Fixture.rangeView(rangeView(
                rangePart("p20240101", "2024-01-01", "2024-01-02", FRESH_555)));

        // MUTATION: deriving LIST/UNPARTITIONED from getPartitionColumns().size() (ignoring the connector's
        // RANGE style) makes this red — a roll-up MTMV with date_trunc requires RANGE or it throws.
        Assertions.assertEquals(PartitionType.RANGE, f.table.getPartitionType(Optional.empty()),
                "the connector's RANGE style must drive getPartitionType");

        Map<String, PartitionItem> items = f.table.getNameToPartitionItems(Optional.empty());
        Assertions.assertEquals(1, items.size());
        PartitionItem item = items.get("p20240101");
        Assertions.assertTrue(item instanceof RangePartitionItem, "expected a RangePartitionItem");
        com.google.common.collect.Range<PartitionKey> range = ((RangePartitionItem) item).getItems();
        // [2024-01-01, 2024-01-02) built from the connector's pre-rendered closed/open bounds.
        Assertions.assertEquals("2024-01-01", range.lowerEndpoint().getKeys().get(0).getStringValue());
        Assertions.assertEquals("2024-01-02", range.upperEndpoint().getKeys().get(0).getStringValue());
    }

    @Test
    public void testRangeViewNullMinPartitionDerivesSuccessorUpperBound() {
        // An EMPTY upper bound denotes the NULL-min partition: fe-core derives the exclusive upper as the
        // column-type successor of the lower key (the connector cannot — it has no Doris Column). Parity with
        // master IcebergUtils.getPartitionRange's nullLowKey.successor().
        Fixture f = Fixture.rangeView(rangeView(
                rangePart("pnull", "0000-01-01", null, FRESH_777)));

        Map<String, PartitionItem> items = f.table.getNameToPartitionItems(Optional.empty());
        com.google.common.collect.Range<PartitionKey> range =
                ((RangePartitionItem) items.get("pnull")).getItems();
        Assertions.assertEquals("0000-01-01", range.lowerEndpoint().getKeys().get(0).getStringValue());
        // MUTATION: building the upper from the (empty) tuple instead of lower.successor() throws or yields the
        // wrong bound -> red. DATEV2 successor of 0000-01-01 is 0000-01-02.
        Assertions.assertEquals("0000-01-02", range.upperEndpoint().getKeys().get(0).getStringValue(),
                "the NULL-min partition's exclusive upper must be lowerKey.successor()");
    }

    @Test
    public void testRangeViewTimestamptzBoundsStayUtcInEverySessionZone() throws AnalysisException {
        // Transform bounds are UTC instants, and the NULL-min sentinel must stay below them: parsing it as a
        // wall-clock date would underflow year zero in a positive-offset session.
        Type timestamptz = org.apache.doris.catalog.ScalarType.createTimeStampTzType(6);
        for (String zone : Arrays.asList("UTC", "Asia/Shanghai", "America/New_York")) {
            ConnectContext ctx = new ConnectContext();
            ctx.getSessionVariable().setTimeZone(zone);
            ctx.setThreadLocalInfo();
            try {
                Fixture f = Fixture.rangeView(rangeView(
                        rangePart("pnull", "0000-01-01", null, FRESH_555),
                        rangePart("p0", "1970-01-01 00:00:00+00:00", "1970-01-02 00:00:00+00:00", FRESH_777)),
                        timestamptz);
                Map<String, PartitionItem> items = f.table.getNameToPartitionItems(Optional.empty());
                com.google.common.collect.Range<PartitionKey> nullRange =
                        ((RangePartitionItem) items.get("pnull")).getItems();
                com.google.common.collect.Range<PartitionKey> dayZero =
                        ((RangePartitionItem) items.get("p0")).getItems();
                Assertions.assertFalse(nullRange.isEmpty(), zone);
                Assertions.assertTrue(nullRange.upperEndpoint().compareTo(dayZero.lowerEndpoint()) < 0, zone);
                Assertions.assertEquals(0, dayZero.lowerEndpoint().getKeys().get(0).compareLiteral(
                        new org.apache.doris.analysis.DateLiteral(1970, 1, 1, 0, 0, 0, 0, timestamptz)), zone);
            } finally {
                ConnectContext.remove();
            }
        }
    }

    @Test
    public void testRangeViewPartitionSnapshotIsSnapshotId() throws AnalysisException {
        Fixture f = Fixture.rangeView(rangeView(
                rangePart("p20240101", "2024-01-01", "2024-01-02", FRESH_555)));

        // MUTATION: wrapping the freshness value in MTMVTimestampSnapshot (ignoring the SNAPSHOT_ID freshness
        // kind) makes this ClassCastException/red — MTMV change-detection must compare snapshot ids, not millis.
        MTMVSnapshotIdSnapshot snap = (MTMVSnapshotIdSnapshot) f.table.getPartitionSnapshot(
                "p20240101", null, Optional.empty());
        Assertions.assertEquals(FRESH_555, snap.getSnapshotVersion(),
                "a snapshot-id-freshness view must pin the per-partition snapshot id");
        Assertions.assertEquals(new MTMVSnapshotIdSnapshot(FRESH_555, PINNED_SNAPSHOT_ID), snap);

        // Table snapshot stays the connector pin id.
        Assertions.assertEquals(PINNED_SNAPSHOT_ID,
                ((MTMVSnapshotIdSnapshot) f.table.getTableSnapshot(Optional.empty())).getSnapshotVersion());

        // An unknown partition still throws (parity with the legacy path).
        Assertions.assertThrows(AnalysisException.class,
                () -> f.table.getPartitionSnapshot("missing", null, Optional.empty()));
    }

    @Test
    public void testRangeViewDataCommitInvalidatesSingleAndBatchPartitionVersions() throws AnalysisException {
        Fixture f = Fixture.rangeView(rangeView(
                rangePart("p20240101", "2024-01-01", "2024-01-02", FRESH_555)));
        Optional<MvccSnapshot> beforePin = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        MTMVSnapshotIf before = f.table.getPartitionSnapshot("p20240101", null, beforePin);
        Assertions.assertEquals(before,
                f.table.getPartitionSnapshots(Collections.singleton("p20240101"), null, beforePin).get("p20240101"));

        BaseTableInfo base = new BaseTableInfo(f.table);
        MTMVRefreshPartitionSnapshot partition = new MTMVRefreshPartitionSnapshot();
        partition.getPctSnapshot(base).put("p20240101", before);
        MTMVRefreshSnapshot refresh = new MTMVRefreshSnapshot();
        refresh.updateSnapshots(Collections.singletonMap("mv_p1", partition), Collections.singleton("mv_p1"));
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getRefreshSnapshot()).thenReturn(refresh);
        MTMVRefreshContext context = Mockito.mock(MTMVRefreshContext.class);
        Mockito.when(context.getMtmv()).thenReturn(mtmv);
        PreparedPartitionSnapshots prepared = Mockito.mock(PreparedPartitionSnapshots.class);
        Mockito.when(prepared.get(f.table, "p20240101")).thenReturn(before);
        Assertions.assertTrue(MTMVPartitionUtil.isSyncWithPartitions(
                context, prepared, "mv_p1", Collections.singleton("p20240101"), f.table));

        // Removing part of a partition leaves its name and live-entry snapshot unchanged. A table
        // snapshot id may also become numerically smaller; only equality is meaningful here.
        Mockito.when(f.metadata.beginQuerySnapshot(f.session, f.handle)).thenReturn(Optional.of(
                ConnectorMvccSnapshot.builder().snapshotId(PINNED_SNAPSHOT_ID - 1).build()));
        Optional<MvccSnapshot> afterPin = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        MTMVSnapshotIf after = f.table.getPartitionSnapshot("p20240101", null, afterPin);
        MTMVSnapshotIf batchAfter = f.table.getPartitionSnapshots(
                Collections.singleton("p20240101"), null, afterPin).get("p20240101");
        Assertions.assertEquals(before.getSnapshotVersion(), after.getSnapshotVersion());
        Assertions.assertNotEquals(before, after);
        Assertions.assertEquals(after, batchAfter);
        Assertions.assertFalse(refresh.equalsWithPct("mv_p1", "p20240101", after, base));
        Assertions.assertFalse(refresh.equalsWithPct("mv_p1", "p20240101", batchAfter, base));
        Mockito.when(prepared.get(f.table, "p20240101")).thenReturn(batchAfter);
        Assertions.assertFalse(MTMVPartitionUtil.isSyncWithPartitions(
                context, prepared, "mv_p1", Collections.singleton("p20240101"), f.table));

        Assertions.assertEquals(before, f.table.getPartitionSnapshot("p20240101", null, beforePin));
        Assertions.assertEquals(before,
                f.table.getPartitionSnapshots(Collections.singleton("p20240101"), null, beforePin).get("p20240101"));
        Mockito.verify(f.metadata, Mockito.times(2)).beginQuerySnapshot(f.session, f.handle);
    }

    @Test
    public void testRangeViewNewestUpdateTimeUsesMonotonicMarkerNotSnapshotId() {
        // The dictionary auto-refresh path needs a MONOTONIC marker; the per-partition snapshot ids are not
        // monotonic. getNewestUpdateVersionOrTime must return the view's newest-update-time, NOT a max over the
        // snapshot-id freshness values.
        Fixture f = Fixture.rangeView(rangeView(
                rangePart("p20240101", "2024-01-01", "2024-01-02", FRESH_555),
                rangePart("p20240202", "2024-02-02", "2024-02-03", FRESH_777)));

        // MUTATION: returning max(freshness)=777 (the legacy max-over-the-map path) instead of the view's
        // newest-update marker makes this red — proving the view path reads newestUpdateMonotonicMarker.
        Assertions.assertEquals(NEWEST_UPDATE_TIME, f.table.getNewestUpdateVersionOrTime(),
                "the range-view path must answer the dictionary with the monotonic newest-update-time");
    }

    @Test
    public void testRangeViewCacheGateUsesWallClockMillisNotMarker() {
        // The SqlCache quiet-window gate needs a genuine wall-clock millis, distinct from the monotonic marker
        // (which iceberg reports in MICROSECONDS). getNewestUpdateTimeMillisForCache must return the view's
        // wall-clock value; the version token (getNewestUpdateVersionOrTime) must still be the raw marker.
        // MUTATION: returning the marker here (the old conflation) makes this red — that micros value dominates
        // wall-clock now in CacheAnalyzer and is exactly why iceberg never cached.
        long marker = 1_700_000_000_000_000L;   // micros (as iceberg reports)
        long wallClock = marker / 1000;          // millis (connector-normalized)
        ConnectorMvccPartitionView view = new ConnectorMvccPartitionView(
                ConnectorMvccPartitionView.Style.RANGE, ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID,
                Arrays.asList(rangePart("p20240101", "2024-01-01", "2024-01-02", FRESH_555)),
                marker, wallClock);
        Fixture f = Fixture.rangeView(view);

        Assertions.assertEquals(wallClock, f.table.getNewestUpdateTimeMillisForCache(),
                "the cache gate must use the wall-clock millis, not the micros marker");
        Assertions.assertEquals(marker, f.table.getNewestUpdateVersionOrTime(),
                "the version token must stay the raw monotonic marker");
    }

    @Test
    public void testRangeViewValidRelatedTableMirrorsStyle() {
        // RANGE style => valid related table; UNPARTITIONED style (the connector's eligibility gate failed) =>
        // invalid, so MTMVTask stops the refresh loud. MUTATION: always returning true (the interface default)
        // makes the UNPARTITIONED assertion red.
        Fixture valid = Fixture.rangeView(rangeView(
                rangePart("p20240101", "2024-01-01", "2024-01-02", FRESH_555)));
        Assertions.assertTrue(valid.table.isValidRelatedTable(),
                "a RANGE range-view table is a valid related table");

        Fixture invalid = Fixture.rangeView(ConnectorMvccPartitionView.unpartitioned());
        Assertions.assertEquals(PartitionType.UNPARTITIONED,
                invalid.table.getPartitionType(Optional.empty()));
        Assertions.assertFalse(invalid.table.isValidRelatedTable(),
                "an UNPARTITIONED range-view table is NOT a valid related table (stops MTMV refresh)");
    }

    @Test
    public void latestRangeCannotAuthorizeAlignmentWithAnIneligiblePin() throws AnalysisException {
        Fixture f = Fixture.rangeView(ConnectorMvccPartitionView.unpartitioned());
        Optional<MvccSnapshot> pin = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Mockito.when(f.metadata.getMvccPartitionView(f.session, f.pinnedHandle))
                .thenReturn(Optional.of(rangeView(rangePart("p1", "2024-01-01", "2024-01-02", FRESH_555))));
        Assertions.assertTrue(f.table.isValidRelatedTable());
        Assertions.assertEquals(2, f.table.getNameToPartitionItems(pin).size());
        Assertions.assertThrows(AnalysisException.class, () -> f.table.getAndCopyPartitionItems(pin));
        Optional<MvccSnapshot> eligible = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Assertions.assertEquals(Collections.singleton("p1"), f.table.getAndCopyPartitionItems(eligible).keySet());
    }

    @Test
    public void testRangeViewAppliesSnapshotBeforeQueryingViewOnPinnedHandle() {
        // Snapshot-consistency: the query-begin pin must be threaded onto the handle (applySnapshot) BEFORE
        // getMvccPartitionView, and the view must be enumerated from that pinned handle — so the MTMV partition
        // set/freshness stays consistent with the data-scan pin. MUTATION: querying the view on the BASE handle
        // (or before applySnapshot) makes the InOrder / pinnedHandle verify red.
        Fixture f = Fixture.rangeView(rangeView(
                rangePart("p20240101", "2024-01-01", "2024-01-02", FRESH_555)));
        f.table.getNameToPartitionItems(Optional.empty());

        InOrder ord = Mockito.inOrder(f.metadata);
        ord.verify(f.metadata).applySnapshot(Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any());
        ord.verify(f.metadata).getMvccPartitionView(f.session, f.pinnedHandle);
        // The legacy listPartitions path must NOT run when a range view is present.
        Mockito.verify(f.metadata, Mockito.never())
                .listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testResolvedEmptyUnpartitionedViewSkipsLiveListFallback() {
        Fixture f = Fixture.rangeView(ConnectorMvccPartitionView.unpartitioned());
        Mockito.when(f.metadata.beginQuerySnapshot(f.session, f.handle))
                .thenReturn(Optional.of(ConnectorMvccSnapshot.builder().snapshotId(-1L).build()));

        Assertions.assertTrue(f.table.getNameToPartitionItems(Optional.empty()).isEmpty(),
                "a query-begin empty pin must not mix in partitions from a later LIST read");
        Mockito.verify(f.metadata, Mockito.never())
                .listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testAbsentRangeViewKeepsLegacyListPath() throws AnalysisException {
        // Paimon-parity guard: a connector WITHOUT a range view (getMvccPartitionView empty) keeps the legacy
        // listPartitions/LIST/timestamp path byte-unchanged. MUTATION: defaulting to a RANGE/empty view when the
        // connector returns empty would flip this to RANGE and skip listPartitions -> red.
        Fixture f = Fixture.partitioned();   // does NOT stub getMvccPartitionView -> Mockito returns empty
        // Materialize ONCE (the single allowed round-trip), then read both accessors off that pin so the
        // verify(...) counts below are unambiguous.
        Optional<MvccSnapshot> pin =
                Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Assertions.assertEquals(PartitionType.LIST, f.table.getPartitionType(pin),
                "an absent range view must keep the legacy LIST path");
        MTMVTimestampSnapshot ts = (MTMVTimestampSnapshot) f.table.getPartitionSnapshot(
                "dt=2024-01-01", null, pin);
        Assertions.assertEquals(TS_2024_01_01, ts.getSnapshotVersion(),
                "the legacy path must keep timestamp freshness");
        // The connector WAS consulted for a range view (and returned empty), then the legacy list path ran.
        Mockito.verify(f.metadata).getMvccPartitionView(Mockito.any(), Mockito.any());
        Mockito.verify(f.metadata).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    @Test
    public void testVersionedPartitionViewSkipsListingOnHitAndKeepsOldPin() throws AnalysisException {
        Fixture f = Fixture.partitioned();
        Mockito.when(f.metadata.getPartitionViewVersion(f.session, f.pinnedHandle))
                .thenReturn(Optional.of("snapshot-1/schema-1/spec-1"));
        Optional<MvccSnapshot> first = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Optional<MvccSnapshot> again = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Assertions.assertSame(f.table.getNameToPartitionItems(first), f.table.getNameToPartitionItems(again));
        Mockito.verify(f.metadata, Mockito.times(1)).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());

        Mockito.when(f.metadata.getPartitionViewVersion(f.session, f.pinnedHandle))
                .thenReturn(Optional.of("snapshot-2/schema-1/spec-1"));
        Mockito.when(f.metadata.listPartitions(Mockito.eq(f.session), Mockito.eq(f.pinnedHandle), Mockito.any()))
                .thenReturn(Collections.singletonList(cpi("dt=2024-02-01", 20L)));
        Optional<MvccSnapshot> next = Optional.of(f.table.loadSnapshot(Optional.empty(), Optional.empty()));
        Assertions.assertEquals(Collections.singleton("dt=2024-02-01"),
                f.table.getNameToPartitionItems(next).keySet());
        Assertions.assertFalse(f.table.getNameToPartitionItems(first).containsKey("dt=2024-02-01"));
        Mockito.verify(f.metadata, Mockito.times(2)).listPartitions(Mockito.any(), Mockito.any(), Mockito.any());
    }

    // ==================== fixtures / helpers ====================

    private static ConnectorPartitionInfo cpi(String name, long lastModifiedMillis) {
        return new ConnectorPartitionInfo(name, Collections.emptyMap(), Collections.emptyMap(),
                ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, lastModifiedMillis,
                ConnectorPartitionInfo.UNKNOWN, orderedValuesOf(name), Collections.emptyList());
    }

    private static ConnectorPartitionInfo cpiWithPartitionValueMap(String name, long lastModifiedMillis) {
        List<String> values = orderedValuesOf(name);
        return new ConnectorPartitionInfo(name, Collections.singletonMap("dt", values.get(0)), Collections.emptyMap(),
                ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, lastModifiedMillis,
                ConnectorPartitionInfo.UNKNOWN, values, Collections.emptyList());
    }

    /**
     * Like {@link #cpi} but with the ordered values supplied EXPLICITLY rather than derived from the
     * rendered name — needed for the spec-evolution shapes, where a row's value count legitimately
     * differs from the current spec's field count (see
     * {@code testZeroValuesFromUnpartitionedOriginDegradeToUnpartitioned}).
     */
    private static ConnectorPartitionInfo cpiValues(String name, long lastModifiedMillis,
            List<String> orderedValues) {
        return new ConnectorPartitionInfo(name, Collections.emptyMap(), Collections.emptyMap(),
                ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, lastModifiedMillis,
                ConnectorPartitionInfo.UNKNOWN, orderedValues, Collections.emptyList());
    }

    /** Like {@link #cpi} but with connector-supplied per-value SQL-NULL flags (the opt-in path). */
    private static ConnectorPartitionInfo cpiNull(String name, long lastModifiedMillis, boolean... nullFlags) {
        List<Boolean> flags = new ArrayList<>(nullFlags.length);
        for (boolean b : nullFlags) {
            flags.add(b);
        }
        return new ConnectorPartitionInfo(name, Collections.emptyMap(), Collections.emptyMap(),
                ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, lastModifiedMillis,
                ConnectorPartitionInfo.UNKNOWN, orderedValuesOf(name), flags);
    }

    /** Like {@link #cpi} but with the values also keyed by the names of the partition keys, in the listed order. */
    private static ConnectorPartitionInfo cpiKeyed(String name, List<Boolean> nullFlags,
            List<ConnectorType> valueTypes) {
        Map<String, String> values = new LinkedHashMap<>();
        for (String segment : name.split("/")) {
            values.put(segment.substring(0, segment.indexOf('=')), segment.substring(segment.indexOf('=') + 1));
        }
        return new ConnectorPartitionInfo(name, values, Collections.emptyMap(),
                ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN, TS_2024_01_01,
                ConnectorPartitionInfo.UNKNOWN, orderedValuesOf(name), nullFlags, valueTypes);
    }

    /** Makes {@code columns} the partition columns in FE's schema cache; the connector's names are the local ones. */
    private static void cachePartitionColumns(Fixture f, Column... columns) {
        f.latestCacheValue.getPartitionColumns().clear();
        f.latestCacheValue.getPartitionColumns().addAll(Arrays.asList(columns));
        Mockito.when(f.metadata.fromRemoteColumnName(Mockito.eq(f.session), Mockito.eq("REMOTE_DB"),
                Mockito.eq("REMOTE_TBL"), Mockito.anyString())).thenAnswer(inv -> inv.getArgument(3, String.class));
    }

    /** The values of a partition in the order of the partition columns, {@code null} for SQL NULL. */
    private static List<String> keyValues(Map<String, PartitionItem> items, String partitionName) {
        return ((ListPartitionItem) items.get(partitionName)).getItems().get(0).getKeys().stream()
                .map(key -> key.isNullLiteral() ? null : key.getStringValue())
                .collect(Collectors.toList());
    }

    /**
     * One already-parsed value per name segment — what a real connector now supplies (mirrors the
     * connector-side {@code HiveWriteUtils.toPartitionValues}). fe-core no longer parses the rendered
     * name itself, so a fixture that supplies none is a mis-wired connector, not a valid input.
     */
    private static List<String> orderedValuesOf(String partitionName) {
        List<String> values = new ArrayList<>();
        for (String segment : partitionName.split("/", -1)) {
            int eq = segment.indexOf('=');
            values.add(eq < 0 ? segment : segment.substring(eq + 1));
        }
        return values;
    }

    /**
     * Runs {@code body} with {@code snapshot} pinned for {@code table} in a thread-local
     * {@link ConnectContext}'s {@link StatementContext}, then clears the thread-local.
     */
    private static void withContextSnapshot(PluginDrivenMvccExternalTable table,
            MvccSnapshot snapshot, Runnable body) {
        ConnectContext ctx = new ConnectContext();
        StatementContext stmtCtx = new StatementContext(ctx, null);
        ctx.setStatementContext(stmtCtx);
        ctx.setThreadLocalInfo();
        try {
            stmtCtx.setSnapshot(new MvccTableInfo(table), snapshot);
            body.run();
        } finally {
            ConnectContext.remove();
        }
    }

    /**
     * Wires a {@link PluginDrivenMvccExternalTable} over a mocked connector/metadata, stubbing the
     * LATEST schema cache so {@code getPartitionColumns()} returns a single DATE column {@code dt}.
     * The {@code timeTravel()} variant additionally stubs the time-travel SPI methods so
     * {@code loadSnapshot} with an explicit spec resolves to a known snapshot + at-snapshot schema.
     */
    private static final class Fixture {
        static final long TT_SCHEMA_ID = 9L;

        final PluginDrivenMvccExternalTable table;
        final ConnectorMetadata metadata;
        final ConnectorTableHandle handle;
        final ConnectorTableHandle pinnedHandle;
        final ConnectorSession session;
        final PluginDrivenSchemaCacheValue latestCacheValue;
        final ConnectorMvccSnapshot resolvedSnapshot;

        private Fixture(PluginDrivenMvccExternalTable table, ConnectorMetadata metadata,
                ConnectorTableHandle handle, ConnectorTableHandle pinnedHandle, ConnectorSession session,
                PluginDrivenSchemaCacheValue latestCacheValue, ConnectorMvccSnapshot resolvedSnapshot) {
            this.table = table;
            this.metadata = metadata;
            this.handle = handle;
            this.pinnedHandle = pinnedHandle;
            this.session = session;
            this.latestCacheValue = latestCacheValue;
            this.resolvedSnapshot = resolvedSnapshot;
        }

        /** Captures the {@link ConnectorTimeTravelSpec} passed to {@code resolveTimeTravel}. */
        ConnectorTimeTravelSpec captureSpec() {
            ArgumentCaptor<ConnectorTimeTravelSpec> captor =
                    ArgumentCaptor.forClass(ConnectorTimeTravelSpec.class);
            Mockito.verify(metadata).resolveTimeTravel(Mockito.any(), Mockito.any(), captor.capture());
            return captor.getValue();
        }

        static Fixture partitioned() {
            return with(Arrays.asList(
                    cpi("dt=2024-01-01", TS_2024_01_01),
                    cpi("dt=2024-02-02", TS_2024_02_02)));
        }

        static Fixture connectorPartitionPruning() {
            return connectorPartitionPruning(Type.DATEV2, Arrays.asList(
                    cpiWithPartitionValueMap("dt=2024-01-01", TS_2024_01_01),
                    cpiWithPartitionValueMap("dt=2024-02-02", TS_2024_02_02)));
        }

        static Fixture connectorPartitionPruning(Type partitionColType, List<ConnectorPartitionInfo> partitions) {
            return build(partitions, false, partitionColType, true);
        }

        static Fixture with(List<ConnectorPartitionInfo> partitions) {
            return build(partitions, false);
        }

        static Fixture with(List<ConnectorPartitionInfo> partitions, Type partitionColType) {
            return build(partitions, false, partitionColType);
        }

        /** Adds time-travel SPI stubs on top of the base fixture. */
        static Fixture timeTravel() {
            return build(Arrays.asList(
                    cpi("dt=2024-01-01", TS_2024_01_01),
                    cpi("dt=2024-02-02", TS_2024_02_02)), true);
        }

        static Fixture timeTravelConnectorPartitionPruning() {
            return timeTravelConnectorPartitionPruning(Arrays.asList(
                    cpi("dt=2024-01-01", TS_2024_01_01),
                    cpi("dt=2024-02-02", TS_2024_02_02)));
        }

        static Fixture timeTravelConnectorPartitionPruning(List<ConnectorPartitionInfo> partitions) {
            return build(partitions, true, Type.DATEV2, true);
        }

        /**
         * Base fixture but with {@code getTableHandle(...)} re-stubbed to {@link Optional#empty()},
         * exercising the no-handle degrade (materializeLatest empty-pin) and the time-travel no-handle
         * guard (loadSnapshot throwing).
         */
        static Fixture noHandle() {
            Fixture f = partitioned();
            Mockito.when(f.metadata.getTableHandle(f.session, "REMOTE_DB", "REMOTE_TBL"))
                    .thenReturn(Optional.empty());
            return f;
        }

        /**
         * Base fixture wired for the connector range-view path: {@code applySnapshot} threads the query-begin
         * pin onto the handle (returning the branch-aware {@code pinnedHandle}) and {@code getMvccPartitionView}
         * returns {@code view} from THAT pinned handle, so a test can assert the apply-before-view ordering and
         * the snapshot-consistent enumeration. The partition column is the default DATEV2 {@code dt}.
         */
        static Fixture rangeView(ConnectorMvccPartitionView view) {
            return rangeView(view, Type.DATEV2);
        }

        static Fixture rangeView(ConnectorMvccPartitionView view, Type partitionColType) {
            Fixture f = with(Arrays.asList(
                    cpi("dt=2024-01-01", TS_2024_01_01),
                    cpi("dt=2024-02-02", TS_2024_02_02)), partitionColType);
            Mockito.when(f.metadata.applySnapshot(Mockito.eq(f.session), Mockito.eq(f.handle), Mockito.any()))
                    .thenReturn(f.pinnedHandle);
            Mockito.when(f.metadata.getMvccPartitionView(f.session, f.pinnedHandle))
                    .thenReturn(Optional.of(view));
            return f;
        }

        private static Fixture build(List<ConnectorPartitionInfo> partitions, boolean timeTravel) {
            return build(partitions, timeTravel, Type.DATEV2, false);
        }

        private static Fixture build(List<ConnectorPartitionInfo> partitions, boolean timeTravel,
                Type partitionColType) {
            return build(partitions, timeTravel, partitionColType, false);
        }

        private static Fixture build(List<ConnectorPartitionInfo> partitions, boolean timeTravel,
                Type partitionColType, boolean connectorPartitionPruning) {
            ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
            ConnectorSession session = Mockito.mock(ConnectorSession.class);
            Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
            ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
            ConnectorTableHandle pinnedHandle = Mockito.mock(ConnectorTableHandle.class);
            TestablePluginCatalog catalog = new TestablePluginCatalog(metadata, session);
            ExternalDatabase<PluginDrivenExternalTable> db = mockDb("REMOTE_DB");

            Mockito.when(metadata.getTableHandle(session, "REMOTE_DB", "REMOTE_TBL"))
                    .thenReturn(Optional.of(handle));
            Mockito.when(metadata.beginQuerySnapshot(session, handle))
                    .thenReturn(Optional.of(
                            ConnectorMvccSnapshot.builder().snapshotId(PINNED_SNAPSHOT_ID).build()));
            Mockito.when(metadata.applySnapshot(
                    Mockito.eq(session), Mockito.eq(handle), Mockito.any()))
                    .thenReturn(pinnedHandle);
            Mockito.when(metadata.listPartitions(Mockito.eq(session), Mockito.eq(handle), Mockito.any()))
                    .thenReturn(partitions);
            Mockito.when(metadata.listPartitions(
                    Mockito.eq(session), Mockito.eq(pinnedHandle), Mockito.any()))
                    .thenReturn(partitions);
            // A Mockito mock does NOT run interface default methods (returns null for these), so mimic the SPI
            // default here: a snapshot-id connector (paimon/iceberg) surfaces no last-modified freshness. The
            // last-modified tests below re-stub these to a present value.
            Mockito.when(metadata.getTableFreshness(Mockito.any(), Mockito.any()))
                    .thenReturn(Optional.empty());
            Mockito.when(metadata.getPartitionFreshnessMillis(Mockito.any(), Mockito.any(), Mockito.any()))
                    .thenReturn(OptionalLong.empty());

            // Single partition column "dt" (DATE by default; VARCHAR variant exercises the genuine-null
            // string-key path) — the LATEST schema.
            List<Column> schema = Collections.singletonList(new Column("dt", partitionColType));
            PluginDrivenSchemaCacheValue latestCacheValue = new PluginDrivenSchemaCacheValue(
                    schema, new ArrayList<>(schema), Collections.singletonList("dt"));

            ConnectorMvccSnapshot resolvedSnapshot = ConnectorMvccSnapshot.builder()
                    .snapshotId(7L).schemaId(TT_SCHEMA_ID).build();

            if (timeTravel) {
                // resolveTimeTravel succeeds; applySnapshot returns the branch-aware pinnedHandle;
                // getTableSchema(..,snapshot) returns the AT-SNAPSHOT schema, distinct from the
                // latest schema in both of the ways that matter. fromRemoteColumnName is identity.
                //
                // Column "v1" is there and "dt" is not, in the latest schema: that is what proves
                // the pin carries the schema AT the snapshot rather than today's.
                //
                // "dt" is there TOO, and declared a partition column, because a snapshot-aware
                // connector's pinned listing is typed by this schema (see listPartitions in the
                // pinned branch). Without it pinnedSchema.getPartitionColumns() is empty, every
                // listed partition fails the value/type arity check, and the pin silently comes
                // back with no partitions at all - which is what a fixture carrying no partition
                // column asserts by accident.
                //
                // Its type is STRING while the latest "dt" is DATEV2, so the two are distinguishable
                // in a built PartitionKey: that is what lets a test assert WHICH schema typed the
                // partition items. Both parse "2024-01-01", so neither typing loses the partition
                // and the difference shows up as a type rather than as an absence.
                Mockito.when(metadata.resolveTimeTravel(Mockito.eq(session), Mockito.eq(handle),
                        Mockito.any())).thenReturn(Optional.of(resolvedSnapshot));
                Mockito.when(metadata.applySnapshot(session, handle, resolvedSnapshot))
                        .thenReturn(pinnedHandle);
                ConnectorTableSchema atSchema = new ConnectorTableSchema("REMOTE_TBL",
                        Arrays.asList(
                                new ConnectorColumn("v1", ConnectorType.of("INT"), "", true, null),
                                new ConnectorColumn("dt", ConnectorType.of("STRING"), "", true, null)),
                        "", Collections.singletonMap(
                                ConnectorTableSchema.PARTITION_COLUMNS_KEY, "dt"));
                Mockito.when(metadata.getTableSchema(Mockito.eq(session), Mockito.any(),
                        Mockito.any(ConnectorMvccSnapshot.class))).thenReturn(atSchema);
                Mockito.when(metadata.fromRemoteColumnName(Mockito.eq(session), Mockito.any(),
                        Mockito.any(), Mockito.anyString()))
                        .thenAnswer(inv -> inv.getArgument(3, String.class));
            }

            PluginDrivenMvccExternalTable table =
                    new PluginDrivenMvccExternalTable(1L, "tbl", "REMOTE_TBL", catalog, db) {
                        private final Map<PluginDrivenPartitionView.Key, PluginDrivenPartitionView> views =
                                new ConcurrentHashMap<>();

                        @Override
                        PluginDrivenPartitionView cachedPartitionView(PluginDrivenPartitionView.Key key,
                                Function<PluginDrivenPartitionView.Key, PluginDrivenPartitionView> loader) {
                            return views.computeIfAbsent(key, loader);
                        }

                        @Override
                        protected synchronized void makeSureInitialized() {
                            // no-op: skip Env-backed catalog/db init
                        }

                        @Override
                        protected Optional<SchemaCacheValue> getLatestSchemaCacheValue() {
                            // Bypass the live Env-backed schema cache; route the LATEST seam to the
                            // canned value so the real getSchemaCacheValue() override is exercised.
                            return Optional.of(latestCacheValue);
                        }

                        @Override
                        public boolean supportsConnectorPartitionPruning() {
                            return connectorPartitionPruning;
                        }
                    };
            return new Fixture(table, metadata, handle, pinnedHandle, session, latestCacheValue,
                    resolvedSnapshot);
        }
    }

    @SuppressWarnings("unchecked")
    private static ExternalDatabase<PluginDrivenExternalTable> mockDb(String remoteName) {
        ExternalDatabase<PluginDrivenExternalTable> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getRemoteName()).thenReturn(remoteName);
        // Needed so MvccTableInfo(table) -> db.getFullName()/db.getCatalog().getName() resolve in the
        // context-pin tests.
        Mockito.when(db.getFullName()).thenReturn("test_db");
        ExternalCatalog ctl = Mockito.mock(ExternalCatalog.class);
        Mockito.when(ctl.getName()).thenReturn("test_catalog");
        Mockito.when(db.getCatalog()).thenReturn(ctl);
        return db;
    }

    /**
     * Minimal catalog returning a fixed connector/session without standing up the Doris
     * environment (mirrors PluginDrivenExternalTablePartitionTest.TestablePluginCatalog).
     */
    private static final class TestablePluginCatalog extends PluginDrivenExternalCatalog {
        private final Connector connector;
        private final ConnectorSession session;

        TestablePluginCatalog(ConnectorMetadata metadata, ConnectorSession session) {
            this(mockConnector(metadata, session), session);
        }

        private TestablePluginCatalog(Connector connector, ConnectorSession session) {
            super(1L, "test-catalog", null, makeProps(), "", connector);
            this.connector = connector;
            this.session = session;
        }

        private static Connector mockConnector(ConnectorMetadata metadata, ConnectorSession session) {
            Connector c = Mockito.mock(Connector.class);
            Mockito.when(c.getMetadata(session)).thenReturn(metadata);
            return c;
        }

        @Override
        public Connector getConnector() {
            return connector;
        }

        @Override
        public ConnectorSession buildConnectorSession() {
            return session;
        }

        @Override
        public ConnectorSession buildCrossStatementSession() {
            return buildConnectorSession();
        }

        @Override
        protected List<String> listDatabaseNames() {
            return Collections.emptyList();
        }

        @Override
        protected List<String> listTableNamesFromRemote(SessionContext ctx, String dbName) {
            return Collections.emptyList();
        }

        @Override
        public boolean tableExist(SessionContext ctx, String dbName, String tblName) {
            return false;
        }

        private static Map<String, String> makeProps() {
            Map<String, String> props = new HashMap<>();
            props.put("type", "mvcc-test");
            return props;
        }
    }
}
