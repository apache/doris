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

package org.apache.doris.datasource.scan;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.connector.hive.HiveCatalogProperties;
import org.apache.doris.connector.hive.HiveConnectorMetadata;
import org.apache.doris.connector.hive.HiveFileListingCache;
import org.apache.doris.connector.hive.HiveScanPlanProvider;
import org.apache.doris.connector.hive.HiveTableHandle;
import org.apache.doris.connector.hive.HiveTableType;
import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenSchemaCacheValue;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.filesystem.FileEntry;
import org.apache.doris.filesystem.FileIterator;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.Location;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.rewrite.PruneFileScanPartition;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * FIX-BATCH-MODE-SPLIT (P4-T06e / NG-7) — guards {@link PluginDrivenScanNode#shouldUseBatchMode},
 * the pure four-input gate deciding whether a plugin-driven partitioned scan uses batched/streaming
 * split generation instead of synchronous enumeration.
 *
 * <p><b>Why this matters:</b> batch mode mirrors legacy {@code MaxComputeScanNode.isBatchMode()}.
 * Getting any gate wrong has real consequences: enabling batch when it should not (e.g. dropping the
 * "not the NOT_PRUNED sentinel" or "must have files" guard) spins up async read sessions for the wrong tables;
 * disabling it when it should fire (e.g. an off-by-one on the partition-count threshold) silently
 * regresses large-partition scans back to slow synchronous planning + large single sessions (the
 * exact OOM/latency risk this fix removes). The connector {@code fileNum > 0} check is folded into
 * the {@code supportsBatchScan} input.</p>
 *
 * <p><b>Coverage scope:</b> the original tests pin the PURE static {@code shouldUseBatchMode} gate. The
 * FIX-M3 tests additionally drive {@code computeBatchMode}'s streaming-flavor dispatch + {@code
 * numApproximateSplits} on a {@code CALLS_REAL_METHODS} mock (connector/desc fields injected). The MTMV
 * tests drive real snapshot warmup, injection into the refresh statement, a no-filter logical scan, the
 * pre-lock scan-view preload, physical deferred finalization, and the partition-flavor batch gate. Still NOT
 * exercised here: the partition-flavor {@code computeBatchMode} branch's {@code scanProvider != null}
 * null-guard, and BOTH async {@code startSplit} pumps (partition + streaming) — these need a live harness
 * this module lacks (DV-019 gaps), covered by flip-gated e2e.</p>
 */
public class PluginDrivenScanNodeBatchModeTest {

    private static final int THRESHOLD = 1024; // Explicit threshold, independent of session defaults.
    private static final AtomicInteger NEXT_REFRESH_GENERATION_QUERY = new AtomicInteger();

    @Test
    void onlyStandaloneScansStartTheirOwnFinalizeTimer() throws Exception {
        FileQueryScanNode node = Mockito.mock(FileQueryScanNode.class, Mockito.CALLS_REAL_METHODS);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        SummaryProfile profile = Mockito.mock(SummaryProfile.class);
        Mockito.when(context.getExecutor()).thenReturn(executor);
        Mockito.when(executor.getSummaryProfile()).thenReturn(profile);
        try (MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            contexts.when(ConnectContext::get).thenReturn(context);
            node.beginFinalize(true);
            Mockito.verify(profile, Mockito.never()).setFinalizeScanNodeStartTime();
            node.beginFinalize(false);
            Mockito.verify(profile).setFinalizeScanNodeStartTime();
        }
    }

    @Test
    void synchronousFallbackKeepsGroupStartTime() throws Exception {
        PluginDrivenScanNode node = streamingNode(Mockito.mock(ConnectorScanPlanProvider.class));
        Mockito.doNothing().when(node).beginFinalize(true);
        Mockito.doNothing().when(node).checkVariantBackendCompatibilityForCurrentScan(Mockito.any());
        Deencapsulation.setField(node, "scanNodeProperties", Collections.emptyMap());
        Mockito.doReturn(false).when(node).isBatchMode();
        IllegalStateException reachedRanges = new IllegalStateException("range preparation");
        Mockito.doThrow(reachedRanges).when(node).getFileFormatType();
        ConnectContext context = Mockito.mock(ConnectContext.class);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        SummaryProfile profile = Mockito.mock(SummaryProfile.class);
        Mockito.when(context.getExecutor()).thenReturn(executor);
        Mockito.when(executor.getSummaryProfile()).thenReturn(profile);
        try (MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class)) {
            contexts.when(ConnectContext::get).thenReturn(context);
            Assertions.assertSame(reachedRanges, Assertions.assertThrows(IllegalStateException.class,
                    () -> node.prepareFinalizeForNereids(new ArrayList<>(), () -> { })));
        }
        Mockito.verify(profile, Mockito.never()).setGetSplitsStartTime();
    }

    @Test
    void defaultOverlapDecisionDoesNotReadColumnHandlesAgain() throws Exception {
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        PluginDrivenScanNode node = streamingNode(provider);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Deencapsulation.setField(node, "connectorSession", session);
        Deencapsulation.setField(node, "cachedMetadata", metadata);
        Deencapsulation.setField(node, "currentHandle", handle);
        Deencapsulation.setField(node, "conjuncts", new ArrayList<Expr>());
        Mockito.doReturn(Mockito.mock(PluginDrivenExternalTable.class)).when(node).getTargetTable();
        Mockito.doReturn(true).when(node).isBatchMode();
        Deencapsulation.setField(node, "streamingBatch", true);
        Deencapsulation.invoke(node, "checkRequiredBackendSemantics");
        Assertions.assertFalse((boolean) Deencapsulation.invoke(node, "canOverlapSplitPlanning"));
        Mockito.verify(provider).supportsConcurrentSplitPlanning(Mockito.eq(session), Mockito.eq(handle),
                Mockito.anyList());
        Mockito.verify(metadata, Mockito.times(1)).getColumnHandles(session, handle);
    }

    @Test
    void batchRequestCarriesEligibleBackendCapabilities() throws Exception {
        ConnectContext previous = ConnectContext.get();
        ConnectContext.remove();
        try {
            for (int mode = 0; mode < 3; mode++) {
                ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
                PluginDrivenScanNode node = streamingNode(provider);
                ConnectorSession session = Mockito.mock(ConnectorSession.class);
                Mockito.when(session.getQueryId()).thenReturn(DebugUtil.printId(new TUniqueId(70808, mode)));
                Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
                Connector connector = Deencapsulation.getField(node, "connector");
                ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
                Mockito.when(connector.getMetadata(session)).thenReturn(metadata);
                ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
                Mockito.when(metadata.getColumnHandles(session, handle)).thenReturn(Collections.emptyMap());
                Deencapsulation.setField(node, "connectorSession", session);
                Deencapsulation.setField(node, "currentHandle", handle);
                Deencapsulation.setField(node, "conjuncts", new ArrayList<Expr>());
                TupleDescriptor descriptor = Deencapsulation.getField(node, "desc");
                Mockito.when(descriptor.getSlots()).thenReturn(new ArrayList<>());
                Mockito.doReturn(Mockito.mock(PluginDrivenExternalTable.class)).when(node).getTargetTable();
                SplitAssignment assignment = Mockito.mock(SplitAssignment.class);
                ConnectorScanContext context = new ConnectorScanContext();
                Mockito.when(assignment.getScanContext()).thenReturn(context);
                Deencapsulation.setField(node, "splitAssignment", assignment);
                FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
                Backend capable = Mockito.mock(Backend.class);
                Backend second = Mockito.mock(Backend.class);
                Set<String> capabilities = Set.of("native-avro-reader", "paimon-rust-reader");
                Mockito.when(capable.getConnectorCapabilities()).thenReturn(capabilities);
                Mockito.when(second.getConnectorCapabilities()).thenReturn(mode == 0
                        ? capabilities : Collections.emptySet());
                Mockito.when(policy.getBackends()).thenReturn(mode == 2
                        ? Collections.emptyList() : List.of(capable, second));
                Deencapsulation.setField(node, "backendPolicy", policy);
                PluginDrivenScanNode.QueryFinishCleanup cleanup = Deencapsulation.newInstance(
                        PluginDrivenScanNode.QueryFinishCleanup.class, session);
                try {
                    // Exercise the engine builder: connector tests that inject the set miss this boundary.
                    ConnectorScanRequest request = Deencapsulation.invoke(node, "prepareBatchScan", cleanup);
                    Assertions.assertEquals(mode == 0 ? capabilities : Collections.emptySet(),
                            request.getBackendCapabilities(), "Eligible backend intersection, mode=" + mode);
                    Assertions.assertEquals(request.getBackendCapabilities(),
                            request.withRequiredPartitions(List.of("p=1")).getBackendCapabilities());
                    Assertions.assertSame(context, request.getScanContext());
                } finally {
                    cleanup.run();
                }
            }
        } finally {
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private static SelectedPartitions pruned(int count) {
        Map<String, PartitionItem> items = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            items.put("pt=" + i, Mockito.mock(PartitionItem.class));
        }
        return new SelectedPartitions(count, items, true);
    }

    @Test
    public void testNotPrunedNeverBatches() {
        // NOT_PRUNED = non-partitioned / pruning not applicable -> never batch. NOTE: NOT_PRUNED carries
        // an EMPTY map, so this case is non-discriminating for the == NOT_PRUNED guard alone (0 >= THRESHOLD
        // is false regardless); the guard's discriminating counterpart is testNoPredicatePartitionedTableBatches
        // (a full, non-sentinel isPruned=false map, which MUST batch). This test documents the NOT_PRUNED
        // singleton path (non-partitioned / unpruned).
        Assertions.assertFalse(
                PluginDrivenScanNode.shouldUseBatchMode(SelectedPartitions.NOT_PRUNED, true, true, THRESHOLD));
    }

    @Test
    public void testNullSelectionNeverBatches() {
        Assertions.assertFalse(PluginDrivenScanNode.shouldUseBatchMode(null, true, true, THRESHOLD));
    }

    @Test
    public void testNoPredicatePartitionedTableBatches() {
        // A partitioned table with NO partition predicate: ExternalTable.initSelectedPartitions returns a
        // FULL, non-NOT_PRUNED map with isPruned=false (PruneFileScanPartition only runs under a
        // LogicalFilter). Scanning every partition is EXACTLY the case that most needs async/streaming split
        // generation, and legacy MaxComputeScanNode.isBatchMode (its != NOT_PRUNED gate) batched it. The gate
        // is == NOT_PRUNED, NOT !isPruned: this object is not the sentinel, so it MUST batch once the
        // partition count reaches the threshold. The old !isPruned gate wrongly returned false here (forcing
        // slow synchronous planning on the largest scans) — the regression this now pins against. NOTE this
        // inverts the former testUnprocessedPruningNeverBatches assertion: a prior review's "!isPruned is
        // equivalent to != NOT_PRUNED and slightly stronger" note was mistaken (they diverge for exactly this
        // case); that note and the test pinning it are superseded (decisions-log D-035 / deviations-log DV-019).
        Map<String, PartitionItem> items = new LinkedHashMap<>();
        for (int i = 0; i < THRESHOLD; i++) {
            items.put("pt=" + i, Mockito.mock(PartitionItem.class));
        }
        SelectedPartitions noPredicateFullScan = new SelectedPartitions(THRESHOLD, items, false);
        Assertions.assertTrue(
                PluginDrivenScanNode.shouldUseBatchMode(noPredicateFullScan, true, true, THRESHOLD));
    }

    @Test
    public void testDeferredPartitionViewMaterializationRestoresFullScanBatchEligibility() {
        Map<String, PartitionItem> items = new LinkedHashMap<>();
        for (int index = 0; index < THRESHOLD; index++) {
            items.put("pt=" + index, Mockito.mock(PartitionItem.class));
        }

        SelectedPartitions materialized = PluginDrivenScanNode.materializeDeferredSelectedPartitions(
                SelectedPartitions.DEFERRED_PARTITION_PRUNING, Optional.of(items));

        Assertions.assertNotSame(SelectedPartitions.DEFERRED_PARTITION_PRUNING, materialized);
        Assertions.assertTrue(materialized.isPruned);
        Assertions.assertFalse(materialized.hasPartitionPredicate);
        Assertions.assertEquals(items.keySet(),
                Set.copyOf(PluginDrivenScanNode.resolveRequiredPartitions(materialized)));
        Assertions.assertTrue(
                PluginDrivenScanNode.shouldUseBatchMode(materialized, true, true, THRESHOLD));
    }

    @Test
    public void testDeferredEmptyPartitionViewShortCircuits() {
        SelectedPartitions materialized = PluginDrivenScanNode.materializeDeferredSelectedPartitions(
                SelectedPartitions.DEFERRED_PARTITION_PRUNING, Optional.of(Collections.emptyMap()));

        Assertions.assertTrue(materialized.isPruned);
        Assertions.assertFalse(materialized.hasPartitionPredicate);
        List<String> required = PluginDrivenScanNode.resolveRequiredPartitions(materialized);
        Assertions.assertNotNull(required);
        Assertions.assertTrue(required.isEmpty());
        Assertions.assertNull(PluginDrivenScanNode.resolveRequiredPartitions(materialized, true));
    }

    @Test
    public void testDeferredUnsupportedPartitionModelPreservesScanAll() throws Exception {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        StatementContext statement = Mockito.mock(StatementContext.class);
        context.setStatementContext(statement);
        context.setThreadLocalInfo();
        try {
            for (boolean internallyPrunable : List.of(false, true)) {
                PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
                Mockito.when(table.supportInternalPartitionPruned(Mockito.any())).thenReturn(internallyPrunable);
                Mockito.when(table.getPartitionColumns(Mockito.any())).thenReturn(Collections.emptyList());
                Mockito.when(statement.resolveScanPartitionView(Mockito.eq(table), Mockito.any(), Mockito.any(),
                        Mockito.any())).thenReturn(Optional.of(Collections.emptyMap()));
                PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
                Mockito.doReturn(table).when(node).getTargetTable();
                Deencapsulation.setField(node, "selectedPartitions", SelectedPartitions.DEFERRED_PARTITION_PRUNING);

                Deencapsulation.invoke(node, "materializeDeferredSelectedPartitions");

                SelectedPartitions selected = Deencapsulation.getField(node, "selectedPartitions");
                Assertions.assertTrue(selected.isNotPruned());
                Assertions.assertNull(PluginDrivenScanNode.resolveRequiredPartitions(selected));
                Mockito.verify(statement, Mockito.never()).resolveScanPartitionView(
                        Mockito.eq(table), Mockito.any(), Mockito.any(), Mockito.any());
            }
        } finally {
            ConnectContext.remove();
            if (previousContext != null) {
                previousContext.setThreadLocalInfo();
            }
        }
    }

    @Test
    public void testUnavailableDeferredPartitionViewDegradesToScanAll() {
        // An unrepresentable connector partition makes the whole deferred view unavailable. That must degrade
        // to NOT_PRUNED (read every partition) instead of an empty selection, which would read none.
        SelectedPartitions degraded = PluginDrivenScanNode.materializeDeferredSelectedPartitions(
                SelectedPartitions.DEFERRED_PARTITION_PRUNING, Optional.empty());

        Assertions.assertSame(SelectedPartitions.NOT_PRUNED, degraded);
        Assertions.assertNull(PluginDrivenScanNode.resolveRequiredPartitions(degraded));
    }

    @Test
    public void testMtmvWarmupInvalidMaterializedPinPreservesScanAllBeforeBatchDispatch() {
        assertMtmvWarmupBatchMode(true);
    }

    @Test
    public void testMtmvWarmupValidMaterializedPinRetainsBatchMode() {
        assertMtmvWarmupBatchMode(false);
    }

    @Test
    public void testMtmvRefreshGenerationUsesPinnedNamesForStreaming() throws Exception {
        assertMtmvRefreshGenerationUsesPinnedNames(true, true, false);
    }

    @Test
    public void testMtmvRefreshGenerationUsesPinnedNamesForPartitionBatches() throws Exception {
        assertMtmvRefreshGenerationUsesPinnedNames(false, true, false);
    }

    @Test
    public void testMtmvRefreshUnfilteredPinUsesPinnedNamesForStreaming() throws Exception {
        assertMtmvRefreshGenerationUsesPinnedNames(true, false, false);
    }

    @Test
    public void testMtmvRefreshUnfilteredPinUsesPinnedNamesForPartitionBatches() throws Exception {
        assertMtmvRefreshGenerationUsesPinnedNames(false, false, false);
    }

    @Test
    public void testMtmvRefreshFilteredEmptyPinShortCircuits() throws Exception {
        assertMtmvRefreshGenerationUsesPinnedNames(true, true, true);
    }

    @Test
    public void testMtmvRefreshUnfilteredEmptyPinShortCircuits() throws Exception {
        assertMtmvRefreshGenerationUsesPinnedNames(false, false, true);
    }

    private static void assertMtmvRefreshGenerationUsesPinnedNames(
            boolean streaming, boolean includeFilter, boolean emptyPin) throws Exception {
        String originalPartition = "p=x/q=1";
        String addedPartition = "p=x/q=2";
        List<String> initialPartitions = emptyPin ? Collections.emptyList() : List.of(originalPartition);
        AtomicReference<List<String>> livePartitions = new AtomicReference<>(initialPartitions);
        HmsClient client = Mockito.mock(HmsClient.class);
        Mockito.when(client.listPartitionNames(Mockito.eq("db"), Mockito.eq("hive_table"), Mockito.anyInt()))
                .thenAnswer(invocation -> livePartitions.get());
        Mockito.when(client.listPartitionsByFilter(
                Mockito.eq("db"), Mockito.eq("hive_table"), Mockito.anyString()))
                .thenAnswer(invocation -> partitionInfos(livePartitions.get()));
        Mockito.when(client.getExistingPartitions(
                Mockito.eq("db"), Mockito.eq("hive_table"), Mockito.anyList()))
                .thenAnswer(invocation -> {
                    List<String> requested = invocation.getArgument(2);
                    List<String> present = new ArrayList<>(requested);
                    present.retainAll(livePartitions.get());
                    return partitionInfos(present);
                });
        Mockito.when(client.getExistingPartitionsWithStats(
                Mockito.eq("db"), Mockito.eq("hive_table"), Mockito.anyList()))
                .thenCallRealMethod();
        Mockito.when(client.getExistingPartitionsWithStats(
                Mockito.eq("db"), Mockito.eq("hive_table"), Mockito.anyList(), Mockito.any()))
                .thenCallRealMethod();

        HiveCatalogProperties properties = HiveCatalogProperties.of(Collections.singletonMap(
                HiveCatalogProperties.HIVE_METASTORE_URIS, "thrift://localhost:9083"));
        ConnectorContext connectorContext = Mockito.mock(ConnectorContext.class);
        ConnectorStorageContext storage = Mockito.mock(ConnectorStorageContext.class);
        Mockito.when(connectorContext.getStorageContext()).thenReturn(storage);
        Mockito.when(storage.normalizeStorageUri(Mockito.anyString()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(client, properties, connectorContext);
        HiveTableHandle handle = new HiveTableHandle.Builder("db", "hive_table", HiveTableType.HIVE)
                .inputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat")
                .serializationLib("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
                .partitionKeyNames(List.of("p", "q"))
                .partitionKeyTypes(Map.of("p", "STRING", "q", "STRING"))
                .partitionKeyHiveTypes(Map.of("p", "string", "q", "string"))
                .build();
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getTaskScheduler(Mockito.any())).thenCallRealMethod();
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        TUniqueId queryId = new TUniqueId(67725L, NEXT_REFRESH_GENERATION_QUERY.incrementAndGet());
        Mockito.when(session.getQueryId()).thenReturn(DebugUtil.printId(queryId));
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(session)).thenReturn(metadata);
        Mockito.when(connector.getCapabilities())
                .thenReturn(Collections.singleton(ConnectorCapability.SUPPORTS_METADATA_PRELOAD));
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("hive");
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        ExternalDatabase<PluginDrivenExternalTable> database = Mockito.mock(ExternalDatabase.class);
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(database.getRemoteName()).thenReturn("db");
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Column firstPartitionColumn = new Column("p", Type.STRING);
        Column secondPartitionColumn = new Column("q", Type.STRING);
        SchemaCacheValue schema = new PluginDrivenSchemaCacheValue(
                List.of(firstPartitionColumn, secondPartitionColumn),
                List.of(firstPartitionColumn, secondPartitionColumn), List.of("p", "q"));
        PluginDrivenMvccExternalTable table = new PluginDrivenMvccExternalTable(
                31L, "hive_table", "hive_table", catalog, database) {
            @Override
            protected synchronized void makeSureInitialized() {
            }

            @Override
            protected Optional<SchemaCacheValue> getLatestSchemaCacheValue() {
                return Optional.of(schema);
            }

            @Override
            public Optional<ConnectorTableHandle> resolveConnectorTableHandle(
                    ConnectorSession ignored, ConnectorMetadata ignoredMetadata) {
                return Optional.of(handle);
            }

            @Override
            public boolean supportsConnectorPartitionPruning() {
                return true;
            }
        };
        PluginDrivenMvccSnapshot deferred = (PluginDrivenMvccSnapshot)
                table.loadSnapshot(Optional.empty(), Optional.empty());
        PluginDrivenMvccSnapshot materialized = (PluginDrivenMvccSnapshot)
                table.materializePartitionViewForMtmv(deferred);
        Set<String> expectedPartitions = Set.copyOf(initialPartitions);
        Assertions.assertEquals(expectedPartitions, materialized.getNameToPartitionItem().keySet());

        ConnectContext previousContext = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        StatementContext statement = new StatementContext(context, null);
        context.setStatementContext(statement);
        context.getSessionVariable().setEnableMaterializedViewRewrite(false);
        context.getSessionVariable().setEnableDmlMaterializedViewRewrite(false);
        context.setThreadLocalInfo();
        try {
            statement.setSnapshot(new MvccTableInfo(table), materialized);
            TableIf targetTable = Mockito.mock(TableIf.class);
            Mockito.when(targetTable.needReadLockWhenPlan()).thenReturn(true);
            statement.getTables().put(List.of("internal", "db", "mv"), targetTable);
            RelationId relationId = new RelationId(1);
            statement.registerExternalTableForPreload(table, Optional.empty(), Optional.empty(), includeFilter);
            if (includeFilter) {
                Expression initialPredicate = new EqualTo(new UnboundSlot("p"), new VarcharLiteral("x"));
                statement.getExternalTablePreloadInfo(table.getId()).orElseThrow()
                        .registerScanPredicate(relationId, initialPredicate);
            }
            livePartitions.set(emptyPin ? List.of(addedPartition) : List.of(originalPartition, addedPartition));
            statement.preloadDeferredScanPartitionViewsBeforeLock(true);

            SlotReference firstPartitionSlot = new SlotReference("p", StringType.INSTANCE);
            SlotReference secondPartitionSlot = new SlotReference("q", StringType.INSTANCE);
            LogicalFileScan scan = new LogicalFileScan(relationId, table, List.of("hive", "db"),
                    Collections.emptyList(), Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.of(List.of(firstPartitionSlot, secondPartitionSlot)));
            FileSystem fs = Mockito.mock(FileSystem.class);
            Mockito.when(storage.getFileSystem(Mockito.any())).thenReturn(fs);
            Mockito.when(fs.forLocation(Mockito.any())).thenReturn(fs);
            Mockito.when(fs.list(Mockito.any())).thenAnswer(invocation -> {
                Location location = invocation.getArgument(0);
                FileIterator iterator = Mockito.mock(FileIterator.class, Mockito.CALLS_REAL_METHODS);
                Mockito.when(iterator.hasNext()).thenReturn(true, false);
                Mockito.when(iterator.next()).thenReturn(new FileEntry(
                        Location.of(location.uri() + "/data.parquet"), 10L, false, 1L, Collections.emptyList()));
                return iterator;
            });
            HiveFileListingCache files = new HiveFileListingCache(properties);
            HiveScanPlanProvider provider = new HiveScanPlanProvider(client, properties, connectorContext, files);
            PluginDrivenScanNode node = streamingNode(provider);
            TupleDescriptor descriptor = Deencapsulation.getField(node, "desc");
            Mockito.when(descriptor.getTable()).thenReturn(table);
            Expr residual = Mockito.mock(Expr.class);
            Deencapsulation.setField(node, "connectorSession", session);
            Deencapsulation.setField(node, "currentHandle", handle);
            SelectedPartitions selected;
            if (includeFilter) {
                Expression predicate = new EqualTo(firstPartitionSlot, new VarcharLiteral("x"));
                LogicalFilter<LogicalFileScan> filter = new LogicalFilter<>(Set.of(predicate), scan);
                CascadesContext cascades = CascadesContext.initContext(statement, filter, PhysicalProperties.ANY);
                selected = Deencapsulation.invoke(new PruneFileScanPartition(),
                        "pruneExternalPartitions", table, filter, scan, cascades);
                Deencapsulation.setField(node, "selectedPartitions", selected);
                Deencapsulation.setField(node, "conjuncts", new ArrayList<>(List.of(residual)));
            } else {
                node.setSelectedPartitions(scan.getSelectedPartitions());
                Deencapsulation.setField(node, "conjuncts", new ArrayList<Expr>());
                Deencapsulation.invoke(node, "materializeDeferredSelectedPartitions");
                selected = Deencapsulation.getField(node, "selectedPartitions");
            }
            Assertions.assertTrue(selected.isPruned);
            if (!includeFilter) {
                Assertions.assertFalse(selected.hasPartitionPredicate);
            }
            Assertions.assertEquals(expectedPartitions, selected.selectedPartitions.keySet());
            Assertions.assertFalse(PluginDrivenScanNode.reusedConnectorFilterResult(selected).isPresent());
            List<String> requiredPartitions = PluginDrivenScanNode.resolveRequiredPartitions(selected);
            Assertions.assertNotNull(requiredPartitions);
            Assertions.assertEquals(expectedPartitions, Set.copyOf(requiredPartitions));
            node.convertPredicate();
            Assertions.assertEquals(includeFilter ? List.of(residual) : Collections.emptyList(), node.getConjuncts());
            Assertions.assertSame(handle, Deencapsulation.getField(node, "currentHandle"));
            Mockito.verify(client, Mockito.never()).listPartitionsByFilter(
                    Mockito.eq("db"), Mockito.eq("hive_table"), Mockito.anyString());
            if (emptyPin) {
                Assertions.assertTrue(requiredPartitions.isEmpty());
                Assertions.assertFalse(PluginDrivenScanNode.shouldUseBatchMode(selected, true, true, 1));
                Assertions.assertTrue(node.getSplits(1).isEmpty());
                SplitAssignment assignment = Mockito.mock(SplitAssignment.class);
                Mockito.when(assignment.getScanContext()).thenReturn(new ConnectorScanContext());
                ConnectorMetadata scanMetadata = Mockito.mock(ConnectorMetadata.class);
                Mockito.when(scanMetadata.getColumnHandles(session, handle)).thenReturn(Collections.emptyMap());
                Mockito.when(scanMetadata.applySnapshot(session, handle, materialized.getConnectorSnapshot()))
                        .thenReturn(handle);
                Mockito.doNothing().when(node).stop();
                Deencapsulation.setField(node, "cachedMetadata", scanMetadata);
                Deencapsulation.setField(node, "splitAssignment", assignment);
                Deencapsulation.setField(node, "streamingBatch", streaming);
                Deencapsulation.setField(node, "conjuncts", new ArrayList<Expr>());
                node.startSplit(1);
                if (streaming) {
                    Mockito.verify(assignment).finishSchedule();
                }
                Mockito.verify(client, Mockito.never()).getExistingPartitionsWithStats(
                        Mockito.eq("db"), Mockito.eq("hive_table"), Mockito.anyList(), Mockito.any());
                Mockito.verify(fs, Mockito.never()).list(Mockito.any());
            } else {
                ConnectorScanRequest request = ConnectorScanRequest.builder(handle, Collections.emptyList())
                        .requiredPartitions(requiredPartitions).build();
                List<ConnectorScanRange> ranges = new ArrayList<>();
                if (streaming) {
                    Assertions.assertFalse(PluginDrivenScanNode.shouldUseBatchMode(selected, true, true, 2));
                    Assertions.assertTrue(provider.streamingSplitEstimate(
                            session, handle, Optional.empty(), false) >= 0);
                    try (ConnectorSplitSource source = provider.streamSplits(session, request)) {
                        while (source.hasNext()) {
                            ranges.add(source.next());
                        }
                    }
                } else {
                    Assertions.assertTrue(PluginDrivenScanNode.shouldUseBatchMode(selected, true, true, 1));
                    ranges.addAll(provider.planScanForPartitionBatch(session, request, requiredPartitions));
                }
                Assertions.assertEquals(1, ranges.size());
                Assertions.assertEquals(originalPartition + "/data.parquet", ranges.get(0).getPath().orElseThrow());
            }
            livePartitions.set(initialPartitions);
            Assertions.assertEquals(expectedPartitions, materialized.getNameToPartitionItem().keySet());
            Assertions.assertEquals(expectedPartitions, materialized.getNameToLastModifiedMillis().keySet());
        } finally {
            try {
                QeProcessorImpl.INSTANCE.finishQueryCallbacks(queryId);
                statement.close();
            } finally {
                ConnectContext.remove();
                if (previousContext != null) {
                    previousContext.setThreadLocalInfo();
                }
            }
        }
    }

    private static List<HmsPartitionInfo> partitionInfos(List<String> names) {
        List<HmsPartitionInfo> partitions = new ArrayList<>();
        for (String name : names) {
            String secondValue = name.substring(name.indexOf("/q=") + 3);
            partitions.add(new HmsPartitionInfo(List.of("x", secondValue), name,
                    null, null, null, Collections.emptyMap()));
        }
        return partitions;
    }

    @SuppressWarnings("unchecked")
    private static void assertMtmvWarmupBatchMode(boolean hasMalformedPartition) {
        // SELF_MANAGE SELECT id FROM hive_table: enough valid DATE partitions to open the partition batch
        // gate, plus an HMS-created dt=not-a-date whose id rows still need to be scanned.
        List<ConnectorPartitionInfo> partitions = new ArrayList<>();
        for (int index = 0; index < THRESHOLD; index++) {
            String value = LocalDate.of(2024, 1, 1).plusDays(index).toString();
            partitions.add(new ConnectorPartitionInfo("dt=" + value, Collections.singletonMap("dt", value),
                    Collections.emptyMap(), Collections.singletonList(value), Collections.emptyList()));
        }
        if (hasMalformedPartition) {
            partitions.add(new ConnectorPartitionInfo("dt=not-a-date",
                    Collections.singletonMap("dt", "not-a-date"), Collections.emptyMap(),
                    Collections.singletonList("not-a-date"), Collections.emptyList()));
        }

        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorSession session = Mockito.mock(ConnectorSession.class);
        Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getMetadata(session)).thenReturn(metadata);
        Mockito.when(connector.getCapabilities())
                .thenReturn(Collections.singleton(ConnectorCapability.SUPPORTS_METADATA_PRELOAD));
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("hive");
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.buildConnectorSession()).thenReturn(session);
        ExternalDatabase<PluginDrivenExternalTable> db = Mockito.mock(ExternalDatabase.class);
        Mockito.when(db.getFullName()).thenReturn("db");
        Mockito.when(db.getRemoteName()).thenReturn("db");
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        Mockito.when(metadata.getTableHandle(session, "db", "hive_table")).thenReturn(Optional.of(handle));
        // Plain, nontransactional Hive has a lightweight fence rather than a data snapshot.
        ConnectorMvccSnapshot fence = ConnectorMvccSnapshot.builder().snapshotId(-1L).build();
        Mockito.when(metadata.beginQuerySnapshot(session, handle)).thenReturn(Optional.of(fence));
        Mockito.when(metadata.applySnapshot(session, handle, fence)).thenReturn(handle);
        Mockito.when(metadata.listPartitions(session, handle, Optional.empty())).thenReturn(partitions);
        Column partitionColumn = new Column("dt", Type.DATEV2);
        SchemaCacheValue schema = new PluginDrivenSchemaCacheValue(
                List.of(new Column("id", Type.INT), partitionColumn), List.of(partitionColumn), List.of("dt"));
        PluginDrivenMvccExternalTable table = new PluginDrivenMvccExternalTable(
                31L, "hive_table", "hive_table", catalog, db) {
            @Override
            protected synchronized void makeSureInitialized() {
                // No Env-backed catalog initialization in this connector unit test.
            }

            @Override
            protected Optional<SchemaCacheValue> getLatestSchemaCacheValue() {
                return Optional.of(schema);
            }

            @Override
            public boolean supportsConnectorPartitionPruning() {
                return true;
            }
        };

        // Same warmup and snapshot injection as MTMVTask.beforeMTMVRefresh, without starting a live job.
        PluginDrivenMvccSnapshot lightweight = (PluginDrivenMvccSnapshot) table.loadSnapshot(
                Optional.empty(), Optional.empty());
        PluginDrivenMvccSnapshot materialized = (PluginDrivenMvccSnapshot)
                table.materializePartitionViewForMtmv(lightweight);
        Assertions.assertTrue(materialized.isPartitionViewMaterialized());
        Assertions.assertSame(fence, materialized.getConnectorSnapshot());
        Assertions.assertEquals(THRESHOLD, materialized.getNameToPartitionItem().size());
        Assertions.assertEquals(partitions.size(), materialized.getNameToLastModifiedMillis().size());
        Assertions.assertEquals(hasMalformedPartition, materialized.isPartitionInvalid());
        Assertions.assertEquals(hasMalformedPartition ? PartitionType.UNPARTITIONED : PartitionType.LIST,
                table.getPartitionType(Optional.of(materialized)));

        ConnectContext connectContext = new ConnectContext();
        StatementContext statementContext = new StatementContext(connectContext, null);
        connectContext.setStatementContext(statementContext);
        connectContext.setThreadLocalInfo();
        try {
            statementContext.setSnapshot(new MvccTableInfo(table), materialized);
            LogicalFileScan scan = new LogicalFileScan(new RelationId(1), table, List.of("hive", "db"),
                    Collections.emptyList(), Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.of(List.of(new SlotReference("id", IntegerType.INSTANCE))));
            Assertions.assertEquals(!hasMalformedPartition,
                    scan.getSelectedPartitions().isDeferredPartitionPruning());
            Assertions.assertEquals(hasMalformedPartition, scan.getSelectedPartitions().isNotPruned());
            Assertions.assertFalse(scan.hasPartitionPredicate());

            TableIf internalTable = Mockito.mock(TableIf.class);
            Mockito.when(internalTable.needReadLockWhenPlan()).thenReturn(true);
            statementContext.getTables().put(List.of("internal", "db", "mv"), internalTable);
            statementContext.registerExternalTableForPreload(table, Optional.empty(), Optional.empty());
            statementContext.preloadDeferredScanPartitionViewsBeforeLock(true);
            Optional<Map<String, PartitionItem>> scanView = statementContext.resolveScanPartitionView(
                    table, Optional.empty(), Optional.empty(), () -> {
                        throw new AssertionError("finalization must consume the warmed scan view");
                    });
            Assertions.assertEquals(!hasMalformedPartition, scanView.isPresent());

            ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
            Mockito.when(provider.streamingSplitEstimate(Mockito.any(), Mockito.any(), Mockito.any(),
                    Mockito.anyBoolean())).thenReturn(-1L);
            Mockito.when(provider.supportsBatchScan(session, handle)).thenReturn(true);
            PluginDrivenScanNode node = streamingNode(provider);
            Deencapsulation.setField(node, "connectorSession", session);
            Deencapsulation.setField(node, "currentHandle", handle);
            TupleDescriptor desc = Deencapsulation.getField(node, "desc");
            Mockito.when(desc.getTable()).thenReturn(table);
            node.setSelectedPartitions(scan.getSelectedPartitions());
            // Drive the real no-arg finalization resolver, not just the pure SelectedPartitions helper.
            Deencapsulation.invoke(node, "materializeDeferredSelectedPartitions");
            SelectedPartitions finalized = Deencapsulation.getField(node, "selectedPartitions");
            Assertions.assertEquals(!hasMalformedPartition, node.isBatchMode());
            Assertions.assertFalse((Boolean) Deencapsulation.getField(node, "streamingBatch"));
            if (hasMalformedPartition) {
                Assertions.assertSame(SelectedPartitions.NOT_PRUNED, finalized,
                        "the malformed partition must not be excluded by startSplit's map-key batches");
                Assertions.assertNull(PluginDrivenScanNode.resolveRequiredPartitions(finalized));
            } else {
                Assertions.assertFalse(finalized.isNotPruned());
                Assertions.assertEquals(materialized.getNameToPartitionItem(), finalized.selectedPartitions);
                Assertions.assertTrue(finalized.isPruned);
                Assertions.assertFalse(finalized.hasPartitionPredicate);
                Assertions.assertEquals(materialized.getNameToPartitionItem().keySet(),
                        Set.copyOf(PluginDrivenScanNode.resolveRequiredPartitions(finalized)));
            }
            Mockito.verify(provider).supportsBatchScan(session, handle);
            Mockito.verify(metadata, Mockito.times(1)).listPartitions(session, handle, Optional.empty());
            Mockito.verify(metadata, Mockito.times(1)).beginQuerySnapshot(session, handle);
            Mockito.verify(metadata, Mockito.times(1)).applySnapshot(session, handle, fence);
        } finally {
            try {
                statementContext.close();
            } finally {
                ConnectContext.remove();
            }
        }
    }

    @Test
    public void testDisabledMvPhysicalFinalizationConsumesThePrelockedView() {
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        TableIf internalTable = Mockito.mock(TableIf.class);
        PluginDrivenExternalTable hiveExternalTable = Mockito.mock(PluginDrivenExternalTable.class);
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setEnableMaterializedViewRewrite(false);
        sessionVariable.setEnableDmlMaterializedViewRewrite(false);
        Map<String, PartitionItem> items = new LinkedHashMap<>();
        for (int index = 0; index < THRESHOLD; index++) {
            items.put("pt=" + index, Mockito.mock(PartitionItem.class));
        }
        Optional<Map<String, PartitionItem>> scanView = Optional.of(items);

        Mockito.when(connectContext.getSessionVariable()).thenReturn(sessionVariable);
        Mockito.when(internalTable.needReadLockWhenPlan()).thenReturn(true);
        Mockito.when(hiveExternalTable.getId()).thenReturn(31L);
        Mockito.when(hiveExternalTable.supportsExternalMetadataPreload()).thenReturn(true);
        Mockito.when(hiveExternalTable.supportsConnectorPartitionPruning()).thenReturn(true);
        Mockito.when(hiveExternalTable.getNameToPartitionItemsForScan(Mockito.any())).thenReturn(scanView);

        StatementContext statementContext = new StatementContext(
                connectContext, new OriginStatement("select 1", 0));
        try {
            statementContext.getTables().put(ImmutableList.of("ctl", "db", "internal"), internalTable);
            statementContext.registerExternalTableForPreload(
                    hiveExternalTable, Optional.empty(), Optional.empty());
            statementContext.preloadDeferredScanPartitionViewsBeforeLock(true);

            Optional<Map<String, PartitionItem>> consumed =
                    statementContext.resolveScanPartitionView(hiveExternalTable, Optional.empty(),
                            Optional.empty(), () -> {
                                throw new AssertionError("physical finalization must reuse the prelocked view");
                            });
            SelectedPartitions materialized = PluginDrivenScanNode.materializeDeferredSelectedPartitions(
                    SelectedPartitions.DEFERRED_PARTITION_PRUNING, consumed);

            Assertions.assertTrue(materialized.isPruned);
            Assertions.assertFalse(materialized.hasPartitionPredicate);
            Assertions.assertEquals(scanView.get().keySet(), materialized.selectedPartitions.keySet());
            Assertions.assertEquals(scanView.get().keySet(),
                    Set.copyOf(PluginDrivenScanNode.resolveRequiredPartitions(materialized)));
            Assertions.assertTrue(PluginDrivenScanNode.shouldUseBatchMode(
                    materialized, true, true, THRESHOLD));
            Mockito.verify(hiveExternalTable, Mockito.times(1)).getNameToPartitionItemsForScan(Mockito.any());
        } finally {
            statementContext.close();
        }
    }

    @Test
    public void testNoSlotsNeverBatches() {
        // No required slots (e.g. count-only) -> not batch. Pins the hasSlots guard.
        Assertions.assertFalse(PluginDrivenScanNode.shouldUseBatchMode(pruned(THRESHOLD), false, true, THRESHOLD));
    }

    @Test
    public void testConnectorWithoutBatchSupportNeverBatches() {
        // supportsBatchScan=false -> not batch. Pins the supportsBatchScan guard. (A null scan provider
        // also resolves to supportsBatchScan=false, but that mapping lives in computeBatchMode's
        // null-guard and is NOT exercised by this static-helper test — see DV-019.)
        Assertions.assertFalse(PluginDrivenScanNode.shouldUseBatchMode(pruned(THRESHOLD), true, false, THRESHOLD));
    }

    @Test
    public void testZeroThresholdDisablesBatch() {
        // num_partitions_in_batch_mode == 0 disables batch mode entirely (legacy contract). Pins the
        // `numPartitionsInBatchMode > 0` guard: with `>= 0` a zero threshold would wrongly batch.
        Assertions.assertFalse(PluginDrivenScanNode.shouldUseBatchMode(pruned(THRESHOLD), true, true, 0));
    }

    @Test
    public void testBelowThresholdDoesNotBatch() {
        // Fewer pruned partitions than the threshold -> synchronous path (small scans need no batching).
        Assertions.assertFalse(
                PluginDrivenScanNode.shouldUseBatchMode(pruned(THRESHOLD - 1), true, true, THRESHOLD));
    }

    @Test
    public void testAtThresholdBatches() {
        // size == threshold is INCLUSIVE (legacy uses >=). Pins the boundary: a `>` mutant fails here.
        Assertions.assertTrue(
                PluginDrivenScanNode.shouldUseBatchMode(pruned(THRESHOLD), true, true, THRESHOLD));
    }

    @Test
    public void testAboveThresholdBatches() {
        // The main success case: a large pruned partition set on a file-bearing, sloted, pruned table.
        Assertions.assertTrue(
                PluginDrivenScanNode.shouldUseBatchMode(pruned(THRESHOLD + 5), true, true, THRESHOLD));
    }

    // --- FIX-M3 streaming (file-count) batch flavor: computeBatchMode dispatch + numApproximateSplits ---
    // Driven on a CALLS_REAL_METHODS mock (no constructor — see class note), with the connector/desc fields
    // injected and getPushDownAggNoGroupingOp stubbed, so the real computeBatchMode wiring runs.

    /** A node whose connector exposes the given provider, with a single-slot desc + non-count agg. */
    private static PluginDrivenScanNode streamingNode(ConnectorScanPlanProvider provider) {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        // Partial nodes bypass the constructor; batch requests still inspect eligible backends.
        FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
        Mockito.when(policy.getBackends()).thenReturn(Collections.emptyList());
        Deencapsulation.setField(node, "backendPolicy", policy);
        Connector connector = Mockito.mock(Connector.class);
        // The node resolves the provider PER TABLE via getScanPlanProvider(currentHandle); a real connector
        // delegates that overload to the no-arg getter, so the mock answers the arg form (currentHandle is
        // null in this partial node, hence the null-tolerant any() matcher).
        Mockito.when(connector.getScanPlanProvider(Mockito.any())).thenReturn(provider);
        Deencapsulation.setField(node, "connector", connector);
        Deencapsulation.setField(node, "metadataRead", java.util.Optional.empty());
        // hasSlots = true (the streaming gate requires output slots). getSlots() returns ArrayList (concrete).
        TupleDescriptor desc = Mockito.mock(TupleDescriptor.class);
        ArrayList<SlotDescriptor> slots = new ArrayList<>();
        slots.add(Mockito.mock(SlotDescriptor.class));
        Mockito.when(desc.getSlots()).thenReturn(slots);
        Deencapsulation.setField(node, "desc", desc);
        // Non-count agg so countPushdown=false; sessionVariable needed by the partition fallback arg eval.
        Mockito.doReturn(TPushAggOp.NONE).when(node).getPushDownAggNoGroupingOp();
        SessionVariable sv = Mockito.mock(SessionVariable.class);
        Mockito.when(sv.getEnableExternalTableBatchMode()).thenReturn(true);
        Mockito.when(sv.getNumPartitionsInBatchMode()).thenReturn(THRESHOLD);
        Mockito.when(sv.getEnableExternalTableBatchMode()).thenReturn(true);
        Deencapsulation.setField(node, "sessionVariable", sv);
        return node;
    }

    @Test
    void disabledBatchModeSkipsBothPartitionAndStreamingProviders() {
        for (SelectedPartitions partitions : new SelectedPartitions[] {pruned(1), SelectedPartitions.NOT_PRUNED}) {
            ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
            PluginDrivenScanNode node = streamingNode(provider);
            SessionVariable defaults = new SessionVariable();
            defaults.enableExternalTableBatchMode = false;
            defaults.numPartitionsInBatchMode = 1;
            Deencapsulation.setField(node, "sessionVariable", defaults);
            Deencapsulation.setField(node, "selectedPartitions", partitions);
            Assertions.assertFalse(node.isBatchMode());
            Mockito.verifyNoInteractions(provider);
        }
    }

    @Test
    void enabledBatchModeAcceptsOnePartitionThroughTheEngineGate() {
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.supportsBatchScan(Mockito.any(), Mockito.any())).thenReturn(true);
        PluginDrivenScanNode node = streamingNode(provider);
        SessionVariable enabled = new SessionVariable();
        enabled.numPartitionsInBatchMode = 1;
        Deencapsulation.setField(node, "sessionVariable", enabled);
        Deencapsulation.setField(node, "selectedPartitions", pruned(1));
        Assertions.assertTrue(node.isBatchMode());
        Mockito.verify(provider, Mockito.never()).streamingSplitEstimate(
                Mockito.any(), Mockito.any(), Mockito.any(), Mockito.anyBoolean());
    }

    @Test
    public void testComputeBatchModePrefersStreamingWhenEstimateNonNegative() {
        // A connector that returns a non-negative streamingSplitEstimate enters the streaming flavor of batch
        // mode (before the partition-count flavor). MUTATION: dropping the `estimate >= 0` block -> falls through
        // to the partition path (false here) -> red.
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.streamingSplitEstimate(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyBoolean())).thenReturn(50L);
        PluginDrivenScanNode node = streamingNode(provider);

        Assertions.assertTrue(node.isBatchMode());
        Assertions.assertTrue((Boolean) Deencapsulation.getField(node, "streamingBatch"));
        Assertions.assertEquals(50L, (long) (Long) Deencapsulation.getField(node, "streamingSplitEstimate"));
        // numApproximateSplits then reports the streamed estimate (not the partition count).
        Assertions.assertEquals(50, node.numApproximateSplits());
    }

    @Test
    public void testComputeBatchModeFallsBackToPartitionPathWhenNoStreaming() {
        // A connector that declines streaming (estimate < 0) must NOT set the streaming flag; the node falls
        // back to the partition-count gate (false here: no pruned partitions, supportsBatchScan false). MUTATION:
        // setting streamingBatch unconditionally -> the flag would be true -> red.
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.streamingSplitEstimate(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyBoolean())).thenReturn(-1L);
        PluginDrivenScanNode node = streamingNode(provider);

        Assertions.assertFalse(node.isBatchMode());
        Assertions.assertFalse((Boolean) Deencapsulation.getField(node, "streamingBatch"));
    }

    @Test
    public void testNumApproximateSplitsStreamingCapsAtIntMax() {
        // A pathologically large matched-file count must clamp to Integer.MAX_VALUE, never overflow to a
        // negative split count (FileQueryScanNode rejects negative). MUTATION: dropping the cap -> negative -> red.
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(node, "streamingBatch", true);
        Deencapsulation.setField(node, "streamingSplitEstimate", (long) Integer.MAX_VALUE + 100L);
        Assertions.assertEquals(Integer.MAX_VALUE, node.numApproximateSplits());
    }
}
