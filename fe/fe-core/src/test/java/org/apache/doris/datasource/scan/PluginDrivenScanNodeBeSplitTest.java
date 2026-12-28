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

import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TableSample;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.connector.hive.HiveScanRange;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanContext;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ScanNodePropertiesResult;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.datasource.split.PluginDrivenSplit;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.filesystem.properties.FsCacheKeys;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.resource.computegroup.ComputeGroup;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TIcebergFileDesc;
import org.apache.doris.thrift.TIcebergResidualExpr;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TPlanNodeType;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TTableFormatFileDesc;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

public class PluginDrivenScanNodeBeSplitTest {
    private static final long MB = 1024L * 1024L;
    private static final AtomicLong NEXT_QUERY = new AtomicLong();

    private static final class Fixture implements AutoCloseable {
        private final TUniqueId queryId = new TUniqueId(66802, NEXT_QUERY.incrementAndGet());
        private final ConnectorSession session = Mockito.mock(ConnectorSession.class);
        private final AtomicReference<ConnectorScanRequest> planned = new AtomicReference<>();
        private final ConnectorScanPlanProvider provider;
        private Function<ConnectorScanRequest, List<ConnectorScanRange>> ranges = request -> Collections.emptyList();
        private final PluginDrivenScanNode node;

        private Fixture(SessionVariable variables) {
            ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
            provider = Mockito.mock(ConnectorScanPlanProvider.class,
                    Mockito.CALLS_REAL_METHODS);
            Mockito.when(provider.planScan(Mockito.any(), Mockito.any())).thenAnswer(invocation -> {
                planned.set(invocation.getArgument(1));
                return ranges.apply(planned.get());
            });
            Connector connector = Mockito.mock(Connector.class);
            Mockito.when(connector.getScanPlanProvider(handle)).thenReturn(provider);
            Mockito.when(session.getQueryId()).thenReturn(DebugUtil.printId(queryId));
            Mockito.when(session.getStatementScope()).thenReturn(ConnectorStatementScope.NONE);
            TupleDescriptor descriptor = new TupleDescriptor(new TupleId(0));
            TableIf table = Mockito.mock(TableIf.class);
            Mockito.when(table.getFullSchema()).thenReturn(List.of(new Column("k", Type.INT)));
            descriptor.setTable(table);
            node = new PluginDrivenScanNode(new PlanNodeId(0), descriptor, false, variables,
                    ScanContext.EMPTY, connector, session, handle);
            ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class, Mockito.CALLS_REAL_METHODS);
            Mockito.doReturn(Collections.emptyMap()).when(metadata).getColumnHandles(session, handle);
            Deencapsulation.setField(node, "cachedMetadata", metadata);
            SplitAssignment assignment = Mockito.mock(SplitAssignment.class);
            Mockito.when(assignment.getScanContext()).thenReturn(new ConnectorScanContext());
            Deencapsulation.setField(node, "splitAssignment", assignment);
            Deencapsulation.setField(node, "params", new TFileScanRangeParams());
            Deencapsulation.setField(node, "cachedPropertiesResult",
                    ScanNodePropertiesResult.of(Map.of(ScanNodePropertyKeys.FILE_FORMAT_TYPE, "parquet")));
        }

        private ConnectorColumnHandle retainCharCarrier() {
            TupleDescriptor descriptor = node.getTupleDesc();
            Column column = new Column("v", ScalarType.createCharType(8));
            SlotDescriptor slot = new SlotDescriptor(new SlotId(0), descriptor.getId());
            slot.setColumn(column);
            slot.setType(column.getType());
            descriptor.addSlot(slot);
            Mockito.when(descriptor.getTable().getFullSchema()).thenReturn(List.of(column));
            ConnectorColumnHandle carrier = Mockito.mock(ConnectorColumnHandle.class);
            ConnectorMetadata metadata = Deencapsulation.getField(node, "cachedMetadata");
            ConnectorTableHandle handle = Deencapsulation.getField(node, "currentHandle");
            Mockito.doReturn(Map.of("v", carrier)).when(metadata).getColumnHandles(session, handle);
            return carrier;
        }

        private ConnectorScanRequest batchRequest() {
            return Deencapsulation.invoke(node, "prepareBatchScan",
                    PluginDrivenScanNode.registerQueryFinishCleanup(session));
        }

        @Override
        public void close() {
            QeProcessorImpl.INSTANCE.unregisterQuery(queryId);
        }
    }

    @Test
    public void mixedRangesRequireAReaderThatUnderstandsFilters() {
        try (Fixture fixture = new Fixture(new SessionVariable())) {
            boolean seenFilter = false;
            for (boolean filtered : List.of(false, true, false)) {
                ConnectorScanRange range = new ConnectorScanRange() {
                    @Override
                    public Map<String, String> getProperties() {
                        return Collections.emptyMap();
                    }

                    @Override
                    public void populateRangeParams(TTableFormatFileDesc table, TFileRangeDesc file) {
                        file.setFormatType(TFileFormatType.FORMAT_PARQUET);
                        if (filtered) {
                            table.setIcebergParams(new TIcebergFileDesc().setResidualExpr(new TIcebergResidualExpr()));
                        }
                    }
                };
                fixture.node.setScanParams(new TFileRangeDesc(), new PluginDrivenSplit(range));
                TPlanNode plan = new TPlanNode();
                fixture.node.toThrift(plan);
                Assertions.assertEquals(filtered || seenFilter ? TPlanNodeType.FILE_SCAN_NODE_WITH_RANGE_FILTERS
                        : TPlanNodeType.FILE_SCAN_NODE, plan.getNodeType());
                seenFilter |= filtered;
            }
        }
    }

    @Test
    public void sampledNativeScansRetainLegacyFeGranularity() throws Exception {
        for (TableSample sample : List.of(new TableSample(true, 4L, 7L),
                new TableSample(false, 4 * MB, 7L))) {
            SessionVariable variables = new SessionVariable();
            variables.setFileSplitSize(16 * MB);
            try (Fixture fixture = new Fixture(variables)) {
                Mockito.when(fixture.provider.supportsTableSample()).thenReturn(true);
                fixture.ranges = request -> fileRanges(request, 16 * MB, 400 * MB);
                fixture.node.setTableSample(sample);
                List<Split> splits = fixture.node.getSplits(2);
                Assertions.assertEquals(1, splits.size());
                Assertions.assertEquals(16 * MB, splits.get(0).getLength());
                Assertions.assertEquals(-1, fixture.planned.get().getCoarseSplitSize());
                Assertions.assertFalse(fixture.planned.get().isCountPushdown());
            }
        }
    }

    @Test
    public void eagerCredentialsOverridePreparedParamsOnlyOnTheirScan() throws Exception {
        SessionVariable variables = new SessionVariable();
        variables.enableFileCache = false;
        variables.enableExternalTableBatchMode = false;
        for (boolean vend : List.of(true, false)) {
            try (Fixture fixture = new Fixture(variables)) {
                TFileScanRangeParams params = Deencapsulation.getField(fixture.node, "params");
                Map<String, String> defaults = Map.of("access", "table", "endpoint", "host");
                params.setProperties(defaults);
                fixture.ranges = request -> {
                    Assertions.assertEquals("table", params.getProperties().get("access"));
                    if (vend) {
                        request.getScanContext().setStorageCredentialOverrides(Map.of("access", "scan"));
                    }
                    return fileRanges(request, 16 * MB, 16 * MB);
                };
                Assertions.assertFalse(placeOnBackends(fixture, variables, 1).isEmpty());
                Assertions.assertEquals(vend ? "scan" : "table", params.getProperties().get("access"));
                Assertions.assertEquals("host", params.getProperties().get("endpoint"));
                Assertions.assertEquals("table", defaults.get("access"));
            }
        }
    }

    @Test
    public void eagerParquetCredentialsUseFinalS3Identity() throws Exception {
        SessionVariable variables = new SessionVariable();
        variables.enableExternalTableBatchMode = false;
        Map<String, String> effective = Map.of("AWS_ENDPOINT", "bucket.example", "AWS_ACCESS_KEY", "ak",
                "AWS_SECRET_KEY", "sk", "AWS_TOKEN", "renewed");
        for (boolean hasEndpoint : List.of(true, false)) {
            try (Fixture fixture = new Fixture(variables)) {
                TFileScanRangeParams params = Deencapsulation.getField(fixture.node, "params");
                Map<String, String> defaults = hasEndpoint
                        ? Map.of("AWS_ENDPOINT", "bucket.example", "AWS_ACCESS_KEY", "ak",
                                "AWS_SECRET_KEY", "sk", "AWS_TOKEN", "expired",
                                FsCacheKeys.FS_CACHE_KEY_PROPERTY, "old")
                        : Map.of();
                params.setProperties(defaults);
                fixture.ranges = request -> {
                    request.getScanContext().setStorageCredentialOverrides(
                            hasEndpoint ? Map.of("AWS_TOKEN", "renewed") : effective);
                    return fileRanges(request, 16 * MB, 16 * MB);
                };
                Assertions.assertFalse(placeOnBackends(fixture, variables, 1).isEmpty());
                Assertions.assertEquals(FsCacheKeys.fingerprintOf("s3", effective),
                        params.getProperties().get(FsCacheKeys.FS_CACHE_KEY_PROPERTY));
                Assertions.assertEquals(hasEndpoint ? "expired" : null, defaults.get("AWS_TOKEN"));
            }
        }
    }

    @Test
    public void synchronousCoarseRangeIsPlacedOnBothBackends() throws Exception {
        SessionVariable variables = new SessionVariable();
        variables.enableFileCache = false;
        variables.enableExternalTableBatchMode = false;
        try (Fixture fixture = new Fixture(variables)) {
            fixture.ranges = request -> fileRanges(request, 256 * MB, 400 * MB);
            List<TScanRangeLocations> locations = placeOnBackends(fixture, variables, 2);
            HashSet<Long> owners = new HashSet<>();
            List<TFileRangeDesc> files = new ArrayList<>();
            for (TScanRangeLocations location : locations) {
                owners.add(location.getLocations().get(0).getBackendId());
                files.addAll(location.getScanRange().getExtScanRange().getFileScanRange().getRanges());
            }
            Assertions.assertEquals(new HashSet<>(List.of(1L, 2L)), owners);
            files.sort(Comparator.comparingLong(TFileRangeDesc::getStartOffset));
            long nextOffset = 0;
            for (TFileRangeDesc file : files) {
                Assertions.assertEquals(nextOffset, file.getStartOffset());
                Assertions.assertEquals(400 * MB, file.getFileSize());
                Assertions.assertEquals(64 * MB, file.getTargetSplitSize());
                Assertions.assertEquals(List.of("p"), file.getColumnsFromPathKeys());
                Assertions.assertEquals(List.of("7"), file.getColumnsFromPath());
                nextOffset += file.getSize();
            }
            Assertions.assertEquals(400 * MB, nextOffset);
            Mockito.verify(fixture.provider).planScan(Mockito.any(), Mockito.any());
        }
    }

    @Test
    public void synchronousSmallFileIsSubdividedWithOneByteBeTarget() throws Exception {
        SessionVariable variables = new SessionVariable();
        variables.enableFileCache = false;
        variables.enableExternalTableBatchMode = false;
        variables.setFileSplitSizeOnBe(1);
        try (Fixture fixture = new Fixture(variables)) {
            fixture.ranges = request -> fileRanges(request, 256 * MB, 101);
            List<TFileRangeDesc> files = new ArrayList<>();
            for (TScanRangeLocations location : placeOnBackends(fixture, variables, 2)) {
                files.addAll(location.getScanRange().getExtScanRange().getFileScanRange().getRanges());
            }
            files.sort(Comparator.comparingLong(TFileRangeDesc::getStartOffset));
            Assertions.assertEquals(2, files.size());
            Assertions.assertEquals(0, files.get(0).getStartOffset());
            Assertions.assertEquals(50, files.get(0).getSize());
            Assertions.assertEquals(50, files.get(1).getStartOffset());
            Assertions.assertEquals(51, files.get(1).getSize());
            for (TFileRangeDesc file : files) {
                Assertions.assertEquals(101, file.getFileSize());
                Assertions.assertEquals(1, file.getTargetSplitSize());
                Assertions.assertEquals(List.of("p"), file.getColumnsFromPathKeys());
                Assertions.assertEquals(List.of("7"), file.getColumnsFromPath());
            }
        }
    }

    @Test
    public void backendPlacementKeepsAmplePlansCoarseAndBoundsSmallPlans() throws Exception {
        // backend count, file size in MiB, file count, max split count, resulting FE range count
        for (int[] scenario : new int[][] {{2, 400, 3, 100000, 3}, {1, 400, 1, 100000, 1},
                {2, 400, 1, 1, 1}, {8, 400, 1, 2, 2}, {8, 100, 1, 100000, 1},
                {8, 128, 1, 100000, 2}, {3, 401, 1, 100000, 3}}) {
            SessionVariable variables = new SessionVariable();
            variables.enableFileCache = false;
            variables.enableExternalTableBatchMode = false;
            variables.setMaxFileSplitNum(scenario[3]);
            try (Fixture fixture = new Fixture(variables)) {
                fixture.ranges = request -> {
                    List<ConnectorScanRange> ranges = new ArrayList<>();
                    for (int i = 0; i < scenario[2]; i++) {
                        ranges.addAll(fileRanges(request, 256 * MB, scenario[1] * MB,
                                "s3://bucket/file-" + i + ".parquet"));
                    }
                    return ranges;
                };
                List<TScanRangeLocations> locations = placeOnBackends(fixture, variables, scenario[0]);
                Assertions.assertEquals(scenario[4], locations.size());
                Assertions.assertEquals(512 * MB, fixture.planned.get().getCoarseSplitSize());
                long totalBytes = 0;
                for (TScanRangeLocations location : locations) {
                    for (TFileRangeDesc file : location.getScanRange().getExtScanRange()
                            .getFileScanRange().getRanges()) {
                        Assertions.assertTrue(file.getSize() >= 64 * MB);
                        totalBytes += file.getSize();
                    }
                }
                Assertions.assertEquals((long) scenario[1] * MB * scenario[2], totalBytes);
                Mockito.verify(fixture.provider).planScan(Mockito.any(), Mockito.any());
            }
        }
    }

    @Test
    public void placementDoesNotSubdivideUnsupportedOrPrecomputedRanges() throws Exception {
        for (String format : List.of("parquet", "orc", "jni")) {
            for (boolean supported : new boolean[] {false, true}) {
                for (long rowCount : new long[] {-1, 42}) {
                    SessionVariable variables = new SessionVariable();
                    variables.enableFileCache = false;
                    variables.enableExternalTableBatchMode = false;
                    try (Fixture fixture = new Fixture(variables)) {
                        ConnectorScanRange range = Mockito.mock(ConnectorScanRange.class,
                                Mockito.CALLS_REAL_METHODS);
                        Mockito.when(range.getPath()).thenReturn(Optional.of("s3://bucket/data"));
                        Mockito.when(range.getLength()).thenReturn(400 * MB);
                        Mockito.when(range.getFileSize()).thenReturn(400 * MB);
                        Mockito.when(range.getFileFormat()).thenReturn(format);
                        Mockito.when(range.getPushDownRowCount()).thenReturn(rowCount);
                        Mockito.when(range.supportsBeSplitRefinement()).thenReturn(supported);
                        fixture.ranges = request -> List.of(range);
                        List<TScanRangeLocations> locations = placeOnBackends(fixture, variables, 2);
                        Assertions.assertEquals(supported && rowCount < 0 && !"jni".equals(format) ? 2 : 1,
                                locations.size());
                    }
                }
            }
        }
    }

    @Test
    public void splitCopiesRetainConnectorMetadataAndProportionalWeight() {
        ConnectorScanRange range = HiveScanRange.builder().path("s3://bucket/data.parquet")
                .start(100 * MB).length(400 * MB).fileSize(500 * MB).modificationTime(17)
                .partitionValues(Map.of("p", "7")).build();
        PluginDrivenSplit parent = new PluginDrivenSplit(range);
        parent.setSelfSplitWeight(400 * MB);
        parent.setTargetSplitSize(512 * MB);
        PluginDrivenSplit child = parent.withRange(300 * MB, 200 * MB);
        Assertions.assertSame(range, child.getConnectorScanRange());
        Assertions.assertSame(parent.getPath(), child.getPath());
        Assertions.assertEquals(300 * MB, child.getStart());
        Assertions.assertEquals(200 * MB, child.getLength());
        Assertions.assertEquals(500 * MB, child.getFileLength());
        Assertions.assertEquals(17, child.getModificationTime());
        Assertions.assertEquals(List.of("7"), child.getPartitionValues());
        Assertions.assertEquals(200 * MB, child.getSelfSplitWeight());
        Assertions.assertEquals(512 * MB, child.getTargetSplitSize());
        Assertions.assertEquals(400 * MB, parent.getLength());
    }

    private static List<TScanRangeLocations> placeOnBackends(Fixture fixture, SessionVariable variables,
            int backendCount) throws Exception {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        context.setSessionVariable(variables);
        ComputeGroup group = Mockito.mock(ComputeGroup.class);
        List<Backend> backends = new ArrayList<>();
        for (int i = 1; i <= backendCount; i++) {
            Backend backend = new Backend(i, "192.0.2." + i, 9050);
            backend.setAlive(true);
            backends.add(backend);
        }
        Mockito.when(group.getBackendList()).thenReturn(backends);
        context.setComputeGroup(group);
        context.setThreadLocalInfo();
        try {
            Deencapsulation.setField(fixture.node, "backendPolicy",
                    new FederationBackendPolicy(NodeSelectionStrategy.ROUND_ROBIN));
            fixture.node.initBackendPolicy();
            fixture.node.createScanRangeLocations();
            return fixture.node.getScanRangeLocations(0);
        } finally {
            ConnectContext.remove();
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

    private static List<ConnectorScanRange> fileRanges(ConnectorScanRequest request, long legacySize, long size) {
        return fileRanges(request, legacySize, size, "s3://bucket/two-level.parquet");
    }

    private static List<ConnectorScanRange> fileRanges(ConnectorScanRequest request, long legacySize,
            long size, String path) {
        long target = request.getCoarseSplitSize() > 0 ? request.getCoarseSplitSize() : legacySize;
        List<ConnectorScanRange> ranges = new ArrayList<>();
        for (long offset = 0; offset < size; offset += target) {
            ranges.add(HiveScanRange.builder().path(path)
                    .start(offset).length(Math.min(target, size - offset)).fileSize(size)
                    .modificationTime(17).partitionValues(Map.of("p", "7")).build());
        }
        return ranges;
    }

    @Test
    public void synchronousAndStreamingRequestsUseActualNodeSerialLimit() throws Exception {
        SessionVariable variables = new SessionVariable();
        variables.enableAdaptivePipelineTaskSerialReadOnLimit = true;
        try (Fixture fixture = new Fixture(variables)) {
            fixture.node.getSplits(1);
            Assertions.assertEquals(512L << 20, fixture.planned.get().getCoarseSplitSize());
            Assertions.assertEquals(512L << 20, fixture.batchRequest().getCoarseSplitSize());
            fixture.node.setLimit(1);
            fixture.node.getSplits(1);
            Assertions.assertEquals(-1, fixture.planned.get().getCoarseSplitSize());
            Assertions.assertEquals(-1, fixture.batchRequest().getCoarseSplitSize());
            fixture.node.setLimit(-1);
            variables.maxFileScannersConcurrency = 1;
            fixture.node.getSplits(1);
            Assertions.assertEquals(-1, fixture.planned.get().getCoarseSplitSize());
            Assertions.assertEquals(-1, fixture.batchRequest().getCoarseSplitSize());
        }
    }

    @Test
    public void countOnlyCarrierSemanticsReachRealEagerAndBatchRequests() throws Exception {
        for (boolean sampled : List.of(false, true)) {
            try (Fixture fixture = new Fixture(new SessionVariable())) {
                ConnectorColumnHandle carrier = fixture.retainCharCarrier();
                fixture.node.setPushDownAggNoGrouping(TPushAggOp.COUNT);
                fixture.node.setPushDownCountSlotIds(List.of());
                if (sampled) {
                    Mockito.when(fixture.provider.supportsTableSample()).thenReturn(true);
                    fixture.node.setTableSample(new TableSample(true, 4L, 7L));
                }
                fixture.node.getSplits(1);
                ConnectorScanRequest eager = fixture.planned.get();
                Assertions.assertEquals(List.of(carrier), eager.getColumns());
                Assertions.assertTrue(eager.isCountStarOnly());
                Assertions.assertEquals(!sampled, eager.isCountPushdown());
                ConnectorScanRequest batch = fixture.batchRequest();
                Assertions.assertEquals(List.of(carrier), batch.getColumns());
                Assertions.assertTrue(batch.isCountStarOnly());
                Assertions.assertFalse(batch.isCountPushdown());

                fixture.node.setPushDownCountSlotIds(List.of(new SlotId(0)));
                fixture.node.getSplits(1);
                Assertions.assertFalse(fixture.planned.get().isCountStarOnly());
                Assertions.assertFalse(fixture.batchRequest().isCountStarOnly());
                fixture.node.setPushDownCountSlotIds(List.of());
                fixture.node.getConjuncts().add(new BoolLiteral(true));
                fixture.node.getSplits(1);
                Assertions.assertFalse(fixture.planned.get().isCountStarOnly());
                Assertions.assertFalse(fixture.batchRequest().isCountStarOnly());
            }
        }
    }

    @Test
    public void explainUsesResidualStateAfterPredicatePruning() throws Exception {
        try (Fixture fixture = new Fixture(new SessionVariable())) {
            fixture.node.setLimit(5);
            List<Expr> predicates = new ArrayList<>(List.of(new BoolLiteral(true), new BoolLiteral(false)));
            Deencapsulation.setField(fixture.node, "conjuncts", predicates);
            Deencapsulation.setField(fixture.node, "cachedPropertiesResult",
                    ScanNodePropertiesResult.withPushdownTracking(
                            Map.of(ScanNodePropertyKeys.FILE_FORMAT_TYPE, "parquet"), Set.of(1)));
            Deencapsulation.invoke(fixture.node, "pruneConjunctsFromNodeProperties");
            Assertions.assertEquals(1, predicates.size());
            AtomicReference<Map<String, String>> explained = new AtomicReference<>();
            Mockito.doAnswer(invocation -> {
                explained.set(invocation.getArgument(2));
                return null;
            }).when(fixture.provider).appendExplainInfo(Mockito.any(), Mockito.any(), Mockito.any());
            fixture.node.getNodeExplainString("", TExplainLevel.NORMAL);
            Assertions.assertNotNull(explained.get());
            Assertions.assertEquals("false", explained.get().get(ScanNodePropertyKeys.SYNTHETIC_ALL_CONJUNCTS_PUSHED));
            Assertions.assertEquals(1, predicates.size());
        }
    }

    @Test
    public void metadataCountBatchKeepsLegacyPlanningHint() throws Exception {
        try (Fixture fixture = new Fixture(new SessionVariable())) {
            fixture.node.setPushDownAggNoGrouping(TPushAggOp.COUNT);
            fixture.node.setPushDownCountSlotIds(Collections.emptyList());
            Assertions.assertEquals(-1, fixture.batchRequest().getCoarseSplitSize());
        }
    }

    @Test
    public void finalConnectorFormatAndCapabilityControlTheCoalescingTarget() throws Exception {
        try (Fixture fixture = new Fixture(new SessionVariable())) {
            TFileScanRangeParams params = new TFileScanRangeParams();
            params.setFormatType(TFileFormatType.FORMAT_JNI);
            Deencapsulation.setField(fixture.node, "params", params);
            for (boolean supported : new boolean[] {false, true}) {
                for (TFileFormatType format : new TFileFormatType[] {
                        TFileFormatType.FORMAT_PARQUET, TFileFormatType.FORMAT_PARQUET_PME,
                        TFileFormatType.FORMAT_ORC, TFileFormatType.FORMAT_JNI}) {
                    ConnectorScanRange range = new ConnectorScanRange() {
                        @Override
                        public Map<String, String> getProperties() {
                            return Collections.emptyMap();
                        }

                        @Override
                        public Optional<String> getPath() {
                            return Optional.of("file:///tmp/two-level.parquet");
                        }

                        @Override
                        public boolean supportsBeSplitRefinement() {
                            return supported;
                        }

                        @Override
                        public void populateRangeParams(TTableFormatFileDesc table, TFileRangeDesc file) {
                            file.setFormatType(format);
                        }
                    };
                    TScanRangeLocations locations = Deencapsulation.invoke(fixture.node, "splitToScanRange",
                            new Backend(1, "127.0.0.1", 9050), Collections.emptyMap(), new PluginDrivenSplit(range),
                            Collections.emptyList(), true);
                    TFileRangeDesc file = locations.getScanRange().getExtScanRange()
                            .getFileScanRange().getRanges().get(0);
                    Assertions.assertEquals(supported && format != TFileFormatType.FORMAT_JNI,
                            file.isSetTargetSplitSize());
                    if (file.isSetTargetSplitSize()) {
                        Assertions.assertEquals(64L << 20, file.getTargetSplitSize());
                    }
                }
            }
        }
    }
}
