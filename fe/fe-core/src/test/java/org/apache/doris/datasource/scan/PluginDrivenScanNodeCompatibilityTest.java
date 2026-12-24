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

import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TableSample;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.datasource.connector.converter.ConnectorComputeVariantType;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPushAggOp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Tests the mixed-version safety gate for plugin-driven Variant scans. */
public class PluginDrivenScanNodeCompatibilityTest {

    private static final int VARIANT_EXEC_VERSION = 12;

    @Test
    public void compatibilityCheckRunsOnlyAfterScanSlotsAreFinalized() throws Exception {
        ConnectContext context = new ConnectContext();
        context.setThreadLocalInfo();
        try {
            // Keep Mockito calls qualified because FE Checkstyle forbids static member imports.
            PluginDrivenScanNode node = Mockito.mock(
                    PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
            TupleDescriptor tuple = Mockito.mock(TupleDescriptor.class);
            java.util.ArrayList<org.apache.doris.analysis.SlotDescriptor> initSlots =
                    new java.util.ArrayList<>();
            initSlots.add(Mockito.mock(org.apache.doris.analysis.SlotDescriptor.class));
            Mockito.when(tuple.getSlots()).thenReturn(initSlots);
            Mockito.when(tuple.getTable()).thenReturn(Mockito.mock(TableIf.class));
            Deencapsulation.setField(node, "desc", tuple);
            Deencapsulation.setField(node, "sessionVariable", new SessionVariable());
            Deencapsulation.setField(node, "params", new TFileScanRangeParams());
            Deencapsulation.setField(node, "cachedMetadata", Mockito.mock(ConnectorMetadata.class));
            Deencapsulation.setField(node, "connector", Mockito.mock(Connector.class));
            Deencapsulation.setField(node, "connectorSession", Mockito.mock(ConnectorSession.class));
            Deencapsulation.setField(node, "backendPolicy", Mockito.mock(FederationBackendPolicy.class));
            Mockito.doNothing().when(node).initBackendPolicy();
            Mockito.doNothing().when(node).initSchemaParams();
            Mockito.doNothing().when(node).checkVariantBackendCompatibilityForCurrentScan(
                    ArgumentMatchers.any());
            Mockito.doNothing().when(node).convertPredicate();
            Mockito.doNothing().when(node).createScanRangeLocations();
            Mockito.when(node.getPathPartitionKeys()).thenReturn(Collections.emptyList());

            node.doInitialize();
            Mockito.verify(node, Mockito.never()).checkVariantBackendCompatibilityForCurrentScan(
                    ArgumentMatchers.any());

            // Nereids prunes the scan tuple between init and finalize. The compatibility fence must
            // observe this finalized payload rather than the table-wide tuple used during init.
            initSlots.clear();
            node.doFinalize();
            Mockito.verify(node).checkVariantBackendCompatibilityForCurrentScan(
                    ArgumentMatchers.any());
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void computeVariantRejectsSmoothUpgradeSourceBackend() {
        Backend backend = new Backend(7L, "127.0.0.1", 9050);
        backend.setSmoothUpgradeSrc(true);

        UserException exception = Assertions.assertThrows(UserException.class,
                () -> PluginDrivenScanNode.checkVariantBackendCompatibility(
                        true, Collections.singletonList(backend), VARIANT_EXEC_VERSION));
        Assertions.assertTrue(exception.getMessage().contains("backend 7"));
    }

    @Test
    public void compatibilityCheckIgnoresScansWithoutComputeVariant() throws UserException {
        Backend backend = new Backend(7L, "127.0.0.1", 9050);
        backend.setSmoothUpgradeSrc(true);

        PluginDrivenScanNode.checkVariantBackendCompatibility(
                false, Collections.singletonList(backend), VARIANT_EXEC_VERSION);
    }

    @Test
    public void computeVariantRejectsOldQueryWideExecutionVersion() {
        Backend backend = new Backend(8L, "127.0.0.1", 9050);

        UserException exception = Assertions.assertThrows(UserException.class,
                () -> PluginDrivenScanNode.checkVariantBackendCompatibility(
                        true, Collections.singletonList(backend), VARIANT_EXEC_VERSION - 1));
        Assertions.assertTrue(exception.getMessage().contains("execution version"));
    }

    @Test
    public void translatedScanTuplePreservesNestedComputeVariantCarrier() {
        Column column = new Column("payload",
                ArrayType.create(new ConnectorComputeVariantType(), true));
        SlotReference slot = SlotReference.fromColumn(
                StatementScopeIdGenerator.newExprId(), org.mockito.Mockito.mock(TableIf.class), column,
                Collections.emptyList());
        PlanTranslatorContext context = new PlanTranslatorContext();
        TupleDescriptor tuple = context.generateTupleDesc();
        context.createSlotDesc(tuple, slot);

        Assertions.assertTrue(PluginDrivenScanNode.projectsComputeVariant(tuple));
        Assertions.assertTrue(tuple.getSlots().get(0).getType().toThrift()
                .types.get(1).scalar_type.variant_is_v2);
    }

    @Test
    public void deferredVariantUsesTheSameBackendChecksAsTheScanTuple() throws UserException {
        TableIf table = Mockito.mock(TableIf.class);
        PlanTranslatorContext context = new PlanTranslatorContext();
        TupleDescriptor tuple = context.generateTupleDesc();
        context.createSlotDesc(tuple, SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("id", Type.INT), Collections.emptyList()));
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(node, "desc", tuple);
        Deencapsulation.setField(node, "scanContext",
                ScanContext.builder().beExecVersion(VARIANT_EXEC_VERSION - 1).build());
        Backend backend = oldBackend();
        List<Backend> backends = Collections.singletonList(backend);
        node.checkVariantBackendCompatibilityForCurrentScan(backends);

        // A late struct can retain its original column metadata after pruning the Variant field.
        StructType full = new StructType(new StructField("label", Type.STRING),
                new StructField("payload", new ConnectorComputeVariantType()));
        StructType pruned = new StructType(new StructField("label", Type.STRING));
        SlotReference info = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("info", full), Collections.emptyList());
        node.setTopnLazyMaterializedFileSlots(Collections.singletonList(
                info.withNullableAndDataType(true, DataType.fromCatalogType(pruned))));
        node.checkVariantBackendCompatibilityForCurrentScan(backends);

        // CAST(v AS STRING) runs above the fetch, so it is the type of v that crosses the BE boundary.
        SlotReference v = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table,
                new Column("v", new ConnectorComputeVariantType()), Collections.emptyList());
        node.setTopnLazyMaterializedFileSlots(Collections.singletonList(v));
        UserException version = Assertions.assertThrows(UserException.class,
                () -> node.checkVariantBackendCompatibilityForCurrentScan(backends));
        Assertions.assertTrue(version.getMessage().contains("execution version"));

        Deencapsulation.setField(node, "scanContext",
                ScanContext.builder().beExecVersion(VARIANT_EXEC_VERSION).build());
        node.checkVariantBackendCompatibilityForCurrentScan(backends);
        backend.setSmoothUpgradeSrc(true);
        UserException upgrade = Assertions.assertThrows(UserException.class,
                () -> node.checkVariantBackendCompatibilityForCurrentScan(backends));
        Assertions.assertTrue(upgrade.getMessage().contains("smooth upgrade source"));
    }

    @Test
    public void projectsComputeVariantFollowsTheEffectiveSlotType() {
        // Nested-column pruning narrows the slot type but keeps the original Column, so a scan that pruned
        // the Variant child away decodes no Variant and must not be fenced off old backends.
        // MUTATION: deciding from the slot's Column instead of its effective type -> red.
        StructType full = new StructType(
                new StructField("label", Type.STRING),
                new StructField("payload", new ConnectorComputeVariantType()));
        StructType pruned = new StructType(new StructField("label", Type.STRING));
        TupleDescriptor tuple = new TupleDescriptor(new TupleId(0));
        SlotDescriptor slot = new SlotDescriptor(new SlotId(1), tuple.getId());
        slot.setColumn(new Column("info", full));
        tuple.addSlot(slot);

        slot.setType(pruned);
        Assertions.assertFalse(PluginDrivenScanNode.projectsComputeVariant(tuple));
        slot.setType(full);
        Assertions.assertTrue(PluginDrivenScanNode.projectsComputeVariant(tuple));
    }

    @Test
    public void oldBackendAllowsOnlyFullyPrecomputedVariantCountPlans() throws UserException {
        ConnectorScanRange countRange = new ConnectorScanRange() {
            @Override
            public Map<String, String> getProperties() {
                return Collections.emptyMap();
            }

            @Override
            public long getPushDownRowCount() {
                return 42L;
            }
        };
        ConnectorScanRange dataRange = new ConnectorScanRange() {
            @Override
            public Map<String, String> getProperties() {
                return Collections.emptyMap();
            }
        };
        List<Backend> backends = Collections.singletonList(
                new Backend(9L, "127.0.0.1", 9050));
        PluginDrivenScanNode.checkVariantBackendCompatibility(
                PluginDrivenScanNode.plannedScanDecodesVariant(
                        true, true, Collections.singletonList(countRange)),
                backends, VARIANT_EXEC_VERSION - 1);

        Assertions.assertThrows(UserException.class,
                () -> PluginDrivenScanNode.checkVariantBackendCompatibility(
                        PluginDrivenScanNode.plannedScanDecodesVariant(
                                true, true, Arrays.asList(countRange, dataRange)),
                        backends, VARIANT_EXEC_VERSION - 1));
    }

    @Test
    public void sampledMetadataCountDefersVariantFenceToPlannedRanges() throws UserException {
        ConnectorScanPlanProvider provider = metadataCountProvider();
        Mockito.when(provider.supportsTableSample()).thenReturn(true);
        PluginDrivenScanNode node = metadataCountVariantNode(provider);
        node.setTableSample(new TableSample(true, 10L, 7L));

        node.checkVariantBackendCompatibilityForCurrentScan(Collections.singletonList(oldBackend()));

        Assertions.assertTrue((Boolean) Deencapsulation.getField(node, "variantCompatibilityDeferred"));
    }

    @Test
    public void metadataCountProviderCannotEnterPartitionBatchBeforeRangeProof() throws UserException {
        ConnectorScanPlanProvider provider = metadataCountProvider();
        Mockito.when(provider.streamingSplitEstimate(Mockito.any(), Mockito.any(), Mockito.any(),
                Mockito.anyBoolean())).thenReturn(-1L);
        Mockito.when(provider.supportsBatchScan(Mockito.any(), Mockito.any())).thenReturn(true);
        PluginDrivenScanNode node = metadataCountVariantNode(provider);
        Map<String, PartitionItem> partitions = new LinkedHashMap<>();
        partitions.put("pt=1", Mockito.mock(PartitionItem.class));
        Deencapsulation.setField(node, "selectedPartitions",
                new SelectedPartitions(1, partitions, true));
        SessionVariable sessionVariable = Mockito.mock(SessionVariable.class);
        Mockito.when(sessionVariable.getNumPartitionsInBatchMode()).thenReturn(1);
        Deencapsulation.setField(node, "sessionVariable", sessionVariable);

        node.checkVariantBackendCompatibilityForCurrentScan(Collections.singletonList(oldBackend()));

        Assertions.assertFalse(node.isBatchMode());
    }

    private static ConnectorScanPlanProvider metadataCountProvider() {
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.canServeMetadataOnlyCount(Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(true);
        return provider;
    }

    private static PluginDrivenScanNode metadataCountVariantNode(ConnectorScanPlanProvider provider) {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getScanPlanProvider(Mockito.any())).thenReturn(provider);
        Deencapsulation.setField(node, "connector", connector);
        Deencapsulation.setField(node, "connectorSession", Mockito.mock(ConnectorSession.class));
        Deencapsulation.setField(node, "currentHandle", new ConnectorTableHandle() { });
        Deencapsulation.setField(node, "scanContext",
                ScanContext.builder().beExecVersion(VARIANT_EXEC_VERSION).build());
        Deencapsulation.setField(node, "conjuncts", new ArrayList<>());
        Deencapsulation.setField(node, "pushDownAggNoGroupingOp", TPushAggOp.COUNT);
        Deencapsulation.setField(node, "pushDownCountSlotIds", Collections.emptyList());

        SlotDescriptor slot = Mockito.mock(SlotDescriptor.class);
        Mockito.when(slot.getType()).thenReturn(new ConnectorComputeVariantType());
        TupleDescriptor tuple = Mockito.mock(TupleDescriptor.class);
        ArrayList<SlotDescriptor> slots = new ArrayList<>();
        slots.add(slot);
        Mockito.when(tuple.getSlots()).thenReturn(slots);
        Deencapsulation.setField(node, "desc", tuple);
        return node;
    }

    private static Backend oldBackend() {
        return new Backend(10L, "127.0.0.1", 9050);
    }
}
