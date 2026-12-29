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

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.FileFormatConstants;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.split.PluginDrivenSplit;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.Map;

/**
 * Guards that {@link PluginDrivenScanNode} resolves its scan plan provider PER TABLE — passing the table's
 * {@code currentHandle} to {@link Connector#getScanPlanProvider(ConnectorTableHandle)} — so a heterogeneous
 * gateway connector can route each table to the right backing scanner.
 *
 * <p><b>WHY this matters (Rule 9):</b> before this seam the node called the no-arg
 * {@code connector.getScanPlanProvider()} for every table, so one catalog could expose exactly ONE scan
 * provider. All provider look-ups now route through {@code resolveScanProvider()} keyed on the handle; a
 * mutant that drops the handle (reverts to the no-arg getter) would send an iceberg-on-HMS table to the hive
 * scanner and return wrong/empty rows. Driven on a partial ({@code CALLS_REAL_METHODS}) node with only
 * {@code connector}/{@code currentHandle} injected — the same technique as
 * {@code PluginDrivenScanNodeVerboseExplainTest}.</p>
 */
public class PluginDrivenScanNodeScanProviderSelectionTest {

    @Test
    public void mixedNativeRangesKeepParquetScannerContract() {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
        TFileScanRangeParams params = new TFileScanRangeParams();
        Deencapsulation.setField(node, "params", params);
        ConnectorScanRange scanRange = Mockito.mock(ConnectorScanRange.class);
        Mockito.when(scanRange.getSplitIdentity()).thenReturn("");
        PluginDrivenSplit split = new PluginDrivenSplit(scanRange);
        TFileRangeDesc range = new TFileRangeDesc();
        range.setFormatType(TFileFormatType.FORMAT_ORC);
        node.setScanParams(range, split);
        Assertions.assertFalse(params.isContainsNativeParquet());
        range.setFormatType(TFileFormatType.FORMAT_PARQUET);
        node.setScanParams(range, split);
        Assertions.assertTrue(params.isContainsNativeParquet());
        range.setFormatType(TFileFormatType.FORMAT_JNI);
        node.setScanParams(range, split);
        Assertions.assertTrue(params.isContainsNativeParquet());
    }

    @Test
    public void publishedProtectionRemainsStableAcrossMixedNativeFormats() {
        TFileFormatType[] protectedFormats = {TFileFormatType.FORMAT_PARQUET_PME,
                TFileFormatType.FORMAT_ORC_ENCRYPTED_DELETES, TFileFormatType.FORMAT_AVRO_ENCRYPTED};
        for (TFileFormatType initial : protectedFormats) {
            PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);
            TFileScanRangeParams params = new TFileScanRangeParams().setFormatType(TFileFormatType.FORMAT_JNI);
            Deencapsulation.setField(node, "params", params);
            ConnectorScanRange scanRange = Mockito.mock(ConnectorScanRange.class);
            Mockito.when(scanRange.getSplitIdentity()).thenReturn("");
            PluginDrivenSplit split = new PluginDrivenSplit(scanRange);
            node.setScanParams(new TFileRangeDesc().setFormatType(initial), split);
            Assertions.assertEquals(initial, params.getFormatType());
            for (TFileFormatType physical : protectedFormats) {
                TFileRangeDesc range = new TFileRangeDesc().setFormatType(physical);
                node.setScanParams(range, split);
                Assertions.assertEquals(initial, params.getFormatType(),
                        "A background lazy producer must not mutate the published protection marker");
                Assertions.assertEquals(physical, range.getFormatType(),
                        "Each range retains its physical reader independently of shared protection");
            }
        }
    }

    @Test
    public void resolvesProviderForCurrentHandle() {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);

        ConnectorTableHandle icebergHandle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorTableHandle hiveHandle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorScanPlanProvider icebergProvider = Mockito.mock(ConnectorScanPlanProvider.class);
        ConnectorScanPlanProvider hiveProvider = Mockito.mock(ConnectorScanPlanProvider.class);

        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getScanPlanProvider(icebergHandle)).thenReturn(icebergProvider);
        Mockito.when(connector.getScanPlanProvider(hiveHandle)).thenReturn(hiveProvider);
        Deencapsulation.setField(node, "connector", connector);

        // The provider is selected by whichever handle the scan currently holds (pushdown may refine it).
        Deencapsulation.setField(node, "currentHandle", icebergHandle);
        Assertions.assertSame(icebergProvider, Deencapsulation.invoke(node, "resolveScanProvider"),
                "the node must resolve the provider for the iceberg-on-HMS handle it is scanning");

        // After the handle changes the node must re-resolve to the matching provider (per-table routing),
        // not cache the first one.
        Deencapsulation.setField(node, "currentHandle", hiveHandle);
        Assertions.assertSame(hiveProvider, Deencapsulation.invoke(node, "resolveScanProvider"),
                "after the handle changes the node must resolve the matching provider (per-table routing)");
    }

    /**
     * Guards that {@link PluginDrivenScanNode#resolveScanProvider()} MEMOIZES the resolved provider for a stable
     * {@code currentHandle} so the per-split hot path ({@code getFileCompressType} / {@code getDeleteFiles}) stops
     * re-allocating a provider on every split, while still RE-RESOLVING when pushdown/pin refines the handle.
     *
     * <p><b>WHY this matters (Rule 9):</b> providers are built fresh per call (SPI contract), so before this memo
     * every split re-ran {@code connector.getScanPlanProvider(currentHandle)} plus a TCCL swap. A mutant that drops
     * the memo (resolves per call) reintroduces that O(splits) allocation; a mutant that never re-resolves sends a
     * table to a stale provider after the handle is refined. The call-count assertion pins both: exactly ONE resolve
     * per distinct handle. Same {@code CALLS_REAL_METHODS} + {@code Deencapsulation} technique as
     * {@link #resolvesProviderForCurrentHandle}.</p>
     */
    @Test
    public void memoizesProviderForStableHandleAndReResolvesOnHandleChange() {
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class, Mockito.CALLS_REAL_METHODS);

        ConnectorTableHandle icebergHandle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorTableHandle hiveHandle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorScanPlanProvider icebergProvider = Mockito.mock(ConnectorScanPlanProvider.class);
        ConnectorScanPlanProvider hiveProvider = Mockito.mock(ConnectorScanPlanProvider.class);

        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getScanPlanProvider(icebergHandle)).thenReturn(icebergProvider);
        Mockito.when(connector.getScanPlanProvider(hiveHandle)).thenReturn(hiveProvider);
        Deencapsulation.setField(node, "connector", connector);

        // Stable handle: many resolves (mirroring the per-split getFileCompressType calls) resolve ONCE.
        Deencapsulation.setField(node, "currentHandle", icebergHandle);
        for (int i = 0; i < 3; i++) {
            Assertions.assertSame(icebergProvider, Deencapsulation.invoke(node, "resolveScanProvider"),
                    "a stable handle must return the memoized provider");
        }
        Mockito.verify(connector, Mockito.times(1)).getScanPlanProvider(icebergHandle);

        // Handle refined by pushdown/pin (a NEW handle object): re-resolve exactly once for the new handle.
        Deencapsulation.setField(node, "currentHandle", hiveHandle);
        for (int i = 0; i < 2; i++) {
            Assertions.assertSame(hiveProvider, Deencapsulation.invoke(node, "resolveScanProvider"),
                    "after the handle changes the node must re-resolve to the matching provider");
        }
        Mockito.verify(connector, Mockito.times(1)).getScanPlanProvider(hiveHandle);
    }

    @Test
    public void routesHiveParquetTimezoneForCustomConnectorType() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE, "Asia/Shanghai");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getType()).thenReturn("corp_hive");
        Mockito.when(catalog.getProperties()).thenReturn(properties);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);

        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.usesHiveParquetInt96TimeZone()).thenReturn(true);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getScanPlanProvider(handle)).thenReturn(provider);

        TupleDescriptor descriptor = new TupleDescriptor(new TupleId(0));
        descriptor.setTable(table);
        PluginDrivenScanNode node = new PluginDrivenScanNode(
                new PlanNodeId(0), descriptor, false, new SessionVariable(), ScanContext.EMPTY,
                connector, Mockito.mock(ConnectorSession.class), handle);

        // The provider capability, not a hard-coded catalog type name, owns whether a custom
        // connector consumes the Hive INT96 compatibility timezone.
        Assertions.assertEquals("Asia/Shanghai",
                Deencapsulation.invoke(node, "getHiveParquetTimeZone"));
    }

    @Test
    public void connectorWithoutHiveInt96SemanticsIgnoresCatalogParquetTimezone() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE, "Asia/Shanghai");
        PluginDrivenExternalCatalog catalog = Mockito.mock(PluginDrivenExternalCatalog.class);
        Mockito.when(catalog.getType()).thenReturn("hms");
        Mockito.when(catalog.getProperties()).thenReturn(properties);
        PluginDrivenExternalTable table =
                Mockito.mock(PluginDrivenExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(table, "catalog", catalog);

        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        ConnectorScanPlanProvider provider = Mockito.mock(ConnectorScanPlanProvider.class);
        Mockito.when(provider.usesHiveParquetInt96TimeZone()).thenReturn(false);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(connector.getScanPlanProvider(handle)).thenReturn(provider);

        TupleDescriptor descriptor = new TupleDescriptor(new TupleId(0));
        descriptor.setTable(table);
        PluginDrivenScanNode node = new PluginDrivenScanNode(
                new PlanNodeId(0), descriptor, false, new SessionVariable(), ScanContext.EMPTY,
                connector, Mockito.mock(ConnectorSession.class), handle);

        // A Paimon or Iceberg table behind an HMS catalog keeps its own timestamp semantics: the catalog's Hive
        // INT96 timezone must not reach a provider that does not use it (branch-4.x #68441).
        Assertions.assertEquals("", Deencapsulation.invoke(node, "getHiveParquetTimeZone"));
    }
}
