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

package org.apache.doris.datasource.trinoconnector.source;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.IsNullPredicate;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TableName;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.trinoconnector.TrinoConnectorExternalTable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.CatalogHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.type.IntegerType;
import io.trino.testing.TestingSession;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

public class TrinoConnectorScanNodeTest {

    @Test
    public void testLimitPushdownRequiresUnfilteredScan() {
        Assert.assertTrue(TrinoConnectorScanNode.shouldApplyLimit(10, false));
        Assert.assertFalse(TrinoConnectorScanNode.shouldApplyLimit(10, true));
        Assert.assertFalse(TrinoConnectorScanNode.shouldApplyLimit(0, false));
        Assert.assertFalse(TrinoConnectorScanNode.shouldApplyLimit(-1, false));
    }

    @Test
    public void testScanPushdownCalls() throws Exception {
        TrinoConnectorScanNode node = Mockito.mock(TrinoConnectorScanNode.class, Mockito.CALLS_REAL_METHODS);
        TrinoConnectorSource source = Mockito.mock(TrinoConnectorSource.class);
        TrinoConnectorExternalTable table = Mockito.mock(TrinoConnectorExternalTable.class);
        Connector connector = Mockito.mock(Connector.class);
        ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
        ConnectorTableHandle handle = Mockito.mock(ConnectorTableHandle.class);
        Mockito.when(source.getTargetTable()).thenReturn(table);
        Mockito.when(source.getConnector()).thenReturn(connector);
        Mockito.when(source.getConnectorMetadata()).thenReturn(metadata);
        Mockito.when(source.getTrinoConnectorTableHandle()).thenReturn(handle);
        Mockito.when(source.getTrinoSession()).thenReturn(TestingSession.testSession());
        Mockito.when(source.getCatalogHandle()).thenReturn(CatalogHandle.createRootCatalogHandle(
                "test", new CatalogHandle.CatalogVersion("default")));
        Mockito.when(table.getColumnHandleMap())
                .thenReturn(ImmutableMap.of("k", Mockito.mock(ColumnHandle.class)));
        Mockito.when(table.getColumnMetadataMap())
                .thenReturn(ImmutableMap.of("k", new ColumnMetadata("k", IntegerType.INTEGER)));
        Deencapsulation.setField(node, "source", source);
        Deencapsulation.setField(node, "desc", Mockito.mock(TupleDescriptor.class));
        Deencapsulation.setField(node, "limit", 10L);
        // Stop immediately after the real metadata pushdown calls, before split enumeration.
        UnsupportedOperationException stop = new UnsupportedOperationException("reached split manager");
        Mockito.when(connector.getSplitManager()).thenThrow(stop);

        SlotRef slot = new SlotRef(new TableName("t"), "k");
        Expr eq = new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(1, Type.INT));
        Expr ne = new BinaryPredicate(BinaryPredicate.Operator.NE, slot, new IntLiteral(1, Type.INT));
        Expr local = new IsNullPredicate(new CastExpr(Type.STRING, slot, null), false);
        Deencapsulation.setField(node, "conjuncts", ImmutableList.of(eq, local));
        node.convertPredicate();
        Assert.assertSame(stop, Assert.assertThrows(UnsupportedOperationException.class, () -> node.getSplits(1)));
        ArgumentCaptor<Constraint> filters = ArgumentCaptor.forClass(Constraint.class);
        Mockito.verify(metadata).applyFilter(Mockito.any(), Mockito.eq(handle), filters.capture());
        Assert.assertTrue(filters.getValue().getSummary().isAll());

        Deencapsulation.setField(node, "conjuncts", ImmutableList.of(eq));
        node.convertPredicate();
        Assert.assertSame(stop, Assert.assertThrows(UnsupportedOperationException.class, () -> node.getSplits(1)));
        Mockito.verify(metadata, Mockito.times(2)).applyFilter(Mockito.any(), Mockito.eq(handle), filters.capture());
        Assert.assertFalse(filters.getValue().getSummary().isAll());
        Mockito.verify(metadata, Mockito.never()).applyLimit(Mockito.any(), Mockito.any(), Mockito.anyLong());

        Deencapsulation.setField(node, "conjuncts", ImmutableList.of(eq, ne));
        node.convertPredicate();
        Assert.assertTrue(node.getSplits(1).isEmpty());
        Mockito.verify(metadata, Mockito.times(2)).applyFilter(Mockito.any(), Mockito.any(), Mockito.any());

        Deencapsulation.setField(node, "conjuncts", ImmutableList.of());
        node.convertPredicate();
        Assert.assertSame(stop, Assert.assertThrows(UnsupportedOperationException.class, () -> node.getSplits(1)));
        Mockito.verify(metadata).applyLimit(Mockito.any(), Mockito.eq(handle), Mockito.eq(10L));
    }
}
