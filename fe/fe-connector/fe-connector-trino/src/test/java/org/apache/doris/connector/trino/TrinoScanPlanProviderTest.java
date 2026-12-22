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

package org.apache.doris.connector.trino;

import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorFilterConstraint;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import io.trino.Session;
import io.trino.spi.connector.CatalogHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.transaction.IsolationLevel;
import io.trino.spi.type.IntegerType;
import io.trino.testing.TestingSession;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Tests correctness gates shared by Trino metadata and scan planning. */
public class TrinoScanPlanProviderTest {

    private static class RecordingMetadata implements ConnectorMetadata {
        private final List<Constraint> filters = new ArrayList<>();
        private final List<Long> limits = new ArrayList<>();
        private int cleanups;

        @Override
        public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(
                ConnectorSession session, ConnectorTableHandle table, Constraint constraint) {
            filters.add(constraint);
            return Optional.empty();
        }

        @Override
        public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(
                ConnectorSession session, ConnectorTableHandle table, long limit) {
            limits.add(limit);
            return Optional.empty();
        }

        @Override
        public void cleanupQuery(ConnectorSession session) {
            cleanups++;
        }
    }

    @Test
    public void testScanPushdownCalls() {
        RecordingMetadata metadata = new RecordingMetadata();
        // Stop after pushdown, before split enumeration and serialization.
        UnsupportedOperationException stop = new UnsupportedOperationException("reached split manager");
        Connector connector = new Connector() {
            @Override
            public ConnectorTransactionHandle beginTransaction(IsolationLevel level, boolean readOnly, boolean auto) {
                return new ConnectorTransactionHandle() {};
            }

            @Override
            public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transaction) {
                return metadata;
            }

            @Override
            public ConnectorSplitManager getSplitManager() {
                throw stop;
            }
        };
        TrinoDorisConnector doris = new TrinoDorisConnector(
                Map.of(TrinoCatalogProperties.CONNECTOR_NAME, "hive"), null) {
            @Override
            public Connector getTrinoConnector() {
                return connector;
            }

            @Override
            public Session getTrinoSession() {
                return TestingSession.testSession();
            }

            @Override
            public CatalogHandle getTrinoCatalogHandle() {
                return CatalogHandle.createRootCatalogHandle("test", new CatalogHandle.CatalogVersion("default"));
            }
        };
        TrinoTableHandle handle = new TrinoTableHandle("db", "t", new ConnectorTableHandle() {},
                Map.of("k", new ColumnHandle() {}), Map.of("k", new ColumnMetadata("k", IntegerType.INTEGER)));
        TrinoScanPlanProvider provider = new TrinoScanPlanProvider(doris);
        ConnectorScanRequest.Builder request = ConnectorScanRequest.builder(handle, List.of()).limit(10L);
        ConnectorColumnRef k = new ConnectorColumnRef("k", ConnectorType.of("INT"));
        ConnectorComparison eq = new ConnectorComparison(ConnectorComparison.Operator.EQ, k, ConnectorLiteral.ofInt(1));
        ConnectorComparison ne = new ConnectorComparison(ConnectorComparison.Operator.NE, k, ConnectorLiteral.ofInt(1));
        request.filter(Optional.of(new ConnectorAnd(List.of(eq, ne))));
        Assertions.assertTrue(provider.planScan(null, request.build()).isEmpty());
        Assertions.assertTrue(metadata.filters.isEmpty());
        Assertions.assertEquals(1, metadata.cleanups);

        request.filter(Optional.of(new ConnectorAnd(List.of(eq, k))));
        Assertions.assertSame(stop, Assertions.assertThrows(UnsupportedOperationException.class,
                () -> provider.planScan(null, request.build())));
        Assertions.assertTrue(metadata.filters.get(0).getSummary().isAll());
        request.filter(Optional.of(eq));
        Assertions.assertSame(stop, Assertions.assertThrows(UnsupportedOperationException.class,
                () -> provider.planScan(null, request.build())));
        Assertions.assertFalse(metadata.filters.get(1).getSummary().isAll());
        Assertions.assertTrue(metadata.limits.isEmpty());

        request.filter(Optional.empty());
        Assertions.assertSame(stop, Assertions.assertThrows(UnsupportedOperationException.class,
                () -> provider.planScan(null, request.build())));
        Assertions.assertEquals(List.of(10L), metadata.limits);
    }

    @Test
    public void testFilterPreventsSourceLimitPushdown() {
        Optional<ConnectorExpression> filter = Optional.of(ConnectorLiteral.ofBoolean(true));

        Assertions.assertFalse(TrinoScanPlanProvider.shouldApplyLimit(10L, filter));
    }

    @Test
    public void testUnfilteredScanCanPushLimit() {
        Assertions.assertTrue(TrinoScanPlanProvider.shouldApplyLimit(10L, Optional.empty()));
        Assertions.assertFalse(TrinoScanPlanProvider.shouldApplyLimit(-1L, Optional.empty()));
    }

    @Test
    public void testTrinoRejectsCastPredicatePushdown() {
        TrinoConnectorDorisMetadata metadata = new TrinoConnectorDorisMetadata(null, null, null);

        Assertions.assertFalse(metadata.supportsCastPredicatePushdown(null));
    }

    @Test
    public void testMetadataDefersFilteringUntilAfterCastGate() {
        TrinoConnectorDorisMetadata metadata = new TrinoConnectorDorisMetadata(null, null, null);
        ConnectorFilterConstraint constraint = new ConnectorFilterConstraint(ConnectorLiteral.ofBoolean(true));

        Assertions.assertFalse(metadata.applyFilter(null, null, constraint).isPresent());
    }
}
