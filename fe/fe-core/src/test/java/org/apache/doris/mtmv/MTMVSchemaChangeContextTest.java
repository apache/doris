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

package org.apache.doris.mtmv;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.TableProperty;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccTable;
import org.apache.doris.datasource.mvcc.MvccTableInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;
import org.apache.doris.nereids.trees.plans.commands.info.MTMVPartitionDefinition;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

class MTMVSchemaChangeContextTest {
    @Test
    void successfulReanalysisPreservesTaskSnapshotAndResources() throws Exception {
        verifyReanalysis(false);
    }

    @Test
    void failedReanalysisPreservesTaskSnapshotAndResources() throws Exception {
        verifyReanalysis(true);
    }

    private void verifyReanalysis(boolean fail) throws Exception {
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = new ConnectContext();
        StatementContext caller = new StatementContext(context, null);
        context.setStatementContext(caller);
        context.setThreadLocalInfo();
        AtomicInteger callerCloses = new AtomicInteger();
        AtomicInteger analysisCloses = new AtomicInteger();
        caller.getOrCreateConnectorStatementScope().computeIfAbsent(
                "task-resource", () -> (AutoCloseable) callerCloses::incrementAndGet);
        MTMVRelatedTableIf table = Mockito.mock(MTMVRelatedTableIf.class,
                Mockito.withSettings().extraInterfaces(MvccTable.class));
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        Mockito.when(table.getDatabase()).thenReturn(database);
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(table.getName()).thenReturn("events");
        Mockito.when(database.getFullName()).thenReturn("db");
        Mockito.when(catalog.getName()).thenReturn("catalog");
        MvccTableInfo tableInfo = new MvccTableInfo(table);
        MvccSnapshot captured = new MvccSnapshot() { };
        caller.setSnapshot(tableInfo, captured);
        Mockito.when(table.getPartitionColumns(Mockito.any())).thenAnswer(invocation -> {
            Assertions.assertEquals(Optional.of(captured), invocation.getArgument(0));
            return Collections.singletonList(new Column("event_date", Type.DATEV2));
        });
        MTMVPartitionInfo partition = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE, "event_date");
        partition.setPctInfos(Collections.singletonList(new BaseColInfo("event_date", new BaseTableInfo(table))));
        MTMV mv = Mockito.mock(MTMV.class);
        Mockito.when(mv.getQuerySql()).thenReturn("select 1");
        Mockito.when(mv.getMvPartitionInfo()).thenReturn(partition);
        Mockito.when(mv.getDefaultDistributionInfo()).thenReturn(new RandomDistributionInfo(1));
        Mockito.when(mv.getTableProperty()).thenReturn(new TableProperty(new HashMap<>()));
        MTMVAnalyzeQueryInfo analyzed = Mockito.mock(MTMVAnalyzeQueryInfo.class);
        AnalysisException expected = new AnalysisException("query analysis failed");
        try (MockedStatic<MTMVPlanUtil> util = Mockito.mockStatic(MTMVPlanUtil.class, Mockito.CALLS_REAL_METHODS)) {
            util.when(() -> MTMVPlanUtil.analyzeQuery(Mockito.eq(context), Mockito.anyMap(),
                    Mockito.any(MTMVPartitionDefinition.class), Mockito.any(DistributionDescriptor.class),
                    Mockito.isNull(), Mockito.anyMap(), Mockito.anyList(), Mockito.any(LogicalPlan.class),
                    Mockito.any())).thenAnswer(invocation -> {
                        // Reanalysis must reuse the materialized task pin before binding any source relation.
                        StatementContext temporary = context.getStatementContext();
                        Assertions.assertNotSame(caller, temporary);
                        Assertions.assertEquals(Optional.of(captured), temporary.getSnapshot(table));
                        temporary.setSnapshot(tableInfo, new MvccSnapshot() { });
                        temporary.getOrCreateConnectorStatementScope().computeIfAbsent(
                                "analysis-resource", () -> (AutoCloseable) analysisCloses::incrementAndGet);
                        if (fail) {
                            throw expected;
                        }
                        return analyzed;
                    });
            if (fail) {
                Assertions.assertSame(expected, Assertions.assertThrows(AnalysisException.class,
                        () -> MTMVPlanUtil.analyzeQueryWithSql(mv, context, Optional.empty())));
            } else {
                Assertions.assertSame(analyzed, MTMVPlanUtil.analyzeQueryWithSql(mv, context, Optional.empty()));
            }
            Assertions.assertSame(caller, context.getStatementContext());
            Assertions.assertEquals(0, partition.getPctColPos(table));
            Assertions.assertEquals(0, callerCloses.get());
            Assertions.assertEquals(1, analysisCloses.get());
        } finally {
            context.getStatementContext().close();
            caller.close();
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
        Assertions.assertEquals(1, callerCloses.get());
        Assertions.assertEquals(1, analysisCloses.get());
    }
}
