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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Table;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.sqltest.SqlTestBase;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;
import org.apache.doris.nereids.trees.plans.commands.info.MTMVPartitionDefinition;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class MTMVStatementContextLifetimeTest extends SqlTestBase {

    @Test
    public void testSuccessfulAnalysisKeepsCallerStatementResourcesOpen() throws Exception {
        assertCallerOwnsStatementResources("select * from test.T1", false);
    }

    @Test
    public void testFailedAnalysisKeepsCallerStatementResourcesOpen() throws Exception {
        assertCallerOwnsStatementResources("select *, now() from test.T1", true);
    }

    @Test
    public void testCreateCommandClosesResourcesAfterSuccessfulCreation() throws Exception {
        assertCommandOwnsStatementResources(false, false);
    }

    @Test
    public void testCreateCommandClosesResourcesAfterAnalysisFailure() throws Exception {
        assertCommandOwnsStatementResources(true, false);
    }

    @Test
    public void testCreateCommandClosesResourcesAfterCreationFailure() throws Exception {
        assertCommandOwnsStatementResources(false, true);
    }

    private void assertCallerOwnsStatementResources(String querySql, boolean analysisFails) throws Exception {
        StatementContext previous = connectContext.getStatementContext();
        StatementBase parsed = new NereidsParser().parseSQL(querySql).get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsed).getLogicalPlan();
        StatementContext statement = connectContext.getStatementContext();
        AtomicInteger beforeAnalysisCloses = new AtomicInteger();
        AtomicInteger afterAnalysisCloses = new AtomicInteger();
        try {
            statement.getOrRegisterStatementResource("before-analysis", () -> beforeAnalysisCloses::incrementAndGet);
            if (analysisFails) {
                AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                        () -> analyzeQuery(querySql, logicalPlan));
                Assertions.assertTrue(exception.getMessage().contains("nonDeterministic"));
            } else {
                MTMVAnalyzeQueryInfo analyzed = analyzeQuery(querySql, logicalPlan);
                Assertions.assertEquals(1, analyzed.getRelation().getBaseTables().size());
                Assertions.assertEquals(2, analyzed.getColumnDefinitions().size());
            }

            Table table = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test")
                    .getTableOrAnalysisException("T1");
            boolean locked = table.tryWriteLock(100, TimeUnit.MILLISECONDS);
            try {
                Assertions.assertTrue(locked, "Planning must release its table locks before analysis returns");
            } finally {
                if (locked) {
                    table.writeUnlock();
                }
            }

            Assertions.assertEquals(0, beforeAnalysisCloses.get(),
                    "Query analysis must leave the caller's statement resources open");
            statement.getOrRegisterStatementResource("after-analysis", () -> afterAnalysisCloses::incrementAndGet);
            Assertions.assertEquals(0, afterAnalysisCloses.get());
        } finally {
            statement.close();
            connectContext.setStatementContext(previous);
        }

        Assertions.assertEquals(1, beforeAnalysisCloses.get());
        Assertions.assertEquals(1, afterAnalysisCloses.get());
        statement.close();
        Assertions.assertEquals(1, beforeAnalysisCloses.get());
        Assertions.assertEquals(1, afterAnalysisCloses.get());
    }

    private void assertCommandOwnsStatementResources(boolean analysisFails, boolean creationFails) throws Exception {
        StatementContext previous = connectContext.getStatementContext();
        StatementContext statement = createStatementCtx("create materialized view mv");
        AtomicInteger beforeAnalysisCloses = new AtomicInteger();
        AtomicInteger duringAnalysisCloses = new AtomicInteger();
        AtomicInteger duringCreationCloses = new AtomicInteger();
        RuntimeException expected = new RuntimeException("command phase failed");
        CreateMTMVInfo info = Mockito.mock(CreateMTMVInfo.class);
        Env env = Mockito.mock(Env.class);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            statement.getOrRegisterStatementResource("before-analysis", () -> beforeAnalysisCloses::incrementAndGet);
            Mockito.doAnswer(invocation -> {
                Assertions.assertEquals(0, beforeAnalysisCloses.get());
                statement.getOrRegisterStatementResource("during-analysis", () -> duringAnalysisCloses::incrementAndGet);
                if (analysisFails) {
                    throw expected;
                }
                return null;
            }).when(info).analyze(connectContext);
            Mockito.doAnswer(invocation -> {
                Assertions.assertEquals(0, beforeAnalysisCloses.get());
                Assertions.assertEquals(0, duringAnalysisCloses.get());
                statement.getOrRegisterStatementResource("during-creation", () -> duringCreationCloses::incrementAndGet);
                if (creationFails) {
                    throw expected;
                }
                return null;
            }).when(env).createTable(info);

            CreateMTMVCommand command = new CreateMTMVCommand(info);
            if (analysisFails || creationFails) {
                RuntimeException actual = Assertions.assertThrows(RuntimeException.class,
                        () -> command.run(connectContext, null));
                Assertions.assertSame(expected, actual);
            } else {
                command.run(connectContext, null);
            }
            Assertions.assertEquals(1, beforeAnalysisCloses.get());
            Assertions.assertEquals(1, duringAnalysisCloses.get());
            Assertions.assertEquals(analysisFails ? 0 : 1, duringCreationCloses.get());
            statement.close();
            Assertions.assertEquals(1, beforeAnalysisCloses.get());
            Assertions.assertEquals(1, duringAnalysisCloses.get());
            Assertions.assertEquals(analysisFails ? 0 : 1, duringCreationCloses.get());
        } finally {
            statement.close();
            connectContext.setStatementContext(previous);
        }
    }

    private MTMVAnalyzeQueryInfo analyzeQuery(String querySql, LogicalPlan logicalPlan) throws Exception {
        MTMVPartitionDefinition partition = new MTMVPartitionDefinition();
        partition.setPartitionType(MTMVPartitionType.SELF_MANAGE);
        DistributionDescriptor distribution = new DistributionDescriptor(false, true, 10,
                Lists.newArrayList("id"));
        return MTMVPlanUtil.analyzeQuery(connectContext, Maps.newHashMap(), querySql, partition,
                distribution, null, Maps.newHashMap(), Lists.newArrayList(), logicalPlan);
    }
}
