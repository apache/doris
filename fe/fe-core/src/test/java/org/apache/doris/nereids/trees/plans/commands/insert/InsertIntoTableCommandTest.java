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

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.doris.RemoteDorisExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.TreeNode;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSink;
import org.apache.doris.nereids.util.LogicalPlanBuilder;
import org.apache.doris.planner.DataSink;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.internal.util.collections.Sets;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

class InsertIntoTableCommandTest {
    @Mock
    private StmtExecutor stmtExecutor;

    @Mock
    private RemoteDorisExternalTable remoteDorisExternalTable;

    @Mock
    private DataSink dataSink;

    @Mock
    private PlanFragment planFragment;

    @Mock
    private OlapTable olapTable;

    @Mock
    private LogicalPlan logicalPlan;

    @BeforeEach
    public void setUp() {
        MockitoAnnotations.openMocks(this);
    }

    @Test
    void testStreamSelfReadRequiresVisibleTarget() {
        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(partition.getCommittedVersion()).thenReturn(3L);
        Mockito.when(partition.getVisibleVersion()).thenReturn(2L);
        Mockito.when(olapTable.getId()).thenReturn(46L);
        Mockito.when(olapTable.getAllPartitions()).thenReturn(List.of(partition));

        LogicalOlapScan targetScan = Mockito.mock(LogicalOlapScan.class);
        Mockito.when(targetScan.getTable()).thenReturn(olapTable);
        LogicalOlapTableStreamScan streamScan = Mockito.mock(LogicalOlapTableStreamScan.class);
        OlapTableStreamWrapper stream = Mockito.mock(OlapTableStreamWrapper.class);
        Mockito.when(streamScan.getTable()).thenReturn(stream);
        Mockito.when(stream.getOutputUpdateMap()).thenReturn(Map.of(12L, Pair.of(100L, 200L)));
        Mockito.when(logicalPlan.anyMatch(ArgumentMatchers.any())).thenAnswer(invocation ->
                invocation.<Predicate<TreeNode<Plan>>>getArgument(0).test(targetScan));
        Mockito.when(logicalPlan.<LogicalOlapTableStreamScan>collectToList(ArgumentMatchers.any()))
                .thenReturn(List.of(streamScan));

        Assertions.assertThrows(AnalysisException.class,
                () -> InsertIntoTableCommand.checkTableStreamTargetVisibility(olapTable, logicalPlan));
        Mockito.when(streamScan.isSnapshot()).thenReturn(true);
        Assertions.assertDoesNotThrow(
                () -> InsertIntoTableCommand.checkTableStreamTargetVisibility(olapTable, logicalPlan));
        Mockito.when(streamScan.isSnapshot()).thenReturn(false);
        Mockito.when(partition.getVisibleVersion()).thenReturn(3L);
        Assertions.assertDoesNotThrow(
                () -> InsertIntoTableCommand.checkTableStreamTargetVisibility(olapTable, logicalPlan));
    }

    @Test
    void testSelectInsertExecutorFactoryForRemoteTableWithArrowflightlException() {
        InsertIntoTableCommand command = new InsertIntoTableCommand(
                PlanType.INSERT_INTO_TABLE_COMMAND,
                logicalPlan,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty()
        );

        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(ctx.getConnectType()).thenReturn(ConnectContext.ConnectType.MYSQL);
        Mockito.when(ctx.getMysqlChannel()).thenReturn(null);
        Mockito.when(ctx.queryId()).thenReturn(new TUniqueId());

        NereidsPlanner planner = Mockito.mock(NereidsPlanner.class);
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        PhysicalSink physicalSink = Mockito.mock(PhysicalSink.class);
        Mockito.when(physicalPlan.children()).thenReturn(Lists.newArrayList(physicalSink));
        Mockito.when(planner.getPhysicalPlan()).thenReturn(physicalPlan);
        Mockito.when(physicalPlan.collect(ArgumentMatchers.any(Predicate.class)))
                .thenReturn(Sets.newSet(physicalSink));
        Mockito.when(planner.getFragments()).thenReturn(Lists.newArrayList(planFragment));
        Mockito.when(planFragment.getSink()).thenReturn(dataSink);
        Mockito.when(remoteDorisExternalTable.getOlapTable()).thenReturn(olapTable);

        Mockito.when(remoteDorisExternalTable.useArrowFlight()).thenReturn(true);

        Assertions.assertThrows(AnalysisException.class, () -> {
            command.selectInsertExecutorFactory(planner, ctx, stmtExecutor, remoteDorisExternalTable);
        }, "insert remote doris only support when catalog use_arrow_flight is false");
    }

    @Test
    void testSelectInsertExecutorFactoryForRemoteTableWithTxnModelException() {
        InsertIntoTableCommand command = new InsertIntoTableCommand(
                PlanType.INSERT_INTO_TABLE_COMMAND,
                logicalPlan,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty()
        );

        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(ctx.isTxnModel()).thenReturn(true);
        Mockito.when(ctx.getConnectType()).thenReturn(ConnectContext.ConnectType.MYSQL);
        Mockito.when(ctx.getMysqlChannel()).thenReturn(null);
        Mockito.when(ctx.queryId()).thenReturn(new TUniqueId());

        NereidsPlanner planner = Mockito.mock(NereidsPlanner.class);
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        PhysicalSink physicalSink = Mockito.mock(PhysicalSink.class);
        Mockito.when(physicalPlan.children()).thenReturn(Lists.newArrayList(physicalSink));
        Mockito.when(planner.getPhysicalPlan()).thenReturn(physicalPlan);
        Mockito.when(physicalPlan.collect(ArgumentMatchers.any(Predicate.class)))
                .thenReturn(Sets.newSet(physicalSink));
        Mockito.when(planner.getFragments()).thenReturn(Lists.newArrayList(planFragment));
        Mockito.when(planFragment.getSink()).thenReturn(dataSink);
        Mockito.when(remoteDorisExternalTable.getOlapTable()).thenReturn(olapTable);
        Assertions.assertThrows(AnalysisException.class, () -> {
            command.selectInsertExecutorFactory(planner, ctx, stmtExecutor, remoteDorisExternalTable);
        }, "remote olap table do not support txn model");
    }

    @Test
    void testSelectInsertExecutorFactoryForRemoteTableWithGroupCommitException() {
        InsertIntoTableCommand command = new InsertIntoTableCommand(
                PlanType.INSERT_INTO_TABLE_COMMAND,
                new LogicalPlanBuilder(logicalPlan).build(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty()
        );

        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(ctx.isTxnModel()).thenReturn(false);
        Mockito.when(ctx.isGroupCommit()).thenReturn(true);
        Mockito.when(ctx.getConnectType()).thenReturn(ConnectContext.ConnectType.MYSQL);
        Mockito.when(ctx.getMysqlChannel()).thenReturn(null);
        Mockito.when(ctx.queryId()).thenReturn(new TUniqueId());

        NereidsPlanner planner = Mockito.mock(NereidsPlanner.class);
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        PhysicalSink physicalSink = Mockito.mock(PhysicalSink.class);
        Mockito.when(physicalPlan.children()).thenReturn(Lists.newArrayList(physicalSink));
        Mockito.when(planner.getPhysicalPlan()).thenReturn(physicalPlan);
        Mockito.when(physicalPlan.collect(ArgumentMatchers.any(Predicate.class)))
                .thenReturn(Sets.newSet(physicalSink));
        Mockito.when(planner.getFragments()).thenReturn(Lists.newArrayList(planFragment));
        Mockito.when(planFragment.getSink()).thenReturn(dataSink);
        Mockito.when(remoteDorisExternalTable.getOlapTable()).thenReturn(olapTable);
        Assertions.assertThrows(AnalysisException.class, () -> {
            command.selectInsertExecutorFactory(planner, ctx, stmtExecutor, remoteDorisExternalTable);
        }, "remote olap table do not support group commit");
    }

    /**
     * A PluginDrivenExternalTable whose connector reports {@code supportsWriteBranch()==supported},
     * stubbing the catalog -> connector chain the @branch gate walks.
     */
    private static PluginDrivenExternalTable pluginTableForWriteBranch(boolean supported) {
        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        // The @branch gate now probes the per-handle capability via the table helper; stub it directly.
        Mockito.when(table.connectorSupportsWriteBranch()).thenReturn(supported);
        return table;
    }

    @Test
    void testConnectorSupportsWriteBranchForBranchCapablePluginDrivenTable() {
        // INSERT INTO t@branch: post-cutover an iceberg table is plugin-driven (generic sink, not
        // PhysicalIcebergTableSink), so the @branch guard admits it via the connector capability. Without
        // this the branch is rejected post-flip even though the connector threads it.
        // Mutation guard: dropping the production `&& !connectorSupportsWriteBranch(...)` arm or stubbing
        // the wrong capability -> branch-capable iceberg wrongly rejected -> red.
        boolean supported = Deencapsulation.invoke(InsertIntoTableCommand.class,
                "connectorSupportsWriteBranch", pluginTableForWriteBranch(true));
        Assertions.assertTrue(supported,
                "a branch-capable plugin-driven table (iceberg) must be admitted for INSERT @branch");
    }

    @Test
    void testConnectorSupportsWriteBranchForNonBranchCapableAndNonPluginTables() {
        // A plugin-driven table whose connector lacks branch support (jdbc) MUST be rejected (fail loud),
        // not silently dropped onto the default ref; a non-plugin table short-circuits via the instanceof
        // guard. Mutation guard: returning true in either case -> red.
        // Assign to a boolean local first: passing the generic Deencapsulation.invoke result straight into
        // assertFalse(..., String) would resolve to the BooleanSupplier overload (Boolean != BooleanSupplier).
        boolean nonBranchCapable = Deencapsulation.invoke(InsertIntoTableCommand.class,
                "connectorSupportsWriteBranch", pluginTableForWriteBranch(false));
        Assertions.assertFalse(nonBranchCapable,
                "a plugin-driven table whose connector lacks write-branch support must be rejected");
        boolean nonPlugin = Deencapsulation.invoke(InsertIntoTableCommand.class,
                "connectorSupportsWriteBranch", Mockito.mock(TableIf.class));
        Assertions.assertFalse(nonPlugin,
                "a non-plugin table type must NOT be treated as write-branch capable");
    }

    @Test
    void testInsertIntoTableCommandIsCancelable() {
        InsertIntoTableCommand command = new InsertIntoTableCommand(
                PlanType.INSERT_INTO_TABLE_COMMAND,
                logicalPlan,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty()
        );
        Assertions.assertInstanceOf(CancelableCommand.class, command);
    }

    @Test
    void testCancelSetsCancelledFlagAndWaitNotRunningReturnsWhenNotRunning() {
        InsertIntoTableCommand command = new InsertIntoTableCommand(
                PlanType.INSERT_INTO_TABLE_COMMAND,
                logicalPlan,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty()
        );
        // Not running yet: waitNotRunning must return immediately (bounded await on a false flag).
        command.waitNotRunning();
        command.cancel();
        // cancel() is idempotent; repeated calls must not throw.
        command.cancel();
    }

    @Test
    void testRunInternalSkipsExecutionWhenCancelled() throws Exception {
        InsertIntoTableCommand command = new InsertIntoTableCommand(
                PlanType.INSERT_INTO_TABLE_COMMAND,
                logicalPlan,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty()
        );
        command.cancel();
        // runInternal() checks isCancelled at its entry and returns without touching initPlan;
        // a cancelled command must not attempt to build an executor or begin a transaction.
        // initPlan is reached only if the check passes, so with cancel set the command must
        // return without throwing (no plan/table mocks are set up here).
        Deencapsulation.invoke(command, "runInternal", Mockito.mock(ConnectContext.class), stmtExecutor);
    }

    @Test
    void testRunConsumesPendingCancellationAndIsReusable() throws Exception {
        InsertIntoTableCommand command = new InsertIntoTableCommand(
                PlanType.INSERT_INTO_TABLE_COMMAND,
                logicalPlan,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty()
        );
        command.cancel();
        // First run consumes the pending cancel-before-run and returns without executing.
        Assertions.assertDoesNotThrow(() -> command.run(Mockito.mock(ConnectContext.class), stmtExecutor));
        // The cancelled flag was reset by the run above, so a reused command instance
        // (server-side prepared INSERT) executes again instead of silently succeeding
        // without inserting. With the mock plan, execution fails during planning.
        Assertions.assertThrows(AnalysisException.class,
                () -> command.run(Mockito.mock(ConnectContext.class), stmtExecutor));
    }

    @Test
    void testRunWithUpdateInfoMaintainsRunningFlag() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        InsertIntoTableCommand command = new BlockingInitPlanInsertCommand(entered, release);
        Thread worker = new Thread(() -> {
            try {
                command.runWithUpdateInfo(Mockito.mock(ConnectContext.class), stmtExecutor, null);
            } catch (Exception ignored) {
                // expected: the stubbed initPlan throws after the latch is released
            }
        });
        worker.start();
        Assertions.assertTrue(entered.await(10, TimeUnit.SECONDS));
        // InsertTask executes through runWithUpdateInfo: while it runs, the running flag must
        // be set so waitNotRunning() blocks until the write finishes.
        AtomicBoolean isRunning = Deencapsulation.getField(command, "isRunning");
        Assertions.assertTrue(isRunning.get());
        release.countDown();
        worker.join(10_000);
        Assertions.assertFalse(worker.isAlive());
        Assertions.assertFalse(isRunning.get());
    }

    /** initPlan blocks until released so the test can observe the running flag mid-execution. */
    private static class BlockingInitPlanInsertCommand extends InsertIntoTableCommand {
        private final CountDownLatch entered;
        private final CountDownLatch release;

        BlockingInitPlanInsertCommand(CountDownLatch entered, CountDownLatch release) {
            super(PlanType.INSERT_INTO_TABLE_COMMAND,
                    Mockito.mock(LogicalPlan.class),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    true,
                    Optional.empty());
            this.entered = entered;
            this.release = release;
        }

        @Override
        public AbstractInsertExecutor initPlan(ConnectContext ctx, StmtExecutor executor) throws Exception {
            entered.countDown();
            release.await(10, TimeUnit.SECONDS);
            throw new AnalysisException("blocking initPlan released");
        }
    }
}
