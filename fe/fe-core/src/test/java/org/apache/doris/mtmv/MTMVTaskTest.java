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
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.job.common.TaskStatus;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.job.extensions.mtmv.MTMVTask.MTMVTaskTriggerMode;
import org.apache.doris.job.extensions.mtmv.MTMVTaskContext;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVRefreshState;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVRefreshEnum.RefreshMethod;
import org.apache.doris.mtmv.ivm.IvmFailureClassifier;
import org.apache.doris.mtmv.ivm.IvmFailureReason;
import org.apache.doris.mtmv.ivm.IvmIncrRefreshContext;
import org.apache.doris.mtmv.ivm.IvmIncrRefreshManager;
import org.apache.doris.mtmv.ivm.IvmIncrRefreshResult;
import org.apache.doris.mtmv.ivm.IvmInfo;
import org.apache.doris.mtmv.ivm.IvmPlanSignGenerator;
import org.apache.doris.mtmv.ivm.IvmPlanSignature;
import org.apache.doris.mtmv.ivm.IvmRefreshFailureStage;
import org.apache.doris.mtmv.ivm.IvmRefreshMethod;
import org.apache.doris.mtmv.ivm.IvmRewriteResult;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.CreateMTMVCommand;
import org.apache.doris.nereids.trees.plans.commands.UpdateMvByPartitionCommand;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo.RefreshMode;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;
import org.apache.doris.thrift.TRow;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;

public class MTMVTaskTest {
    private String poneName = "p1";
    private String ptwoName = "p2";
    private List<String> allPartitionNames = Lists.newArrayList(poneName, ptwoName);
    private MTMVRelation relation = new MTMVRelation(Sets.newHashSet(), Sets.newHashSet(), Sets.newHashSet(),
            Sets.newHashSet(), Sets.newHashSet());

    private MTMV mtmv = Mockito.mock(MTMV.class);
    private MTMVPartitionInfo mtmvPartitionInfo = Mockito.mock(MTMVPartitionInfo.class);
    private MTMVRefreshInfo mtmvRefreshInfo = Mockito.mock(MTMVRefreshInfo.class);
    private MockedStatic<MTMVUtil> mtmvUtilStatic;
    private MockedStatic<MTMVPartitionUtil> mtmvPartitionUtilStatic;
    private static final String COMPUTE_GROUP = "ComputeGroup";

    @BeforeEach
    public void setUp()
            throws NoSuchMethodException, SecurityException, AnalysisException, DdlException, MetaNotFoundException {

        mtmvUtilStatic = Mockito.mockStatic(MTMVUtil.class);
        mtmvPartitionUtilStatic = Mockito.mockStatic(MTMVPartitionUtil.class);

        mtmvUtilStatic.when(() -> MTMVUtil.getMTMV(Mockito.anyLong(), Mockito.anyLong())).thenReturn(mtmv);

        Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet(poneName, ptwoName));

        Mockito.when(mtmv.getMvPartitionInfo()).thenReturn(mtmvPartitionInfo);

        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.FOLLOW_BASE_TABLE);

        // mtmvPartitionUtil.getPartitionsIdsByNames(mtmv, Lists.newArrayList(poneName));
        // minTimes = 0;
        // result = poneId;

        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isMTMVSync(Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class), Mockito.nullable(Set.class))).thenReturn(true);

        Mockito.when(mtmv.getRefreshInfo()).thenReturn(mtmvRefreshInfo);
        Mockito.when(mtmv.getIvmInfo()).thenReturn(new IvmInfo());

        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.COMPLETE);

        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(true);
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus());
        // Sane defaults for the epoch state: no partition needs a rebuild unless a case says so. The
        // routing reads the states themselves, so a case that wants a rebuild gives it a state whose
        // requirement is ahead of what it holds. What the escalation reads is the MV's own verdict over
        // those states (MTMVTest covers it), so a case that wants it stubs the verdict.
        Mockito.when(mtmv.getPartitionStates()).thenReturn(Collections.emptyMap());
        Mockito.when(mtmv.allPartitionsNeedRebuild()).thenReturn(false);
    }

    @AfterEach
    public void tearDown() {
        mtmvUtilStatic.close();
        mtmvPartitionUtilStatic.close();
    }

    @Test
    public void testGenerateRefreshModeDistinguishesFullAndPartialScope() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        Object complete = Deencapsulation.invoke(task, "generateRefreshMode", allPartitionNames);
        Object partial = Deencapsulation.invoke(task, "generateRefreshMode", Lists.newArrayList(poneName));
        Object differentPartitions = Deencapsulation.invoke(
                task, "generateRefreshMode", Lists.newArrayList(poneName, "p3"));

        Assertions.assertEquals(MTMVTask.MTMVTaskRefreshMode.COMPLETE, complete);
        Assertions.assertEquals(MTMVTask.MTMVTaskRefreshMode.PARTIAL, partial);
        Assertions.assertEquals(MTMVTask.MTMVTaskRefreshMode.PARTIAL, differentPartitions);
    }

    /**
     * An epoch a batch captures is clamped to the one the routing decision saw.
     *
     * <p>An invalidation that lands between that decision and the batch's read raises the partition's
     * requirement above what the batch is about to read; recording what it read would describe the data as
     * current, and the delta this refresh applies cannot remove the rows the invalidation made unusable.
     * Recording the planned value leaves the partition dirty, so the next refresh rebuilds it.
     */
    @Test
    public void testCapturedEpochIsClampedToTheOneTheRoutingDecisionSaw() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        // The routing decided on p1 at epoch 2, and an invalidation raised it to 5 before the read.
        Deencapsulation.setField(task, "ivmPlannedEpochs", Maps.newHashMap(Map.of(poneName, 2L)));
        Deencapsulation.invoke(task, "commitCapturedEpochs", Maps.newHashMap(Map.of(poneName, 5L)));

        Assertions.assertEquals(Map.of(poneName, 2L), Deencapsulation.getField(task, "ivmCapturedEpochs"));

        // A partition no routing decision named keeps what the batch read: there is no ceiling to clamp to.
        MTMVTask unnamed = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.invoke(unnamed, "commitCapturedEpochs", Maps.newHashMap(Map.of(ptwoName, 7L)));

        Assertions.assertEquals(Map.of(ptwoName, 7L), Deencapsulation.getField(unnamed, "ivmCapturedEpochs"));
    }

    /**
     * A partition refresh raises the requirement of the parts of its scope that name none, and is clamped to
     * what it raised.
     *
     * <p>Without the raise, a refresh that dies between the two halves of an overwrite -- the rows committed
     * into temporary partitions, the swap not run -- leaves the live partitions holding what they had while
     * the streams its read consumed are advanced, and nothing says so. Without the clamp moving with it, the
     * partition stays dirty after the replacement that met the requirement, and every refresh rebuilds it
     * again.
     */
    @Test
    public void testAPartitionRefreshRaisesTheRequirementItIsClampedTo() {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        // An earlier attempt planned both partitions; the requirement this phase raises is above what it saw.
        Deencapsulation.setField(task, "ivmPlannedEpochs", Maps.newHashMap(Map.of(poneName, 2L, ptwoName, 2L)));
        Mockito.when(mtmv.raiseRebuildRequirement(Mockito.any())).thenReturn(Map.of(poneName, 5L));

        Deencapsulation.invoke(task, "raiseRequirementForRefreshScope", allPartitionNames);

        // The partition that was raised is clamped to what it now names; the one that was not keeps the
        // value the routing decision saw, which is what keeps a later invalidation from being recorded.
        Assertions.assertEquals(Map.of(poneName, 5L, ptwoName, 2L),
                Deencapsulation.getField(task, "ivmPlannedEpochs"));

        Deencapsulation.invoke(task, "commitCapturedEpochs", Maps.newHashMap(Map.of(poneName, 5L)));
        Assertions.assertEquals(Map.of(poneName, 5L), Deencapsulation.getField(task, "ivmCapturedEpochs"));
    }

    /**
     * A plain MV has no epoch to raise: its refresh is planned by the sync criterion until its snapshots are
     * published, and a requirement recorded for it would never be met by a write-back that only IVM records.
     */
    @Test
    public void testAPlainMvRaisesNoRequirement() {
        Mockito.when(mtmv.isIvm()).thenReturn(false);
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        Deencapsulation.invoke(task, "raiseRequirementForRefreshScope", allPartitionNames);

        Assertions.assertTrue(((Map<?, ?>) Deencapsulation.getField(task, "ivmPlannedEpochs")).isEmpty());
        Mockito.verify(mtmv, Mockito.never()).raiseRebuildRequirement(Mockito.any());
    }

    /**
     * A PARTITIONS request that may not fall back is not widened by an invalidated baseline.
     *
     * <p>What the invalidation needs rebuilt is not what the request names -- it covers partitions partition
     * sync has not created yet -- so refreshing the named ones would leave the MV in SCHEMA_CHANGE with rows
     * nothing rebuilt, and widening to COMPLETE would rebuild partitions the caller deliberately kept out.
     * The forms whose scope already includes a whole-MV rebuild are the ones that can answer it.
     */
    @Test
    public void testAStrictPartitionsRefreshIsRefusedRatherThanWidened() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus(MTMVState.SCHEMA_CHANGE, "invalidated"));
        MTMVTask task = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.PARTITIONS, false, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");

        JobException exception = Assertions.assertThrows(JobException.class,
                () -> Deencapsulation.invoke(task, "buildAttempts", request, false));

        Assertions.assertTrue(exception.getMessage().contains("PARTITIONS FALLBACK"), exception.getMessage());

        // The same request with fallback allowed reaches the COMPLETE its scope already carries.
        MTMVTask fallbackTask = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.PARTITIONS, true, null));
        Object fallbackRequest = Deencapsulation.invoke(fallbackTask, "resolveRefreshRequest");

        Assertions.assertEquals(Lists.newArrayList("COMPLETE"),
                toNames((List<?>) Deencapsulation.invoke(fallbackTask, "buildAttempts", fallbackRequest, false)));
    }

    /**
     * The captured epochs are handed out as a copy: a caller writing through the getter would be editing
     * what the task publishes, and a STOP publishes while the executing worker may still be merging into
     * the map the caller would be iterating.
     */
    @Test
    public void testCapturedEpochsAreHandedOutAsACopy() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        task.getIvmCapturedEpochs().put(poneName, 3L);

        Assertions.assertTrue(((Map<?, ?>) Deencapsulation.getField(task, "ivmCapturedEpochs")).isEmpty());
    }

    /**
     * A task read back from the journal carries no captured epochs: the field is transient, so gson leaves
     * it null and the constructor that would have initialized it never runs. A replay applies the states
     * the record carries instead, so the getter has to answer for that case rather than throw.
     */
    @Test
    public void testCapturedEpochsOfATaskReadBackFromTheJournalAreEmpty() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "ivmCapturedEpochs", null);

        Assertions.assertTrue(task.getIvmCapturedEpochs().isEmpty());
    }

    /**
     * The snapshots a result publishes are handed over as a copy, for the reason the epochs are: a STOP
     * publishes from the cancel thread and {@code cancel(false)} does not wait for the execution to stop, so
     * the map the result is built from can still gain the batches the worker commits afterwards -- and the
     * record is written out asynchronously, so they would be replayed as entries this result never applied.
     */
    @Test
    public void testTheSnapshotsHandedOverAreNotTheMapTheWorkerKeepsFilling() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Map<String, MTMVRefreshPartitionSnapshot> live = Maps.newConcurrentMap();
        Deencapsulation.setField(task, "partitionSnapshots", live);
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("db1");
        Mockito.when(mtmv.getName()).thenReturn("mv1");
        Env env = Mockito.mock(Env.class);
        ArgumentCaptor<Map<String, MTMVRefreshPartitionSnapshot>> published =
                ArgumentCaptor.forClass(Map.class);

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            Deencapsulation.invoke(task, "after");
        }

        Mockito.verify(env).addMTMVTaskResult(Mockito.any(), Mockito.same(task), Mockito.any(), published.capture());
        // A batch the worker commits after the stop: it merges into the map the task holds, and must not
        // reach the result that was already built from it.
        live.put(poneName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        Assertions.assertTrue(published.getValue().isEmpty());
    }

    /**
     * The rebuilt-partition count is an IVM diagnostic, and a plain MV reaches the COMPLETE success path
     * through an ordinary AUTO refresh -- where rebuilding is what the refresh does, not a side effect of an
     * invalidated baseline.
     */
    @Test
    public void testANonIvmRefreshReportsNoRebuiltPartitions() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(false);
        MTMVTask task = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.AUTO, false, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");

        Deencapsulation.invoke(task, "recordRebuiltPartitions", request);

        Assertions.assertEquals(0, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));
    }

    /**
     * The count is what the refresh has replaced, so it is read from the same accumulator the task reports
     * its progress with. That accumulator is created by the first phase that reports one, which leaves the
     * attempt that reports before any phase has: a whole-MV refresh of an MV with nothing to refresh, and
     * one the stream reconciliation threw out of, both report on a task that has committed nothing. That is
     * no partitions, and it must read as zero where the refresh is reported rather than throw there.
     */
    @Test
    public void testARefreshThatReplacedNothingReportsNoRebuiltPartitions() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        MTMVTask task = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.AUTO, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        Assertions.assertNull(Deencapsulation.getField(task, "completedPartitions"));

        Deencapsulation.invoke(task, "recordRebuiltPartitions", request);

        Assertions.assertEquals(0, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));
    }

    /**
     * And the count is what committed, not what was planned: the accumulator grows as batches commit, so a
     * rebuild that replaced one of its partitions and failed on the next reports one.
     */
    @Test
    public void testTheRebuiltCountFollowsThePartitionsThatCommitted() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        MTMVTask task = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.AUTO, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        Deencapsulation.invoke(task, "recordRefreshCompleted", Lists.newArrayList(poneName));

        Deencapsulation.invoke(task, "recordRebuiltPartitions", request);

        Assertions.assertEquals(1, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));

        // A later attempt that replaced both keeps the larger count rather than the last one it read.
        Deencapsulation.invoke(task, "recordRefreshCompleted", Lists.newArrayList(poneName, ptwoName));
        Deencapsulation.invoke(task, "recordRebuiltPartitions", request);

        Assertions.assertEquals(2, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));
    }

    /**
     * A retry that synchronized partitions has to be judged again: alignment gives a partition it creates
     * {@code {0, 1}} -- behind its requirement -- and the routing decision was taken before it existed.
     * Without the fresh read the retried attempt would hand it to the delta path with no ceiling to be
     * clamped against, and its capture is all that path can produce: the partition would be recorded as
     * caught up while it has never received a baseline.
     */
    @Test
    public void testRetryAdoptsThePartitionsAlignmentCreated() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        // The routing saw p1 as caught up at epoch 2; p2 is what the retry's alignment added, and
        // alignment gives a partition it creates {0, 1}.
        Deencapsulation.setField(task, "ivmPlannedEpochs", Maps.newHashMap(Map.of(poneName, 2L)));
        Mockito.when(mtmv.getPartitionStates()).thenReturn(Maps.newHashMap(Map.of(
                poneName, new MTMVPartitionState(2, 2),
                ptwoName, MTMVPartitionState.initial())));
        Set<String> dirtyPartitions = Sets.newLinkedHashSet();

        Deencapsulation.invoke(task, "adoptPartitionsCreatedByTheRetry", dirtyPartitions);

        Assertions.assertEquals(Sets.newHashSet(ptwoName), dirtyPartitions);
        Assertions.assertEquals(Map.of(poneName, 2L, ptwoName, 1L),
                Deencapsulation.getField(task, "ivmPlannedEpochs"));
    }

    /**
     * A retry that replaced a partition with another one of the same name drops what this task holds for it.
     *
     * <p>The retry's partition sync can drop a partition and add one of the same name back, and the alignment
     * gives the new one {@code {0, 1}}: it is a different, empty partition, and the rows the captures and
     * snapshots describe are gone with the old one. Writing them back credits the new partition with what the
     * old one held, and a partition clean at an epoch that a later change only raises to is one no refresh
     * rebuilds.
     *
     * <p>Told apart by the id the capture was taken under, not by the shape of the state: a partition this
     * task rebuilt has its rows and its capture, and its state still reads {@code {0, 1}} until the task result
     * writes the epochs back -- so the state cannot say whether the name means the same partition, and erasing
     * on it would leave a partition this task did rebuild unrecorded and rebuilt again.
     */
    @Test
    public void testARetryThatReplacedAPartitionDropsWhatThisTaskHeldForItsName() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "ivmPlannedEpochs", Maps.newHashMap(Map.of(poneName, 2L, ptwoName, 2L)));
        Map<String, Long> captured = Maps.newConcurrentMap();
        captured.put(poneName, 2L);
        captured.put(ptwoName, 2L);
        Deencapsulation.setField(task, "ivmCapturedEpochs", captured);
        Map<String, MTMVRefreshPartitionSnapshot> snapshots = Maps.newConcurrentMap();
        snapshots.put(poneName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        snapshots.put(ptwoName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        Deencapsulation.setField(task, "partitionSnapshots", snapshots);
        // Both were captured against the partition id they still carry, except p1, whose name now belongs to
        // the partition the sync added: 11 where the capture was taken against 10.
        Deencapsulation.setField(task, "capturedPartitionIds",
                Maps.newHashMap(Map.of(poneName, 10L, ptwoName, 21L)));
        Partition replaced = partitionWithId(11L);
        Partition kept = partitionWithId(21L);
        Mockito.when(mtmv.getPartition(poneName)).thenReturn(replaced);
        Mockito.when(mtmv.getPartition(ptwoName)).thenReturn(kept);
        // p1 reads as a partition that has just been aligned, and p2 as one the rebuild replaced; neither
        // shape decides anything, the ids do.
        Mockito.when(mtmv.getPartitionStates()).thenReturn(Maps.newHashMap(Map.of(
                poneName, MTMVPartitionState.initial(),
                ptwoName, new MTMVPartitionState(0, 2))));
        Set<String> dirtyPartitions = Sets.newLinkedHashSet();

        Deencapsulation.invoke(task, "adoptPartitionsCreatedByTheRetry", dirtyPartitions);

        Assertions.assertEquals(Map.of(ptwoName, 2L), Deencapsulation.getField(task, "ivmCapturedEpochs"));
        Assertions.assertEquals(Sets.newHashSet(ptwoName),
                ((Map<?, ?>) Deencapsulation.getField(task, "partitionSnapshots")).keySet());
        // p2's partition is the one its capture was taken under, so what the rebuild wrote for it stands even
        // though its state is one that has not been written back yet.
        Assertions.assertEquals(Map.of(ptwoName, 21L), Deencapsulation.getField(task, "capturedPartitionIds"));
        Assertions.assertEquals(Sets.newHashSet(poneName, ptwoName), dirtyPartitions);
    }

    /** A partition carrying the given id, for the identity a capture is compared against. */
    private static Partition partitionWithId(long id) {
        Partition partition = Mockito.mock(Partition.class);
        Mockito.when(partition.getId()).thenReturn(id);
        return partition;
    }

    /**
     * A batch whose records are held back records the partition each was taken under as well. Nothing is
     * published yet, but the question the id answers -- whether the name still means that partition -- is
     * asked of held records too: a retry that replaces one has to be able to drop it, rather than have a later
     * delta redeem it onto the partition that took the name. Both maps are named, since a batch holds a
     * snapshot for partitions it has no epoch for.
     */
    @Test
    public void testHeldRecordsCarryThePartitionTheyWereTakenUnder() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Map<String, MTMVRefreshPartitionSnapshot> snapshots = Maps.newHashMap();
        snapshots.put(poneName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        // p2's snapshot is held without an epoch: it had no entry to capture when the batch read it.
        snapshots.put(ptwoName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        Partition held = partitionWithId(10L);
        Partition heldWithoutAnEpoch = partitionWithId(20L);
        Mockito.when(mtmv.getPartition(poneName)).thenReturn(held);
        Mockito.when(mtmv.getPartition(ptwoName)).thenReturn(heldWithoutAnEpoch);

        Deencapsulation.invoke(task, "holdCapturedEpochs", snapshots, Maps.newHashMap(Map.of(poneName, 3L)));

        Assertions.assertEquals(Map.of(poneName, 10L, ptwoName, 20L),
                Deencapsulation.getField(task, "capturedPartitionIds"));
        Assertions.assertEquals(Map.of(poneName, 3L),
                Deencapsulation.getField(task, "epochsHeldUntilTheDeltaRuns"));
        // Held rather than published: what the epochs and snapshots wait for is the delta, not the result.
        Assertions.assertTrue(
                ((Map<?, ?>) Deencapsulation.getField(task, "ivmCapturedEpochs")).isEmpty());
        Assertions.assertTrue(
                ((Map<?, ?>) Deencapsulation.getField(task, "partitionSnapshots")).isEmpty());
    }

    /**
     * The fence reaches what this task held back, not only what it committed. What a delta that succeeds after
     * the retry would redeem is exactly those records, so a name that now means another partition must not
     * have them published onto it: the partition that took the name has a baseline it never received.
     */
    @Test
    public void testARetryThatReplacedAPartitionDropsWhatThisTaskHeldBackForIt() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "ivmPlannedEpochs", Maps.newHashMap(Map.of(poneName, 2L, ptwoName, 2L)));
        Map<String, Long> heldEpochs = Maps.newHashMap(Map.of(poneName, 2L, ptwoName, 2L));
        Map<String, MTMVRefreshPartitionSnapshot> heldSnapshots = Maps.newHashMap();
        heldSnapshots.put(poneName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        heldSnapshots.put(ptwoName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        Deencapsulation.setField(task, "epochsHeldUntilTheDeltaRuns", heldEpochs);
        Deencapsulation.setField(task, "snapshotsHeldUntilTheDeltaRuns", heldSnapshots);
        // Both were held for the partition they still carry, except p1, whose name now belongs to the
        // partition the sync added: 11 where the record was taken against 10.
        Deencapsulation.setField(task, "capturedPartitionIds",
                Maps.newHashMap(Map.of(poneName, 10L, ptwoName, 21L)));
        Mockito.when(mtmv.getPartitionStates()).thenReturn(Maps.newHashMap(Map.of(
                poneName, MTMVPartitionState.initial(),
                ptwoName, MTMVPartitionState.initial())));
        Partition replaced = partitionWithId(11L);
        Partition kept = partitionWithId(21L);
        Mockito.when(mtmv.getPartition(poneName)).thenReturn(replaced);
        Mockito.when(mtmv.getPartition(ptwoName)).thenReturn(kept);

        Deencapsulation.invoke(task, "adoptPartitionsCreatedByTheRetry", Sets.newLinkedHashSet());

        // p1's is gone from all three, so nothing a later delta redeems can reach the partition that took its
        // name; p2's partition is the one it was taken under, so what it holds stands.
        Assertions.assertEquals(Map.of(ptwoName, 2L),
                Deencapsulation.getField(task, "epochsHeldUntilTheDeltaRuns"));
        Assertions.assertEquals(Sets.newHashSet(ptwoName),
                ((Map<?, ?>) Deencapsulation.getField(task, "snapshotsHeldUntilTheDeltaRuns")).keySet());
        Assertions.assertEquals(Map.of(ptwoName, 21L), Deencapsulation.getField(task, "capturedPartitionIds"));
    }

    /**
     * What a partial read held back is published once the delta that brings those tables up to date has run.
     *
     * <p>Holding it is right while the partitions are behind: recording them then would say they are current
     * while they hold the image of an older table. Holding it past the delta is not: a partition left
     * unrecorded is one the next refresh rebuilds in full, every time a table it reads keeps changing.
     */
    @Test
    public void testWhatAPartialReadHeldBackIsPublishedOnceTheDeltaHasRun() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Map<String, Long> heldEpochs = Maps.newHashMap(Map.of(poneName, 5L));
        Map<String, MTMVRefreshPartitionSnapshot> heldSnapshots = Maps.newHashMap();
        heldSnapshots.put(poneName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        Deencapsulation.setField(task, "epochsHeldUntilTheDeltaRuns", heldEpochs);
        Deencapsulation.setField(task, "snapshotsHeldUntilTheDeltaRuns", heldSnapshots);
        Partition partition = partitionWithId(10L);
        Mockito.when(mtmv.getPartition(poneName)).thenReturn(partition);

        Deencapsulation.invoke(task, "redeemHeldRecords");

        Assertions.assertEquals(Map.of(poneName, 5L), Deencapsulation.getField(task, "ivmCapturedEpochs"));
        Assertions.assertEquals(Sets.newHashSet(poneName),
                ((Map<?, ?>) Deencapsulation.getField(task, "partitionSnapshots")).keySet());
        Assertions.assertEquals(Map.of(poneName, 10L), Deencapsulation.getField(task, "capturedPartitionIds"));
        // Published once: a second attempt of the same task has nothing left to redeem.
        Deencapsulation.invoke(task, "redeemHeldRecords");
        Assertions.assertTrue(
                ((Map<?, ?>) Deencapsulation.getField(task, "epochsHeldUntilTheDeltaRuns")).isEmpty());
    }

    @Test
    public void testBuildAttemptsAutoCompleteMethodSkipsPartitionsAttempt() {
        // setUp stubs refreshMethod=COMPLETE. The PARTITIONS attempt must be skipped:
        // its sync check treats non-MTMVRelatedTableIf base tables as always synchronous,
        // so a COMPLETE-method MV would never refresh through it.
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);
        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsAutoNonCompleteMethodKeepsPartitionsAttempt() {
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.AUTO);
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);
        Assertions.assertEquals(Lists.newArrayList("PARTITIONS", "COMPLETE"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsAutoAfterSuccessfulRefreshWithoutSnapshotUsesComplete() {
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.AUTO);
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(false);
        MTMVStatus status = new MTMVStatus(MTMVRefreshState.SUCCESS);
        status.setState(MTMVState.NORMAL);
        Mockito.when(mtmv.getStatus()).thenReturn(status);

        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsInitialAutoWithoutSnapshotKeepsFallbackChain() {
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.AUTO);
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(false);
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus());

        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        Assertions.assertEquals(Lists.newArrayList("PARTITIONS", "COMPLETE"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsAutoIvmIncrementalKeepsFullChain() {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);
        Assertions.assertEquals(Lists.newArrayList("IVM", "PARTITIONS", "COMPLETE"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsExplicitPartitionsNeverUpgradeToComplete() {
        // An explicit partition list is an exact request: even a COMPLETE-method MV
        // (setUp default) must keep the PARTITIONS-only attempt instead of expanding
        // the refresh scope to a full refresh.
        MTMVTaskContext context = MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, Lists.newArrayList(poneName), RefreshMode.AUTO);
        MTMVTask task = new MTMVTask(mtmv, relation, context);
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);
        Assertions.assertEquals(Lists.newArrayList("PARTITIONS"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsGoesStraightToCompleteWhenTheStreamIsUnusable() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        Mockito.when(mtmv.getFullQualifiers()).thenReturn(Lists.newArrayList("internal", "db", "t1"));
        // The MV's database holds no stream for the base table.
        Mockito.when(mtmv.getDatabase()).thenReturn(Mockito.mock(Database.class));
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(Mockito.any(BaseTableInfo.class))).thenReturn(mtmv);

        MTMVTask task = new MTMVTask(mtmv, relationWithOneBaseTable(), MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        // Neither the incremental rewrite nor a partition refresh can read a stream that is not there,
        // and the IVM attempt would be rejected while a baseline barrier is pending, so the refresh goes
        // to the only attempt that reconciles the streams.
        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), toNames(attempts));
        Assertions.assertEquals(IvmFailureReason.STREAM_UNSUPPORTED.name(),
                Deencapsulation.getField(task, "ivmFallbackReason"));
        // The incremental attempt is given up before it runs: what COMPLETE commits is a fallback.
        Assertions.assertTrue((boolean) Deencapsulation.getField(task, "fallingBack"));
    }

    @Test
    public void testBuildAttemptsKeepsTheChainWhenTheStreamsAreUsable() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getId()).thenReturn(7L);
        Mockito.when(mtmv.getFullQualifiers()).thenReturn(Lists.newArrayList("internal", "db", "t1"));
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        Mockito.when(stream.getBaseTableFullQualifiers())
                .thenReturn(Lists.newArrayList("internal", "db", "t1"));
        Mockito.when(stream.isDisabled()).thenReturn(false);
        Mockito.when(stream.isStale()).thenReturn(false);
        Mockito.when(stream.getBaseTableNullable()).thenReturn(mtmv);
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mvDb.getTableNullable(Mockito.anyString())).thenReturn(stream);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(Mockito.any(BaseTableInfo.class))).thenReturn(mtmv);

        MTMVTask task = new MTMVTask(mtmv, relationWithOneBaseTable(), MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        // A usable stream is not a reason to refresh more than the request asked for.
        Assertions.assertEquals(Lists.newArrayList("IVM", "PARTITIONS", "COMPLETE"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsIgnoresAStreamOnlyTheClosureCarries() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getId()).thenReturn(7L);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        // The MV of a chain reads the upstream MV, and the upstream's own base table is in the relation
        // only because the closure carries it: (t1) => upstream => mv.
        OlapTable upstream = Mockito.mock(OlapTable.class);
        Mockito.when(upstream.getFullQualifiers()).thenReturn(Lists.newArrayList("internal", "db", "upstream"));
        OlapTable grandParent = Mockito.mock(OlapTable.class);
        Mockito.when(grandParent.getFullQualifiers()).thenReturn(Lists.newArrayList("internal", "db", "t1"));
        BaseTableInfo upstreamInfo = Mockito.mock(BaseTableInfo.class);
        BaseTableInfo grandParentInfo = Mockito.mock(BaseTableInfo.class);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(upstreamInfo)).thenReturn(upstream);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(grandParentInfo)).thenReturn(grandParent);
        // The upstream's stream is there, the grandparent's is not.
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        Mockito.when(stream.getBaseTableFullQualifiers())
                .thenReturn(Lists.newArrayList("internal", "db", "upstream"));
        Mockito.when(stream.isDisabled()).thenReturn(false);
        Mockito.when(stream.isStale()).thenReturn(false);
        Mockito.when(stream.getBaseTableNullable()).thenReturn(upstream);
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mvDb.getTableNullable(IvmUtil.streamName(7L, upstream.getFullQualifiers())))
                .thenReturn(stream);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        MTMVRelation chainedRelation = new MTMVRelation(Sets.newHashSet(upstreamInfo, grandParentInfo),
                Sets.newHashSet(upstreamInfo), Sets.newHashSet(upstreamInfo), Sets.newHashSet(),
                Sets.newHashSet());

        MTMVTask task = new MTMVTask(mtmv, chainedRelation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        // No rewrite reads the grandparent's stream, so its absence is no reason to rebuild the MV.
        Assertions.assertEquals(Lists.newArrayList("IVM", "PARTITIONS", "COMPLETE"), toNames(attempts));
        Assertions.assertNull(Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    @Test
    public void testPartitionRefreshChecksOnlyTheStreamsItsPartitionsRead() throws Exception {
        // t1 UNION ALL t2, both PCT tables of the MV, each backing one of its partitions. Refreshing the
        // t1-backed partition reads t1's stream and leaves t2 to an ordinary scan, so t2's stream is not
        // part of this refresh and its absence must not send it to COMPLETE.
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getId()).thenReturn(7L);
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        OlapTable t1 = mockBaseTable("t1");
        OlapTable t2 = mockBaseTable("t2");
        BaseTableInfo t1Info = Mockito.mock(BaseTableInfo.class);
        BaseTableInfo t2Info = Mockito.mock(BaseTableInfo.class);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(t1Info)).thenReturn(t1);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(t2Info)).thenReturn(t2);
        OlapTableStream t1Stream = usableStreamFor(t1);
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mvDb.getTableNullable(IvmUtil.streamName(7L, t1.getFullQualifiers())))
                .thenReturn(t1Stream);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        Mockito.when(mtmvPartitionInfo.getPctInfos()).thenReturn(Lists.newArrayList(
                new BaseColInfo("dt", t1Info), new BaseColInfo("dt", t2Info)));

        // The partition this refresh plans reads t1, and t2 keeps its place in the plan as a plain scan.
        Map<MTMVRelatedTableIf, Set<String>> mapping = Maps.newHashMap();
        mapping.put(t1, Sets.newHashSet("p1"));
        MTMVRefreshContext context = Mockito.mock(MTMVRefreshContext.class);
        Mockito.when(context.getByPartitionName(Mockito.anyString())).thenReturn(mapping);

        MTMVRelation relation = new MTMVRelation(Sets.newHashSet(t1Info, t2Info), Sets.newHashSet(t1Info, t2Info),
                Sets.newHashSet(t1Info, t2Info), Sets.newHashSet(), Sets.newHashSet());
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        Assertions.assertFalse((Boolean) Deencapsulation.invoke(task, "hasUnusableIvmStreamForPartitions",
                context, Lists.newArrayList("p_t1")));

        // Once a refreshed partition's mapping names t2, its stream is read, and its absence decides.
        mapping.put(t2, Sets.newHashSet("p2"));
        Assertions.assertTrue((Boolean) Deencapsulation.invoke(task, "hasUnusableIvmStreamForPartitions",
                context, Lists.newArrayList("p_t1")));
    }

    private OlapTable mockBaseTable(String name) {
        OlapTable baseTable = Mockito.mock(OlapTable.class);
        Mockito.when(baseTable.getName()).thenReturn(name);
        Mockito.when(baseTable.getFullQualifiers()).thenReturn(Lists.newArrayList("internal", "db", name));
        return baseTable;
    }

    /** A stream that {@code IvmUtil.isIvmStreamUsable} accepts for the given base table. */
    private OlapTableStream usableStreamFor(OlapTable baseTable) {
        List<String> qualifiers = baseTable.getFullQualifiers();
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        Mockito.when(stream.getBaseTableFullQualifiers()).thenReturn(qualifiers);
        Mockito.when(stream.isDisabled()).thenReturn(false);
        Mockito.when(stream.isStale()).thenReturn(false);
        Mockito.when(stream.getBaseTableNullable()).thenReturn(baseTable);
        return stream;
    }

    private MTMVRelation relationWithOneBaseTable() {
        BaseTableInfo baseTable = Mockito.mock(BaseTableInfo.class);
        // A table of the query is in the plan, in the first level of the query, and in the closure.
        return new MTMVRelation(Sets.newHashSet(baseTable), Sets.newHashSet(baseTable),
                Sets.newHashSet(baseTable), Sets.newHashSet(), Sets.newHashSet());
    }

    @Test
    public void testBuildAttemptsEscalatesToCompleteWhenEveryPartitionNeedsARebuild() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        // Every partition either holds rows read before a change or was never filled: COMPLETE does exactly
        // what their routing branches would, in a single read of the MV. Which partition states make that
        // verdict true is MTMVTest's, next to the predicate that reads them.
        Mockito.when(mtmv.allPartitionsNeedRebuild()).thenReturn(true);

        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), toNames(attempts));
    }

    /**
     * The all-dirty shortcut answers a whole-MV refresh, which a request that may not fall back has not
     * authorized -- and COMPLETE is not merely more work: it reconciles the IVM streams and resets their
     * baselines, the same reset the unusable-stream shortcut above permits only when a fallback is allowed.
     * The routing those partitions would take is the incremental attempt, which rebuilds every one of them,
     * finds nothing left to catch up, and fails on an unusable stream instead of resetting it. So the
     * shortcut is gated on that permission, and a strict request keeps the chain that reaches the attempt.
     */
    @Test
    public void testTheAllDirtyShortcutNeedsARequestThatMayFallBack() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.allPartitionsNeedRebuild()).thenReturn(true);

        MTMVTask strictTask = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, false, null));
        Object strictRequest = Deencapsulation.invoke(strictTask, "resolveRefreshRequest");

        List<?> strictAttempts = (List<?>) Deencapsulation.invoke(strictTask, "buildAttempts", strictRequest,
                false);

        Assertions.assertEquals(Lists.newArrayList("IVM"), toNames(strictAttempts));

        // Same MV, same verdict, a request that may fall back: the shortcut still applies.
        MTMVTask fallbackTask = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        Object fallbackRequest = Deencapsulation.invoke(fallbackTask, "resolveRefreshRequest");

        List<?> fallbackAttempts = (List<?>) Deencapsulation.invoke(fallbackTask, "buildAttempts",
                fallbackRequest, false);

        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), toNames(fallbackAttempts));
    }

    @Test
    public void testBuildAttemptsDoesNotEscalateWithoutAnInvalidatedPartition() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        // Nothing needs a rebuild, so COMPLETE would be a full recomputation for no reason. The verdict is
        // the default in setUp (false); asserted here so a change to it is a failure rather than a shrug.
        Assertions.assertFalse(mtmv.allPartitionsNeedRebuild());

        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        Assertions.assertEquals(Lists.newArrayList("IVM", "PARTITIONS", "COMPLETE"), toNames(attempts));
    }

    @Test
    public void testBuildAttemptsEscalatesAnIvmMvInSchemaChangeToComplete() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus(
                MTMVState.SCHEMA_CHANGE, "the base table has been updated"));

        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.AUTO, true, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        // A schema-level invalidation is not a set of dirty partitions: it covers the partitions partition
        // sync has not created yet as well, so no per-partition branch can express it. The task says how
        // many partitions the request did not ask to rebuild, which is what the INCREMENTAL attempt would
        // have left out of the trace otherwise.
        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), toNames(attempts));
        // Planning does not claim the work: the count is recorded once the rebuild has actually run, so a
        // refresh that fails before replacing anything reports nothing rather than the whole MV. What this
        // route owes the request is the escalation itself, which is the assertion above.
        Assertions.assertEquals(0, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));
    }

    /**
     * The initial-refresh shortcut also answers COMPLETE, and it is judged after the schema-change
     * refusal: an MV that has never been refreshed and reads an excluded trigger table needs a whole-MV
     * rebuild, so a strict `PARTITIONS` request must hear that rather than have that shortcut widen it
     * silently. Judging the shortcut first is what makes the refusal unreachable in exactly the state it
     * names.
     */
    @Test
    public void testABuildInitialRefreshDoesNotWidenAStrictPartitionsRequest() {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(false);
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Sets.newHashSet(
                new TableNameInfo("internal", "test_db", "excluded_agg")));
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus(
                MTMVState.SCHEMA_CHANGE, "the base table has been updated"));

        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.PARTITIONS, false, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        // The shortcut is what this state would take without the refusal, so this is the ordering under
        // test rather than a request that would never have reached it.
        Assertions.assertTrue(
                (Boolean) Deencapsulation.invoke(task, "shouldUseCompleteForInitialIvmRefresh", false));

        JobException refusal = Assertions.assertThrows(JobException.class,
                () -> Deencapsulation.invoke(task, "buildAttempts", request, false));
        Assertions.assertTrue(refusal.getMessage().contains("Use COMPLETE, AUTO, or PARTITIONS FALLBACK"),
                refusal.getMessage());
    }

    @Test
    public void testBuildAttemptsLeavesANonIvmMvInSchemaChangeOnItsOwnChain() throws Exception {
        // setUp stubs a non-IVM MV. Its state is not what its attempt chain is built from: the cleared
        // snapshot of a schema change already sends every partition to a rebuild, so the chain stays as it
        // was, which is what keeps this change from moving a non-IVM MV's behaviour.
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.AUTO);
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus(
                MTMVState.SCHEMA_CHANGE, "the base table has been updated"));

        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        Assertions.assertEquals(Lists.newArrayList("PARTITIONS", "COMPLETE"), toNames(attempts));
        Assertions.assertEquals(0, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));
    }

    @Test
    public void testBuildAttemptsKeepsAnExplicitPartitionListOutOfTheSchemaChangeEscalation() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus(
                MTMVState.SCHEMA_CHANGE, "the base table has been updated"));

        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, Lists.newArrayList(poneName), RefreshMode.AUTO));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        // An explicit partition list is an exact request and is never widened to COMPLETE. (An IVM MV
        // rejects one at analysis time, so this is the belt to that suspender.)
        Assertions.assertEquals(Lists.newArrayList("PARTITIONS"), toNames(attempts));
        Assertions.assertEquals(0, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));
    }

    @Test
    public void testBuildAttemptsRebuildsTheWholeMvForAStrictIncrementalInSchemaChange() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(RefreshMethod.INCREMENTAL);
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus(
                MTMVState.SCHEMA_CHANGE, "the base table has been updated"));

        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, false, null));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = (List<?>) Deencapsulation.invoke(task, "buildAttempts", request, false);

        // Asking against the fallback does not refuse this one: the baseline the incremental attempt would
        // read is gone, while a COMPLETE refresh restores exactly it. Reporting the count is what keeps the
        // request honest -- the result says the partitions it did not ask for were rebuilt.
        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), toNames(attempts));
        // The request's count is reported by the result, not decided here: recorded once the rebuild has
        // run, so a refresh that never replaced anything reports nothing.
        Assertions.assertEquals(0, (int) Deencapsulation.getField(task, "ivmRebuiltPartitions"));
    }

    @Test
    public void testIncrementalAttemptLeavesTheRebuiltPartitionsOutOfItsScope() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.same(refreshContext), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(poneName, ptwoName));
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.nullable(Set.class), Mockito.nullable(Set.class)))
                .thenReturn(Collections.emptyMap());

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(IvmIncrRefreshResult.success()))) {
            // poneName was rebuilt by the partition executor before this attempt, so the incremental
            // refresh must not treat it as needing a catch-up: it can only append, and it would record the
            // partition as current while its rows are exactly what the rebuild replaced.
            IvmIncrRefreshResult result = (IvmIncrRefreshResult) Deencapsulation.invoke(
                    task, "executeSingleIvmAttempt", refreshContext, Sets.newHashSet(poneName));
            Assertions.assertTrue(result.isSuccess());
        }

        Assertions.assertEquals(Sets.newHashSet(ptwoName),
                Deencapsulation.getField(task, "needRefreshPartitions"));
    }

    /**
     * The delta runs for the records a partial read held back even when the attempt has nothing to record.
     *
     * <p>An attempt whose scope comes out empty is one where every partition that needs a refresh is one the
     * rebuild above replaced -- which is what the retry's alignment can leave behind, since a partition it
     * recreates joins the dirty set. Skipping the delta then would skip it for the partitions it is the only
     * repair of: what the rebuild read of a table the MV does not partition by is the image as of the stream
     * offset, and recording those partitions anyway would say they hold that table's current state when they
     * hold that image.
     */
    @Test
    public void testTheIncrementalAttemptRunsForTheRecordsAPartialReadHeldBack() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.same(refreshContext), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(poneName));
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.nullable(Set.class), Mockito.nullable(Set.class)))
                .thenReturn(Collections.emptyMap());
        // The rebuild replaced the only partition that needs a refresh, and read the joined table as of the
        // offset, so its records are held for the delta.
        Deencapsulation.setField(task, "epochsHeldUntilTheDeltaRuns", Maps.newHashMap(Map.of(poneName, 3L)));
        Partition partition = partitionWithId(10L);
        Mockito.when(mtmv.getPartition(poneName)).thenReturn(partition);

        try (MockedConstruction<IvmIncrRefreshManager> construction = Mockito.mockConstruction(
                IvmIncrRefreshManager.class, (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(IvmIncrRefreshResult.success()))) {
            IvmIncrRefreshResult result = (IvmIncrRefreshResult) Deencapsulation.invoke(
                    task, "executeSingleIvmAttempt", refreshContext, Sets.newHashSet(poneName));
            Assertions.assertTrue(result.isSuccess());
            Assertions.assertEquals(1, construction.constructed().size(),
                    "the delta has to run for the records the rebuild held back");
            Mockito.verify(construction.constructed().get(0)).doRefresh(Mockito.any());
        }

        // The attempt records nothing -- the scope it records is empty -- and the delta that has now run is
        // what the caller publishes the held records with.
        Assertions.assertTrue(
                ((Map<?, ?>) Deencapsulation.getField(task, "ivmCapturedEpochs")).isEmpty());
        Deencapsulation.invoke(task, "redeemHeldRecords");
        Assertions.assertEquals(Map.of(poneName, 3L), Deencapsulation.getField(task, "ivmCapturedEpochs"));
    }

    /**
     * The other direction: an attempt with nothing to record and nothing held back is still skipped, which is
     * what keeps an MV that is already current from reading its streams.
     */
    @Test
    public void testTheIncrementalAttemptIsSkippedWhenThereIsNothingHeldBack() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.same(refreshContext), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(poneName));

        try (MockedConstruction<IvmIncrRefreshManager> construction = Mockito.mockConstruction(
                IvmIncrRefreshManager.class)) {
            IvmIncrRefreshResult result = (IvmIncrRefreshResult) Deencapsulation.invoke(
                    task, "executeSingleIvmAttempt", refreshContext, Sets.newHashSet(poneName));
            Assertions.assertTrue(result.isSuccess());
            Assertions.assertTrue(construction.constructed().isEmpty());
        }
    }

    private static List<String> toNames(List<?> attempts) {
        List<String> names = Lists.newArrayList();
        for (Object attempt : attempts) {
            names.add(String.valueOf(attempt));
        }
        return names;
    }

    @Test
    public void testPlanPartitionRefreshSelfManageWhenSync() throws Exception {
        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.SELF_MANAGE);
        MTMVTask task = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.AUTO));
        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");

        Object plan = Deencapsulation.invoke(task, "planPartitionRefresh",
                Mockito.mock(MTMVRefreshContext.class), request);

        Assertions.assertTrue((Boolean) Deencapsulation.getField(plan, "canRefreshByPartitions"));
        Assertions.assertTrue(CollectionUtils.isEmpty(Deencapsulation.getField(plan, "partitions")));
    }

    @Test
    public void testIncrementalFallbackOnNonIvmKeepsIvmAttempt() throws JobException {
        Mockito.when(mtmv.isIvm()).thenReturn(false);
        MTMVTaskContext context = MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null);
        MTMVTask task = new MTMVTask(mtmv, relation, context);

        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = Deencapsulation.invoke(task, "buildAttempts", request, false);

        Assertions.assertEquals(Lists.newArrayList("IVM", "PARTITIONS", "COMPLETE"), attempts.stream()
                .map(Object::toString).collect(Collectors.toList()));
    }

    /**
     * A refresh that rebuilt a partition and then fell back out of the incremental attempt does not plan to
     * refresh it again -- unless taking it out would leave the plan short of the whole MV.
     *
     * <p>The plan is computed from the snapshot the MV holds, which such a refresh has not published yet, so
     * without the rebuild's own record the partition still looks unsynced and the fallback replaces the work
     * the rebuild just did.
     *
     * <p>What makes the exception necessary is the read a whole-MV plan gets compared with the one a partial
     * plan gets. The whole-MV one reads the tables the MV does not partition by through a RESET read: their
     * current rows, with their stream offsets advanced to the end. The partial one reads them through a
     * SNAPSHOT read: the image at the offset. Taking partitions out of a whole-MV plan therefore turns the
     * read for the partitions that remain into the second kind, and leaves the partitions taken out holding
     * an image the refresh has just moved the offset past -- while it records the current state for all of
     * them, which is the state in which the skipped partition is wrong and looks up to date.
     */
    @Test
    public void testFallbackPlanLeavesTheRebuiltPartitionsOutOnlyWhileItStaysPartial() throws Exception {
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isMTMVSync(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class),
                Mockito.nullable(Set.class))).thenReturn(false);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(poneName, ptwoName));
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null));
        // poneName was rebuilt by the partition executor before this attempt, so the task's accumulator
        // already holds it.
        Map<String, MTMVRefreshPartitionSnapshot> accumulated = Maps.newConcurrentMap();
        accumulated.put(poneName, Mockito.mock(MTMVRefreshPartitionSnapshot.class));
        Deencapsulation.setField(task, "partitionSnapshots", accumulated);

        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        Object plan = Deencapsulation.invoke(task, "planPartitionRefresh",
                Mockito.mock(MTMVRefreshContext.class), request);

        // Both partitions are unsynced, so the plan is the whole MV: nothing is taken out of it, and the
        // fallback replaces p1 as well -- through the read that sees the base tables as they are now.
        Assertions.assertTrue((Boolean) Deencapsulation.getField(plan, "canRefreshByPartitions"));
        Assertions.assertEquals(Lists.newArrayList(poneName, ptwoName),
                Deencapsulation.getField(plan, "partitions"));

        // With a partition the plan does not name, the plan it builds is partial to begin with, and the
        // exclusion keeps it that way: the read the skipped partition would get is the same snapshot read
        // the rebuild already used, so refreshing it would repeat the work for the same rows.
        Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet(poneName, ptwoName, "p3"));
        Object partialPlan = Deencapsulation.invoke(task, "planPartitionRefresh",
                Mockito.mock(MTMVRefreshContext.class), request);

        Assertions.assertEquals(Lists.newArrayList(ptwoName),
                Deencapsulation.getField(partialPlan, "partitions"));
    }

    /**
     * A partition the criterion says must be rebuilt is planned even though the snapshots say the MV is in
     * sync. The two answer different questions -- what a refresh last read, and what a later read cannot
     * catch up -- and they disagree in the one state a whole-MV rebuild that did not finish leaves behind:
     * every requirement raised, every snapshot kept. Planning by snapshots alone would report NOT_REFRESH
     * over partitions whose rows nothing repaired, and only the entry points that reach the incremental
     * attempt would ever recover them.
     */
    @Test
    public void testPlanPartitionRefreshPlansThePartitionsThatNeedARebuild() throws Exception {
        // setUp stubs isMTMVSync true and getMTMVNeedRefreshPartitions empty: by themselves they say there
        // is nothing to refresh, which is the early return this has to get past.
        Mockito.when(mtmv.getPartitionsNeedingRebuild())
                .thenReturn(Sets.newLinkedHashSet(Sets.newHashSet(poneName)));
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.PARTITIONS, true, null));

        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        Object plan = Deencapsulation.invoke(task, "planPartitionRefresh",
                Mockito.mock(MTMVRefreshContext.class), request);

        Assertions.assertTrue((Boolean) Deencapsulation.getField(plan, "canRefreshByPartitions"));
        Assertions.assertEquals(Lists.newArrayList(poneName),
                Deencapsulation.getField(plan, "partitions"));
    }

    /**
     * The two answers are both planned when they disagree in the other direction as well: a partition the
     * snapshots call unsynced joins the ones that need a rebuild, rather than replacing them.
     */
    @Test
    public void testPlanPartitionRefreshKeepsTheCriterionAlongsideTheSnapshots() throws Exception {
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isMTMVSync(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class),
                Mockito.nullable(Set.class))).thenReturn(false);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(ptwoName));
        Mockito.when(mtmv.getPartitionsNeedingRebuild())
                .thenReturn(Sets.newLinkedHashSet(Sets.newHashSet(poneName)));
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.PARTITIONS, true, null));

        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        Object plan = Deencapsulation.invoke(task, "planPartitionRefresh",
                Mockito.mock(MTMVRefreshContext.class), request);

        Assertions.assertEquals(Sets.newHashSet(poneName, ptwoName),
                Sets.newHashSet((List<?>) Deencapsulation.getField(plan, "partitions")));
    }

    /**
     * The partitions an earlier phase replaced survive the incremental attempt that falls back after them.
     * The task keeps one accumulator for the whole of it, because that is what the MV publishes: a phase
     * that started from empty would drop the work of the phases before it, and the next refresh would find
     * those partitions unsynced and replace them once more.
     */
    @Test
    public void testFallbackKeepsTheSnapshotsOfThePartitionsTheRebuildReplaced() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVRefreshPartitionSnapshot rebuiltSnapshot = Mockito.mock(MTMVRefreshPartitionSnapshot.class);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(ptwoName));
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class),
                Mockito.nullable(Set.class))).thenReturn(Collections.emptyMap());
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null));
        Map<String, MTMVRefreshPartitionSnapshot> accumulated = Maps.newConcurrentMap();
        accumulated.put(poneName, rebuiltSnapshot);
        Deencapsulation.setField(task, "partitionSnapshots", accumulated);

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(
                IvmIncrRefreshManager.class, (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(IvmIncrRefreshResult.fallback(
                                IvmFailureReason.INCREMENTAL_EXECUTION_FAILED, "forced")))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt",
                    Mockito.mock(MTMVRefreshContext.class), request, Mockito.mock(ConnectContext.class),
                    Lists.newArrayList());
            Assertions.assertEquals("FALLBACK_ALLOWED", result.toString());
        }

        Assertions.assertSame(rebuiltSnapshot,
                ((Map<?, ?>) Deencapsulation.getField(task, "partitionSnapshots")).get(poneName));
    }

    /**
     * The same holds for what the task reports: an attempt adds to it rather than replacing it. The
     * partition the rebuild phase committed is part of the refresh the user asked for -- and the MV has
     * published it, along with its epoch -- so a report that dropped it would describe work this task did
     * as work it never did.
     */
    @Test
    public void testALaterAttemptAddsToTheReportInsteadOfReplacingIt() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(ptwoName));
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class),
                Mockito.nullable(Set.class))).thenReturn(Collections.emptyMap());
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null));
        // The rebuild phase ran first and reported poneName as both its scope and its result.
        Deencapsulation.setField(task, "needRefreshPartitions",
                new ConcurrentSkipListSet<>(Sets.newHashSet(poneName)));
        Deencapsulation.setField(task, "completedPartitions",
                new ConcurrentSkipListSet<>(Sets.newHashSet(poneName)));

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(
                IvmIncrRefreshManager.class, (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(IvmIncrRefreshResult.fallback(
                                IvmFailureReason.INCREMENTAL_EXECUTION_FAILED, "forced")))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt",
                    Mockito.mock(MTMVRefreshContext.class), request, Mockito.mock(ConnectContext.class),
                    Lists.newArrayList());
            Assertions.assertEquals("FALLBACK_ALLOWED", result.toString());
        }

        // The incremental attempt took a scope of its own and committed nothing, which must leave the
        // rebuild's partition in both sets rather than replacing them with its own.
        Assertions.assertEquals(Sets.newHashSet(poneName, ptwoName),
                Deencapsulation.getField(task, "needRefreshPartitions"));
        Assertions.assertEquals(Sets.newHashSet(poneName),
                Deencapsulation.getField(task, "completedPartitions"));
    }

    /**
     * And a partition is reported once, however many attempts cover it: a whole-MV rebuild after a
     * per-partition one names the partitions the rebuild already reported, and counting them twice would
     * report more work than the MV has partitions.
     */
    @Test
    public void testTheReportCountsAPartitionOnce() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        Deencapsulation.invoke(task, "recordRefreshScope", Lists.newArrayList(poneName, ptwoName));
        Deencapsulation.invoke(task, "recordRefreshCompleted", Lists.newArrayList(poneName));
        Deencapsulation.invoke(task, "recordRefreshScope", Lists.newArrayList(ptwoName));
        Deencapsulation.invoke(task, "recordRefreshCompleted", Lists.newArrayList(poneName, ptwoName));

        Assertions.assertEquals(Sets.newHashSet(poneName, ptwoName),
                Deencapsulation.getField(task, "needRefreshPartitions"));
        Assertions.assertEquals(Sets.newHashSet(poneName, ptwoName),
                Deencapsulation.getField(task, "completedPartitions"));
    }

    /**
     * The two columns these sets feed are persisted, so what changes about them is the field's type and not
     * the record it reads: a task written by an older FE carries them as arrays of names, which is what a
     * set is written as, and reads back into either shape.
     */
    @Test
    public void testThePartitionColumnsAreStillArraysInTheJournal() {
        MTMVTask task = GsonUtils.GSON.fromJson("{\"di\":1,\"mi\":2}", MTMVTask.class);
        Deencapsulation.invoke(task, "recordRefreshScope", Lists.newArrayList(ptwoName, poneName));
        Deencapsulation.invoke(task, "recordRefreshCompleted", Lists.newArrayList(poneName));

        String json = GsonUtils.GSON.toJson(task);
        Assertions.assertTrue(
                json.contains("\"needRefreshPartitions\":[\"" + poneName + "\",\"" + ptwoName + "\"]"), json);
        Assertions.assertTrue(json.contains("\"completedPartitions\":[\"" + poneName + "\"]"), json);

        // And the reader gets a set back, whichever version wrote the record.
        MTMVTask readBack = GsonUtils.GSON.fromJson(json, MTMVTask.class);
        Assertions.assertEquals(Sets.newHashSet(poneName, ptwoName),
                Deencapsulation.getField(readBack, "needRefreshPartitions"));
        Assertions.assertEquals(Sets.newHashSet(poneName),
                Deencapsulation.getField(readBack, "completedPartitions"));

        // Which is the same record an older task carries, read the same way.
        MTMVTask older = GsonUtils.GSON.fromJson("{\"di\":1,\"mi\":2,\"needRefreshPartitions\":[\"p1\",\"p2\"],"
                + "\"completedPartitions\":[\"p1\"]}", MTMVTask.class);
        Assertions.assertEquals(Sets.newHashSet(poneName, ptwoName),
                Deencapsulation.getField(older, "needRefreshPartitions"));
        Assertions.assertEquals(Sets.newHashSet(poneName),
                Deencapsulation.getField(older, "completedPartitions"));
    }

    @Test
    public void testManualIvmWithOneRowRelationWithoutSnapshotUsesComplete() throws JobException {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(false);
        MTMVTaskContext context = MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, false, null);
        MTMVTask task = new MTMVTask(mtmv, relation, context);

        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = Deencapsulation.invoke(task, "buildAttempts", request, true);

        Assertions.assertEquals(Lists.newArrayList("COMPLETE"), attempts.stream()
                .map(Object::toString).collect(Collectors.toList()));
    }

    @Test
    public void testManualIvmWithOneRowRelationWithSnapshotUsesIncremental() throws JobException {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(true);
        MTMVTaskContext context = MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, false, null);
        MTMVTask task = new MTMVTask(mtmv, relation, context);

        Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
        List<?> attempts = Deencapsulation.invoke(task, "buildAttempts", request, true);

        Assertions.assertEquals(Lists.newArrayList("IVM"), attempts.stream()
                .map(Object::toString).collect(Collectors.toList()));
    }

    @Test
    public void testMvDefaultUnknownRefreshMethodRejected() {
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmvRefreshInfo.getRefreshMethod()).thenReturn(null);
        MTMVTaskContext context = MTMVTaskContext.forMvDefault(MTMVTaskTriggerMode.SYSTEM);
        MTMVTask task = new MTMVTask(mtmv, relation, context);

        JobException exception = Assertions.assertThrows(JobException.class,
                () -> Deencapsulation.invoke(task, "resolveRefreshRequest"));

        Assertions.assertTrue(exception.getMessage().contains("unknown refresh method"));
    }

    @Test
    public void testRowTtlBaseTableMarksSchemaChange() throws AnalysisException {
        String message = "asynchronous materialized views do not support base tables with row ttl";
        MTMVStatus status = Mockito.mock(MTMVStatus.class);
        Mockito.when(status.getState()).thenReturn(MTMVState.NORMAL);
        Mockito.when(mtmv.getStatus()).thenReturn(status);
        mtmvUtilStatic.when(() -> MTMVUtil.checkNoRowTtlBaseTable(relation))
                .thenThrow(new AnalysisException(message));
        EditLogItem editLogItem = Mockito.mock(EditLogItem.class);
        Mockito.when(mtmv.invalidateWholeMv(Mockito.anyString())).thenReturn(editLogItem);
        MTMVTask task = new MTMVTask(mtmv, relation,
                new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        AnalysisException exception = Assertions.assertThrows(
                AnalysisException.class, task::checkNoRowTtlBaseTable);
        Assertions.assertEquals(message, exception.getDetailMessage());
        InOrder inOrder = Mockito.inOrder(mtmv, editLogItem);
        inOrder.verify(mtmv).invalidateWholeMv(exception.getMessage());
        inOrder.verify(editLogItem).await();
    }

    @Test
    public void testRowTtlBaseTableAlreadySchemaChangeDoesNotAlterStatus() throws AnalysisException {
        MTMVStatus status = Mockito.mock(MTMVStatus.class);
        Mockito.when(status.getState()).thenReturn(MTMVState.SCHEMA_CHANGE);
        Mockito.when(mtmv.getStatus()).thenReturn(status);
        AnalysisException expected = new AnalysisException(
                "asynchronous materialized views do not support base tables with row ttl");
        mtmvUtilStatic.when(() -> MTMVUtil.checkNoRowTtlBaseTable(relation)).thenThrow(expected);

        MTMVTask task = new MTMVTask(mtmv, relation,
                new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        AnalysisException exception = Assertions.assertThrows(
                AnalysisException.class, task::checkNoRowTtlBaseTable);
        Assertions.assertSame(expected, exception);
        Mockito.verify(mtmv, Mockito.never()).invalidateWholeMv(Mockito.anyString());
    }

    @Test
    public void testNonRowTtlBaseTableDoesNotAlterStatus() throws AnalysisException {
        MTMVTask task = new MTMVTask(mtmv, relation,
                new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        task.checkNoRowTtlBaseTable();

        mtmvUtilStatic.verify(() -> MTMVUtil.checkNoRowTtlBaseTable(relation));
        Mockito.verify(mtmv, Mockito.never()).invalidateWholeMv(Mockito.anyString());
    }

    @Test
    public void testTaskSchemaContainsComputeGroup() {
        Column computeGroupColumn = MTMVTask.SCHEMA.get(MTMVTask.COLUMN_TO_INDEX.get(COMPUTE_GROUP.toLowerCase()));
        Column fallbackReasonColumn = MTMVTask.SCHEMA.get(MTMVTask.COLUMN_TO_INDEX.get("ivmfallbackreason"));
        Column rebuiltPartitionsColumn = MTMVTask.SCHEMA.get(MTMVTask.COLUMN_TO_INDEX.get("ivmrebuiltpartitions"));
        Assertions.assertEquals(COMPUTE_GROUP, computeGroupColumn.getName());
        Assertions.assertEquals("IvmFallbackReason", fallbackReasonColumn.getName());
        Assertions.assertEquals("IvmRebuiltPartitions", rebuiltPartitionsColumn.getName());
    }

    @Test
    public void testGetTvfInfoReturnsComputeGroup() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "computeGroup", "cg1");

        TRow row = task.getTvfInfo("job1");

        Assertions.assertEquals("cg1", row.getColumnValue()
                .get(MTMVTask.COLUMN_TO_INDEX.get(COMPUTE_GROUP.toLowerCase())).getStringVal());
    }

    @Test
    public void testSetupComputeGroupFromContext() {
        String originCloudUniqueId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "test_cloud";
            ConnectContext ctx = new ConnectContext();
            ctx.setCloudCluster("cg1");
            MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

            Deencapsulation.invoke(task, "setupComputeGroup", ctx);
            TRow row = task.getTvfInfo("job1");

            Assertions.assertEquals("cg1", row.getColumnValue()
                    .get(MTMVTask.COLUMN_TO_INDEX.get(COMPUTE_GROUP.toLowerCase())).getStringVal());
        } finally {
            Config.cloud_unique_id = originCloudUniqueId;
        }
    }

    @Test
    public void testSetupComputeGroupFromTaskContext() {
        String originCloudUniqueId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "test_cloud";
            ConnectContext ctx = new ConnectContext();
            MTMVTaskContext context = MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                    RefreshMode.COMPLETE, true, "cg1");
            MTMVTask task = new MTMVTask(mtmv, relation, context);

            Deencapsulation.invoke(task, "setupComputeGroup", ctx);

            Assertions.assertEquals("cg1", ctx.getSessionVariable().getCloudCluster());
            TRow row = task.getTvfInfo("job1");
            Assertions.assertEquals("cg1", row.getColumnValue()
                    .get(MTMVTask.COLUMN_TO_INDEX.get(COMPUTE_GROUP.toLowerCase())).getStringVal());
        } finally {
            Config.cloud_unique_id = originCloudUniqueId;
        }
    }

    @Test
    public void testGetTvfInfoReturnsNullStringForMissingComputeGroup() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        TRow row = task.getTvfInfo("job1");

        Assertions.assertEquals(FeConstants.null_string, row.getColumnValue()
                .get(MTMVTask.COLUMN_TO_INDEX.get(COMPUTE_GROUP.toLowerCase())).getStringVal());
    }

    @Test
    public void testDeserializeOldTaskWithoutComputeGroup() {
        MTMVTask task = GsonUtils.GSON.fromJson("{\"di\":1,\"mi\":2}", MTMVTask.class);

        TRow row = task.getTvfInfo("job1");

        Assertions.assertEquals(FeConstants.null_string, row.getColumnValue()
                .get(MTMVTask.COLUMN_TO_INDEX.get(COMPUTE_GROUP.toLowerCase())).getStringVal());
    }

    @Test
    public void testExecCarriesExcludedTriggerTablesIntoStatementContext() throws Exception {
        Set<TableNameInfo> excludedTriggerTables = Sets.newHashSet(
                new TableNameInfo("internal", "test_db", "excluded_agg"));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(excludedTriggerTables);
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getQuerySql()).thenReturn("select k1 from test_db.base_table");
        Mockito.when(mtmv.getDatabase()).thenReturn(null);
        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.FOLLOW_BASE_TABLE);

        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        ConnectContext mtmvCtx = new ConnectContext();
        mtmvCtx.setThreadLocalInfo();

        ConnectContext executorCtx = new ConnectContext();
        executorCtx.setQueryId(new TUniqueId(1L, 2L));
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.getContext()).thenReturn(executorCtx);
        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);

        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class)) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.anyMap()))
                    .thenReturn(mtmvCtx);
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenAnswer(new Answer<UpdateMvByPartitionCommand>() {
                        @Override
                        public UpdateMvByPartitionCommand answer(InvocationOnMock invocation) {
                            StatementContext statementContext = invocation.getArgument(3);
                            Assertions.assertEquals(excludedTriggerTables, statementContext.getExcludedTriggerTables());
                            Assertions.assertEquals("select k1 from test_db.base_table",
                                    statementContext.getOriginStatement().originStmt);
                            return command;
                        }
                    });
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.eq(mtmvCtx), Mockito.eq(command), Mockito.any(StatementContext.class),
                    Mockito.anyString(), Mockito.any(Consumer.class))).thenAnswer(new Answer<Void>() {
                        @Override
                        public Void answer(InvocationOnMock invocation) {
                            StatementContext statementContext = invocation.getArgument(2);
                            Assertions.assertEquals(excludedTriggerTables, statementContext.getExcludedTriggerTables());
                            Assertions.assertEquals("select k1 from test_db.base_table",
                                    statementContext.getOriginStatement().originStmt);
                            return null;
                        }
                    });

            Deencapsulation.invoke(task, "refreshPartitions", Sets.newHashSet(poneName), Collections.emptyMap(),
                    Optional.empty(), RefreshMode.PARTITIONS);
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testTaskInfoContainsIvmFallbackReasonColumn() {
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("test_db");
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "dbId", 1L);
        Deencapsulation.setField(task, "mtmvId", 2L);
        Deencapsulation.setField(task, "ivmFallbackReason", IvmFailureReason.CHANGELOG_NOT_ENABLED.name());

        List<TCell> cells = task.getTvfInfo("job").getColumnValue();

        int columnIndex = MTMVTask.COLUMN_TO_INDEX.get("ivmfallbackreason");
        Assertions.assertEquals(MTMVTask.SCHEMA.size(), cells.size());
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_NOT_ENABLED.name(), cells.get(columnIndex).getStringVal());
    }

    @Test
    public void testCollectPctResetPartitionIdsSupportsMultiplePctTables() throws Exception {
        CatalogIf catalog = Mockito.mock(CatalogIf.class);
        DatabaseIf database = Mockito.mock(DatabaseIf.class);
        Mockito.when(catalog.getName()).thenReturn("internal");
        Mockito.when(database.getCatalog()).thenReturn(catalog);
        Mockito.when(database.getFullName()).thenReturn("test_db");

        OlapTable firstPctTable = Mockito.mock(OlapTable.class);
        Mockito.when(firstPctTable.getName()).thenReturn("first_pct");
        Mockito.when(firstPctTable.getDatabase()).thenReturn(database);
        Partition firstPartition = Mockito.mock(Partition.class);
        Partition sharedPartition = Mockito.mock(Partition.class);
        Partition lastPartition = Mockito.mock(Partition.class);
        Mockito.when(firstPartition.getId()).thenReturn(11L);
        Mockito.when(sharedPartition.getId()).thenReturn(12L);
        Mockito.when(lastPartition.getId()).thenReturn(13L);
        Mockito.when(firstPctTable.getPartitionOrAnalysisException("first_p1")).thenReturn(firstPartition);
        Mockito.when(firstPctTable.getPartitionOrAnalysisException("first_shared")).thenReturn(sharedPartition);
        Mockito.when(firstPctTable.getPartitionOrAnalysisException("first_p3")).thenReturn(lastPartition);

        OlapTable secondPctTable = Mockito.mock(OlapTable.class);
        Mockito.when(secondPctTable.getName()).thenReturn("second_pct");
        Mockito.when(secondPctTable.getDatabase()).thenReturn(database);
        Partition secondFirstPartition = Mockito.mock(Partition.class);
        Partition secondLastPartition = Mockito.mock(Partition.class);
        Mockito.when(secondFirstPartition.getId()).thenReturn(21L);
        Mockito.when(secondLastPartition.getId()).thenReturn(22L);
        Mockito.when(secondPctTable.getPartitionOrAnalysisException("second_p1")).thenReturn(secondFirstPartition);
        Mockito.when(secondPctTable.getPartitionOrAnalysisException("second_p2")).thenReturn(secondLastPartition);

        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        Mockito.when(refreshContext.getByPartitionName("mv_p1")).thenReturn(
                ImmutableMap.<MTMVRelatedTableIf, Set<String>>of(
                        firstPctTable, Sets.newHashSet("first_p1", "first_shared"),
                        secondPctTable, Sets.newHashSet("second_p1")));
        Mockito.when(refreshContext.getByPartitionName("mv_p2")).thenReturn(
                ImmutableMap.<MTMVRelatedTableIf, Set<String>>of(
                        firstPctTable, Sets.newHashSet("first_shared", "first_p3"),
                        secondPctTable, Sets.newHashSet("second_p2")));

        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Map<BaseTableInfo, Set<Long>> result = Deencapsulation.invoke(
                task, "collectPctResetPartitionIds", refreshContext, Sets.newHashSet("mv_p1", "mv_p2"));

        Assertions.assertEquals(Sets.newHashSet(11L, 12L, 13L), result.get(new BaseTableInfo(firstPctTable)));
        Assertions.assertEquals(Sets.newHashSet(21L, 22L), result.get(new BaseTableInfo(secondPctTable)));
    }

    @Test
    public void testExecuteIvmAttemptRecordsFallbackReason() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(
                        IvmIncrRefreshResult.fallback(IvmFailureReason.CHANGELOG_NOT_ENABLED, "no_changelog")))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());
            Assertions.assertEquals("FALLBACK_ALLOWED", result.toString());
            Mockito.verify(ignored.constructed().get(0)).doRefresh(Mockito.any());
        }

        Assertions.assertEquals(IvmFailureReason.CHANGELOG_NOT_ENABLED.name(),
                Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    @Test
    public void testExecuteIvmAttemptRetriesRpcFailure() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();
        int originalMaxQueryRetryTime = Config.max_query_retry_time;
        Config.max_query_retry_time = 1;
        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenThrow(
                                new RuntimeException(new RpcException("be", "rpc failed")))
                        .thenReturn(IvmIncrRefreshResult.success()))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());

            Assertions.assertEquals("SUCCESS", result.toString());
            ArgumentCaptor<IvmIncrRefreshContext> refreshContextCaptor =
                    ArgumentCaptor.forClass(IvmIncrRefreshContext.class);
            Mockito.verify(ignored.constructed().get(0), Mockito.times(2))
                    .doRefresh(refreshContextCaptor.capture());
            Assertions.assertNotSame(refreshContextCaptor.getAllValues().get(0),
                    refreshContextCaptor.getAllValues().get(1));
        } finally {
            Config.max_query_retry_time = originalMaxQueryRetryTime;
        }
    }

    @Test
    public void testExecuteIvmAttemptRetriesMissingMvPartition() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();
        int originalMaxQueryRetryTime = Config.max_query_retry_time;
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        Config.max_query_retry_time = 1;
        Config.enable_debug_points = true;
        DebugPointUtil.clearDebugPoints();
        DebugPointUtil.addDebugPoint(MTMVTask.DEBUG_POINT_SKIP_PARTITION_SYNC);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(poneName));
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.nullable(MTMVRefreshContext.class), Mockito.nullable(Set.class), Mockito.nullable(Set.class)))
                .thenReturn(Collections.emptyMap());
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getBaseVersions(
                Mockito.same(mtmv), Mockito.anyMap()))
                .thenReturn(Mockito.mock(MTMVBaseVersions.class));
        AtomicInteger refreshCount = new AtomicInteger();
        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any())).thenAnswer(invocation -> {
                    if (refreshCount.getAndIncrement() == 0) {
                        return IvmIncrRefreshResult.fallback(IvmFailureReason.MV_PARTITION_NOT_FOUND,
                                "no partition for this tuple");
                    }
                    return IvmIncrRefreshResult.success();
                }))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());

            Assertions.assertEquals("SUCCESS", result.toString());
            Assertions.assertEquals(2, refreshCount.get());
            Assertions.assertEquals(2, ignored.constructed().size());
        } finally {
            DebugPointUtil.clearDebugPoints();
            Config.enable_debug_points = originalEnableDebugPoints;
            Config.max_query_retry_time = originalMaxQueryRetryTime;
        }
    }

    @Test
    public void testExecuteIvmAttemptFallsBackToCompleteForMissingRefreshSnapshot() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(false);
        MTMVTaskContext context = MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null);
        MTMVTask task = new MTMVTask(mtmv, relation, context);
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class)) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());

            Assertions.assertEquals("FALLBACK_TO_COMPLETE", result.toString());
            Assertions.assertTrue(ignored.constructed().isEmpty());
        }
        Assertions.assertEquals("INCOMPLETE_REFRESH_SNAPSHOT",
                Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    @Test
    public void testExecuteIvmAttemptRunsWithoutRefreshSnapshotWhenFallbackDisabled() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(false);
        MTMVTaskContext context = MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, false, null);
        MTMVTask task = new MTMVTask(mtmv, relation, context);
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, constructionContext) -> Mockito.when(
                        mock.doRefresh(Mockito.any()))
                        .thenReturn(IvmIncrRefreshResult.success()))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());

            Assertions.assertEquals("SUCCESS", result.toString());
            Assertions.assertEquals(1, ignored.constructed().size());
            InOrder inOrder = Mockito.inOrder(mtmv, ignored.constructed().get(0));
            inOrder.verify(mtmv).validateIvmRefreshStart(0L);
            inOrder.verify(ignored.constructed().get(0)).doRefresh(Mockito.any());
        }
    }

    @Test
    public void testExecuteIvmAttemptFallsBackToCompleteForPlanSignatureMismatchInAutoMode() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();
        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(
                        IvmIncrRefreshResult.fallback(IvmFailureReason.PLAN_SIGNATURE_MISMATCH, "layout drift")))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());
            Assertions.assertEquals("FALLBACK_TO_COMPLETE", result.toString());
        }

        Assertions.assertEquals(IvmFailureReason.PLAN_SIGNATURE_MISMATCH.name(),
                Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    @Test
    public void testExecuteIvmAttemptFallsBackToCompleteForBrokenBaseline() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(
                        IvmIncrRefreshResult.fallback(IvmFailureReason.CHANGELOG_BROKEN, "broken baseline")))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());
            Assertions.assertEquals("FALLBACK_TO_COMPLETE", result.toString());
        }
    }

    /**
     * The rebuild an incremental attempt runs first, for the MV partitions that need one, reads the tables the MV
     * does not partition by through their streams at the offsets. An offset changelog.ttl_seconds has expired stops
     * it the way it stops the delta, so the answer is the same: a request that may fall back goes to COMPLETE, the
     * only attempt that resets the stream baselines.
     */
    @Test
    public void testExpiredOffsetInTheRebuildBeforeTheDeltaFallsBackToComplete() throws Exception {
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null));

        Object result = runIvmAttemptWhoseRebuildFails(task, expiredOffsetFailure());

        Assertions.assertEquals("FALLBACK_TO_COMPLETE", result.toString());
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_BROKEN.name(),
                Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    @Test
    public void testMinMaxAndBitmapDeleteFallbackAllowsPartitionRefresh() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();

        for (IvmFailureReason reason : Lists.newArrayList(
                IvmFailureReason.MIN_MAX_BOUNDARY_HIT, IvmFailureReason.BITMAP_AGG_DELETE)) {
            MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                    RefreshMode.INCREMENTAL, true, null));
            try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(
                    IvmIncrRefreshManager.class,
                    (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                            .thenReturn(IvmIncrRefreshResult.fallback(reason, "boundary delete")))) {
                Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
                Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                        new ConnectContext(), Lists.newArrayList());
                Assertions.assertEquals("FALLBACK_ALLOWED", result.toString(),
                        reason + " should allow PARTITIONS fallback before COMPLETE");
                Assertions.assertEquals(reason.name(), Deencapsulation.getField(task, "ivmFallbackReason"));
            }
        }
    }

    @Test
    public void testCanUsePartialPartitionFallbackRequiresMultiPartitionPctSubset() {
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null));
        MTMVPartitionInfo followInfo = new MTMVPartitionInfo(MTMVPartitionType.FOLLOW_BASE_TABLE);
        Mockito.when(mtmv.getMvPartitionInfo()).thenReturn(followInfo);
        Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet("p1", "p2", "p3"));

        // Strict subset on multi-partition FOLLOW_BASE_TABLE MV -> allowed.
        Assertions.assertTrue((boolean) Deencapsulation.invoke(task, "canUsePartialPartitionFallback",
                Lists.newArrayList("p2")));
        // Duplicate base table scan (e.g. UNION ALL of the same PCT table) -> escalate to COMPLETE.
        Deencapsulation.setField(task, "hasDuplicateBaseTable", true);
        Assertions.assertFalse((boolean) Deencapsulation.invoke(task, "canUsePartialPartitionFallback",
                Lists.newArrayList("p2")));
        Deencapsulation.setField(task, "hasDuplicateBaseTable", false);
        // All partitions (e.g. non-PCT base table changed) -> escalate to COMPLETE.
        Assertions.assertFalse((boolean) Deencapsulation.invoke(task, "canUsePartialPartitionFallback",
                Lists.newArrayList("p1", "p2", "p3")));
        // Empty (NOT_REFRESH) -> escalate to COMPLETE.
        Assertions.assertFalse((boolean) Deencapsulation.invoke(task, "canUsePartialPartitionFallback",
                Lists.newArrayList()));

        // Single-partition FOLLOW_BASE_TABLE MV -> escalate to COMPLETE.
        Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet("p1"));
        Assertions.assertFalse((boolean) Deencapsulation.invoke(task, "canUsePartialPartitionFallback",
                Lists.newArrayList("p1")));

        // SELF_MANAGE MV -> escalate to COMPLETE.
        Mockito.when(mtmv.getMvPartitionInfo()).thenReturn(new MTMVPartitionInfo(MTMVPartitionType.SELF_MANAGE));
        Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet("p1", "p2"));
        Assertions.assertFalse((boolean) Deencapsulation.invoke(task, "canUsePartialPartitionFallback",
                Lists.newArrayList("p1")));
    }

    /** A request that may not fall back fails instead, with the reason it would have fallen back for. */
    @Test
    public void testExpiredOffsetInTheRebuildBeforeTheDeltaFailsAStrictRequest() {
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, false, null));

        JobException failure = Assertions.assertThrows(JobException.class,
                () -> runIvmAttemptWhoseRebuildFails(task, expiredOffsetFailure()));

        Assertions.assertTrue(failure.getMessage().contains("reason=" + IvmFailureReason.CHANGELOG_BROKEN));
        Assertions.assertTrue(failure.getMessage().contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED));
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_BROKEN.name(),
                Deencapsulation.getField(task, "ivmFallbackReason"));
        // and that is the reason the failed task reports, rather than the stage the rebuild ran in
        Assertions.assertEquals(IvmFailureReason.CHANGELOG_BROKEN.name(), Deencapsulation.getField(task, "failureStage"));
    }

    /**
     * Only a rebuild failure whose one repair is COMPLETE becomes a fallback. A missing MV partition is not one: the
     * sync-and-retry that answers it exists on the delta's path only, so it still fails the attempt, even for a
     * request that may fall back.
     */
    @Test
    public void testRebuildFailureCompleteDoesNotRepairStillFailsTheAttempt() {
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null));

        JobException failure = Assertions.assertThrows(JobException.class, () -> runIvmAttemptWhoseRebuildFails(
                task, new RuntimeException(IvmFailureClassifier.MV_PARTITION_NOT_FOUND_MSG)));

        Assertions.assertTrue(failure.getMessage().contains(IvmFailureClassifier.MV_PARTITION_NOT_FOUND_MSG));
        Assertions.assertNull(Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    // The failure planning raises for a MIN_DELTA read from an expired offset.
    private static RuntimeException expiredOffsetFailure() {
        return Assertions.assertThrows(RuntimeException.class, () -> ChangelogUtils.effectiveStartTso(99L, 100L, true));
    }

    /**
     * Runs the incremental attempt with p1 needing a rebuild and p2 caught up, the rebuild's read failing with
     * {@code failure}. The delta must not be reached.
     */
    private Object runIvmAttemptWhoseRebuildFails(MTMVTask task, RuntimeException failure) throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.hasRefreshSnapshot()).thenReturn(true);
        Mockito.when(mtmv.getRefreshPartitionNum()).thenReturn(1);
        Mockito.when(mtmvPartitionInfo.getPctInfos()).thenReturn(Collections.emptyList());
        Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet(poneName, ptwoName));
        Mockito.when(mtmv.getPartitionStates()).thenReturn(Maps.newHashMap(Map.of(
                poneName, new MTMVPartitionState(1, 2),
                ptwoName, new MTMVPartitionState(2, 2))));
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        Mockito.when(refreshContext.getByPartitionName(Mockito.anyString())).thenReturn(Collections.emptyMap());
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.anySet(), Mockito.anySet()))
                .thenReturn(Collections.emptyMap());

        ConnectContext mtmvCtx = new ConnectContext();
        mtmvCtx.setQueryId(new TUniqueId(1L, 2L));
        mtmvCtx.setThreadLocalInfo();
        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);
        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class);
                MockedConstruction<IvmIncrRefreshManager> delta
                        = Mockito.mockConstruction(IvmIncrRefreshManager.class)) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.anyMap()))
                    .thenReturn(mtmvCtx);
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenReturn(command);
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.eq(mtmvCtx), Mockito.eq(command), Mockito.any(StatementContext.class),
                    Mockito.anyString(), Mockito.any(Consumer.class))).thenThrow(failure);

            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            try {
                return Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request, mtmvCtx,
                        Lists.newArrayList());
            } finally {
                Assertions.assertTrue(delta.constructed().isEmpty());
            }
        } finally {
            ConnectContext.remove();
        }
    }





    @Test
    public void testExecuteIvmAttemptKeepsRefreshScopeForNonSignatureFallbackInAutoMode() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();
        // What an earlier phase had already put in the report: the fallback must not take it back out.
        Deencapsulation.setField(task, "needRefreshPartitions", new ConcurrentSkipListSet<>(Sets.newHashSet(poneName)));
        Deencapsulation.setField(task, "refreshMode", MTMVTask.MTMVTaskRefreshMode.PARTIAL);

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(
                        IvmIncrRefreshResult.fallback(IvmFailureReason.CHANGELOG_NOT_ENABLED, "no_changelog")))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());
            Assertions.assertEquals("FALLBACK_ALLOWED", result.toString());
        }

        Assertions.assertEquals(Sets.newHashSet(poneName),
                Deencapsulation.getField(task, "needRefreshPartitions"));
        Assertions.assertEquals(MTMVTask.MTMVTaskRefreshMode.PARTIAL,
                Deencapsulation.getField(task, "refreshMode"));
    }

    @Test
    public void testDebugPlanSignatureDriftFallsBackToFullRefresh() throws Exception {
        boolean originalEnableDebugPoints = Config.enable_debug_points;
        try {
            Config.enable_debug_points = true;
            DebugPointUtil.clearDebugPoints();
            IvmPlanSignature storedSignature = signatureForDebugDriftTest();
            DebugPointUtil.addDebugPointWithValue(IvmPlanSignGenerator.DEBUG_POINT_SIGNATURE_SALT,
                    "plan_changed");
            IvmPlanSignature currentSignature = signatureForDebugDriftTest();
            Assertions.assertNotEquals(storedSignature.getSha256(), currentSignature.getSha256());

            IvmInfo ivmInfo = new IvmInfo();
            ivmInfo.setPlanSignature(storedSignature.getSha256());
            Mockito.when(mtmv.getIvmInfo()).thenReturn(ivmInfo);
            Mockito.when(mtmv.isIvm()).thenReturn(true);
            Mockito.when(mtmv.getName()).thenReturn("test_mv");
            Mockito.when(mtmv.getPartitionNames()).thenReturn(Sets.newHashSet(poneName, ptwoName));

            MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
            MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();
            Deencapsulation.setField(task, "needRefreshPartitions",
                    new ConcurrentSkipListSet<>(Sets.newHashSet(poneName)));
            Deencapsulation.setField(task, "refreshMode", MTMVTask.MTMVTaskRefreshMode.PARTIAL);

            try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                    (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                        .thenReturn(
                            IvmIncrRefreshResult.fallback(IvmFailureReason.PLAN_SIGNATURE_MISMATCH,
                                    "layout drift")))) {
                Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
                Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                        new ConnectContext(), Lists.newArrayList());
                Assertions.assertEquals("FALLBACK_TO_COMPLETE", result.toString());
            }

            Assertions.assertEquals(IvmFailureReason.PLAN_SIGNATURE_MISMATCH.name(),
                    Deencapsulation.getField(task, "ivmFallbackReason"));
        } finally {
            DebugPointUtil.clearDebugPoints();
            Config.enable_debug_points = originalEnableDebugPoints;
        }
    }

    @Test
    public void testSuccessfulIncrementalRefreshPublishesFirstSignature() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();
        IvmPlanSignature signature = new IvmPlanSignature("layout", "signature", "plan tree");
        StmtExecutor executor = executorWithPlanSignature(signature);

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any())).thenAnswer(invocation -> {
                    IvmIncrRefreshContext refresh = invocation.getArgument(0);
                    refresh.getExecutorConsumer().accept(executor);
                    refresh.getExecutorConsumer().accept(null);
                    return IvmIncrRefreshResult.success();
                }))) {
            IvmIncrRefreshResult result = Deencapsulation.invoke(task, "executeSingleIvmAttempt",
                    refreshContext, Collections.emptySet());
            Assertions.assertTrue(result.isSuccess());
        }
        Mockito.verify(mtmv).initializeIvmPlanSignature(Mockito.same(signature), Mockito.anyLong(),
                Mockito.eq(task.getTaskId()), Mockito.eq(IvmRefreshMethod.INCREMENTAL));
    }

    @Test
    public void testSignatureMismatchCompleteCapturesConsistentPlanSignature() throws Exception {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "ivmFallbackReason", IvmFailureReason.PLAN_SIGNATURE_MISMATCH.name());
        IvmPlanSignature signature = new IvmPlanSignature("layout_s2", "signature_s2", "plan tree");

        executeCompleteRefresh(task, signature, signature);

        Assertions.assertSame(signature, task.takeRefreshedIvmPlanSignature());
        Assertions.assertNull(task.takeRefreshedIvmPlanSignature());
    }

    @Test
    public void testSignatureMismatchCompleteRejectsInconsistentBatchSignatures() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "ivmFallbackReason", IvmFailureReason.PLAN_SIGNATURE_MISMATCH.name());

        JobException exception = Assertions.assertThrows(JobException.class, () -> executeCompleteRefresh(task,
                new IvmPlanSignature("layout_s2", "signature_s2", "plan tree"),
                new IvmPlanSignature("layout_s3", "signature_s3", "plan tree")));

        Assertions.assertTrue(exception.getMessage().contains("inconsistent plan signatures"));
        Assertions.assertNull(task.takeRefreshedIvmPlanSignature());
    }

    @Test
    public void testOtherCompleteFallbackCapturesPlanSignature() throws Exception {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "ivmFallbackReason", IvmFailureReason.CHANGELOG_BROKEN.name());
        IvmPlanSignature signature = new IvmPlanSignature("layout_s2", "signature_s2", "plan tree");

        executeCompleteRefresh(task, signature, signature);

        Assertions.assertSame(signature, task.takeRefreshedIvmPlanSignature());
    }

    @Test
    public void testCapacityRebuildCapturesPlanSignatureWithoutFallback() throws Exception {
        Mockito.when(mtmv.getStatus()).thenReturn(new MTMVStatus(MTMVState.SCHEMA_CHANGE, "capacity changed"));
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        IvmPlanSignature signature = new IvmPlanSignature("layout_k4", "signature_k4", "plan tree");
        executeCompleteRefresh(task, signature, signature);
        Assertions.assertNull(Deencapsulation.getField(task, "ivmFallbackReason"));
        Assertions.assertSame(signature, task.takeRefreshedIvmPlanSignature());
    }

    @Test
    public void testUnionPreloadFailurePreservesCompletedGroupProgress() throws Exception {
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getRefreshPartitionNum()).thenReturn(1);
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        Mockito.when(refreshContext.preparePartitionSnapshots(Sets.newHashSet(poneName, ptwoName)))
                .thenThrow(new AnalysisException("union preload failed"));
        MTMVRefreshPartitionSnapshot firstSnapshot = Mockito.mock(MTMVRefreshPartitionSnapshot.class);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.anySet(), Mockito.eq(Sets.newHashSet(poneName))))
                .thenReturn(ImmutableMap.of(poneName, firstSnapshot));
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.anySet(), Mockito.eq(Sets.newHashSet(ptwoName))))
                .thenThrow(new AnalysisException("second group failed"));

        ConnectContext mtmvCtx = new ConnectContext();
        mtmvCtx.setQueryId(new TUniqueId(1L, 2L));
        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);
        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class)) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.anyMap())).thenReturn(mtmvCtx);
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenReturn(command);

            AnalysisException failure = Assertions.assertThrows(AnalysisException.class,
                    () -> Deencapsulation.invoke(task, "executePartitionBasedRefresh",
                            refreshContext, RefreshMode.COMPLETE, mtmvCtx,
                            Lists.newArrayList(poneName, ptwoName)));
            Assertions.assertTrue(failure.getMessage().contains("second group failed"));
        }

        Assertions.assertEquals(Sets.newHashSet(poneName),
                Deencapsulation.getField(task, "completedPartitions"));
        Map<String, MTMVRefreshPartitionSnapshot> snapshots = Deencapsulation.getField(task, "partitionSnapshots");
        Assertions.assertSame(firstSnapshot, snapshots.get(poneName));
        Assertions.assertFalse(snapshots.containsKey(ptwoName));
    }

    @Test
    public void testIvmExecutionFailureFallsBackToPartitions() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTaskContext context = MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, true, null);
        MTMVTask task = new MTMVTask(mtmv, relation, context);
        MTMVRefreshContext refreshContext = mockIvmIncrRefreshContext();

        try (MockedConstruction<IvmIncrRefreshManager> ignored = Mockito.mockConstruction(IvmIncrRefreshManager.class,
                (mock, constructionContext) -> Mockito.when(
                        mock.doRefresh(Mockito.any())).thenReturn(
                        IvmIncrRefreshResult.fallback(IvmFailureReason.INCREMENTAL_EXECUTION_FAILED, "delta failed")))) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());
            Assertions.assertEquals("FALLBACK_ALLOWED", result.toString());
        }

        Assertions.assertEquals(IvmFailureReason.INCREMENTAL_EXECUTION_FAILED.name(),
                Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    @Test
    public void testOldTaskJsonWithoutIvmFallbackReasonDeserializes() {
        String oldJson = "{\"di\":1,\"mi\":2,\"taskContext\":{\"triggerMode\":\"MANUAL\"}}";

        MTMVTask task = GsonUtils.GSON.fromJson(oldJson, MTMVTask.class);

        Assertions.assertNotNull(task);
        Assertions.assertNull(Deencapsulation.getField(task, "ivmFallbackReason"));
    }

    @Test
    public void testRefreshedIvmPlanSignatureIsNotSerialized() {
        MTMVTask task = new MTMVTask();
        Deencapsulation.setField(task, "refreshedIvmPlanSignature",
                new IvmPlanSignature("layout", "new_signature", "plan tree"));

        Assertions.assertFalse(GsonUtils.GSON.toJson(task).contains("new_signature"));
    }

    private IvmPlanSignature signatureForDebugDriftTest() {
        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        rewriteResult.setNormalizedPlan(buildSignaturePlan());
        return new IvmPlanSignGenerator().generate(rewriteResult.getNormalizedPlan());
    }

    private Plan buildSignaturePlan() {
        OlapTable table = PlanConstructor.newOlapTable(100L, "signature_t", 0, KeysType.UNIQUE_KEYS);
        table.setQualifiedDbName("test_db");
        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                Lists.newArrayList("test_db"));
        Slot idSlot = scan.getOutput().get(0);
        Alias rowIdAlias = new Alias(idSlot, Column.IVM_ROW_ID_COL);
        List<NamedExpression> outputs = Lists.newArrayList(rowIdAlias, idSlot);
        LogicalProject<?> project = new LogicalProject<>(outputs, scan);
        OlapTable targetTable = Mockito.mock(OlapTable.class);
        Mockito.when(targetTable.getName()).thenReturn("signature_mv");
        List<Column> targetColumns = Lists.newArrayList(
                new Column(Column.IVM_ROW_ID_COL, Type.INT, true, null, false, null, ""),
                new Column(idSlot.getName(), Type.INT, false, null, true, null, ""));
        Mockito.when(targetTable.getBaseSchema(true)).thenReturn(targetColumns);
        List<Slot> projectOutputs = project.getOutput();
        LogicalOlapTableSink<Plan> sink = new LogicalOlapTableSink<>(
                new Database(), targetTable, targetColumns, Collections.emptyList(),
                ImmutableList.copyOf(projectOutputs), false, TPartialUpdateNewRowPolicy.APPEND,
                DMLCommandType.INSERT, project);
        return sink.withChildAndUpdateOutput(project, ImmutableList.of(), ImmutableMap.of(), projectOutputs);
    }

    private void executeCompleteRefresh(MTMVTask task, IvmPlanSignature firstBatchSignature,
            IvmPlanSignature secondBatchSignature) throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getRefreshPartitionNum()).thenReturn(1);
        Mockito.when(mtmvPartitionInfo.getPctInfos()).thenReturn(Collections.emptyList());
        Database database = Mockito.mock(Database.class);
        Mockito.when(database.getFullName()).thenReturn("test_db");
        Mockito.when(mtmv.getDatabase()).thenReturn(database);

        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        Mockito.when(refreshContext.getByPartitionName(Mockito.anyString())).thenReturn(Collections.emptyMap());
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.anySet(), Mockito.anySet()))
                .thenReturn(Collections.emptyMap());

        ConnectContext mtmvCtx = new ConnectContext();
        mtmvCtx.setQueryId(new TUniqueId(1L, 2L));
        mtmvCtx.setThreadLocalInfo();
        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);
        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class)) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.anyMap()))
                    .thenReturn(mtmvCtx);
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenReturn(command);
            // Build nested mocks before starting the static stubbing chain.
            List<StmtExecutor> batchExecutors = Lists.newArrayList(
                    executorWithPlanSignature(firstBatchSignature),
                    executorWithPlanSignature(secondBatchSignature));
            AtomicInteger batchIndex = new AtomicInteger();
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.eq(mtmvCtx), Mockito.eq(command), Mockito.any(StatementContext.class),
                    Mockito.anyString(), Mockito.any(Consumer.class))).thenAnswer(invocation -> {
                        Consumer<StmtExecutor> executorConsumer = invocation.getArgument(4);
                        executorConsumer.accept(batchExecutors.get(batchIndex.getAndIncrement()));
                        executorConsumer.accept(null);
                        return null;
                    });

            Deencapsulation.invoke(task, "executePartitionBasedRefresh",
                    refreshContext, RefreshMode.COMPLETE, mtmvCtx, Lists.newArrayList(poneName, ptwoName));
        } finally {
            ConnectContext.remove();
        }
    }

    private StmtExecutor executorWithPlanSignature(IvmPlanSignature signature) {
        IvmRewriteResult rewriteResult = new IvmRewriteResult();
        rewriteResult.setPlanSignature(signature);
        CascadesContext cascadesContext = Mockito.mock(CascadesContext.class);
        Mockito.when(cascadesContext.getIvmRewriteResult()).thenReturn(Optional.of(rewriteResult));
        NereidsPlanner planner = Mockito.mock(NereidsPlanner.class);
        Mockito.when(planner.getCascadesContext()).thenReturn(cascadesContext);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);
        Mockito.when(executor.planner()).thenReturn(planner);
        return executor;
    }

    private MTMVRefreshContext mockIvmIncrRefreshContext() throws AnalysisException {
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.same(refreshContext), Mockito.nullable(Set.class))).thenReturn(Lists.newArrayList(poneName));
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.nullable(Set.class), Mockito.nullable(Set.class)))
                .thenReturn(Collections.emptyMap());
        return refreshContext;
    }

    @Test
    public void testRegisterExecutorRejectsCancelledTask() {
        MTMVTask task = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        task.setStatus(TaskStatus.CANCELED);
        org.apache.doris.qe.StmtExecutor executor = Mockito.mock(org.apache.doris.qe.StmtExecutor.class);

        boolean rejected = false;
        try {
            task.registerExecutor(executor);
        } catch (IllegalStateException e) {
            rejected = true;
        }
        Assertions.assertTrue(rejected, "registerExecutor must reject a cancelled task");
        // A cancelled task must not expose a registered executor to the cancel path.
        Assertions.assertNull(Deencapsulation.getField(task, "executor"));
    }

    @Test
    public void testRegisterExecutorAcceptsRunningTask() {
        MTMVTask task = new MTMVTask(mtmv, relation,
                MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null, RefreshMode.INCREMENTAL, true, null));
        task.setStatus(TaskStatus.RUNNING);
        org.apache.doris.qe.StmtExecutor executor = Mockito.mock(org.apache.doris.qe.StmtExecutor.class);

        task.registerExecutor(executor);
        Assertions.assertSame(executor, Deencapsulation.getField(task, "executor"));
        // Registering null clears the field (used by executeCommand's finally after the command finishes).
        task.registerExecutor(null);
        Assertions.assertNull(Deencapsulation.getField(task, "executor"));
    }

    /**
     * The rebuild an incremental attempt runs first, for an invalidated partition, commits data of its own. Followed
     * by the delta, the task refreshed the MV in two ways, which is MIXED -- and it is not a fallback, because the
     * incremental refresh never gave up.
     */
    @Test
    public void testARebuildBeforeTheDeltaIsAMixedRefreshAndNotAFallback() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        // An append-only detail MV captures no plan signature, which keeps the mocked batch from needing one.
        Mockito.when(mtmv.isIvmAppendOnlyDupTable()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getDatabase()).thenReturn(Mockito.mock(Database.class));
        Mockito.when(mtmv.getRefreshPartitionNum()).thenReturn(1);
        Mockito.when(mtmvPartitionInfo.getPctInfos()).thenReturn(Collections.emptyList());
        Mockito.when(mtmv.getPartitionStates()).thenReturn(Maps.newHashMap(Map.of(
                poneName, new MTMVPartitionState(1, 2),
                ptwoName, new MTMVPartitionState(2, 2))));
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        Mockito.when(refreshContext.getByPartitionName(Mockito.anyString())).thenReturn(Collections.emptyMap());
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.generatePartitionSnapshots(
                Mockito.same(refreshContext), Mockito.anySet(), Mockito.anySet()))
                .thenReturn(Collections.emptyMap());
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.same(refreshContext), Mockito.nullable(Set.class)))
                .thenReturn(Lists.newArrayList(poneName, ptwoName));
        MTMVTask task = new MTMVTask(mtmv, relation, MTMVTaskContext.of(MTMVTaskTriggerMode.MANUAL, null,
                RefreshMode.INCREMENTAL, false, null));

        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);
        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class);
                MockedConstruction<IvmIncrRefreshManager> delta = Mockito.mockConstruction(
                        IvmIncrRefreshManager.class, (mock, context) -> Mockito.when(mock.doRefresh(Mockito.any()))
                                .thenReturn(IvmIncrRefreshResult.success()))) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.anyMap()))
                    .thenAnswer(invocation -> contextWithQueryId());
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenReturn(command);

            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    contextWithQueryId(), Lists.newArrayList());

            Assertions.assertEquals("SUCCESS", result.toString());
            Assertions.assertEquals(1, delta.constructed().size());
        }

        Assertions.assertEquals(Sets.newHashSet(IvmRefreshMethod.PARTITION_REBUILD, IvmRefreshMethod.INCREMENTAL),
                Deencapsulation.getField(task, "committedRefreshKinds"));
        endTask(task, TaskStatus.SUCCESS);
        Assertions.assertEquals(IvmRefreshMethod.MIXED, task.getIvmRefreshMethod());
        Assertions.assertFalse(task.isIvmFallback());
    }

    /** An incremental attempt that finds every partition up to date commits nothing, and reports NONE. */
    @Test
    public void testAnIncrementalAttemptWithNothingToCatchUpCommitsNothing() throws Exception {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.getMTMVNeedRefreshPartitions(
                Mockito.same(refreshContext), Mockito.nullable(Set.class))).thenReturn(Lists.newArrayList());
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        try (MockedConstruction<IvmIncrRefreshManager> delta = Mockito.mockConstruction(IvmIncrRefreshManager.class)) {
            Object request = Deencapsulation.invoke(task, "resolveRefreshRequest");
            Object result = Deencapsulation.invoke(task, "executeIvmAttempt", refreshContext, request,
                    new ConnectContext(), Lists.newArrayList());

            Assertions.assertEquals("SUCCESS", result.toString());
            Assertions.assertTrue(delta.constructed().isEmpty());
        }

        endTask(task, TaskStatus.SUCCESS);
        Assertions.assertEquals(IvmRefreshMethod.NONE, task.getIvmRefreshMethod());
    }

    /**
     * Each batch the partition executor commits notes the kind of work it was -- a rebuild of the partitions it names,
     * or of the whole MV -- and a batch that fails notes nothing.
     */
    @Test
    public void testEachCommittedBatchNotesItsKindOfWork() throws Exception {
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getDatabase()).thenReturn(Mockito.mock(Database.class));
        Mockito.when(mtmv.getRefreshPartitionNum()).thenReturn(1);
        Mockito.when(mtmvPartitionInfo.getPctInfos()).thenReturn(Collections.emptyList());
        MTMVRefreshContext refreshContext = Mockito.mock(MTMVRefreshContext.class);
        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class)) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.anyMap()))
                    .thenAnswer(invocation -> contextWithQueryId());
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenReturn(command);
            AtomicInteger batches = new AtomicInteger();
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.executeCommand(Mockito.any(ConnectContext.class),
                    Mockito.eq(command), Mockito.any(StatementContext.class), Mockito.anyString(),
                    Mockito.any(Consumer.class))).thenAnswer(invocation -> {
                        if (batches.incrementAndGet() == 1) {
                            throw new RuntimeException("the first batch failed");
                        }
                        return null;
                    });

            Assertions.assertThrows(JobException.class, () -> Deencapsulation.invoke(task,
                    "executePartitionBasedRefresh", refreshContext, RefreshMode.PARTITIONS, new ConnectContext(),
                    Lists.newArrayList(poneName)));
            Assertions.assertTrue(((Set<?>) Deencapsulation.getField(task, "committedRefreshKinds")).isEmpty());

            Deencapsulation.invoke(task, "executePartitionBasedRefresh", refreshContext, RefreshMode.COMPLETE,
                    new ConnectContext(), Lists.newArrayList(poneName, ptwoName));
            Assertions.assertEquals(3, batches.get());
            Deencapsulation.invoke(task, "executePartitionBasedRefresh", refreshContext, RefreshMode.PARTITIONS,
                    new ConnectContext(), Lists.newArrayList(ptwoName));
        }

        Assertions.assertEquals(Sets.newHashSet(IvmRefreshMethod.COMPLETE, IvmRefreshMethod.PARTITION_REBUILD),
                Deencapsulation.getField(task, "committedRefreshKinds"));
    }

    /**
     * A task falls back when the incremental attempt has given up and an attempt replacing it commits data. What
     * committed before it gave up -- the rebuild of invalidated partitions -- does not make it one, and neither does a
     * fallback that commits nothing.
     */
    @Test
    public void testOnlyWhatCommitsAfterTheIncrementalAttemptGaveUpIsAFallback() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        Deencapsulation.invoke(task, "recordCommitted", IvmRefreshMethod.PARTITION_REBUILD);
        Assertions.assertFalse(task.isIvmFallback());

        Deencapsulation.setField(task, "fallingBack", true);
        Assertions.assertFalse(task.isIvmFallback());
        Deencapsulation.invoke(task, "recordCommitted", IvmRefreshMethod.COMPLETE);
        Assertions.assertTrue(task.isIvmFallback());
        Assertions.assertEquals(Sets.newHashSet(IvmRefreshMethod.PARTITION_REBUILD, IvmRefreshMethod.COMPLETE),
                Deencapsulation.getField(task, "committedRefreshKinds"));
    }

    /**
     * Giving up the incremental attempt is a fallback, except where the MV has no baseline yet: an MV no refresh has
     * succeeded on builds its first one, which is what INCOMPLETE_REFRESH_SNAPSHOT says there. Once a refresh has
     * succeeded, the same reason means the baseline was lost, and rebuilding it is a fallback.
     */
    @Test
    public void testBuildingTheFirstBaselineIsNotAFallback() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));

        Deencapsulation.setField(task, "ivmFallbackReason", IvmFailureReason.MIN_MAX_BOUNDARY_HIT.name());
        Assertions.assertTrue((boolean) Deencapsulation.invoke(task, "givingUpTheIncrementalAttemptIsAFallback"));

        Deencapsulation.setField(task, "ivmFallbackReason", MTMVTask.INCOMPLETE_REFRESH_SNAPSHOT);
        Mockito.when(mtmv.hasSucceededIvmRefresh()).thenReturn(false);
        Assertions.assertFalse((boolean) Deencapsulation.invoke(task, "givingUpTheIncrementalAttemptIsAFallback"));
        Mockito.when(mtmv.hasSucceededIvmRefresh()).thenReturn(true);
        Assertions.assertTrue((boolean) Deencapsulation.invoke(task, "givingUpTheIncrementalAttemptIsAFallback"));
    }

    /**
     * A failure that no IvmFailureReason names reports the stage it happened in: an MV whose query no longer analyzes,
     * one whose partitions cannot be aligned with its base tables', and a refresh statement that fails.
     */
    @Test
    public void testAFailureReportsTheStageItHappenedIn() throws Exception {
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        Mockito.when(mtmv.getRefreshPartitionNum()).thenReturn(1);
        Mockito.when(mtmvPartitionInfo.getPctInfos()).thenReturn(Collections.emptyList());
        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);
        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<MTMVRefreshContext> refreshContextStatic = Mockito.mockStatic(MTMVRefreshContext.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class)) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.anyMap()))
                    .thenAnswer(invocation -> contextWithQueryId());
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.generateMTMVRelation(Mockito.anySet(), Mockito.anySet()))
                    .thenReturn(relation);
            refreshContextStatic.when(() -> MTMVRefreshContext.buildContext(
                    Mockito.eq(mtmv), Mockito.anyMap(), Mockito.anyMap()))
                    .thenReturn(Mockito.mock(MTMVRefreshContext.class));
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenReturn(command);
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.executeCommand(Mockito.any(ConnectContext.class),
                    Mockito.eq(command), Mockito.any(StatementContext.class), Mockito.anyString(),
                    Mockito.any(Consumer.class))).thenThrow(new RuntimeException("the refresh statement failed"));

            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.getBaseTableFromQuery(Mockito.any(), Mockito.any()))
                    .thenThrow(new org.apache.doris.nereids.exceptions.AnalysisException("Unknown table"));
            Assertions.assertEquals(IvmRefreshFailureStage.QUERY_UNUSABLE.name(), failureStageOfARunThatFails());

            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.getBaseTableFromQuery(Mockito.any(), Mockito.any()))
                    .thenReturn(new MTMVPlanUtil.QueryAnalysisResult(Sets.newHashSet(), Sets.newHashSet(), false));
            mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.alignMvPartition(Mockito.eq(mtmv), Mockito.anyMap()))
                    .thenThrow(new AnalysisException("the partition column changed"));
            Assertions.assertEquals(IvmRefreshFailureStage.PARTITION_SYNC_FAILED.name(), failureStageOfARunThatFails());

            mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.alignMvPartition(Mockito.eq(mtmv), Mockito.anyMap()))
                    .thenReturn(null);
            Assertions.assertEquals(IvmRefreshFailureStage.EXECUTION_FAILED.name(), failureStageOfARunThatFails());
        }
    }

    /**
     * How an IVM MV was refreshed, and why a failed task failed, are decided as the task ends, from what it committed
     * and the stage it failed in. A task of an MV that is not an IVM MV reports neither.
     */
    @Test
    public void testTheRefreshReportIsDecidedAsTheTaskEnds() {
        Mockito.when(mtmv.isIvm()).thenReturn(true);
        MTMVTask succeeded = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Assertions.assertNull(succeeded.getIvmRefreshMethod());
        Deencapsulation.invoke(succeeded, "recordCommitted", IvmRefreshMethod.INCREMENTAL);
        endTask(succeeded, TaskStatus.SUCCESS);
        Assertions.assertEquals(IvmRefreshMethod.INCREMENTAL, succeeded.getIvmRefreshMethod());
        Assertions.assertNull(succeeded.getIvmFailureReason());

        MTMVTask failed = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(failed, "failureStage", IvmFailureReason.MIN_MAX_BOUNDARY_HIT.name());
        endTask(failed, TaskStatus.FAILED);
        Assertions.assertEquals(IvmRefreshMethod.NONE, failed.getIvmRefreshMethod());
        Assertions.assertEquals(IvmFailureReason.MIN_MAX_BOUNDARY_HIT.name(), failed.getIvmFailureReason());

        Mockito.when(mtmv.isIvm()).thenReturn(false);
        MTMVTask plain = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.invoke(plain, "recordCommitted", IvmRefreshMethod.COMPLETE);
        endTask(plain, TaskStatus.FAILED);
        Assertions.assertNull(plain.getIvmRefreshMethod());
        Assertions.assertNull(plain.getIvmFailureReason());
    }

    @Test
    public void testTaskInfoContainsIvmRefreshMethodColumn() {
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("test_db");
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        int columnIndex = MTMVTask.COLUMN_TO_INDEX.get("ivmrefreshmethod");

        List<TCell> cells = task.getTvfInfo("job").getColumnValue();
        Assertions.assertEquals(MTMVTask.SCHEMA.size(), cells.size());
        // a task that has not ended, or of an MV that is not an IVM MV
        Assertions.assertEquals(FeConstants.null_string, cells.get(columnIndex).getStringVal());

        Deencapsulation.setField(task, "ivmRefreshMethod", IvmRefreshMethod.PARTITION_REBUILD);
        cells = task.getTvfInfo("job").getColumnValue();
        Assertions.assertEquals("PARTITION_REBUILD", cells.get(columnIndex).getStringVal());
    }

    /** What the refresh report is decided from stays out of the journal; the report itself goes into it. */
    @Test
    public void testTheRefreshReportIsJournaledWithTheTask() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        Deencapsulation.setField(task, "ivmRefreshMethod", IvmRefreshMethod.COMPLETE);
        Deencapsulation.setField(task, "ivmFailureReason", IvmRefreshFailureStage.EXECUTION_FAILED.name());
        Deencapsulation.setField(task, "ivmFallback", true);
        Deencapsulation.setField(task, "fallingBack", true);
        Deencapsulation.invoke(task, "recordCommitted", IvmRefreshMethod.INCREMENTAL);

        String json = GsonUtils.GSON.toJson(task);
        Assertions.assertFalse(json.contains("committedRefreshKinds"), json);
        Assertions.assertFalse(json.contains("fallingBack"), json);
        Assertions.assertFalse(json.contains("failureStage"), json);
        MTMVTask replayed = GsonUtils.GSON.fromJson(json, MTMVTask.class);
        Assertions.assertEquals(IvmRefreshMethod.COMPLETE, replayed.getIvmRefreshMethod());
        Assertions.assertEquals(IvmRefreshFailureStage.EXECUTION_FAILED.name(), replayed.getIvmFailureReason());
        Assertions.assertTrue(replayed.isIvmFallback());
    }

    /** Runs a task that fails and returns the failure stage it reached. */
    private String failureStageOfARunThatFails() {
        MTMVTask task = new MTMVTask(mtmv, relation, new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL));
        task.setStatus(TaskStatus.RUNNING);
        Assertions.assertThrows(JobException.class, task::run);
        return Deencapsulation.getField(task, "failureStage");
    }

    /** Ends the task as {@code status} and has it publish its result, the way onSuccess, onFail and a STOP do. */
    private void endTask(MTMVTask task, TaskStatus status) {
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("test_db");
        Mockito.when(mtmv.getName()).thenReturn("test_mv");
        task.setStatus(status);
        task.setStartTimeMs(1000L);
        task.setFinishTimeMs(3500L);
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(Mockito.mock(Env.class));
            Deencapsulation.invoke(task, "after");
        }
    }

    private static ConnectContext contextWithQueryId() {
        ConnectContext context = new ConnectContext();
        context.setQueryId(new TUniqueId(1L, 2L));
        return context;
    }

    @Test
    public void testRefreshPartitionsForwardsTaskSessionVariables() throws Exception {
        Mockito.when(mtmv.getQuerySql()).thenReturn("select k1 from test_db.base_table");
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());
        Mockito.when(mtmvPartitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.SELF_MANAGE);

        Map<String, String> hintVars = ImmutableMap.of("query_timeout", "600", "parallel_pipeline_task_num", "4");
        MTMVTaskContext taskCtx = MTMVTaskContext.of(
                MTMVTaskTriggerMode.MANUAL, Collections.emptyList(), RefreshMode.COMPLETE, false, null, hintVars);
        MTMVTask task = new MTMVTask(mtmv, relation, taskCtx);
        ConnectContext mtmvCtx = contextWithQueryId();
        mtmvCtx.setThreadLocalInfo();
        UpdateMvByPartitionCommand command = Mockito.mock(UpdateMvByPartitionCommand.class);

        try (MockedStatic<MTMVPlanUtil> mtmvPlanUtilStatic = Mockito.mockStatic(MTMVPlanUtil.class);
                MockedStatic<UpdateMvByPartitionCommand> updateMvStatic
                        = Mockito.mockStatic(UpdateMvByPartitionCommand.class)) {
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.eq(hintVars)))
                    .thenReturn(mtmvCtx);
            updateMvStatic.when(() -> UpdateMvByPartitionCommand.from(
                    Mockito.eq(mtmv), Mockito.anySet(), Mockito.anyMap(), Mockito.any(StatementContext.class)))
                    .thenReturn(command);
            mtmvPlanUtilStatic.when(() -> MTMVPlanUtil.executeCommand(
                    Mockito.eq(mtmvCtx), Mockito.eq(command), Mockito.any(StatementContext.class),
                    Mockito.anyString(), Mockito.any(Consumer.class))).thenAnswer(invocation -> null);

            Deencapsulation.invoke(task, "refreshPartitions",
                    Collections.singleton("p1"), Collections.emptyMap(), Optional.empty(), RefreshMode.COMPLETE);

            mtmvPlanUtilStatic.verify(() -> MTMVPlanUtil.createMTMVRefreshContext(
                    Mockito.eq(mtmv), Mockito.anyList(), Mockito.eq(hintVars)));
        } finally {
            ConnectContext.remove();
        }
    }

    @Test
    public void testReconcileIvmStreamsSkipsExcludedNonOlapTable() throws Exception {
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        Mockito.when(mtmv.getId()).thenReturn(100L);
        Mockito.when(mtmv.getName()).thenReturn("mv_ivm");

        MTMVRelation testRelation = Mockito.mock(MTMVRelation.class);
        BaseTableInfo excludedExtInfo = new BaseTableInfo(new TableNameInfo("ext_ctl", "ext_db", "dim_ext"));
        BaseTableInfo olapInfo = new BaseTableInfo(new TableNameInfo("internal", "test_db", "fact_olap"));
        Mockito.when(testRelation.getBaseTablesOneLevelAndFromView()).thenReturn(Sets.newLinkedHashSet(
                ImmutableList.of(excludedExtInfo, olapInfo)));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.singleton(
                new TableNameInfo("ext_ctl", "ext_db", "dim_ext")));

        View excludedExtTable = Mockito.mock(View.class);
        Mockito.when(excludedExtTable.getFullQualifiers()).thenReturn(
                ImmutableList.of("ext_ctl", "ext_db", "dim_ext"));
        OlapTable olapTable = Mockito.mock(OlapTable.class);
        Mockito.when(olapTable.getFullQualifiers()).thenReturn(ImmutableList.of("internal", "test_db", "fact_olap"));
        Mockito.when(mvDb.getTableNullable(Mockito.anyString())).thenReturn(null);

        MTMVTaskContext taskCtx = new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL);
        MTMVTask task = new MTMVTask(mtmv, testRelation, taskCtx);
        ConnectContext ctx = new ConnectContext();

        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableExcluded(Mockito.anySet(), Mockito.any()))
                .thenCallRealMethod();
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableNamelike(Mockito.any(), Mockito.any()))
                .thenCallRealMethod();
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(excludedExtInfo)).thenReturn(excludedExtTable);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(olapInfo)).thenReturn(olapTable);

        try (MockedStatic<CreateMTMVCommand> createCmdStatic = Mockito.mockStatic(CreateMTMVCommand.class)) {
            Deencapsulation.invoke(task, "reconcileIvmStreams", ctx);

            mtmvUtilStatic.verify(() -> MTMVUtil.getTable(excludedExtInfo));
            createCmdStatic.verify(() -> CreateMTMVCommand.createTableStream(ctx, mvDb, mtmv, olapTable));
        }
    }

    @Test
    public void testReconcileIvmStreamsUsesLiveQualifiersWhenCaseChanges() throws Exception {
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        Mockito.when(mtmv.getId()).thenReturn(100L);
        Mockito.when(mtmv.getName()).thenReturn("mv_ivm");

        // Under lower_case_table_names=2, recorded qualifier 'src' matches excluded_trigger_tables
        // ('src'), while the live resolved table was renamed in case to 'SRC' (not excluded).
        // Reconciliation must resolve the live table first and provision its stream.
        MTMVRelation testRelation = Mockito.mock(MTMVRelation.class);
        BaseTableInfo recordedLower = new BaseTableInfo(new TableNameInfo("internal", "test_db", "src"));
        Mockito.when(testRelation.getBaseTablesOneLevelAndFromView()).thenReturn(Collections.singleton(recordedLower));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.singleton(
                new TableNameInfo("internal", "test_db", "src")));

        OlapTable liveUpper = Mockito.mock(OlapTable.class);
        Mockito.when(liveUpper.getFullQualifiers()).thenReturn(ImmutableList.of("internal", "test_db", "SRC"));
        Mockito.when(mvDb.getTableNullable(Mockito.anyString())).thenReturn(null);

        MTMVTaskContext taskCtx = new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL);
        MTMVTask task = new MTMVTask(mtmv, testRelation, taskCtx);
        ConnectContext ctx = new ConnectContext();

        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableExcluded(Mockito.anySet(), Mockito.any()))
                .thenCallRealMethod();
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableNamelike(Mockito.any(), Mockito.any()))
                .thenCallRealMethod();
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(recordedLower)).thenReturn(liveUpper);

        try (MockedStatic<CreateMTMVCommand> createCmdStatic = Mockito.mockStatic(CreateMTMVCommand.class)) {
            Deencapsulation.invoke(task, "reconcileIvmStreams", ctx);

            mtmvUtilStatic.verify(() -> MTMVUtil.getTable(recordedLower));
            createCmdStatic.verify(() -> CreateMTMVCommand.createTableStream(ctx, mvDb, mtmv, liveUpper));
        }
    }

    @Test
    public void testReconcileIvmStreamsSkipsRenamedExcludedNonOlapTable() throws Exception {
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        Mockito.when(mtmv.getId()).thenReturn(100L);
        Mockito.when(mtmv.getName()).thenReturn("mv_ivm");

        MTMVRelation testRelation = Mockito.mock(MTMVRelation.class);
        BaseTableInfo renamedInfo = new BaseTableInfo(new TableNameInfo("internal", "test_db", "old_name"));
        BaseTableInfo olapInfo = new BaseTableInfo(new TableNameInfo("internal", "test_db", "fact_olap"));
        Mockito.when(testRelation.getBaseTablesOneLevelAndFromView()).thenReturn(Sets.newLinkedHashSet(
                ImmutableList.of(renamedInfo, olapInfo)));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.singleton(
                new TableNameInfo("internal", "test_db", "new_excluded_view")));

        View view = Mockito.mock(View.class);
        Mockito.when(view.getFullQualifiers()).thenReturn(
                ImmutableList.of("internal", "test_db", "new_excluded_view"));
        OlapTable olapTable = Mockito.mock(OlapTable.class);
        Mockito.when(olapTable.getFullQualifiers()).thenReturn(
                ImmutableList.of("internal", "test_db", "fact_olap"));
        Mockito.when(mvDb.getTableNullable(Mockito.anyString())).thenReturn(null);

        MTMVTaskContext taskCtx = new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL);
        MTMVTask task = new MTMVTask(mtmv, testRelation, taskCtx);
        ConnectContext ctx = new ConnectContext();

        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableExcluded(Mockito.anySet(), Mockito.any()))
                .thenCallRealMethod();
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableNamelike(Mockito.any(), Mockito.any()))
                .thenCallRealMethod();
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(renamedInfo)).thenReturn(view);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(olapInfo)).thenReturn(olapTable);

        try (MockedStatic<CreateMTMVCommand> createCmdStatic = Mockito.mockStatic(CreateMTMVCommand.class)) {
            Deencapsulation.invoke(task, "reconcileIvmStreams", ctx);

            mtmvUtilStatic.verify(() -> MTMVUtil.getTable(renamedInfo));
            createCmdStatic.verify(() -> CreateMTMVCommand.createTableStream(ctx, mvDb, mtmv, olapTable));
        }
    }

    @Test
    public void testReconcileIvmStreamsHandlesLegacyIdOnlyBaseTableInfo() throws Exception {
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        Mockito.when(mtmv.getId()).thenReturn(100L);
        Mockito.when(mtmv.getName()).thenReturn("mv_ivm");

        MTMVRelation testRelation = Mockito.mock(MTMVRelation.class);
        BaseTableInfo legacyExcludedInfo = Mockito.mock(BaseTableInfo.class);
        BaseTableInfo legacyOlapInfo = Mockito.mock(BaseTableInfo.class);
        Mockito.when(testRelation.getBaseTablesOneLevelAndFromView()).thenReturn(Sets.newLinkedHashSet(
                ImmutableList.of(legacyExcludedInfo, legacyOlapInfo)));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.singleton(
                new TableNameInfo("ext_ctl", "ext_db", "legacy_excluded_ext")));

        View excludedTable = Mockito.mock(View.class);
        Mockito.when(excludedTable.getFullQualifiers()).thenReturn(
                ImmutableList.of("ext_ctl", "ext_db", "legacy_excluded_ext"));
        OlapTable olapTable = Mockito.mock(OlapTable.class);
        Mockito.when(olapTable.getFullQualifiers()).thenReturn(
                ImmutableList.of("internal", "test_db", "legacy_olap"));
        Mockito.when(mvDb.getTableNullable(Mockito.anyString())).thenReturn(null);

        MTMVTaskContext taskCtx = new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL);
        MTMVTask task = new MTMVTask(mtmv, testRelation, taskCtx);
        ConnectContext ctx = new ConnectContext();

        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableExcluded(Mockito.anySet(), Mockito.any()))
                .thenCallRealMethod();
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableNamelike(Mockito.any(), Mockito.any()))
                .thenCallRealMethod();
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(legacyExcludedInfo)).thenReturn(excludedTable);
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(legacyOlapInfo)).thenReturn(olapTable);

        try (MockedStatic<CreateMTMVCommand> createCmdStatic = Mockito.mockStatic(CreateMTMVCommand.class)) {
            Deencapsulation.invoke(task, "reconcileIvmStreams", ctx);

            mtmvUtilStatic.verify(() -> MTMVUtil.getTable(legacyExcludedInfo));
            mtmvUtilStatic.verify(() -> MTMVUtil.getTable(legacyOlapInfo));
            createCmdStatic.verify(() -> CreateMTMVCommand.createTableStream(ctx, mvDb, mtmv, olapTable));
        }
    }

    @Test
    public void testReconcileIvmStreamsRejectsUnexcludedNonOlapTableWithJobException() {
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        Mockito.when(mtmv.getName()).thenReturn("mv_ivm");

        MTMVRelation testRelation = Mockito.mock(MTMVRelation.class);
        BaseTableInfo viewInfo = new BaseTableInfo(new TableNameInfo("internal", "test_db", "replaced_with_view"));
        Mockito.when(testRelation.getBaseTablesOneLevelAndFromView()).thenReturn(Collections.singleton(viewInfo));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());

        View view = Mockito.mock(View.class);
        Mockito.when(view.getFullQualifiers()).thenReturn(
                ImmutableList.of("internal", "test_db", "replaced_with_view"));
        Mockito.when(view.getName()).thenReturn("replaced_with_view");
        Mockito.when(view.getType()).thenReturn(TableType.VIEW);

        MTMVTaskContext taskCtx = new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL);
        MTMVTask task = new MTMVTask(mtmv, testRelation, taskCtx);
        ConnectContext ctx = new ConnectContext();

        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableExcluded(Mockito.anySet(), Mockito.any()))
                .thenCallRealMethod();
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableNamelike(Mockito.any(), Mockito.any()))
                .thenCallRealMethod();
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(viewInfo)).thenReturn(view);

        JobException ex = Assertions.assertThrows(JobException.class,
                () -> Deencapsulation.invoke(task, "reconcileIvmStreams", ctx));
        Assertions.assertTrue(ex.getMessage().contains("mv=mv_ivm"),
                "unexpected message: " + ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("replaced_with_view"),
                "unexpected message: " + ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("is not an OlapTable"),
                "unexpected message: " + ex.getMessage());
        Assertions.assertTrue(ex.getMessage().contains("VIEW"),
                "unexpected message: " + ex.getMessage());
    }

    @Test
    public void testReconcileIvmStreamsOnlyReconcilesDirectBaseTables() throws Exception {
        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mtmv.getDatabase()).thenReturn(mvDb);
        Mockito.when(mtmv.getId()).thenReturn(100L);
        Mockito.when(mtmv.getName()).thenReturn("mv_ivm");

        MTMVRelation testRelation = Mockito.mock(MTMVRelation.class);
        BaseTableInfo grandparentInfo = new BaseTableInfo(new TableNameInfo("internal", "test_db", "gp_base"));
        BaseTableInfo directChildInfo = new BaseTableInfo(new TableNameInfo("internal", "test_db", "direct_mv"));
        Mockito.when(testRelation.getBaseTables()).thenReturn(Sets.newLinkedHashSet(
                ImmutableList.of(grandparentInfo, directChildInfo)));
        Mockito.when(testRelation.getBaseTablesOneLevelAndFromView()).thenReturn(
                Collections.singleton(directChildInfo));
        Mockito.when(mtmv.getExcludedTriggerTables()).thenReturn(Collections.emptySet());

        OlapTable directTable = Mockito.mock(OlapTable.class);
        Mockito.when(directTable.getFullQualifiers()).thenReturn(
                ImmutableList.of("internal", "test_db", "direct_mv"));
        Mockito.when(mvDb.getTableNullable(Mockito.anyString())).thenReturn(null);

        MTMVTaskContext taskCtx = new MTMVTaskContext(MTMVTaskTriggerMode.MANUAL);
        MTMVTask task = new MTMVTask(mtmv, testRelation, taskCtx);
        ConnectContext ctx = new ConnectContext();

        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableExcluded(Mockito.anySet(), Mockito.any()))
                .thenCallRealMethod();
        mtmvPartitionUtilStatic.when(() -> MTMVPartitionUtil.isTableNamelike(Mockito.any(), Mockito.any()))
                .thenCallRealMethod();
        mtmvUtilStatic.when(() -> MTMVUtil.getTable(directChildInfo)).thenReturn(directTable);

        try (MockedStatic<CreateMTMVCommand> createCmdStatic = Mockito.mockStatic(CreateMTMVCommand.class)) {
            Deencapsulation.invoke(task, "reconcileIvmStreams", ctx);

            mtmvUtilStatic.verify(() -> MTMVUtil.getTable(directChildInfo));
            mtmvUtilStatic.verify(() -> MTMVUtil.getTable(grandparentInfo), Mockito.never());
            createCmdStatic.verify(() -> CreateMTMVCommand.createTableStream(ctx, mvDb, mtmv, directTable));
        }
    }
}
