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

package org.apache.doris.qe;

import org.apache.doris.analysis.DescriptorTable;
import org.apache.doris.analysis.DescriptorToThriftConverter;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.profile.ExecutionProfile;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.trees.plans.distribute.DistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.PipelineDistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.worker.DistributedPlanWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.AssignedJob;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.BucketScanSource;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.DefaultScanSource;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.ScanRanges;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.ScanSource;
import org.apache.doris.nereids.trees.plans.physical.TopnFilter;
import org.apache.doris.planner.AggregationNode;
import org.apache.doris.planner.DataSink;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.RuntimeFilter;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.qe.runtime.LoadProcessor;
import org.apache.doris.qe.runtime.QueryProcessor;
import org.apache.doris.resource.workloadgroup.QueryQueue;
import org.apache.doris.resource.workloadgroup.QueueToken;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.BackendServiceProxy.BackendRpcTarget;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FrontendOptions;
import org.apache.doris.thrift.TBrokerScanRange;
import org.apache.doris.thrift.TDescriptorTable;
import org.apache.doris.thrift.TExternalScanRange;
import org.apache.doris.thrift.TFileScanRange;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPaloScanRange;
import org.apache.doris.thrift.TPipelineWorkloadGroup;
import org.apache.doris.thrift.TQueryGlobals;
import org.apache.doris.thrift.TQueryOptions;
import org.apache.doris.thrift.TResourceLimit;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeParams;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class CoordinatorContext {
    // Status::to_protobuf wraps the legacy BE's diagnostic as "(host)[code]message".
    private static final Pattern MISSING_ADAPTIVE_AGGREGATE = Pattern.compile("\\([^()\\r\\n]+\\)\\[INTERNAL_ERROR\\]"
            + "Agg Function (__doris_adaptive_decimal_(?:sum|avg)) is not implemented");

    private static final Logger LOG = LogManager.getLogger(CoordinatorContext.class);

    // these are some constant parameters
    public final Coordinator coordinator;
    public final List<PlanFragment> fragments;
    public final DataSink dataSink;
    public final ExecutionProfile executionProfile;
    public final ConnectContext connectContext;
    public final PipelineDistributedPlan topDistributedPlan;
    public final List<PipelineDistributedPlan> distributedPlans;
    public final TUniqueId queryId;
    public final TQueryGlobals queryGlobals;
    public final TQueryOptions queryOptions;
    public final TDescriptorTable descriptorTable;
    public final TNetworkAddress coordinatorAddress
            = new TNetworkAddress(FrontendOptions.getLocalHostAddress(), Config.rpc_port);
    // public final TNetworkAddress directConnectFrontendAddress;
    public final List<RuntimeFilter> runtimeFilters;
    public final List<TopnFilter> topnFilters;
    public final List<ScanNode> scanNodes;
    public final Supplier<Long> timeoutDeadline = Suppliers.memoize(this::computeTimeoutDeadline);
    public final Supplier<Integer> instanceNum = Suppliers.memoize(this::computeInstanceNum);
    public final Supplier<Set<TUniqueId>> instanceIds = Suppliers.memoize(this::getInstanceIds);
    public final Supplier<Map<TNetworkAddress, Long>> backends = Suppliers.memoize(this::getBackends);
    public final Supplier<Integer> scanRangeNum = Suppliers.memoize(this::getScanRangeNum);
    public final Supplier<Boolean> isSingleBackendQuery = Suppliers.memoize(this::computeIsSingleBackendQuery);
    public final Supplier<TNetworkAddress> directConnectFrontendAddress
            = Suppliers.memoize(this::computeDirectConnectCoordinator);

    // these are some mutable states
    private volatile Status status = new Status();
    private volatile Optional<QueryQueue> queryQueue = Optional.empty();
    private volatile Optional<QueueToken> queueToken = Optional.empty();
    private volatile List<TPipelineWorkloadGroup> workloadGroups = ImmutableList.of();

    // query or load processor
    private volatile JobProcessor jobProcessor;
    private final Map<DistributedPlanWorker, BackendRpcTarget> rpcTargets = new ConcurrentHashMap<>();

    public BackendRpcTarget getBackendRpcTarget(DistributedPlanWorker worker) {
        // Execution and result fetching must share one policy and shard, including failure eviction.
        return rpcTargets.computeIfAbsent(worker, target -> BackendServiceProxy.bindTarget(
                new TNetworkAddress(target.host(), target.brpcPort()), target.getCatalogId()));
    }

    // for sql execution
    private CoordinatorContext(
            Coordinator coordinator,
            ConnectContext connectContext,
            List<PipelineDistributedPlan> distributedPlans,
            List<PlanFragment> fragments,
            List<RuntimeFilter> runtimeFilters,
            List<TopnFilter> topnFilters,
            List<ScanNode> scanNodes,
            ExecutionProfile executionProfile,
            TQueryGlobals queryGlobals,
            TQueryOptions queryOptions,
            TDescriptorTable descriptorTable) {
        this.connectContext = connectContext;
        this.fragments = fragments;
        this.distributedPlans = distributedPlans;
        this.topDistributedPlan = distributedPlans.get(distributedPlans.size() - 1);
        this.dataSink = topDistributedPlan.getFragmentJob().getFragment().getSink();
        this.runtimeFilters = runtimeFilters == null ? Lists.newArrayList() : runtimeFilters;
        this.topnFilters = topnFilters == null ? Lists.newArrayList() : topnFilters;
        this.scanNodes = scanNodes;
        this.queryId = connectContext.queryId();
        this.executionProfile = executionProfile;
        this.queryGlobals = queryGlobals;
        this.queryOptions = queryOptions;
        this.descriptorTable = descriptorTable;

        this.coordinator = Objects.requireNonNull(coordinator, "coordinator can not be null");
    }

    // for broker load
    private CoordinatorContext(
            Coordinator coordinator,
            long jobId,
            List<PlanFragment> fragments,
            List<PipelineDistributedPlan> distributedPlans,
            List<ScanNode> scanNodes,
            TUniqueId queryId,
            TQueryOptions queryOptions,
            TQueryGlobals queryGlobals,
            TDescriptorTable descriptorTable,
            ExecutionProfile executionProfile) {
        this.coordinator = coordinator;
        this.fragments = fragments;
        this.distributedPlans = distributedPlans;
        this.topDistributedPlan = distributedPlans.get(distributedPlans.size() - 1);
        this.dataSink = topDistributedPlan.getFragmentJob().getFragment().getSink();
        this.scanNodes = scanNodes;
        this.queryId = queryId;
        this.queryOptions = queryOptions;
        this.queryGlobals = queryGlobals;
        this.descriptorTable = descriptorTable;
        this.executionProfile = executionProfile;

        this.connectContext = ConnectContext.get();
        this.runtimeFilters = ImmutableList.of();
        this.topnFilters = ImmutableList.of();
        this.jobProcessor = new LoadProcessor(this, jobId);
    }

    public void setQueueInfo(QueryQueue queryQueue, QueueToken queueToken) {
        this.queryQueue = Optional.ofNullable(queryQueue);
        this.queueToken = Optional.ofNullable(queueToken);
    }

    public Optional<QueueToken> getQueueToken() {
        return this.queueToken;
    }

    public Optional<QueryQueue> getQueryQueue() {
        return queryQueue;
    }

    public void setWorkloadGroups(List<TPipelineWorkloadGroup> workloadGroups) {
        this.workloadGroups = workloadGroups;
    }

    public List<TPipelineWorkloadGroup> getWorkloadGroups() {
        return workloadGroups;
    }

    public void updateProfileIfPresent(Consumer<SummaryProfile> profileAction) {
        Optional.ofNullable(connectContext)
                .map(ConnectContext::getExecutor)
                .map(StmtExecutor::getSummaryProfile)
                .ifPresent(profileAction);
    }

    public void validateAdaptiveDecimalBackend() throws UserException {
        Coordinator.validateAdaptiveDecimalBackend(fragments, id -> Env.getCurrentSystemInfo().getBackend(id));
    }

    public void checkAdaptiveDecimalPrepareFailure(long backendId, PStatus status) throws UserException {
        if (status.getStatusCode() != TStatusCode.INTERNAL_ERROR.getValue() || status.getErrorMsgsCount() != 1) {
            return;
        }
        Matcher missing = MISSING_ADAPTIVE_AGGREGATE.matcher(status.getErrorMsgs(0));
        if (!missing.matches()) {
            return;
        }
        for (PlanFragment fragment : fragments) {
            PlanFragment.AdaptiveDecimalBackend planned = fragment.getAdaptiveDecimalBackend();
            if (planned != null && planned.id() == backendId
                    && fragment.getPlanRoot() instanceof AggregationNode aggregation
                    && aggregation.sendsAdaptiveDecimalFunction(missing.group(1))) {
                throw new Coordinator.AdaptiveDecimalReplanException(backendId);
            }
        }
    }

    public boolean twoPhaseExecution() {
        // If #fragments >=2, use twoPhaseExecution with exec_plan_fragments_prepare and exec_plan_fragments_start,
        // else use exec_plan_fragments directly.
        // we choose #fragments > 1 because in some cases
        // we need ensure that A fragment is already prepared to receive data before B fragment sends data.
        // For example: select * from numbers("number"="10") will generate ExchangeNode and
        // TableValuedFunctionScanNode, we should ensure TableValuedFunctionScanNode does not
        // send data until ExchangeNode is ready to receive.
        return distributedPlans.size() > 1;
    }

    public boolean isEos() {
        return jobProcessor instanceof QueryProcessor && coordinator.isEos();
    }

    public void stopSplitGeneration() {
        coordinator.stopSplitGeneration();
    }

    public void cancelSchedule(Status cancelReason) {
        coordinator.cancelInternal(cancelReason);
    }

    public synchronized void withLock(Runnable callback) {
        callback.run();
    }

    public synchronized <T> T withLock(Callable<T> callback) throws Exception {
        return callback.call();
    }

    public synchronized Status readCloneStatus() {
        return new Status(status.getErrorCode(), status.getErrorMsg());
    }

    public synchronized Status updateStatusIfOk(Status newStatus) {
        // If query is done, we will ignore their cancelled updates, and let the remote fragments to clean up async.
        Status originStatus = readCloneStatus();
        if (coordinator.getJobProcessor() instanceof QueryProcessor && coordinator.isEos()
                && newStatus.isCancelled()) {
            return originStatus;
        }
        // nothing to update
        if (newStatus.ok()) {
            return originStatus;
        }

        // don't override an error status; also, cancellation has already started
        if (!this.status.ok()) {
            return originStatus;
        }

        status = new Status(newStatus.getErrorCode(), newStatus.getErrorMsg());
        coordinator.cancelInternal(readCloneStatus());
        return originStatus;
    }

    public void setJobProcessor(JobProcessor jobProcessor) {
        this.jobProcessor = jobProcessor;
    }

    public JobProcessor getJobProcessor() {
        return jobProcessor;
    }

    public LoadProcessor asLoadProcessor() {
        return (LoadProcessor) jobProcessor;
    }

    public QueryProcessor asQueryProcessor() {
        return (QueryProcessor) jobProcessor;
    }

    public static CoordinatorContext buildForSql(NereidsPlanner planner, Coordinator coordinator) {
        ConnectContext connectContext = planner.getCascadesContext().getConnectContext();
        TQueryOptions queryOptions = initQueryOptions(
                connectContext, planner.getQueryOptions().getBeExecVersion());
        TQueryGlobals queryGlobals = createQueryGlobals(connectContext);
        TDescriptorTable descriptorTable = DescriptorToThriftConverter.toThrift(planner.getDescTable());

        ExecutionProfile executionProfile = new ExecutionProfile(
                connectContext.queryId,
                planner.getFragments()
                        .stream()
                        .map(fragment -> fragment.getFragmentId().asInt())
                        .collect(Collectors.toList())
        );
        return new CoordinatorContext(
                coordinator, connectContext,
                planner.getDistributedPlans().valueList(),
                planner.getFragments(), planner.getRuntimeFilters(), planner.getTopnFilters(),
                planner.getScanNodes(), executionProfile, queryGlobals, queryOptions, descriptorTable
        );
    }

    public static CoordinatorContext buildForLoad(
            Coordinator coordinator,
            long jobId, TUniqueId queryId,
            List<PlanFragment> fragments,
            List<PipelineDistributedPlan> distributedPlans,
            List<ScanNode> scanNodes,
            DescriptorTable descTable,
            String timezone, boolean loadZeroTolerance,
            boolean enableProfile) {
        TQueryOptions queryOptions = new TQueryOptions();
        queryOptions.setEnableProfile(enableProfile);
        queryOptions.setProfileLevel(2);
        queryOptions.setBeExecVersion(Config.be_exec_version);
        queryOptions.setNewVersionUnixTimestamp(true);
        queryOptions.setNewVersionPercentile(true);
        queryOptions.setNewVersionBitmapOpCount(true);

        TQueryGlobals queryGlobals = new TQueryGlobals();
        setQueryGlobalsForLoad(queryGlobals, timezone, loadZeroTolerance);

        ExecutionProfile executionProfile = new ExecutionProfile(
                queryId,
                fragments.stream()
                        .map(fragment -> fragment.getFragmentId().asInt())
                        .collect(Collectors.toList())
        );

        return new CoordinatorContext(coordinator, jobId, fragments, distributedPlans,
                scanNodes, queryId, queryOptions, queryGlobals, DescriptorToThriftConverter.toThrift(descTable),
                executionProfile);
    }

    static TQueryOptions initQueryOptions(ConnectContext context, int beExecVersion) {
        TQueryOptions queryOptions = context.getSessionVariable().toThrift();
        queryOptions.setBeExecVersion(beExecVersion);
        queryOptions.setQueryTimeout(context.getExecTimeoutS());
        queryOptions.setExecutionTimeout(context.getExecTimeoutS());
        if (queryOptions.getExecutionTimeout() < 1) {
            LOG.info("try set timeout less than 1", new RuntimeException(""));
        }
        queryOptions.setFeProcessUuid(ExecuteEnv.getInstance().getProcessUUID());
        queryOptions.setMysqlRowBinaryFormat(context.getCommand() == MysqlCommand.COM_STMT_EXECUTE);

        setOptionsFromUserProperty(context, queryOptions);
        return queryOptions;
    }

    public static TQueryGlobals createQueryGlobals(ConnectContext context) {
        TQueryGlobals queryGlobals = new TQueryGlobals();
        refreshQueryGlobals(queryGlobals, context);
        queryGlobals.setLoadZeroTolerance(false);
        return queryGlobals;
    }

    /**
     * The query globals of work a frontend daemon starts with no session behind it (the internal
     * schema upgrade of the audit table, for one): the current time, in the frontend's default time
     * zone. A backend refuses a TQueryGlobals without now_string when it decodes the request, so a
     * job of a daemon must not carry an empty one.
     */
    public static TQueryGlobals createQueryGlobalsWithoutSession() {
        TQueryGlobals queryGlobals = new TQueryGlobals();
        setQueryGlobalsCurrentTime(queryGlobals);
        queryGlobals.setTimeZone(
                TimeUtils.getCanonicalTimeZone(VariableMgr.getDefaultSessionVariable().getTimeZone()));
        queryGlobals.setLoadZeroTolerance(false);
        return queryGlobals;
    }

    public static void setQueryGlobalsCurrentTime(TQueryGlobals queryGlobals) {
        setQueryGlobalsCurrentTime(queryGlobals, Instant.now());
    }

    public static void setQueryGlobalsForLoad(
            TQueryGlobals queryGlobals, String timezone, boolean loadZeroTolerance) {
        setQueryGlobalsCurrentTime(queryGlobals);
        queryGlobals.setTimeZone(TimeUtils.getCanonicalTimeZone(timezone));
        queryGlobals.setLoadZeroTolerance(loadZeroTolerance);
    }

    static void setQueryGlobalsCurrentTime(TQueryGlobals queryGlobals, Instant currentTime) {
        queryGlobals.setNowString(TimeUtils.getDatetimeFormatWithTimeZone().format(currentTime));
        queryGlobals.setTimestampMs(currentTime.toEpochMilli());
        queryGlobals.setNanoSeconds(currentTime.getNano());
    }

    public static void refreshQueryGlobals(TQueryGlobals queryGlobals, ConnectContext context) {
        setQueryGlobalsCurrentTime(queryGlobals, context.getStartTimeInstant());
        queryGlobals.setTimeZone(TimeUtils.getCanonicalTimeZone(context.getSessionVariable().getTimeZone()));
        queryGlobals.setLcTimeNames(context.getSessionVariable().getLcTimeNames());
    }

    private static void setOptionsFromUserProperty(ConnectContext connectContext, TQueryOptions queryOptions) {
        String qualifiedUser = connectContext.getQualifiedUser();
        // set cpu resource limit
        int cpuLimit = Env.getCurrentEnv().getAuth().getCpuResourceLimit(qualifiedUser);
        if (cpuLimit > 0) {
            // overwrite the cpu resource limit from session variable;
            TResourceLimit resourceLimit = new TResourceLimit();
            resourceLimit.setCpuLimit(cpuLimit);
            queryOptions.setResourceLimit(resourceLimit);
        }
        // set exec mem limit
        long memLimit = connectContext.getMaxExecMemByte();
        if (memLimit > 0) {
            // overwrite the exec_mem_limit from session variable;
            queryOptions.setMemLimit(memLimit);
        }
    }

    private Set<TUniqueId> getInstanceIds() {
        Set<TUniqueId> instanceIds = Sets.newLinkedHashSet();
        for (DistributedPlan distributedPlan : distributedPlans) {
            PipelineDistributedPlan pipelinePlan = (PipelineDistributedPlan) distributedPlan;
            List<AssignedJob> instanceJobs = pipelinePlan.getInstanceJobs();
            for (AssignedJob instanceJob : instanceJobs) {
                instanceIds.add(instanceJob.instanceId());
            }
        }
        return instanceIds;
    }

    private Integer computeInstanceNum() {
        return distributedPlans
                .stream()
                .map(plan -> plan.getInstanceJobs().size())
                .reduce(Integer::sum)
                .get();
    }

    private long computeTimeoutDeadline() {
        return System.currentTimeMillis() + queryOptions.getExecutionTimeout() * 1000L;
    }

    private Map<TNetworkAddress, Long> getBackends() {
        Map<TNetworkAddress, Long> backends = Maps.newLinkedHashMap();
        for (DistributedPlan distributedPlan : distributedPlans) {
            PipelineDistributedPlan pipelinePlan = (PipelineDistributedPlan) distributedPlan;
            List<AssignedJob> instanceJobs = pipelinePlan.getInstanceJobs();
            for (AssignedJob instanceJob : instanceJobs) {
                DistributedPlanWorker worker = instanceJob.getAssignedWorker();
                backends.put(new TNetworkAddress(worker.host(), worker.port()), worker.id());
            }
        }
        return backends;
    }

    private TNetworkAddress computeDirectConnectCoordinator() {
        if (connectContext != null && connectContext.isProxy()
                && !StringUtils.isEmpty(connectContext.getCurrentConnectedFEIp())) {
            return new TNetworkAddress(ConnectContext.get().getCurrentConnectedFEIp(), Config.rpc_port);
        } else {
            return coordinatorAddress;
        }
    }

    private int getScanRangeNum() {
        int scanRangeNum = 0;
        for (PipelineDistributedPlan distributedPlan : distributedPlans) {
            for (AssignedJob instanceJob : distributedPlan.getInstanceJobs()) {
                ScanSource scanSource = instanceJob.getScanSource();
                if (scanSource instanceof BucketScanSource) {
                    BucketScanSource bucketScanSource = (BucketScanSource) scanSource;
                    for (Map<ScanNode, ScanRanges> kv : bucketScanSource.bucketIndexToScanNodeToTablets.values()) {
                        for (ScanRanges scanRanges : kv.values()) {
                            for (TScanRangeParams param : scanRanges.params) {
                                scanRangeNum += computeScanRangeNumByScanRange(param);
                            }
                        }
                    }
                } else {
                    DefaultScanSource defaultScanSource = (DefaultScanSource) scanSource;
                    for (ScanRanges scanRanges : defaultScanSource.scanNodeToScanRanges.values()) {
                        for (TScanRangeParams param : scanRanges.params) {
                            scanRangeNum += computeScanRangeNumByScanRange(param);
                        }
                    }
                }
            }
        }
        return scanRangeNum;
    }

    private boolean computeIsSingleBackendQuery() {
        return backends.get().size() == 1;
    }

    private int computeScanRangeNumByScanRange(TScanRangeParams param) {
        int scanRangeNum = 0;
        TScanRange scanRange = param.getScanRange();
        if (scanRange == null) {
            return scanRangeNum;
        }
        TBrokerScanRange brokerScanRange = scanRange.getBrokerScanRange();
        if (brokerScanRange != null) {
            scanRangeNum += brokerScanRange.getRanges().size();
        }
        TExternalScanRange externalScanRange = scanRange.getExtScanRange();
        if (externalScanRange != null) {
            TFileScanRange fileScanRange = externalScanRange.getFileScanRange();
            if (fileScanRange != null) {
                if (fileScanRange.isSetRanges()) {
                    scanRangeNum += fileScanRange.getRanges().size();
                } else if (fileScanRange.isSetSplitSource()) {
                    scanRangeNum += fileScanRange.getSplitSource().getNumSplits();
                }
            }
        }
        TPaloScanRange paloScanRange = scanRange.getPaloScanRange();
        if (paloScanRange != null) {
            scanRangeNum += 1;
        }
        // TODO: more ranges?
        return scanRangeNum;
    }
}
