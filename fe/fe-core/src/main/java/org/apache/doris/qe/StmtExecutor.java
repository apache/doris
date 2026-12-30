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

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.ExprToStringValueVisitor;
import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.analysis.PlaceHolderExpr;
import org.apache.doris.analysis.Queriable;
import org.apache.doris.analysis.RedirectStatus;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.StorageBackend.StorageType;
import org.apache.doris.analysis.StringValueContext;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.arrowflight.FlightSqlQueryCancellation;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.FsBroker;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.proto.Cloud.ClusterStatus;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.AuditLog;
import org.apache.doris.common.ClientPool;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.IncrWindowNotReadyException;
import org.apache.doris.common.NereidsException;
import org.apache.doris.common.QueryTimeoutException;
import org.apache.doris.common.Status;
import org.apache.doris.common.UserException;
import org.apache.doris.common.Version;
import org.apache.doris.common.profile.Profile;
import org.apache.doris.common.profile.ProfileManager.ProfileType;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.common.profile.SummaryProfile.SummaryBuilder;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DebugPointUtil.DebugPoint;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.ExceptionDiagnosticUtils;
import org.apache.doris.common.util.NetUtils;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.common.util.UniqueIdUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.scan.FileScanNode;
import org.apache.doris.datasource.split.SplitAssignment;
import org.apache.doris.datasource.tvf.source.TVFScanNode;
import org.apache.doris.filesystem.FileSystemUtil;
import org.apache.doris.filesystem.Location;
import org.apache.doris.foundation.format.FormatOptions;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.FieldInfo;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.PlanProcess;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundBaseExternalTableSink;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.SelectHintSetVar;
import org.apache.doris.nereids.spm.SPMOptimizer;
import org.apache.doris.nereids.spm.SPMPlanner;
import org.apache.doris.nereids.trees.expressions.Placeholder;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PrepareCommandPlanner;
import org.apache.doris.nereids.trees.plans.algebra.InlineTable;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.commands.DeleteFromCommand;
import org.apache.doris.nereids.trees.plans.commands.DeleteFromUsingCommand;
import org.apache.doris.nereids.trees.plans.commands.EmptyCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.commands.Forward;
import org.apache.doris.nereids.trees.plans.commands.LoadCommand;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.commands.Redirect;
import org.apache.doris.nereids.trees.plans.commands.SupportProfile;
import org.apache.doris.nereids.trees.plans.commands.TransactionCommand;
import org.apache.doris.nereids.trees.plans.commands.UpdateCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.BatchInsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.CancelableCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertOverwriteTableCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.OlapGroupCommitInsertExecutor;
import org.apache.doris.nereids.trees.plans.commands.insert.OlapInsertExecutor;
import org.apache.doris.nereids.trees.plans.commands.merge.MergeIntoCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalSqlCache;
import org.apache.doris.planner.GroupCommitScanNode;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.PlanNode;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.ResultFileSink;
import org.apache.doris.planner.ScanNode;
import org.apache.doris.proto.Data;
import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.InternalService.POutfileWriteSuccessRequest;
import org.apache.doris.proto.InternalService.POutfileWriteSuccessResult;
import org.apache.doris.qe.CommonResultSet.CommonResultSetMetaData;
import org.apache.doris.qe.QeProcessorImpl.QueryInfo;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.cache.Cache;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.qe.cache.SqlCache;
import org.apache.doris.qe.protocol.ResultSender;
import org.apache.doris.resource.computegroup.ComputeGroupMgr;
import org.apache.doris.resource.workloadgroup.WorkloadGroup;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.statistics.repository.ResultRow;
import org.apache.doris.statistics.util.InternalQueryBuffer;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.BackendService.Client;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TResultBatch;
import org.apache.doris.thrift.TResultFileSink;
import org.apache.doris.thrift.TResultFileSinkOptions;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TSyncLoadForTabletsRequest;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.protobuf.ByteString;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TSerializer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

// Do one COM_QUERY process.
// first: Parse receive byte array to statement struct.
// second: Do handle function for statement.
public class StmtExecutor {
    private static final Logger LOG = LogManager.getLogger(StmtExecutor.class);

    private static final AtomicLong STMT_ID_GENERATOR = new AtomicLong(0);
    private static final String MASKED_STMT_FALLBACK = "/* masked statement unavailable */";
    public static final int MAX_DATA_TO_SEND_FOR_TXN = 100;
    private static Set<String> blockSqlAstNames = Sets.newHashSet();

    private static final Pattern beIpPattern = Pattern.compile("\\[(\\d+):");
    private ConnectContext context;
    private StatementContext statementContext;
    private OriginStatement originStmt;
    private StatementBase parsedStmt;
    private StatementBase parsedStmtBeforeSpm;
    // Snapshot of changed session variables taken BEFORE per-query SET_VAR hint values are
    // reverted, so the audit log (built after execute() returns) can reflect the values that
    // were actually in effect for this statement. Null when no SET_VAR hint was used.
    private List<List<String>> changedSessionVarsForAudit;
    private ProfileType profileType = ProfileType.QUERY;
    // Whether this statement's profile is reported: decided once, the first time the profile is
    // updated (see reportsProfile), and followed by every later update. Read again at the final
    // update, the session variable may say otherwise -- a SET_VAR hint is reverted when execute()
    // ends, before an Arrow Flight query is finalized, and a SetSessionOptions action may SET
    // enable_profile while a deferred query waits -- and the profile published as RUNNING would
    // never be finished. Null until decided.
    private volatile Boolean profileEnabled;

    private volatile Coordinator coord = null;
    private volatile QueryScanTaskScope scanTaskScope = new QueryScanTaskScope();
    // A statement can be cancelled while it is still planning and has no coordinator yet.
    // Keep this state scoped to the coordinator publication handoff: other execution targets
    // retain their existing cancellation contracts.
    private final AtomicReference<Status> pendingCoordinatorCancelReason = new AtomicReference<>();
    // The coordinator may be cleared after a post-dispatch exception or closed before audit.
    // Pair the snapshot with its query id atomically so a retried attempt cannot inherit
    // stale BEs even when audit and query retry run on different threads.
    private volatile AuditBackendSnapshot dispatchedAuditBackends;

    private static final class AuditBackendSnapshot {
        private final TUniqueId queryId;
        private final Set<Long> backendIds;

        private AuditBackendSnapshot(TUniqueId queryId, Set<Long> backendIds) {
            this.queryId = queryId;
            this.backendIds = backendIds;
        }
    }

    // Arrow Flight SQL: when true, this query's coordinator is kept alive past GetFlightInfo and
    // is finalized later by ConnectContext (see #62259), so the eager close in executeAndSendResult
    // is skipped. From that moment the executor is a closed object (see FlightProtocolAdapter): it
    // is finalized after the session has moved on -- to a SET of the SetSessionOptions action, to a
    // metadata request, to the next request -- and possibly from the timeout checker's thread, so
    // everything finalizing it needs is captured below and nothing of the context is read later.
    private volatile boolean deferredForArrowFlight = false;
    // The execution timeout in effect when the coordinator was deferred. Captured at that moment
    // because per-statement SET_VAR values are reverted at the end of execute(), so reading
    // ConnectContext.getExecTimeoutS() later would report the session value instead.
    private volatile int deferredExecTimeoutS = -1;
    // The query id and the start time of the deferred query, captured for the same reason: a
    // statement the session runs before the query is finalized gives the context a new query id
    // and start time, while the query is unregistered and its profile reported under its own id,
    // the idle reaper's bound and the profile's times counted from its own start.
    private volatile TUniqueId deferredQueryId;
    private volatile long deferredStartTimeMs = -1;
    private MasterOpExecutor masterOpExecutor = null;
    // Optional forward target for cancellations issued on this executor: statements that
    // spawn a nested internal executor with its own query id (e.g. IVM dry-run delta
    // queries) register it here so Ctrl+C / KILL QUERY / statement timeout on the outer
    // statement also cancel the inner work, which those paths cannot address directly.
    private volatile Consumer<Status> cancelDelegate = null;
    private final List<Runnable> queryCancelCallbacks = new CopyOnWriteArrayList<>();
    private RedirectStatus redirectStatus = null;
    private Planner planner;
    private boolean isProxy;
    private ShowResultSet proxyShowResultSet = null;
    private Data.PQueryStatistics.Builder statisticsForAuditLog;
    private boolean isCached;
    private String stmtName;
    private String prepareStmtName; // for prox
    private String mysqlLoadId;
    // Handle selects that fe can do without be
    private boolean isHandleQueryInFe = false;
    // The profile of this execution
    private final Profile profile;
    // Direct execute() calls finish their own profiles.
    private boolean isInQueryRetry;
    // queryRetry must finish the profile.
    private boolean finishProfileInQueryRetry;
    private Boolean isForwardedToMaster = null;
    // Flag for execute prepare statement, need to use binary protocol resultset
    private boolean isComStmtExecute = false;
    // Set to true if there are more stmt need to execute.
    // Mainly for forward to master, so that master can set the mysql server status correctly.
    private boolean moreStmtExists = false;

    // The result schema if "dry_run_query" is true.
    // Only one column to indicate the real return row numbers.
    private static final CommonResultSetMetaData DRY_RUN_QUERY_METADATA = new CommonResultSetMetaData(
            Lists.newArrayList(new Column("ReturnedRows", PrimitiveType.STRING)));

    // this constructor is mainly for proxy
    public StmtExecutor(ConnectContext context, OriginStatement originStmt, boolean isProxy) {
        this.context = context;
        if (context != null) {
            context.setExecutor(this);
        }
        this.originStmt = originStmt;
        this.isProxy = isProxy;
        this.statementContext = new StatementContext(context, originStmt);
        this.context.setStatementContext(statementContext);
        this.profile = new Profile(
                this.context.getSessionVariable().enableProfile(),
                this.context.getSessionVariable().getProfileLevel(),
                this.context.getSessionVariable().getAutoProfileThresholdMs());
    }

    // for test
    public StmtExecutor(ConnectContext context, String stmt) {
        this(context, new OriginStatement(stmt, 0), false);
        this.stmtName = stmt;
    }

    // constructor for receiving parsed stmt from connect processor
    public StmtExecutor(ConnectContext ctx, StatementBase parsedStmt) {
        this(ctx, parsedStmt, false);
    }

    public StmtExecutor(ConnectContext ctx, StatementBase parsedStmt, boolean isComStmtExecute) {
        this.context = ctx;
        this.parsedStmt = parsedStmt;
        this.originStmt = parsedStmt.getOrigStmt();
        this.isComStmtExecute = isComStmtExecute;
        this.isProxy = false;
        if (parsedStmt instanceof LogicalPlanAdapter) {
            this.statementContext = ((LogicalPlanAdapter) parsedStmt).getStatementContext();
            this.statementContext.setConnectContext(ctx);
            this.statementContext.setOriginStatement(originStmt);
            this.statementContext.setParsedStatement(parsedStmt);
        } else {
            this.statementContext = new StatementContext(ctx, originStmt);
            this.statementContext.setParsedStatement(parsedStmt);
        }
        this.context.setStatementContext(statementContext);
        this.profile = new Profile(
                context.getSessionVariable().enableProfile(),
                context.getSessionVariable().getProfileLevel(),
                context.getSessionVariable().getAutoProfileThresholdMs());
    }

    public boolean isProxy() {
        return isProxy;
    }

    public static InternalService.PDataRow getRowStringValue(List<Expr> cols,
            FormatOptions options) throws UserException {
        if (cols.isEmpty()) {
            return null;
        }
        InternalService.PDataRow.Builder row = InternalService.PDataRow.newBuilder();
        for (Expr expr : cols) {
            if (expr instanceof PlaceHolderExpr) {
                expr = ((PlaceHolderExpr) expr).getLiteral();
            }
            if (!expr.isLiteralOrCastExpr()) {
                throw new UserException(
                        "do not support non-literal expr in transactional insert operation: "
                                + expr.accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE));
            }
            row.addColBuilder().setValue(expr.accept(ExprToStringValueVisitor.INSTANCE,
                    StringValueContext.forStreamLoad(options)));
        }
        return row.build();
    }

    private Map<String, String> getSummaryInfo(boolean isFinished) {
        long currentTimestamp = System.currentTimeMillis();
        if (deferredForArrowFlight) {
            return getDeferredQuerySummaryInfo(currentTimestamp, isFinished);
        }
        SummaryBuilder builder = new SummaryBuilder();
        builder.profileId(DebugUtil.printId(context.queryId()));
        if (Version.DORIS_BUILD_VERSION_MAJOR == 0) {
            builder.dorisVersion(Version.DORIS_BUILD_SHORT_HASH);
        } else {
            builder.dorisVersion(Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH);
        }
        builder.taskType(profileType.name());
        builder.startTime(TimeUtils.longToTimeString(context.getStartTime()));
        // TODO: Never use custom data format when deliverying information between two systems.
        // UI can not order profile by TOTAL_TIME since its not a sortable string (2h1m3s > 2h1s?)
        // to get decoded info, UI need to decode it first, it means others need to
        // reference the implementation of DebugUtil.getPrettyStringMs to figure out the format
        if (isFinished) {
            builder.endTime(TimeUtils.longToTimeString(currentTimestamp));
            addTotalTime(builder, currentTimestamp - context.getStartTime());
        }
        String taskState = "RUNNING";
        if (isFinished) {
            if (coord != null) {
                taskState = coord.getExecStatus().getErrorCode().name();
            } else {
                taskState = context.getState().toString();
            }
        }
        builder.taskState(taskState);
        builder.user(context.getQualifiedUser());
        builder.defaultCatalog(context.getCurrentCatalog().getName());
        builder.defaultDb(context.getDatabase());
        builder.workloadGroup(context.getWorkloadGroupName());
        String queryBackendSelection = context.getBackendSelectionProfile().getQuerySummary();
        if (queryBackendSelection != null) {
            builder.queryBackendSelection(queryBackendSelection);
        }
        String loadBackendSelection = context.getBackendSelectionProfile().getLoadSummary();
        if (loadBackendSelection != null) {
            builder.loadBackendSelection(loadBackendSelection);
        }
        builder.sqlStatement(originStmt == null ? "" : originStmt.originStmt);
        builder.isCached(isCached ? "Yes" : "No");

        Map<String, Integer> beToInstancesNum = coord == null ? Maps.newTreeMap() : coord.getBeToInstancesNum();
        builder.totalInstancesNum(String.valueOf(beToInstancesNum.values().stream().reduce(0, Integer::sum)));
        builder.instancesNumPerBe(
                beToInstancesNum.entrySet().stream().map(entry -> entry.getKey() + ":" + entry.getValue())
                        .collect(Collectors.joining(",")));
        String clusterName = context.sessionVariable.resolveCloudClusterName(context);
        builder.parallelFragmentExecInstance(
                String.valueOf(context.sessionVariable.getParallelExecInstanceNum(clusterName)));
        builder.traceId(context.getSessionVariable().getTraceId());
        builder.isNereids(context.getState().isNereids() ? "Yes" : "No");
        try {
            List<WorkloadGroup> list = Env.getCurrentEnv()
                    .getWorkloadGroupMgr()
                    .getWorkloadGroup(ConnectContext.get());

            if (!list.isEmpty()) {
                WorkloadGroup wg = list.get(0);
                SummaryProfile summary = getSummaryProfile();
                summary.setMaxConcurrency(
                        Integer.parseInt(wg.getProperties().getOrDefault(WorkloadGroup.MAX_CONCURRENCY, "0")));
                summary.setMaxQueueSize(Integer.parseInt(wg.getProperties()
                        .getOrDefault(WorkloadGroup.MAX_QUEUE_SIZE, "0")));
                summary.setScanThreadNum(Integer.parseInt(
                        wg.getProperties().getOrDefault(WorkloadGroup.SCAN_THREAD_NUM, "-1")));
                summary.setMemoryHighWatermark(Integer.parseInt(
                        wg.getProperties().getOrDefault(WorkloadGroup.MEMORY_HIGH_WATERMARK,
                                String.valueOf(WorkloadGroup.MEMORY_HIGH_WATERMARK_DEFAULT_VALUE))));
                summary.setMemoryLowWatermark(
                        Integer.parseInt(
                                wg.getProperties().getOrDefault(
                                        WorkloadGroup.MEMORY_LOW_WATERMARK,
                                        String.valueOf(WorkloadGroup.MEMORY_LOW_WATERMARK_DEFAULT_VALUE)
                                )
                        )
                );
                summary.setMinRemoteScanThreadNum(
                        Integer.parseInt(
                                wg.getProperties().getOrDefault(
                                        WorkloadGroup.MIN_REMOTE_SCAN_THREAD_NUM,
                                        "-1"
                                )
                        )
                );
                summary.setMaxRemoteScanThreadNum(
                        Integer.parseInt(
                                wg.getProperties().getOrDefault(
                                        WorkloadGroup.MAX_REMOTE_SCAN_THREAD_NUM,
                                        "-1"
                                )
                        )
                );
                summary.setTag(
                        wg.getProperties().getOrDefault(WorkloadGroup.TAG,
                                ""));
                summary.setReadBytesPerSecond(
                        Integer.parseInt(
                                wg.getProperties().getOrDefault(
                                        WorkloadGroup.READ_BYTES_PER_SECOND,
                                        "-1"
                                )
                        )
                );
                summary.setRemoteReadBytesPerSecond(
                        Integer.parseInt(
                                wg.getProperties().getOrDefault(
                                        WorkloadGroup.REMOTE_READ_BYTES_PER_SECOND,
                                        "-1"
                                )
                        )
                );
                summary.setQueueTimeout(Integer.parseInt(
                        wg.getProperties().getOrDefault(WorkloadGroup.QUEUE_TIMEOUT, "0")));
            }
        } catch (UserException e) {
            LOG.warn(e);
        }
        return builder.build();
    }

    /**
     * The summary of a deferred Arrow Flight query at its finalization. The query was recorded as
     * RUNNING when it was deferred, from the session as it was then; finished later, it adds only
     * what ends it. The session may have moved on in between -- to a SET or USE of the
     * SetSessionOptions action, to a metadata request -- so its current catalog, database, state
     * and variables are not this query's any more, and what was recorded stays: the summary is
     * merged by key. The times count from the query's own start, which the context has moved on
     * from as well.
     */
    private Map<String, String> getDeferredQuerySummaryInfo(long currentTimestamp, boolean isFinished) {
        // A deferred query's profile is updated once more, at its finalization: its RUNNING summary
        // was taken before it was deferred (updateProfile(false) in executeAndSendResult), and a
        // deferred executor is never retried.
        Preconditions.checkState(isFinished, "the summary of a deferred query is taken only when it finishes");
        SummaryBuilder builder = new SummaryBuilder();
        builder.endTime(TimeUtils.longToTimeString(currentTimestamp));
        addTotalTime(builder, currentTimestamp - deferredStartTimeMs);
        // A query is only deferred once its coordinator has run it (see deferForArrowFlight), and
        // nothing drops the coordinator afterwards.
        builder.taskState(coord.getExecStatus().getErrorCode().name());
        return builder.build();
    }

    private void addTotalTime(SummaryBuilder builder, long executionCosts) {
        // Execution of parser could happen before StmtExecutor is involved.
        if (getSummaryProfile().parsedByConnectionProcess) {
            builder.totalTime(DebugUtil.getPrettyStringMs(
                    executionCosts + getSummaryProfile().getParseSqlTimeMs()));
        } else {
            builder.totalTime(DebugUtil.getPrettyStringMs(executionCosts));
        }
    }

    public Planner planner() {
        return planner;
    }

    public void setPlanner(Planner planner) {
        this.planner = planner;
    }

    public boolean isForwardToMaster() {
        if (isForwardedToMaster == null) {
            isForwardedToMaster = shouldForwardToMaster();
        }
        return isForwardedToMaster;
    }

    public void setMoreStmtExists(boolean moreStmtExists) {
        this.moreStmtExists = moreStmtExists;
    }

    private boolean shouldForwardToMaster() {
        if (Env.getCurrentEnv().isMaster()) {
            return false;
        }

        if (Config.enable_bdbje_debug_mode) {
            return false;
        }

        // this is a query stmt (or an EXPLAIN of one), but this non-master FE can not
        // read, forward it to master
        if (isForwardableQuery() && !Env.getCurrentEnv().isMaster()
                && (!Env.getCurrentEnv().canRead() || debugForwardAllQueries()
                        || Config.force_forward_all_queries
                        || context.getSessionVariable().isForceForwardAllQueries())) {
            // Query EXPLAIN is a local diagnostic on a readable Flight follower:
            // the master proxies MySQL query packets, which Flight cannot replay.
            if (!isQuery() && Env.getCurrentEnv().canRead()
                    && !context.getProtocolAdapter().canReplayForwardedQueryResult()) {
                return false;
            }
            return true;
        }

        if (redirectStatus == null) {
            return false;
        } else {
            return redirectStatus.isForwardToMaster();
        }
    }

    private boolean debugForwardAllQueries() {
        DebugPoint debugPoint = DebugPointUtil.getDebugPoint("StmtExecutor.forward_all_queries");
        return debugPoint != null && debugPoint.param("forwardAllQueries", false);
    }

    public ByteBuffer getOutputPacket() {
        if (masterOpExecutor == null) {
            return null;
        } else {
            return masterOpExecutor.getOutputPacket();
        }
    }

    /**
     * Whether this executor has actually forwarded to master and created a {@link MasterOpExecutor}.
     *
     * <p>Do not confuse with {@link #isForwardToMaster()} which is a decision (may be re-evaluated)
     * based on current statement shape / redirect status.
     */
    public boolean hasForwardedToMaster() {
        return masterOpExecutor != null;
    }

    public Set<Long> getAuditStatisticsBackendIds() {
        if (masterOpExecutor != null) {
            return masterOpExecutor.getAuditStatisticsBackendIds();
        }
        Set<Long> backendIds = Sets.newHashSet();
        AuditBackendSnapshot snapshot = dispatchedAuditBackends;
        if (snapshot != null && Objects.equals(snapshot.queryId, context.queryId())) {
            backendIds.addAll(snapshot.backendIds);
        }
        Coordinator currentCoordinator = coord;
        if (currentCoordinator != null) {
            backendIds.addAll(currentCoordinator.getDispatchedBackendIds());
        }
        return backendIds;
    }

    private void rememberDispatchedAuditBackends(Coordinator executedCoordinator) {
        Set<Long> backendIds = executedCoordinator.getDispatchedBackendIds();
        if (!backendIds.isEmpty()) {
            dispatchedAuditBackends = new AuditBackendSnapshot(context.queryId().deepCopy(),
                    Set.copyOf(backendIds));
        }
    }

    public ShowResultSet getProxyShowResultSet() {
        return proxyShowResultSet;
    }

    public ShowResultSet getShowResultSet() {
        if (masterOpExecutor == null) {
            return null;
        } else {
            return masterOpExecutor.getProxyResultSet();
        }
    }

    public String getProxyStatus() {
        if (masterOpExecutor == null) {
            return MysqlStateType.UNKNOWN.name();
        }
        return masterOpExecutor.getProxyStatus();
    }

    /** Successful forwarded commands may return either an OK or a result-set EOF. */
    public boolean isProxyStatementSuccessful() {
        String status = getProxyStatus();
        return MysqlStateType.OK.name().equalsIgnoreCase(status)
                || MysqlStateType.EOF.name().equalsIgnoreCase(status);
    }

    public int getProxyStatusCode() {
        if (masterOpExecutor == null) {
            return MysqlStateType.UNKNOWN.ordinal();
        }
        return masterOpExecutor.getStatusCode();
    }

    public String getProxyErrMsg() {
        if (masterOpExecutor == null) {
            return MysqlStateType.UNKNOWN.name();
        }
        return masterOpExecutor.getErrMsg();
    }

    public boolean isSyncLoadKindStmt() {
        if (parsedStmt == null) {
            return false;
        }
        if (parsedStmt instanceof LogicalPlanAdapter) {
            LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
            return logicalPlan instanceof InsertIntoTableCommand
                    || logicalPlan instanceof InsertOverwriteTableCommand
                    || (logicalPlan instanceof CreateTableCommand
                    && ((CreateTableCommand) logicalPlan).isCtasCommand())
                    || logicalPlan instanceof DeleteFromCommand;
        }
        return false;
    }

    /**
     * Used for audit in ConnectProcessor.
     * <p>
     * TODO: There are three interface in StatementBase be called when doing audit:
     *      toDigest needAuditEncryption when parsedStmt is not a query
     *      and isValuesOrConstantSelect when parsedStmt is instance of InsertStmt.
     *      toDigest: is used to compute Statement fingerprint for blocking some queries
     *      needAuditEncryption: when this interface return true,
     *          log statement use toSql function instead of log original string
     *      isValuesOrConstantSelect: when this interface return true, original string is truncated at 1024
     *
     * @return parsed and analyzed statement for Stale planner.
     *         an unresolved LogicalPlan wrapped with a LogicalPlanAdapter for Nereids.
     */
    public StatementBase getParsedStmt() {
        return parsedStmt;
    }

    public List<List<String>> getChangedSessionVarsForAudit() {
        return changedSessionVarsForAudit;
    }

    /**
     * Replace the executor statement context and synchronize it to the owning ConnectContext.
     */
    public void setStatementContext(StatementContext statementContext) {
        this.statementContext = statementContext;
        this.statementContext.setConnectContext(context);
        this.statementContext.setOriginStatement(originStmt);
        this.context.setStatementContext(statementContext);
    }

    public boolean isHandleQueryInFe() {
        return isHandleQueryInFe;
    }

    public boolean isCached() {
        return isCached;
    }

    // query with a random sql
    public void execute() throws Exception {
        TUniqueId queryId = UniqueIdUtils.fastUniqueId();
        if (Config.enable_print_request_before_execution) {
            LOG.info("begin to execute query {} {}",
                    DebugUtil.printId(queryId), getStmtForLoggingBeforeParse());
        }
        queryRetry(queryId);
    }

    public void queryRetry(TUniqueId queryId) throws Exception {
        isInQueryRetry = true;
        try {
            executeWithReplanRetries(queryId);
        } finally {
            isInQueryRetry = false;
            // Finish after the last attempt, including planning failures.
            if (finishProfileInQueryRetry && context.isReturnResultFromLocal()
                    && profile.getQueryFinishTimestamp() == Long.MAX_VALUE) {
                updateProfile(true);
            }
            finishProfileInQueryRetry = false;
        }
    }

    private void executeWithReplanRetries(TUniqueId queryId) throws Exception {
        TUniqueId firstQueryId = queryId;
        int retryTime = Config.max_query_retry_time;
        retryTime = retryTime <= 0 ? 1 : retryTime + 1;
        boolean disableCloudVersionCacheOnRetry = false;
        // If the query is an `outfile` statement,
        // we execute it only once to avoid exporting redundant data.
        if (parsedStmt instanceof Queriable) {
            retryTime = ((Queriable) parsedStmt).hasOutFileClause() ? 1 : retryTime;
        }
        for (int i = 1; i <= retryTime; i++) {
            profile.getSummaryProfile().startQueryAttempt(queryId, TimeUtils.getStartTimeMs());
            try {
                if (disableCloudVersionCacheOnRetry) {
                    executeWithVersionCacheDisabled(queryId);
                } else {
                    execute(queryId);
                }
                return;
            } catch (UserException e) {
                profile.getSummaryProfile().recordFailedAttempt(context.queryId());
                if (!SystemInfoService.needRetryWithReplan(e.getMessage()) || i == retryTime) {
                    // We have retried internally(in handleQueryWithRetry()) for other kinds of exceptions.
                    // And for error in SystemInfoService.NEED_REPLAN_ERRORS, they are not handled internally but here
                    // so we just handle these errors, and throw exception for other errors.
                    throw e;
                }
                if (pendingCoordinatorCancelReason.get() != null
                        || (this.coord != null && this.coord.isQueryCancelled())) {
                    throw e;
                }
                disableCloudVersionCacheOnRetry = shouldDisableCloudVersionCacheOnRetry(e.getMessage());
                TUniqueId lastQueryId = queryId;
                queryId = UniqueIdUtils.fastUniqueId();
                int randomMillis = 10 + (int) (Math.random() * 10);
                if (i > retryTime / 2) {
                    randomMillis = 20 + (int) (Math.random() * 10);
                }
                if (DebugPointUtil.isEnable("StmtExecutor.retry.longtime")) {
                    randomMillis = 1000;
                }
                LOG.warn("receive '{}' tried={} first queryId={} last queryId={} new queryId={} sleep={}ms",
                        e.getMessage(), i, DebugUtil.printId(firstQueryId), DebugUtil.printId(lastQueryId),
                        DebugUtil.printId(queryId), randomMillis);
                Thread.sleep(randomMillis);
                context.getState().reset();
                if (finishProfileInQueryRetry) {
                    profile.clearExecutionProfiles();
                }
                // QueryFinishCleanup closed the failed attempt's scope. Replanning must not register
                // fresh task groups in that closed scope, whose closeAll() is already complete.
                if (context.getStatementContext() != null) {
                    context.getStatementContext().resetConnectorStatementScope();
                }
                // A new attempt must start with the caller's query and rematch against fresh metadata.
                if (parsedStmtBeforeSpm != null) {
                    restoreOriginalStatementAfterSpm();
                }
                // Drop the old execution state before replanning.
                planner = null;
                setCoord(null);
                // Replanning reuses StatementContext, but the failed attempt's cleanup closes its connector
                // scope. Old producers retain that scope until termination; new sessions need a fresh one.
                statementContext.resetConnectorStatementScope();
                // The failed attempt's partition-policy proofs stay revoked, but this is a real replan: start
                // the new attempt from fresh planning state instead of failing every later planning step.
                statementContext.beginPartitionPolicyReplan();
                profile.clearPlan();
            } catch (Exception e) {
                profile.getSummaryProfile().recordFailedAttempt(context.queryId());
                throw e;
            }
        }
    }

    // Temporarily disable the cloud version cache for this single attempt so that the retry
    // re-fetches the visible version from meta-service, then restore the user-set TTLs.
    private void executeWithVersionCacheDisabled(TUniqueId queryId) throws Exception {
        SessionVariable sessionVariable = context.getSessionVariable();
        long oldPartitionTtl = sessionVariable.cloudPartitionVersionCacheTtlMs;
        long oldTableTtl = sessionVariable.cloudTableVersionCacheTtlMs;
        try {
            sessionVariable.cloudPartitionVersionCacheTtlMs = 0;
            sessionVariable.cloudTableVersionCacheTtlMs = 0;
            LOG.info("temporarily set {} from {} to 0 and {} from {} to 0 before retry. {}",
                    SessionVariable.CLOUD_PARTITION_VERSION_CACHE_TTL_MS, oldPartitionTtl,
                    SessionVariable.CLOUD_TABLE_VERSION_CACHE_TTL_MS, oldTableTtl,
                    context.getQueryIdentifier());
            execute(queryId);
        } finally {
            sessionVariable.cloudPartitionVersionCacheTtlMs = oldPartitionTtl;
            sessionVariable.cloudTableVersionCacheTtlMs = oldTableTtl;
        }
    }

    boolean shouldDisableCloudVersionCacheOnRetry(String errorMessage) {
        return Config.isCloudMode()
                && errorMessage != null
                && errorMessage.contains(SystemInfoService.ERROR_E230)
                && (context.getSessionVariable().cloudPartitionVersionCacheTtlMs != 0
                || context.getSessionVariable().cloudTableVersionCacheTtlMs != 0);
    }

    public void execute(TUniqueId queryId) throws Exception {
        scanTaskScope = new QueryScanTaskScope();
        profile.getSummaryProfile().startQueryAttempt(queryId, TimeUtils.getStartTimeMs());
        SessionVariable sessionVariable = context.getSessionVariable();
        context.setEffectiveCloudCluster(null);
        // Every attempt starts as the statement did. queryRetry() runs this again after a replan
        // error without going back through the processor's beforeStatement, and the failed attempt
        // may have moved the result to the backends (beforeQuery) and registered where.
        context.getProtocolAdapter().beforeAttempt(context);

        try {
            try {
                executeByNereids(queryId);
            } catch (NereidsException | ParseException e) {
                // COMPUTE_GROUPS_NO_ALIVE_BE, planner can't get alive be, need retry
                if (e instanceof NereidsException && Config.isCloudMode()
                        && SystemInfoService.needRetryWithReplan(e.getMessage())) {
                    profile.getSummaryProfile().recordFailedAttempt(context.queryId());
                    LOG.debug("planner failed with cloud compute group error, need retry. {}",
                            context.getQueryIdentifier(), e);
                    throw new UserException(e.getMessage());
                }
                if (e instanceof ParseException) {
                    // Parser diagnostics embed the original SQL, including any credentials.
                    LOG.warn("Analyze failed. {} ({})", context.getQueryIdentifier(), e.getClass().getSimpleName());
                } else {
                    ExceptionDiagnosticUtils.log(LOG, Level.WARN, "Analyze failed. {}",
                            context.getQueryIdentifier(), e);
                }
                // Planning wraps the window rejection in NereidsException/AnalysisException.
                // NereidsException(Exception) keeps its wrapped exception outside Throwable.cause.
                Throwable cause = e instanceof NereidsException
                        ? Util.getRootCause(((NereidsException) e).getException()) : e;
                if (cause instanceof IncrWindowNotReadyException) {
                    context.getState().setError(((IncrWindowNotReadyException) cause).getMysqlErrorCode(),
                            e.getMessage());
                } else {
                    context.getState().setError(e.getMessage());
                }
                return;
            } catch (Exception e) {
                ExceptionDiagnosticUtils.log(LOG, Level.WARN, "Nereids execute failed. {}",
                        context.getQueryIdentifier(), e);
                context.getState().setError(e.getMessage());
                throw e;
            }
        } finally {
            if (!deferredForArrowFlight) {
                scanTaskScope.close();
                // Planning failures and EXPLAIN never enter handleQueryWithRetry's unregister path.
                QeProcessorImpl.INSTANCE.unregisterQuery(queryId);
            }
            if (context.getState().getStateType() == MysqlStateType.ERR) {
                profile.getSummaryProfile().recordFailedAttempt(context.queryId());
            }
            if (context.getSessionVariable().enableProfile() && !deferredForArrowFlight) {
                profile.getSummaryProfile().recordQueryAttempt(context.queryId(),
                        context.getState().getStateType() == MysqlStateType.ERR);
            }
            // Preserve the effective per-query compute group before SET_VAR values are reverted.
            // Audit logging runs after this method returns and otherwise sees the session value.
            if (Config.isCloudMode()) {
                context.setEffectiveCloudCluster(sessionVariable.getCloudCluster());
            }
            // Snapshot changed session variables (including SET_VAR hint values) BEFORE revert,
            // so the audit log (logged after execute() returns, i.e. after the revert below) can
            // reflect what was actually in effect for this statement instead of the reverted values.
            if (sessionVariable.getIsSingleSetVar()) {
                try {
                    changedSessionVarsForAudit = VariableMgr.dumpChangedVars(sessionVariable);
                } catch (Throwable t) {
                    LOG.warn("failed to snapshot changed session variables for audit. {}",
                            context.getQueryIdentifier(), t);
                }
            }
            // Record this attempt before restoring SET_VAR.
            if (finishProfileInQueryRetry && parsedStmt instanceof LogicalPlanAdapter
                    && ((LogicalPlanAdapter) parsedStmt).getLogicalPlan() instanceof Command
                    && !DebugUtil.printId(context.queryId()).equals(profile.getId())) {
                updateProfile(false);
            }
            // revert Session Value
            try {
                VariableMgr.revertSessionValue(sessionVariable);
            } catch (DdlException e) {
                LOG.warn("failed to revert Session value. {}", context.getQueryIdentifier(), e);
                context.getState().setError(e.getMysqlErrorCode(), e.getMessage());
            } finally {
                sessionVariable.setIsSingleSetVar(false);
                sessionVariable.clearSessionOriginValue();
                // Planning can register scan cleanup before a coordinator exists. EXPLAIN and
                // planning errors never reach unregisterQuery(), but still finish this attempt.
                // A deferred Flight query owns its resources until its later finalization.
                if (!deferredForArrowFlight) {
                    try {
                        QeProcessorImpl.INSTANCE.finishQueryCallbacks(queryId);
                    } finally {
                        try {
                            if (context.getStatementContext() != null) {
                                context.getStatementContext().closeConnectorStatementScope();
                            }
                        } finally {
                            queryCancelCallbacks.clear();
                        }
                    }
                }
            }
        }
    }

    public void checkBlockRules() throws AnalysisException {
        checkBlockRulesByRegex(originStmt);
        checkBlockRulesByScan(planner);
    }

    public void checkBlockRulesByRegex(OriginStatement originStmt) throws AnalysisException {
        if (originStmt == null) {
            return;
        }
        Env.getCurrentEnv().getSqlBlockRuleMgr().matchSql(
                originStmt.originStmt, context.getSqlHash(), context.getQualifiedUser());
    }

    // Whether a scan node of the current plan has ranges the BE could not read again if
    // handleQueryWithRetry dispatched the same plan once more: released when the failed attempt was
    // cancelled, or consumed by its reading them (ScanNode.cannotBeRedispatched).
    private boolean planCannotBeRedispatched() {
        if (planner == null) {
            return false;
        }
        for (ScanNode scanNode : planner.getScanNodes()) {
            if (scanNode.cannotBeRedispatched()) {
                return true;
            }
        }
        return false;
    }

    public void checkBlockRulesByScan(Planner planner) throws AnalysisException {
        if (planner == null) {
            return;
        }
        List<ScanNode> scanNodeList = planner.getScanNodes();
        for (ScanNode scanNode : scanNodeList) {
            if (scanNode instanceof OlapScanNode || scanNode instanceof FileScanNode) {
                long cardinality = scanNode.getCardinality();
                if (scanNode instanceof FileScanNode && scanNode.hasLimit()) {
                    // File scans keep their uncapped estimate, even when the scan itself enforces a limit.
                    cardinality = Math.min(cardinality, scanNode.getLimit());
                }
                Env.getCurrentEnv().getSqlBlockRuleMgr().checkLimitations(
                        scanNode.getSelectedPartitionNum(),
                        scanNode.getSelectedSplitNum(),
                        cardinality,
                        scanNode.isPartitionedTable(),
                        scanNode.hasPartitionPredicate(),
                        context.getQualifiedUser());

            }
        }
    }

    private void executeByNereids(TUniqueId queryId) throws Exception {
        if (LOG.isDebugEnabled()) {
            LOG.debug("Nereids start to execute query:\n {}", getStmtForLoggingBeforeParse());
        }
        context.setQueryId(queryId);
        context.setStartTime();

        profile.getSummaryProfile().setQueryBeginTime(TimeUtils.getStartTimeMs());
        // short circuit query should not dump changed session var since it will impact the performance.
        if (context.getSessionVariable().enableProfile && !statementContext.isShortCircuitQuery()) {
            List<List<String>> changedSessionVar = VariableMgr.dumpChangedVars(context.getSessionVariable());
            profile.setChangedSessionVar(DebugUtil.prettyPrintChangedSessionVar(changedSessionVar));
        }
        context.setStmtId(STMT_ID_GENERATOR.incrementAndGet());

        parseByNereids();
        Preconditions.checkState(parsedStmt instanceof LogicalPlanAdapter,
                "Nereids only process LogicalPlanAdapter, but parsedStmt is " + parsedStmt.getClass().getName());
        context.getState().setNereids(true);
        LogicalPlanAdapter parsedPlan = (LogicalPlanAdapter) parsedStmt;
        LogicalPlan logicalPlan = parsedPlan.getLogicalPlan();
        BootstrapPasswordGuard.check(context, logicalPlan);
        checkSqlBlocked(logicalPlan.getClass());
        if (context.getCommand() == MysqlCommand.COM_STMT_PREPARE) {
            if (isForwardToMaster()) {
                throw new UserException("Forward master command is not supported for prepare statement");
            }
            long stmtId = Config.prepared_stmt_start_id > 0
                    ? Config.prepared_stmt_start_id : context.getPreparedStmtId();
            this.prepareStmtName = String.valueOf(stmtId);
            // When proxy executing, this.statementContext is created in constructor.
            // But context.statementContext is created in LogicalPlanBuilder.
            List<Placeholder> placeholders = context == null
                    ? statementContext.getPlaceholders() : context.getStatementContext().getPlaceholders();
            long sqlMode = parsedPlan.getParsingSqlMode(context.getSessionVariable().getSqlMode());
            logicalPlan = new PrepareCommand(prepareStmtName, logicalPlan, placeholders, originStmt, sqlMode);
        }
        // when we in transaction mode, we only support insert into command and transaction command
        if (context.isTxnModel()) {
            if (!(logicalPlan instanceof BatchInsertIntoTableCommand || logicalPlan instanceof InsertIntoTableCommand
                    || logicalPlan instanceof UpdateCommand || logicalPlan instanceof DeleteFromUsingCommand
                    || logicalPlan instanceof DeleteFromCommand || logicalPlan instanceof TransactionCommand)) {
                String errMsg = "This is in a transaction, only insert, update, delete, "
                        + "commit, rollback is acceptable.";
                throw new NereidsException(errMsg, new AnalysisException(errMsg));
            }
        }
        if (logicalPlan instanceof Command) {
            if (logicalPlan instanceof Redirect) {
                OlapGroupCommitInsertExecutor.analyzeGroupCommit(context, logicalPlan);
                redirectStatus = ((Redirect) logicalPlan).toRedirectStatus();
                if (isForwardToMaster()) {
                    // before forward to master, we also need to set profileType in this node
                    if (logicalPlan instanceof InsertIntoTableCommand) {
                        profileType = ProfileType.LOAD;
                    }
                    if (context.getCommand() == MysqlCommand.COM_STMT_PREPARE) {
                        throw new UserException("Forward master command is not supported for prepare statement");
                    }
                    if (isProxy) {
                        // This is already a stmt forwarded from other FE.
                        // If we goes here, means we can't find a valid Master FE(some error happens).
                        // To avoid endless forward, throw exception here.
                        throw new NereidsException(new UserException("The statement has been forwarded to master FE("
                                + Env.getCurrentEnv().getSelfNode().getHost() + ") and failed to execute"
                                + " because Master FE is not ready. You may need to check FE's status"));
                    }
                    forwardToMaster();
                    if (masterOpExecutor != null && masterOpExecutor.getQueryId() != null) {
                        context.setQueryId(masterOpExecutor.getQueryId());
                    }
                    return;
                }
            } else if (isQueryExplain(logicalPlan) && isForwardToMaster()) {
                // An EXPLAIN of a query follows the QUERY forwarding policy (see
                // isForwardableQuery): it is a Command, and a NoForward one, so the gate above
                // never applied to it and an observer whose baseline cache predates a baseline
                // created on the master answered the diagnostic LOCALLY - reporting "no hit"
                // while the immediately following SELECT is forwarded and uses that baseline.
                // The result of a forwarded EXPLAIN is a result set like a query's, so the
                // query-forward sequence is mirrored here (no journal wait, proxied packets).
                if (context.getCommand() == MysqlCommand.COM_STMT_PREPARE) {
                    throw new UserException("Forward master command is not supported for"
                            + " prepare statement");
                }
                if (!context.getProtocolAdapter().canReplayForwardedQueryResult()) {
                    throw new UserException("Forwarding a query to the master FE is not supported on an"
                            + " Arrow Flight SQL connection. Connect to the master FE to run this query.");
                }
                if (isProxy) {
                    throw new NereidsException(new UserException("The statement has been forwarded to"
                            + " master FE(" + Env.getCurrentEnv().getSelfNode().getHost() + ") and"
                            + " failed to execute because Master FE is not ready. You may need to"
                            + " check FE's status"));
                }
                context.getState().setIsQuery(true);
                redirectStatus = RedirectStatus.NO_FORWARD;
                forwardToMaster();
                if (masterOpExecutor != null && masterOpExecutor.getQueryId() != null) {
                    context.setQueryId(masterOpExecutor.getQueryId());
                }
                return;
            }

            // Query following createting table would throw table not exist error.
            // For example.
            // t1: client issues create table to master fe
            // t2: client issues query sql to observer fe, the query would fail due to not exist table in plan phase.
            // t3: observer fe receive editlog creating the table from the master fe
            syncJournalIfNeeded(context);
            try {
                ((Command) logicalPlan).verifyCommandSupported(context);
                ((Command) logicalPlan).run(context, this);
            } catch (QueryStateException e) {
                if (LOG.isDebugEnabled()) {
                    ExceptionDiagnosticUtils.log(LOG, Level.DEBUG, "Command({}) process failed.",
                            getStmtForLogging(originStmt.originStmt), e);
                }
                context.setState(e.getQueryState());
                throw new NereidsException("Command(" + getStmtForLogging(originStmt.originStmt)
                        + ") process failed",
                        new AnalysisException(e.getMessage(), e));
            } catch (UserException e) {
                // Return message to info client what happened.
                if (LOG.isDebugEnabled()) {
                    ExceptionDiagnosticUtils.log(LOG, Level.DEBUG, "Command({}) process failed.",
                            getStmtForLogging(originStmt.originStmt), e);
                }
                if (Config.isCloudMode() && SystemInfoService.needRetryWithReplan(e.getDetailMessage())) {
                    // For errors in SystemInfoService.NEED_REPLAN_ERRORS,
                    // throw exception directly to trigger a replan retry outside(in StmtExecutor.queryRetry())
                    throw e;
                }
                context.getState().setError(e.getMysqlErrorCode(), e.getMessage());
                throw new NereidsException("Command (" + getStmtForLogging(originStmt.originStmt)
                        + ") process failed",
                        new AnalysisException(e.getMessage(), e));
            } catch (Exception | Error e) {
                // Maybe our bug
                ExceptionDiagnosticUtils.log(LOG, Level.INFO, "Command({}) process failed.",
                        getStmtForLogging(originStmt.originStmt), e);
                context.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, e.getMessage());
                throw new NereidsException("Command (" + getStmtForLogging(originStmt.originStmt)
                        + ") process failed.",
                        new AnalysisException(e.getMessage() == null ? e.toString() : e.getMessage(), e));
            }
        } else {
            context.getState().setIsQuery(true);
            if (isForwardToMaster()) {
                // some times the follower's meta data is out of date.
                // so we need forward the query to master until the meta data is sync with master
                if (context.getCommand() == MysqlCommand.COM_STMT_PREPARE) {
                    throw new UserException("Forward master command is not supported for prepare statement");
                }
                if (!context.getProtocolAdapter().canReplayForwardedQueryResult()) {
                    // The master returns a query result as MySQL wire packets in
                    // TMasterOpResult.queryResultBufList, which only a MySQL connection can replay to
                    // its client (MysqlProtocolAdapter.finishCommand). Refuse here, before the RPC,
                    // rather than let the master build a result set this FE would discard and answer
                    // the client with a synthesized empty success.
                    throw new UserException("Forwarding a query to the master FE is not supported on an"
                            + " Arrow Flight SQL connection. Connect to the master FE to run this query.");
                }
                if (isProxy) {
                    // This is already a stmt forwarded from other FE.
                    // If we goes here, means we can't find a valid Master FE(some error happens).
                    // To avoid endless forward, throw exception here.
                    throw new NereidsException(new UserException("The statement has been forwarded to master FE("
                            + Env.getCurrentEnv().getSelfNode().getHost() + ") and failed to execute"
                            + " because Master FE is not ready. You may need to check FE's status"));
                }
                redirectStatus = RedirectStatus.NO_FORWARD;
                forwardToMaster();
                if (masterOpExecutor != null && masterOpExecutor.getQueryId() != null) {
                    context.setQueryId(masterOpExecutor.getQueryId());
                }
                return;
            }
            // Sync the journal BEFORE the SPM integration point (and therefore before the
            // planner is created): the SPM rewrite RESOLVES METADATA - it looks up every
            // referenced table / view of the parsed plan, reads their schema fingerprints
            // and validates the frozen baselines against them - so it must observe the
            // same (synced) catalog the planner will observe. On an observer FE the edit
            // log can still lag the master at this point; matching / validating against a
            // stale catalog rejects valid baselines or, worse, accepts a stale schema
            // fingerprint.
            //
            // The sync also keeps the original guarantee for the planner itself: a query
            // issued right after a CREATE TABLE (sent to the master and only then visible
            // to this observer) used to fail with "table does not exist" in the plan
            // phase - see the comment that describes the sequence next to the planner
            // call below.
            syncJournalIfNeeded(context);
            // =========== SPM (SQL Plan Management) query rewrite integration point ============
            // Design doc 6.12: the SPM rewrite happens after parseByNereids() and before the
            // NereidsPlanner plans the query.
            //
            // A rewritten (frozen-plan replay) tree must never break query availability:
            // when planning it fails (e.g. the decompiled frozen planSql is not valid for
            // some operator combination), the ORIGINAL parsed statement is re-planned.
            boolean spmRewriteApplied = false;
            //
            // Flow (whole-query engine): run the three-level match of the whole parsed plan
            // (structural hash -> digest -> whole-tree structural comparison with the
            // baseline's parameterized bind tree, extracting the user's literal values) ->
            // on a hit substitute the values into the baseline's parameterized plan tree and
            // re-plan normally. On no match or timeout the original query is kept; any
            // exception is swallowed so SPM never affects query availability. The timeout is
            // controlled by spm_rewrite_timeout_ms and the switch by enable_spm_rewrite
            // (default false).
            if (context.getSessionVariable().isEnableSpmRewrite()) {
                try {
                    long deadline = System.currentTimeMillis()
                            + context.getSessionVariable().getSpmRewriteTimeoutMs();
                    SPMPlanner spmPlanner = new SPMPlanner();
                    LogicalPlan rewrittenPlan = spmPlanner.tryRewritePlan(logicalPlan, deadline);
                    if (rewrittenPlan != null) {
                        parsedStmtBeforeSpm = parsedStmt;
                        parsedStmt = new LogicalPlanAdapter(rewrittenPlan, statementContext);
                        // Keep the original caller SQL as the result-cache key. Internal
                        // adapters without an origin remain ineligible for that cache.
                        if (parsedStmtBeforeSpm.getOrigStmt() != null) {
                            parsedStmt.setOrigStmt(parsedStmtBeforeSpm.getOrigStmt());
                        }
                        logicalPlan = rewrittenPlan;
                        spmRewriteApplied = true;
                        statementContext.setSpmBaselineApplied(true);
                        statementContext.setSpmUsedBaselineId(spmPlanner.getUsedBaselineId());
                        statementContext.setSpmUsedBaseline(spmPlanner.getUsedBaseline());
                        // The replay must not let an MV rewrite substitute its storage
                        // table for the frozen plan's SOURCE tables (SPMOptimizer
                        // #installSpmReplayRuleMask): the frozen plan was produced with
                        // every MV rewrite excluded, so its fingerprint pins those source
                        // tables - an async MV that became eligible afterwards would make
                        // the post-plan fingerprint guard reject its own replay and, with
                        // the default enable_spm_fallback=false, fail the SELECT although
                        // the source table did not change.
                        SPMOptimizer.installSpmReplayRuleMask(statementContext);
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("SPM rewrite applied for query: {}",
                                    originStmt.originStmt);
                        }
                    }
                } catch (Throwable e) {
                    LOG.warn("SPM rewrite failed, fallback to normal execution: {}",
                            originStmt.originStmt, e);
                }
            }
            // ==================== SPM integration point end ====================

            // create plan
            // Query following createting table would throw table not exist error.
            // For example.
            // t1: client issues create table to master fe
            // t2: client issues query sql to observer fe, the query would fail due to not exist table in
            //     plan phase.
            // t3: observer fe receive editlog creating the table from the master fe
            // The journal sync that guards this sequence now runs ABOVE, before the SPM
            // rewrite's metadata lookups (see the comment there): by the time the planner
            // is created the catalog is already up to date.
            NereidsPlanner nereidsPlanner = new NereidsPlanner(statementContext);
            planner = nereidsPlanner;
            try {
                checkBlockRulesByRegex(originStmt);
                planner.plan(parsedStmt, context.getSessionVariable().toThrift());
                if (spmRewriteApplied) {
                    // Revalidate the frozen baseline against the metadata the REPLAYED
                    // plan was actually planned with: the pre-match fingerprint guard
                    // ran BEFORE the planner took its metadata locks, so an ALTER TABLE
                    // committing in between would drift between validation and
                    // planning. A mismatch throws into the catch below, which applies
                    // the normal fallback / surfacing policy.
                    SPMPlanner.verifyReplayMetadata(statementContext, nereidsPlanner.getPhysicalPlan());
                }
                checkBlockRulesByScan(planner);
            } catch (Exception e) {
                if (spmRewriteApplied && SPMPlanner.canFallbackFromCandidatePlan(context, e)) {
                    // The rewritten (frozen-plan replay) tree cannot be planned: fall back
                    // to the original parsed statement so SPM never breaks query
                    // availability (the baseline is simply not used for this query).
                    // Candidate planning is part of V1 admission, before execution.
                    LOG.warn("SPM rewritten plan failed, fallback to original query: {}",
                            getStmtForLogging(originStmt.originStmt), e);
                    restoreOriginalStatementAfterSpm();
                    planner = new NereidsPlanner(statementContext);
                    try {
                        checkBlockRulesByRegex(originStmt);
                        planner.plan(this.parsedStmt, context.getSessionVariable().toThrift());
                        checkBlockRulesByScan(planner);
                    } catch (Exception fallbackException) {
                        ExceptionDiagnosticUtils.log(LOG, Level.WARN,
                                "Nereids plan query failed (after SPM fallback):\n{}",
                                getStmtForLogging(originStmt.originStmt), fallbackException);
                        throw new NereidsException(
                                new AnalysisException(fallbackException.getMessage(), fallbackException));
                    }
                } else {
                    ExceptionDiagnosticUtils.log(LOG, Level.WARN, "Nereids plan query failed:\n{}",
                            getStmtForLogging(originStmt.originStmt), e);
                    throw new NereidsException(new AnalysisException(e.getMessage(), e));
                }
            }
            profile.getSummaryProfile().setQueryPlanFinishTime(TimeUtils.getStartTimeMs());
            if (MetricRepo.isInit) {
                SummaryProfile summaryProfile = profile.getSummaryProfile();
                int nereidsAnalysisTimeMs = summaryProfile.getNereidsAnalysisTimeMs();
                // init is -1, so need record when >= 0
                if (nereidsAnalysisTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_ANALYZE_DURATION.update(nereidsAnalysisTimeMs);
                }
                int nereidsRewriteTimeMs = summaryProfile.getNereidsRewriteTimeMs();
                if (nereidsRewriteTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_REWRITE_DURATION.update(nereidsRewriteTimeMs);
                }
                // init is 0, so need record when > 0
                int nereidsBeFoldConstTimeMs = summaryProfile.getNereidsBeFoldConstTimeMs();
                if (nereidsBeFoldConstTimeMs > 0) {
                    MetricRepo.HISTO_PLAN_FOLD_CONST_BY_BE_DURATION.update(nereidsBeFoldConstTimeMs);
                }
                int nereidsOptimizeTimeMs = summaryProfile.getNereidsOptimizeTimeMs();
                if (nereidsOptimizeTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_OPTIMIZE_DURATION.update(nereidsOptimizeTimeMs);
                }
                int nereidsTranslateTimeMs = summaryProfile.getNereidsTranslateTimeMs();
                if (nereidsTranslateTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_TRANSLATE_DURATION.update(nereidsTranslateTimeMs);
                }
                long initScanNodeTimeMs = summaryProfile.getInitScanNodeTimeMs();
                if (initScanNodeTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_INIT_SCAN_NODE_DURATION.update(initScanNodeTimeMs);
                }
                long finalizeScanNodeTimeMs = summaryProfile.getFinalizeScanNodeTimeMs();
                if (finalizeScanNodeTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_FINALIZE_SCAN_NODE_DURATION.update(finalizeScanNodeTimeMs);
                }
                int createScanRangeTimeMs = summaryProfile.getCreateScanRangeTimeMs();
                if (createScanRangeTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_CREATE_SCAN_RANGE_DURATION.update(createScanRangeTimeMs);
                }
                int nereidsDistributeTimeMs = summaryProfile.getNereidsDistributeTimeMs();
                if (nereidsDistributeTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_DISTRIBUTE_DURATION.update(nereidsDistributeTimeMs);
                }
                int planTimeMs = summaryProfile.getPlanTimeMs();
                if (planTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_DURATION.update(planTimeMs);
                }
                long externalCatalogMetaTimeMs = summaryProfile.getExternalCatalogMetaTimeMs();
                if (externalCatalogMetaTimeMs > 0) {
                    MetricRepo.HISTO_PLAN_EXTERNAL_CATALOG_META_DURATION.update(externalCatalogMetaTimeMs);
                }
                long externalTvfInitTimeMs = summaryProfile.getExternalTvfInitTimeMs();
                if (externalTvfInitTimeMs > 0) {
                    MetricRepo.HISTO_PLAN_EXTERNAL_TVF_INIT_DURATION.update(externalTvfInitTimeMs);
                }
                int nereidsLockTableTimeMs = summaryProfile.getNereidsLockTableTimeMs();
                if (nereidsLockTableTimeMs >= 0) {
                    MetricRepo.HISTO_PLAN_LOCK_TABLES_DURATION.update(nereidsLockTableTimeMs);
                }
                long nereidsPartitiionPruneTimeMs = summaryProfile.getNereidsPartitiionPruneTimeMs();
                if (nereidsPartitiionPruneTimeMs > 0) {
                    MetricRepo.HISTO_PLAN_PARTITION_PRUNE_DURATION.update(nereidsPartitiionPruneTimeMs);
                }
                long cloudMetaTimeMs = summaryProfile.getCloudMetaTimeMs();
                if (cloudMetaTimeMs > 0) {
                    MetricRepo.HISTO_PLAN_CLOUD_META_DURATION.update(cloudMetaTimeMs);
                }
                long nereidsMvRewriteTimeMs = summaryProfile.getNereidsMvRewriteTimeMs();
                if (nereidsMvRewriteTimeMs > 0) {
                    MetricRepo.HISTO_PLAN_MATERIALIZED_VIEW_REWRITE_DURATION.update(nereidsMvRewriteTimeMs);
                }
            }
            handleQueryWithRetry(queryId);
        }
    }

    public static void initBlockSqlAstNames() {
        blockSqlAstNames.clear();
        blockSqlAstNames = Pattern.compile(",")
                .splitAsStream(Config.block_sql_ast_names)
                .map(String::trim)
                .collect(Collectors.toSet());
        if (blockSqlAstNames.isEmpty() && !Config.block_sql_ast_names.isEmpty()) {
            blockSqlAstNames.add(Config.block_sql_ast_names);
        }
    }

    public void checkSqlBlocked(Class<?> clazz) throws UserException {
        if (blockSqlAstNames.contains(clazz.getSimpleName())) {
            throw new UserException("SQL is blocked with AST name: " + clazz.getSimpleName());
        }
    }

    /** Restores the caller's adapter and clears the abandoned replay's planner state. */
    private void restoreOriginalStatementAfterSpm() {
        setParsedStmt(parsedStmtBeforeSpm);
        parsedStmtBeforeSpm = null;
        statementContext.setSpmBaselineApplied(false);
        statementContext.setSpmUsedBaselineId(-1);
        statementContext.setSpmUsedBaseline(null);
        statementContext.setPrivChecked(false);
        statementContext.resetPlannerStateForReplan();
    }

    private void parseByNereids() {
        if (parsedStmt != null) {
            return;
        }
        List<StatementBase> statements;
        try {
            getProfile().getSummaryProfile().setParseSqlStartTime(System.currentTimeMillis());
            long parserMode = statementContext.getSpmOriginSqlMode();
            if (isProxy && parserMode >= 0) {
                // The forwarding connection already parsed the text and sent its live settings.
                // Do not apply hints from other statements in the batch again. The selected
                // statement's hints remain in its plan and are applied by analysis.
                statements = SqlModeHelper.withSqlMode(parserMode,
                        () -> SelectHintSetVar.withoutParseTimeSetVar(
                                () -> new NereidsParser().parseSQL(originStmt.originStmt,
                                        context.getSessionVariable())));
            } else {
                statements = new NereidsParser().parseSQL(originStmt.originStmt, context.getSessionVariable());
            }
            getProfile().getSummaryProfile().setParseSqlFinishTime(System.currentTimeMillis());
            getProfile().getSummaryProfile().parsedByConnectionProcess = false;
            if (MetricRepo.isInit) {
                MetricRepo.HISTO_PLAN_PARSE_DURATION.update(getProfile().getSummaryProfile().getParseSqlTimeMs());
            }
        } catch (Exception e) {
            throw new ParseException("Nereids parse failed. " + e.getMessage());
        }
        if (statements.isEmpty()) {
            // for test only
            parsedStmt = new LogicalPlanAdapter(new EmptyCommand(), new StatementContext());
        } else {
            if (statements.size() <= originStmt.idx) {
                throw new ParseException("Nereids parse failed. Parser get " + statements.size() + " statements,"
                        + " but we need at least " + originStmt.idx + " statements.");
            }
            parsedStmt = statements.get(originStmt.idx);
        }
        // Forwarded statements use a fresh StatementContext; retain the parsed statement for later consumers.
        if (isProxy) {
            this.context.getStatementContext().setParsedStatement(parsedStmt);
        }
    }

    public void finalizeQuery() {
        finalizeQuery(false);
    }

    void finalizeQuery(boolean willRetry) {
        if (willRetry) {
            // Discard the failed attempt; keep the statement open.
            profile.clearExecutionProfiles();
        } else {
            // Update before unregistering to keep the final BE reports.
            updateProfile(true);
        }
        scanTaskScope.close();
        QeProcessorImpl.INSTANCE.unregisterQuery(queryId());
        queryCancelCallbacks.clear();
    }

    // The id this query runs under: the context's, until the query is deferred for Arrow Flight and
    // the context may move on to another statement before the query is finalized.
    private TUniqueId queryId() {
        return deferredForArrowFlight ? deferredQueryId : context.queryId();
    }

    public boolean isDeferredForArrowFlight() {
        return deferredForArrowFlight;
    }

    // Execution timeout (seconds) the deferred query was run with; -1 when the query is not deferred.
    public int getDeferredExecTimeoutS() {
        return deferredExecTimeoutS;
    }

    // The query id the deferred query runs under; null when the query is not deferred.
    public TUniqueId getDeferredQueryId() {
        return deferredQueryId;
    }

    // When the deferred query started, in epoch milliseconds; -1 when the query is not deferred.
    public long getDeferredStartTimeMs() {
        return deferredStartTimeMs;
    }

    // Keep this query's coordinator alive past GetFlightInfo (see the gate in executeAndSendResult)
    // and hand it to the ConnectContext, which finalizes it later. Records the execution timeout in
    // effect right now: it floors the idle reaper's bound and must be the value the query actually
    // ran with, not the session value left behind after SET_VAR hints are reverted. Records the
    // query id and the start time for the same reason: a statement the session runs in the meantime
    // replaces both on the context, and the query is finalized under its own. And settles whether
    // the profile is reported, decided by now in any case (the RUNNING summary was published just
    // before) and pinned here so that nothing of finalizing the query is left to be read from the
    // session later: see the comment on deferredForArrowFlight.
    void deferForArrowFlight() {
        deferredForArrowFlight = true;
        deferredExecTimeoutS = context.getExecTimeoutS();
        deferredQueryId = context.queryId();
        deferredStartTimeMs = context.getStartTime();
        reportsProfile();
        context.addFlightSqlDeferredExecutor(this);
    }

    // Finalize an Arrow Flight query whose coordinator was kept alive across the
    // GetFlightInfo -> DoGet phases: close the coordinator (releasing what its scan nodes held for
    // the BE - external-table batch SplitSources, a remote Doris scan's Flight SQL session - and
    // the query queue slot) and then unregister the query. See #62259.
    public void finalizeArrowFlightQuery() {
        try {
            if (coord != null) {
                coord.close();
            }
        } finally {
            finalizeQuery();
        }
    }

    private void handleQueryWithRetry(TUniqueId queryId) throws Exception {
        // queue query here
        int retryTime = Config.max_query_retry_time;
        retryTime = retryTime <= 0 ? 1 : retryTime + 1;
        for (int i = 0; i < retryTime; i++) {
            boolean willRetry = false;
            boolean letQueryRetryFinishProfile = false;
            try {
                // reset query id for each retry
                if (i > 0) {
                    TUniqueId newQueryId = UniqueIdUtils.fastUniqueId();
                    AuditLog.getQueryAudit().log("Query {} {} times with new query id: {}",
                            DebugUtil.printId(queryId), i, DebugUtil.printId(newQueryId));
                    context.setQueryId(newQueryId);
                    context.setNeedRegenerateInstanceId(newQueryId);
                    // Each retry attempt gets a fresh per-statement connector scope. The previous attempt's scope
                    // was closed by its own query-finish callback (registered under the previous query id), so
                    // reusing it would memoize into an already-closed scope whose values then never close. Reset
                    // closes (idempotent) and drops it; this attempt builds a fresh one under the new query id.
                    if (context.getStatementContext() != null) {
                        context.getStatementContext().resetConnectorStatementScope();
                    }
                    if (Config.isCloudMode()) {
                        // sleep random millis [1000, 1500] ms
                        // in the begining of retryTime/2
                        int randomMillis = 1000 + (int) (Math.random() * (1000 - 500));
                        LOG.debug("stmt executor retry times {}, wait randomMillis:{}, stmt:{}",
                                i, randomMillis, getStmtForLogging(originStmt.originStmt));
                        try {
                            if (i > retryTime / 2) {
                                // sleep random millis [2000, 2500] ms
                                // in the ending of retryTime/2
                                randomMillis = 2000 + (int) (Math.random() * (1000 - 500));
                            }
                            Thread.sleep(randomMillis);
                        } catch (InterruptedException e) {
                            LOG.info("stmt executor sleep wait InterruptedException: ", e);
                        }
                    }
                }
                if (i > 0) {
                    profile.getSummaryProfile().setQueryScheduleStartTime(TimeUtils.getStartTimeMs());
                }
                profile.getSummaryProfile().startQueryAttempt(context.queryId(), TimeUtils.getStartTimeMs());
                handleQueryStmt();
                LOG.info("Query {} finished", DebugUtil.printId(context.queryId));
                break;
            } catch (RpcException | UserException e) {
                profile.getSummaryProfile().recordFailedAttempt(context.queryId());
                if (Config.isCloudMode() && SystemInfoService.needRetryWithReplan(e.getMessage())) {
                    // For errors in SystemInfoService.NEED_REPLAN_ERRORS,
                    // throw exception directly to trigger a replan retry outside(in StmtExecutor.queryRetry())
                    letQueryRetryFinishProfile = isInQueryRetry && e instanceof UserException;
                    throw e;
                }
                // If the previous try is timeout or cancelled, then do not need try again.
                if (pendingCoordinatorCancelReason.get() != null
                        || (this.coord != null && (this.coord.isQueryCancelled() || this.coord.isTimeout()))) {
                    throw e;
                }
                LOG.warn("retry due to exception {}. retried {} times. is rpc error: {}, is user error: {}.",
                        e.getMessage(), i, e instanceof RpcException, e instanceof UserException);

                boolean isNeedRetry = e instanceof RpcException;
                if (Config.isCloudMode()) {
                    // cloud mode retry
                    // errCode = 2, detailMessage = No backend available as scan node,
                    // please check the status of your backends. [10003: not alive]
                    List<String> bes = Env.getCurrentSystemInfo().getAllBackendIds().stream()
                            .map(id -> Long.toString(id)).collect(Collectors.toList());
                    String msg = e.getMessage();
                    if (e instanceof UserException
                            && msg.contains(SystemInfoService.NO_SCAN_NODE_BACKEND_AVAILABLE_MSG)) {
                        Matcher matcher = beIpPattern.matcher(msg);
                        // here retry planner not be recreated, so
                        // in cloud mode drop node, be id invalid, so need not retry
                        // such as be ids [11000, 11001] -> after drop node 11001
                        // don't need to retry 11001's request
                        if (matcher.find()) {
                            String notAliveBe = matcher.group(1);
                            isNeedRetry = bes.contains(notAliveBe);
                            if (isNeedRetry) {
                                Backend abnormalBe = Env.getCurrentSystemInfo().getBackend(Long.parseLong(notAliveBe));
                                String deadCloudClusterStatus = abnormalBe.getCloudClusterStatus();
                                String deadCloudClusterClusterName = abnormalBe.getCloudClusterName();
                                LOG.info("need retry cluster {} status {}", deadCloudClusterClusterName,
                                        deadCloudClusterStatus);
                                if (Strings.isNullOrEmpty(deadCloudClusterStatus)
                                        || ClusterStatus.valueOf(deadCloudClusterStatus) != ClusterStatus.NORMAL) {
                                    ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                                            .waitForAutoStart(deadCloudClusterClusterName);
                                }
                            }
                        }
                    }
                }
                if (isNeedRetry && planCannotBeRedispatched()) {
                    // A scan node's ranges cannot be read again: the failed attempt's cancel() released
                    // what they point at (a remote Doris scan's session on the other frontend, whose
                    // query the ranges are the endpoints of), or reading them consumed it (an ADBC
                    // partition, a result stream the failed attempt may have drained). Dispatched again,
                    // the plan would read nothing, or only what the failed attempt left, and succeed.
                    LOG.warn("not retrying query {} with the same plan: a scan node's ranges cannot be read"
                            + " again by the backend. stmt: {}",
                            DebugUtil.printId(context.queryId()), getStmtForLogging(originStmt.originStmt));
                    throw e;
                }
                if (i != retryTime - 1 && isNeedRetry && context.getProtocolAdapter().canRetryQuery(context)) {
                    LOG.warn("retry {} times. stmt: {}", (i + 1), getStmtForLogging(originStmt.originStmt));
                    willRetry = true;
                } else {
                    throw e;
                }
            } catch (Exception e) {
                profile.getSummaryProfile().recordFailedAttempt(context.queryId());
                throw e;
            } finally {
                if (letQueryRetryFinishProfile) {
                    // Unregister now; the outer retry loop will finish the profile.
                    finishProfileInQueryRetry = true;
                    QeProcessorImpl.INSTANCE.unregisterQuery(queryId());
                } else if (context.isReturnResultFromLocal()) {
                    finalizeQuery(willRetry);
                }
                LOG.debug("Finalize query {}", DebugUtil.printId(context.queryId()));
            }
        }
    }

    /** syncJournalIfNeeded */
    public static void syncJournalIfNeeded(ConnectContext context) throws Exception {
        final Env env = context.getEnv();
        if (env.isMaster() || !context.getSessionVariable().enableStrongConsistencyRead) {
            return;
        }
        new MasterOpExecutor(context).syncJournal();
    }

    private boolean isQuery() {
        return parsedStmt instanceof LogicalPlanAdapter
                && !(((LogicalPlanAdapter) parsedStmt).getLogicalPlan() instanceof Command);
    }

    /**
     * Whether this statement participates in the QUERY forwarding policy (see
     * shouldForwardToMaster): a plain query, or an EXPLAIN of one. EXPLAIN is a Command
     * (NoForward), so without this the forced-forward policy ran it locally on an
     * observer whose baseline cache could predate a baseline just created on the master -
     * the SPM diagnostic reported "no hit" although the immediately following SELECT is
     * forwarded and uses that baseline.
     */
    private boolean isForwardableQuery() {
        if (isQuery()) {
            return true;
        }
        if (!(parsedStmt instanceof LogicalPlanAdapter)) {
            return false;
        }
        return isQueryExplain(((LogicalPlanAdapter) parsedStmt).getLogicalPlan());
    }

    /**
     * Whether the plan is an EXPLAIN of a QUERY (as opposed to an EXPLAIN of a DML / DDL, whose
     * output does not depend on the SPM baseline cache).
     *
     * @param plan the parsed plan
     * @return whether it is a query EXPLAIN
     */
    static boolean isQueryExplain(LogicalPlan plan) {
        return plan instanceof ExplainCommand && ((ExplainCommand) plan).isQueryExplain();
    }

    public boolean isProfileSafeStmt() {
        // fe/fe-core/src/main/java/org/apache/doris/nereids/NereidsPlanner.java:131
        // Only generate profile for NereidsPlanner.
        if (!(parsedStmt instanceof LogicalPlanAdapter)) {
            return false;
        }

        // If the query is short circuit, we should not update the profile,
        // which will impact the performance of the short circuit query.
        if (statementContext.isShortCircuitQuery()) {
            return false;
        }

        LogicalPlan plan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();

        if (plan instanceof InsertIntoTableCommand) {
            LogicalPlan logicalPlan = ((InsertIntoTableCommand) plan).getLogicalQuery();
            // Do not generate profile for insert into t values xxx.
            // t could be an olap-table or an external-table.
            if ((logicalPlan instanceof UnboundTableSink) || (logicalPlan instanceof UnboundBaseExternalTableSink)) {
                if (logicalPlan.children() == null || logicalPlan.children().isEmpty()) {
                    return false;
                }

                for (Plan child : logicalPlan.children()) {
                    // InlineTable means insert into t VALUES xxx.
                    if (child instanceof InlineTable) {
                        return false;
                    }
                }
            }
            return true;
        }

        // Computed DML profiles are currently only supported for OLAP target tables.
        if (plan instanceof SupportProfile && ((SupportProfile) plan).isTargetTableOlap(context)) {
            return true;
        }

        // Generate profile for:
        // 1. CreateTableCommand(mainly for create as select).
        // 2. LoadCommand.
        // 3. InsertOverwriteTableCommand.
        // 4. MergeIntoCommand (merge into ... using ...).
        if ((plan instanceof Command) && !(plan instanceof LoadCommand)
                && !(plan instanceof CreateTableCommand) && !(plan instanceof InsertOverwriteTableCommand)
                && !(plan instanceof MergeIntoCommand)) {
            // Commands like SHOW QUERY PROFILE will not have profile.
            return false;
        } else {
            // 4. For all the other statements.
            return true;
        }
    }

    private void forwardToMaster() throws Exception {
        masterOpExecutor = new MasterOpExecutor(originStmt, context, redirectStatus, isForwardableQuery());
        if (LOG.isDebugEnabled()) {
            LOG.debug("need to transfer to Master. stmt: {}", context.getStmtId());
        }
        masterOpExecutor.setMoreStmtExists(moreStmtExists);
        masterOpExecutor.execute();
        // A successful RPC can still carry a failed statement. Do not apply its local changes.
        if (MysqlStateType.ERR.name().equalsIgnoreCase(masterOpExecutor.getProxyStatus())) {
            return;
        }
        if (parsedStmt instanceof LogicalPlanAdapter) {
            // for nereids command
            if (((LogicalPlanAdapter) parsedStmt).getLogicalPlan() instanceof Forward) {
                Forward forward = (Forward) ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
                // The master's ERR result does NOT throw through forward(): the RPC returns
                // an ERR packet that the executor stores (e.g. "Baseline plan N does not
                // exist" for an ALTER / DROP of a nonexistent id). The callbacks below
                // CONFIRM the DDL's effect against the local metadata and FENCE the cache
                // while confirming - a failed statement must not run them: a failed ALTER
                // would record a mutation fence, clear the follower's whole baseline cache
                // and replace the master's precise error.
                if (isProxyStatementSuccessful()) {
                    statementContext.setSpmCommittedUpdateTimeMicros(
                            masterOpExecutor.getSpmCommittedUpdateTimeMicros());
                    forward.afterForwardToMaster(context);
                }
            }
        }
    }

    /**
     * Whether this statement's profile is reported, decided the first time it is asked and the
     * same ever after (see {@link #profileEnabled}): the update that publishes the profile as
     * RUNNING and the one that finishes it must agree, whatever the session variable says by then.
     */
    private boolean reportsProfile() {
        Boolean decided = profileEnabled;
        if (decided == null) {
            decided = context.getSessionVariable().enableProfile() && isProfileSafeStmt();
            profileEnabled = decided;
        }
        return decided;
    }

    public void updateProfile(boolean isFinished) {
        if (!reportsProfile()) {
            return;
        }
        // If any error happened in update profile, we should ignore this error
        // and ensure the sql is finished normally. For example, if update profile
        // failed, the insert stmt should be success
        try {
            if (isFinished && ((coord != null && !coord.getExecStatus().ok())
                    || (!deferredForArrowFlight && context.getState().getStateType() == MysqlStateType.ERR))) {
                profile.getSummaryProfile().recordFailedAttempt(queryId());
            }
            if (isFinished) {
                profile.getSummaryProfile().recordQueryAttempt(queryId(), false);
            }
            boolean isCommand = parsedStmt instanceof LogicalPlanAdapter
                    && ((LogicalPlanAdapter) parsedStmt).getLogicalPlan() instanceof Command;
            // Finish command profiles after the outer retry loop.
            if (isFinished && isInQueryRetry && isCommand) {
                finishProfileInQueryRetry = true;
                isFinished = false;
            }
            Map<String, String> summaryInfo;
            if (isFinished && finishProfileInQueryRetry && isCommand
                    && DebugUtil.printId(context.queryId()).equals(profile.getId())) {
                // Keep this attempt's settings after SET_VAR is restored.
                long now = System.currentTimeMillis();
                SummaryBuilder completion = new SummaryBuilder().endTime(TimeUtils.longToTimeString(now))
                        .taskState(coord == null ? context.getState().toString()
                                : coord.getExecStatus().getErrorCode().name());
                addTotalTime(completion, now - context.getStartTime());
                summaryInfo = completion.build();
            } else {
                summaryInfo = getSummaryInfo(isFinished);
            }
            profile.updateSummary(summaryInfo, isFinished, this.planner);
        } catch (Throwable t) {
            LOG.warn("failed to update profile, ignore this error", t);
        }
    }

    // Because this is called by other thread
    /**
     * Routes cancellation of this (outer) executor to a nested internal executor, e.g. the
     * delta query executor of an IVM dry-run refresh. The delegate receives the same cancel
     * reason and must be cleared once the nested work is done.
     */
    public void setCancelDelegate(Consumer<Status> cancelDelegate) {
        this.cancelDelegate = cancelDelegate;
        Status pendingReason = pendingCoordinatorCancelReason.get();
        if (pendingReason != null && cancelDelegate != null) {
            cancelDelegate.accept(pendingReason);
        }
    }

    public void clearCancelDelegate() {
        this.cancelDelegate = null;
    }

    /** Register before starting asynchronous query work. A concurrent or earlier cancellation runs it once. */
    public void registerQueryCancellationCallback(Runnable callback) {
        queryCancelCallbacks.add(callback);
        if (pendingCoordinatorCancelReason.get() != null && queryCancelCallbacks.remove(callback)) {
            runQueryCancellationCallback(callback);
        }
    }

    private void runQueryCancellationCallback(Runnable callback) {
        try {
            callback.run();
        } catch (Exception e) {
            LOG.warn("Query cancellation callback failed", e);
        }
    }

    public void cancel(Status cancelReason, boolean needWaitCancelComplete) {
        pendingCoordinatorCancelReason.compareAndSet(null, cancelReason);
        // Query-owned work may already exist during planning, before there is a coordinator to cancel.
        // Remove before invoking: registration and repeated cancellation must not run it twice.
        for (Runnable callback : queryCancelCallbacks) {
            if (queryCancelCallbacks.remove(callback)) {
                runQueryCancellationCallback(callback);
            }
        }
        Status coordinatorCancelReason = pendingCoordinatorCancelReason.get();
        scanTaskScope.cancel(coordinatorCancelReason);
        Consumer<Status> delegate = cancelDelegate;
        if (delegate != null) {
            delegate.accept(cancelReason);
        }
        if (masterOpExecutor != null) {
            try {
                masterOpExecutor.cancel();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            return;
        }
        Optional<CancelableCommand> cancelableCommand = getCancelableCommand();
        if (cancelableCommand.isPresent()) {
            // If the be scheduling has not been triggered yet, cancel the scheduling first
            cancelableCommand.get().cancel();
        }
        Coordinator coordRef = coord;
        if (coordRef != null) {
            coordRef.cancel(coordinatorCancelReason);
        }
        if (mysqlLoadId != null) {
            Env.getCurrentEnv().getLoadManager().getMysqlLoadManager().cancelMySqlLoad(mysqlLoadId);
        }
        if (cancelableCommand.isPresent() && needWaitCancelComplete) {
            // Wait for the command to run or cancel completion
            cancelableCommand.get().waitNotRunning();
        }
    }

    public void registerSplitAssignment(SplitAssignment assignment,
            Runnable unregister) {
        QueryScanTaskScope scope = scanTaskScope;
        scope.register(assignment, unregister);
        Status reason = pendingCoordinatorCancelReason.get();
        if (reason != null) {
            scope.cancel(reason);
        }
    }

    public void setCoord(Coordinator coordinator) {
        coord = coordinator;
        Status cancelReason = pendingCoordinatorCancelReason.get();
        if (coordinator != null && cancelReason != null) {
            coordinator.cancel(cancelReason);
        }
    }

    /**
     * The first terminal status delivered to this executor, or null when it has not been cancelled. Sticky:
     * a later cancellation never replaces the first one. Used by owners (such as the distributed rewrite
     * driver) that execute outside the coordinator publication handoff.
     */
    public Status getPendingCancelReason() {
        return pendingCoordinatorCancelReason.get();
    }

    public void cancel(Status cancelReason) {
        cancel(cancelReason, true);
    }

    private Optional<CancelableCommand> getCancelableCommand() {
        if (parsedStmt instanceof LogicalPlanAdapter) {
            LogicalPlanAdapter logicalPlanAdapter = (LogicalPlanAdapter) parsedStmt;
            LogicalPlan logicalPlan = logicalPlanAdapter.getLogicalPlan();
            if (logicalPlan instanceof CancelableCommand) {
                return Optional.of((CancelableCommand) logicalPlan);
            }
        }
        return Optional.empty();
    }

    // send values from cache.
    // return true if the meta fields has been sent, otherwise, return false.
    // the meta fields must be sent right before the first batch of data(or eos flag).
    // so if it has data(or eos is true), this method must return true.
    private boolean sendCachedValues(ResultSender sender, List<InternalService.PCacheValue> cacheValues,
            Queriable selectStmt, boolean isSendFields, boolean isEos)
            throws Exception {
        RowBatch batch = null;
        boolean isSend = isSendFields;
        for (InternalService.PCacheValue value : cacheValues) {
            TResultBatch resultBatch = new TResultBatch();
            // need to set empty list first, to support empty result set.
            resultBatch.setRows(Lists.newArrayList());
            for (ByteString one : value.getRowsList()) {
                resultBatch.addToRows(ByteBuffer.wrap(one.toByteArray()));
            }
            resultBatch.setPacketSeq(1);
            resultBatch.setIsCompressed(false);
            batch = new RowBatch();
            batch.setBatch(resultBatch);
            batch.setEos(true);
            if (!isSend) {
                // send meta fields before sending first data batch.
                sender.sendFields(selectStmt.getColLabels(), selectStmt.getFieldInfos(),
                        exprToType(selectStmt.getResultExprs()));
                isSend = true;
            }
            for (ByteBuffer row : batch.getBatch().getRows()) {
                sender.sendRow(row);
            }
            context.updateReturnRows(batch.getBatch().getRows().size());
        }

        if (isEos) {
            if (batch != null) {
                statisticsForAuditLog = batch.getQueryStatistics() == null
                        ? null : batch.getQueryStatistics().toBuilder();
            }
            if (!isSend) {
                sender.sendFields(selectStmt.getColLabels(), selectStmt.getFieldInfos(),
                        exprToType(selectStmt.getResultExprs()));
                isSend = true;
            }
            context.getState().setEof();
        }
        return isSend;
    }

    /**
     * Handle the SelectStmt via Cache.
     */
    private void handleCacheStmt(CacheAnalyzer cacheAnalyzer) throws Exception {
        // only compute CacheTable, but not get cache from be, because there has a case in nereids planner:
        // `select * from tbl`. the tbl has 2 columns and create cache in be, use the **original sql** as the cache key,
        // and then we add another column to the table, and the cache in be will not remove. if we use the result in be,
        // it will return 2 columns result, but the correct result is 3 columns. so we will not trust the cache in be.
        cacheAnalyzer.getCacheData(false);
        executeAndSendResult(false, false, (Queriable) parsedStmt, context.getResultSender(), cacheAnalyzer, null);
    }

    // Process a select statement.
    private void handleQueryStmt() throws Exception {
        statementContext.validateOrRevalidatePartitionPoliciesForExecution(planner);
        if (LOG.isDebugEnabled()) {
            LOG.debug("Handling query {} with query id {}",
                    getStmtForLogging(originStmt.originStmt), DebugUtil.printId(context.queryId));
        }

        ResultSender sender = context.getResultSender();
        // Each attempt of the query starts from a clean sender: a failed attempt may have left
        // packets behind that never reached the client (or it would not be retried, see
        // ProtocolAdapter.canRetryQuery).
        sender.reset();

        Queriable queryStmt = (Queriable) parsedStmt;

        if (queryStmt.isExplain()) {
            String explainString = planner.getExplainString(queryStmt.getExplainOptions());
            handleExplainStmt(explainString, false);
            return;
        }

        if (parsedStmt instanceof LogicalPlanAdapter) {
            LogicalPlanAdapter logicalPlanAdapter = (LogicalPlanAdapter) parsedStmt;
            LogicalPlan logicalPlan = logicalPlanAdapter.getLogicalPlan();
            if (logicalPlan instanceof org.apache.doris.nereids.trees.plans.algebra.SqlCache) {
                isCached = true;
            }
        }

        // handle selects that fe can do without be, so we can make sql tools happy, especially the setup step.
        // TODO FE not support doris field type conversion to arrow field type.
        if (context.supportHandleByFe()) {
            Optional<ResultSet> resultSet = planner.handleQueryInFe(parsedStmt);
            if (resultSet.isPresent()) {
                sendResultSet(resultSet.get(), ((Queriable) parsedStmt).getFieldInfos());
                isHandleQueryInFe = true;
                if (context.getSessionVariable().enableProfile()) {
                    if (profile != null) {
                        this.profile.getSummaryProfile().setExecutedByFrontend(true);
                    }
                }
                return;
            }
        }

        boolean sqlCacheReplayable = context.getProtocolAdapter().supportsSqlCacheReplay();
        boolean isOutfileQuery = queryStmt.hasOutFileClause();
        if (parsedStmt instanceof LogicalPlanAdapter) {
            LogicalPlanAdapter logicalPlanAdapter = (LogicalPlanAdapter) parsedStmt;
            LogicalPlan logicalPlan = logicalPlanAdapter.getLogicalPlan();
            if (logicalPlan instanceof org.apache.doris.nereids.trees.plans.algebra.SqlCache) {
                // ConnectProcessor.executeQuery only looks the sql cache up for a connection that
                // can replay it, so a cached plan must never reach another protocol here.
                Preconditions.checkState(sqlCacheReplayable,
                        "sql cache can only be replayed on a MySQL connection, but connect type is %s",
                        context.getConnectType());
                NereidsPlanner nereidsPlanner = (NereidsPlanner) planner;
                PhysicalSqlCache physicalSqlCache = (PhysicalSqlCache) nereidsPlanner.getPhysicalPlan();
                sendCachedValues(sender, physicalSqlCache.getCacheValues(), logicalPlanAdapter, false, true);
                return;
            }
        }

        // Sql and PartitionCache
        CacheAnalyzer cacheAnalyzer = new CacheAnalyzer(context, parsedStmt, planner);
        // TODO support arrow flight sql
        // NOTE: If you want to add another condition about SessionVariable, please consider whether
        // add to CacheAnalyzer.commonCacheCondition
        if (sqlCacheReplayable && !isOutfileQuery && CacheAnalyzer.canUseCache(context.getSessionVariable())
                && parsedStmt.getOrigStmt() != null && parsedStmt.getOrigStmt().originStmt != null) {
            if (queryStmt instanceof LogicalPlanAdapter) {
                handleCacheStmt(cacheAnalyzer);
                return;
            }
        }

        executeAndSendResult(isOutfileQuery, false, queryStmt, sender, null, null);
    }

    /**
     * Runs the planned query and delivers its result through {@code sender}: normally the
     * session's own, or the caller's when an internal executor streams to another session.
     */
    public void executeAndSendResult(boolean isOutfileQuery, boolean isSendFields,
            Queriable queryStmt, ResultSender sender,
            CacheAnalyzer cacheAnalyzer, InternalService.PFetchCacheResult cacheResult) throws Exception {
        // 1. If this is a query with OUTFILE clause, eg: select * from tbl1 into outfile xxx,
        //    We will not send real query result to client. Instead, we only send OK to client with
        //    number of rows selected. For example:
        //          mysql> select * from tbl1 into outfile xxx;
        //          Query OK, 10 rows affected (0.01 sec)
        //
        // 2. If this is a query, send the result expr fields first, and send result data back to client.
        //
        // Where the result goes is the protocol's decision, made now, before the coordinator is
        // built: relayed by this frontend through the sender, or left on the backends for the
        // client to pull (context.isReturnResultFromLocal() is false then).
        context.getProtocolAdapter().beforeQuery(context);
        RowBatch batch;
        CoordInterface coordBase = null;
        if (statementContext.isShortCircuitQuery()) {
            ShortCircuitQueryContext shortCircuitQueryContext = statementContext.getShortCircuitQueryContext();
            if (shortCircuitQueryContext == null) {
                shortCircuitQueryContext = new ShortCircuitQueryContext(
                        planner, (Queriable) parsedStmt, context.getSessionVariable().getLcTimeNames());
                // ExecuteCommand publishes this same context after a successful first prepared execution.
                statementContext.setShortCircuitQueryContext(shortCircuitQueryContext);
            }
            coordBase = new PointQueryExecutor(shortCircuitQueryContext,
                    context.getSessionVariable().getMaxMsgSizeOfResultReceiver());
            context.getState().setIsQuery(true);
        } else {
            setCoord(EnvFactory.getInstance().createCoordinator(
                    context, planner, context.getStatsErrorEstimator()));
            profile.addExecutionProfile(coord.getExecutionProfile());
            QeProcessorImpl.INSTANCE.registerQuery(context.queryId(),
                    new QueryInfo(context, originStmt.originStmt, coord));
            coordBase = coord;
        }

        coordBase.setIsProfileSafeStmt(this.isProfileSafeStmt());
        try {
            // Cleanup, writers and the success marker must use the same resource snapshot,
            // even if ALTER RESOURCE runs after planning.
            ResultFileSink fileSink = isOutfileQuery ? getResultFileSink() : null;
            if (fileSink != null) {
                prepareOutfile(fileSink);
            }
            coordBase.exec();
            profile.getSummaryProfile().setQueryScheduleFinishTime(TimeUtils.getStartTimeMs());
            updateProfile(false);

            if (!context.isReturnResultFromLocal()) {
                profile.getSummaryProfile().setTempStartTime();
                if (coordBase == coord) {
                    // A BE whose DoGet stream the client aborts reports it through cancelFlightQuery;
                    // keep the query's backends so that call can cancel the query on every one of
                    // them after the coordinator below is closed.
                    FlightSqlQueryCancellation.INSTANCE.register(context, coord);
                }
                // The client pulls the results from the BE later (Arrow Flight SQL's DoGet). Only a
                // scan the BE keeps depending on the FE for still needs the coordinator after this
                // point: an external-table scan in batch mode fetches its splits lazily from the
                // split source the coordinator holds (#62259), and a remote Doris scan keeps the
                // Flight SQL session open on the other frontend whose query the BE reads
                // (RemoteDorisScanNode); closing the coordinator here would release either too early
                // and break DoGet. Such a coordinator is closed later by ConnectContext: on the
                // session's next query, on teardown, or by the idle reaper in checkTimeout. The
                // trade-off is that its query queue slot and query registration stay held until
                // then. Every other query closes its coordinator in the finally block below and
                // releases both right away, the BE buffering its results independently of the
                // coordinator (#67503). A short-circuit point query is the one case with a different
                // coordBase, and it cannot reach here: it has no Arrow result on either side, so
                // LogicalResultSinkToShortCircuitPointQuery keeps a Flight session on the normal
                // execution path (ProtocolAdapter.supportsShortCircuitPointQuery, #67368).
                if (coordBase == coord && coord.mustOutliveDispatch()) {
                    // The coordinator outlives this statement, and with it what its scan nodes hold
                    // for the BE: the statement's own end must not stop them (StatementContext.close
                    // is the fallback for a plan no coordinator owns), the coordinator's close does.
                    statementContext.handOverScanNodesToDeferredCoordinator(planner.getScanNodes());
                    deferForArrowFlight();
                }
                return;
            }

            boolean isDryRun = ConnectContext.get() != null && ConnectContext.get().getSessionVariable().dryRunQuery;
            while (true) {
                // register the fetch result time.
                profile.getSummaryProfile().setTempStartTime();
                batch = coordBase.getNext();
                profile.getSummaryProfile().freshFetchResultConsumeTime();

                // for outfile query, there will be only one empty batch send back with eos flag
                // call `copyRowBatch()` first, because batch.getBatch() may be null, if result set is empty
                if (cacheAnalyzer != null && !isOutfileQuery && !isDryRun) {
                    cacheAnalyzer.copyRowBatch(batch);
                }
                if (batch.getBatch() != null) {
                    // register send field result time.
                    profile.getSummaryProfile().setTempStartTime();
                    // For some language driver, getting error packet after fields packet
                    // will be recognized as a success result
                    // so We need to send fields after first batch arrived
                    if (!isSendFields) {
                        if (!isOutfileQuery) {
                            sender.sendFields(queryStmt.getColLabels(), queryStmt.getFieldInfos(),
                                    getReturnTypes(queryStmt));
                        } else {
                            if (!Strings.isNullOrEmpty(fileSink.getOutFileClause().getSuccessFileName())) {
                                outfileWriteSuccess(fileSink);
                            }
                            sender.sendFields(OutFileClause.RESULT_COL_NAMES, null, OutFileClause.RESULT_COL_TYPES);
                        }
                        isSendFields = true;
                    }
                    for (ByteBuffer row : batch.getBatch().getRows()) {
                        Status cancelReason = getPendingCancelReason();
                        if (cancelReason != null) {
                            throw new UserException(cancelReason.getErrorMsg());
                        }
                        sender.sendRow(row);
                    }
                    profile.getSummaryProfile().freshWriteResultConsumeTime();
                    context.updateReturnRows(batch.getBatch().getRows().size());
                    context.addResultAttachedInfo(batch.getBatch().getAttachedInfos());
                }
                if (batch.isEos()) {
                    break;
                }
            }
            if (cacheAnalyzer != null && !isDryRun) {
                if (cacheResult != null && cacheAnalyzer.getHitRange() == Cache.HitRange.Right) {
                    isSendFields =
                            sendCachedValues(sender, cacheResult.getValuesList(), queryStmt, isSendFields,
                                    false);
                }

                cacheAnalyzer.updateCache();

                Cache cache = cacheAnalyzer.getCache();
                if (cache instanceof SqlCache && !cache.isDisableCache() && planner instanceof NereidsPlanner) {
                    String originStmt = parsedStmt.getOrigStmt().originStmt;
                    context.getEnv().getSqlCacheManager().tryAddBeCache(context, originStmt, cacheAnalyzer);
                }
            }
            if (!isSendFields) {
                if (!isOutfileQuery) {
                    if (ConnectContext.get() != null && isDryRun) {
                        // Return a one row one column result set, with the real result number
                        long rows = 0;
                        if (coordBase instanceof Coordinator) {
                            rows = ((Coordinator) coordBase).getNumReceivedRows();
                        } else if (batch.getQueryStatistics() != null) {
                            rows = batch.getQueryStatistics().getReturnedRows();
                        }
                        List<String> data = Lists.newArrayList(String.valueOf(rows));
                        ResultSet resultSet = new CommonResultSet(DRY_RUN_QUERY_METADATA,
                                Collections.singletonList(data));
                        sendResultSet(resultSet, null, sender);
                        return;
                    } else {
                        sender.sendFields(queryStmt.getColLabels(), queryStmt.getFieldInfos(),
                                getReturnTypes(queryStmt));
                    }
                } else {
                    sender.sendFields(OutFileClause.RESULT_COL_NAMES, null, OutFileClause.RESULT_COL_TYPES);
                }
            }

            statisticsForAuditLog = batch.getQueryStatistics() == null ? null : batch.getQueryStatistics().toBuilder();
            context.getState().setEof();
            profile.getSummaryProfile().setQueryFetchResultFinishTime(TimeUtils.getStartTimeMs());
        } catch (QueryTimeoutException e) {
            // notify all be cancel running fragment
            // in some case may block all fragment handle threads
            // details see issue https://github.com/apache/doris/issues/16203
            Status internalErrorSt = new Status(TStatusCode.TIMEOUT,
                    "cancel fragment query_id:{} cause query timeout",
                    DebugUtil.printId(context.queryId()));
            LOG.warn(internalErrorSt.getErrorMsg());
            coordBase.cancel(internalErrorSt);
            throw e;
        } catch (Exception e) {
            // notify all be cancel running fragment
            // in some case may block all fragment handle threads
            // details see issue https://github.com/apache/doris/issues/16203
            Status internalErrorSt = new Status(TStatusCode.INTERNAL_ERROR,
                    "cancel fragment query_id:{} cause {}",
                    DebugUtil.printId(context.queryId()), e.getMessage());
            LOG.warn(internalErrorSt.getErrorMsg());
            coordBase.cancel(internalErrorSt);
            // set to null so that the retry logic will generate a new coordinator
            setCoord(null);
            throw e;
        } finally {
            if (coordBase instanceof Coordinator) {
                rememberDispatchedAuditBackends((Coordinator) coordBase);
            }
            // For deferred Arrow Flight queries the coordinator is closed later by ConnectContext
            // (next query / connection teardown), so the BE can still fetch splits during DoGet.
            // See #62259.
            if (!deferredForArrowFlight) {
                coordBase.close();
            }
        }
    }

    private void outfileWriteSuccess(ResultFileSink fileSink) throws Exception {
        // 1. set TResultFileSinkOptions
        TResultFileSinkOptions sinkOptions = fileSink.getSuccessFileOptions();

        // 2. set brokerNetAddress
        StorageType storageType = fileSink.getStorageType();
        if (storageType == StorageType.BROKER) {
            // set the broker address for OUTFILE sink
            String brokerName = fileSink.getBrokerName();
            FsBroker broker = Env.getCurrentEnv().getBrokerMgr().getAnyBroker(brokerName);
            sinkOptions.setBrokerAddresses(Lists.newArrayList(new TNetworkAddress(broker.host, broker.port)));
        }

        // 3. set TResultFileSink properties
        TResultFileSink sink = new TResultFileSink();
        sink.setFileOptions(sinkOptions);
        sink.setStorageBackendType(storageType.toThrift());

        // 4. get BE
        TNetworkAddress address = null;
        for (Backend be : Env.getCurrentSystemInfo().getBackendsByCurrentCluster().values()) {
            if (be.isAlive()) {
                address = new TNetworkAddress(be.getHost(), be.getBrpcPort());
                break;
            }
        }
        if (address == null) {
            String computeGroupHints = "";
            if (Config.isCloudMode()) {
                // null: computeGroupNotFoundPromptMsg select cluster for hint msg
                computeGroupHints = ComputeGroupMgr.computeGroupNotFoundPromptMsg(null);
            }
            throw new AnalysisException("No Alive backends" + computeGroupHints);
        }

        // 5. send rpc to BE
        POutfileWriteSuccessRequest request = POutfileWriteSuccessRequest.newBuilder()
                .setResultFileSink(ByteString.copyFrom(new TSerializer().serialize(sink))).build();
        Future<POutfileWriteSuccessResult> future = BackendServiceProxy.getInstance()
                .outfileWriteSuccessAsync(address, request);
        POutfileWriteSuccessResult result = future.get();
        TStatusCode code = TStatusCode.findByValue(result.getStatus().getStatusCode());
        String errMsg;
        if (code != TStatusCode.OK) {
            if (!result.getStatus().getErrorMsgsList().isEmpty()) {
                errMsg = result.getStatus().getErrorMsgsList().get(0);
            } else {
                errMsg = "Outfile write success file failed. backend address: "
                        + NetUtils
                        .getHostPortInAccessibleFormat(address.getHostname(), address.getPort());
            }
            throw new AnalysisException(errMsg);
        }
    }

    void prepareOutfile(ResultFileSink fileSink) throws UserException {
        OutFileClause outFileClause = fileSink.getOutFileClause();
        BrokerDesc execution = outFileClause.getBrokerDesc();
        // Handle directory cleanup once in FE so parallel outfile writers never race on deletion.
        if (!outFileClause.shouldDeleteExistingFiles()) {
            return;
        }
        Preconditions.checkState(execution != null,
                "delete_existing_files requires a remote outfile sink");
        Preconditions.checkState(execution.storageType() != StorageType.LOCAL,
                "delete_existing_files is not supported for local outfile sinks");
        // Concrete filesystems only accept their native schemes; normalize legacy compatibility
        // schemes (e.g. cos:// with s3.* properties) before crossing the plugin boundary.
        String filePath = execution.getFileLocation(outFileClause.getFilePath());
        try (org.apache.doris.filesystem.FileSystem fs =
                FileSystemFactory.getFileSystem(execution)) {
            // Recheck cancellation before deleting output that the query can no longer replace.
            Status cancelReason = getPendingCancelReason();
            if (cancelReason != null) {
                throw new UserException(cancelReason.getErrorMsg());
            }
            fs.delete(Location.of(FileSystemUtil.extractParentDirectory(filePath)), true);
        } catch (java.io.IOException e) {
            throw new UserException("Failed to delete existing files: " + e.getMessage(), e);
        }
        fileSink.setDeleteExistingFiles(false);
    }

    private ResultFileSink getResultFileSink() {
        ResultFileSink resultFileSink = null;
        for (PlanFragment fragment : planner.getFragments()) {
            if (fragment.getSink() instanceof ResultFileSink) {
                Preconditions.checkState(resultFileSink == null, "OUTFILE query should have only one ResultFileSink");
                resultFileSink = (ResultFileSink) fragment.getSink();
            }
        }
        Preconditions.checkState(resultFileSink != null, "OUTFILE query must have ResultFileSink");
        return resultFileSink;
    }

    public static void syncLoadForTablets(List<List<Backend>> backendsList, List<Long> allTabletIds) {
        backendsList.forEach(backends -> backends.forEach(backend -> {
            if (backend.isAlive()) {
                List<Long> tabletIdList = new ArrayList<Long>();
                Set<Long> beTabletIds = ((CloudEnv) Env.getCurrentEnv())
                        .getCloudTabletRebalancer()
                        .getSnapshotTabletsInPrimaryByBeId(backend.getId());
                allTabletIds.forEach(tabletId -> {
                    if (beTabletIds.contains(tabletId)) {
                        tabletIdList.add(tabletId);
                    }
                });
                boolean ok = false;
                TNetworkAddress address = null;
                Client client = null;
                try {
                    address = new TNetworkAddress(backend.getHost(), backend.getBePort());
                    client = ClientPool.backendPool.borrowObject(address);
                    client.syncLoadForTablets(new TSyncLoadForTabletsRequest(allTabletIds));
                    ok = true;
                } catch (Exception e) {
                    LOG.warn(e.getMessage());
                } finally {
                    if (!ok) {
                        ClientPool.backendPool.invalidateObject(address, client);
                    } else {
                        ClientPool.backendPool.returnObject(address, client);
                    }
                }
            }
        }));
    }

    public void sendStmtPrepareOK(int stmtId, List<String> labels, List<Slot> output) throws IOException {
        MysqlProtocolAdapter.of(context).resultSender(context).sendStmtPrepareOK(stmtId, labels, output);
        context.getState().setNoop();
    }

    public void sendResultSet(ResultSet resultSet) throws IOException {
        sendResultSet(resultSet, null);
    }

    public void sendResultSet(ResultSet resultSet, List<FieldInfo> fieldInfos) throws IOException {
        sendResultSet(resultSet, fieldInfos, context.getResultSender());
    }

    /**
     * Delivers a result set the frontend computed through {@code sender}. Regular statements use
     * the session's own sender; an internal executor streams to the sender of the session that
     * issued it, because its own session is not connected to that client.
     */
    private void sendResultSet(ResultSet resultSet, List<FieldInfo> fieldInfos, ResultSender sender)
            throws IOException {
        context.updateReturnRows(resultSet.getResultRows().size());
        sender.sendResultSet(resultSet, fieldInfos, isComStmtExecute);
        context.getState().setEof();
    }

    public void handleExplainPlanProcessStmt(List<PlanProcess> result) throws IOException {
        ShowResultSetMetaData metaData = ShowResultSetMetaData.builder()
                .addColumn(new Column("Rule", ScalarType.createVarchar(-1)))
                .addColumn(new Column("Before", ScalarType.createVarchar(-1)))
                .addColumn(new Column("After", ScalarType.createVarchar(-1)))
                .build();
        List<List<String>> rows = result.stream()
                .map(row -> Lists.newArrayList(row.ruleName, row.beforeShape, row.afterShape))
                .collect(Collectors.toList());
        sendResultSet(new ShowResultSet(metaData, rows));
    }

    public void handleExplainStmt(String result, boolean isNereids) throws IOException {
        ShowResultSetMetaData metaData = ShowResultSetMetaData.builder()
                .addColumn(new Column("Explain String" + (isNereids ? "(Nereids Planner)" : "(Old Planner)"),
                        ScalarType.createVarchar(20)))
                .build();
        sendResultSet(new ShowResultSet(metaData, oneColumnPerLine(result)));
    }

    private static List<List<String>> oneColumnPerLine(String text) {
        return Arrays.stream(text.split("\n"))
                .map(line -> Lists.newArrayList(line))
                .collect(Collectors.toList());
    }

    public Data.PQueryStatistics getQueryStatisticsForAuditLog() {
        if (statisticsForAuditLog == null) {
            statisticsForAuditLog = Data.PQueryStatistics.newBuilder();
        }
        if (!statisticsForAuditLog.hasScanBytes()) {
            statisticsForAuditLog.setScanBytes(0L);
        }
        if (!statisticsForAuditLog.hasScanRows()) {
            statisticsForAuditLog.setScanRows(0L);
        }
        if (!statisticsForAuditLog.hasReturnedRows()) {
            statisticsForAuditLog.setReturnedRows(0L);
        }
        if (!statisticsForAuditLog.hasCpuMs()) {
            statisticsForAuditLog.setCpuMs(0L);
        }
        return statisticsForAuditLog.build();
    }

    private boolean isShortCircuitedWithCtx() {
        return statementContext.isShortCircuitQuery()
                && statementContext.getShortCircuitQueryContext() != null;
    }

    private List<Type> exprToType(List<Expr> exprs) {
        return exprs.stream().map(e -> e.getType()).collect(Collectors.toList());
    }

    public StatementBase setParsedStmt(StatementBase parsedStmt) {
        this.parsedStmt = parsedStmt;
        this.statementContext.setParsedStatement(parsedStmt);
        return parsedStmt;
    }

    public List<Slot> planPrepareStatementSlots() throws Exception {
        parseByNereids();
        Preconditions.checkState(parsedStmt instanceof LogicalPlanAdapter,
                "Nereids only process LogicalPlanAdapter,"
                        + " but parsedStmt is " + parsedStmt.getClass().getName());
        // Proxy parsing creates a new context. Use the context marked as the prepare stage
        // by PrepareCommand, rather than the one allocated before parsing in the constructor.
        NereidsPlanner nereidsPlanner = new PrepareCommandPlanner(context.getStatementContext());
        nereidsPlanner.plan(parsedStmt, context.getSessionVariable().toThrift());
        return nereidsPlanner.getCascadesContext().getRewritePlan().getOutput();
    }

    public List<ResultRow> executeInternalQuery() {
        if (LOG.isDebugEnabled()) {
            LOG.debug("INTERNAL QUERY: {}", getStmtForLoggingBeforeParse());
        }
        try {
            return executeInternalQueryCommon(null, null);
        } catch (Exception e) {
            throw new RuntimeException("Failed to execute internal SQL. "
                    + Util.getRootCauseMessage(e), e);
        }
    }

    /**
     * Execute a pre-built logical plan adapter as a read-only query and stream each result
     * batch through the given sender, without collecting them in FE memory. The sender is the
     * calling session's: this executor's own session is not connected to any client.
     */
    public void executeInternalQueryAndSend(LogicalPlanAdapter adapter, ResultSender sender) throws Exception {
        executeInternalQueryCommon(adapter, sender);
    }

    /**
     * Common internal query lifecycle. When {@code prebuilt} is non-null the plan is already
     * constructed (e.g. IVM dry-run delta) and the usual parse step is skipped. When
     * {@code sendTo} is non-null, rows are streamed through that sender via
     * {@link #executeAndSendResult}; otherwise they are collected into a {@code List<ResultRow>}.
     */
    private List<ResultRow> executeInternalQueryCommon(LogicalPlanAdapter prebuilt,
            ResultSender sendTo) throws Exception {
        TUniqueId queryId = UniqueIdUtils.fastUniqueId();
        context.setQueryId(queryId);
        if (originStmt != null && originStmt.originStmt != null) {
            context.setSqlHash(DigestUtils.md5Hex(originStmt.originStmt));
        }
        context.getState().setNereids(true);
        context.getState().setIsQuery(true);
        context.getState().setInternal(true);

        LogicalPlanAdapter adapter;
        boolean collectMode = (sendTo == null);
        try {
            if (prebuilt != null) {
                setParsedStmt(prebuilt);
                adapter = prebuilt;
            } else {
                parseByNereids();
                Preconditions.checkState(parsedStmt instanceof LogicalPlanAdapter,
                        "Nereids only process LogicalPlanAdapter, but parsedStmt is "
                                + parsedStmt.getClass().getName());
                adapter = (LogicalPlanAdapter) parsedStmt;
            }
            planner = new NereidsPlanner(statementContext);
            planner.plan(adapter, context.getSessionVariable().toThrift());

            // A plan that FE can compute on its own (e.g. the empty delta of a dry run) must be
            // answered by the frontend, like a regular query does. Otherwise the coordinator
            // would send fragments to the placeholder backend registered when no backend is
            // needed (see NereidsPlanner#notNeedBackend), which cannot resolve. Results go through
            // the caller's sender: the executor's own session is not connected to that client.
            if (context.supportHandleByFe()) {
                Optional<ResultSet> resultSet = planner.handleQueryInFe(adapter);
                if (resultSet.isPresent()) {
                    boolean sendToChannel = !collectMode;
                    if (sendToChannel) {
                        sendResultSet(resultSet.get(), adapter.getFieldInfos(), sendTo);
                    }
                    isHandleQueryInFe = true;
                    if (context.getSessionVariable().enableProfile() && profile != null) {
                        profile.getSummaryProfile().setExecutedByFrontend(true);
                    }
                    if (sendToChannel) {
                        return new ArrayList<>();
                    }
                    return resultSet.get().getResultRows().stream()
                            .map(ResultRow::new)
                            .collect(Collectors.toList());
                }
            }

            if (!collectMode) {
                executeAndSendResult(false, false, adapter, sendTo, null, null);
                return new ArrayList<>();
            }

            List<ResultRow> resultRows = new ArrayList<>();
            if (Config.enable_collect_internal_query_profile) {
                context.getSessionVariable().enableProfile = true;
            }
            setCoord(EnvFactory.getInstance().createCoordinator(context,
                    planner, context.getStatsErrorEstimator()));
            profile.addExecutionProfile(coord.getExecutionProfile());
            try {
                QeProcessorImpl.INSTANCE.registerQuery(context.queryId(),
                        new QueryInfo(context, originStmt.originStmt, coord));
            } catch (UserException e) {
                throw new RuntimeException("Failed to execute internal SQL. "
                        + Util.getRootCauseMessage(e), e);
            }
            updateProfile(false);
            try {
                coord.exec();
            } catch (Exception e) {
                throw new InternalQueryExecutionException(
                        e.getMessage() + Util.getRootCauseMessage(e), e);
            }
            RowBatch batch;
            while (true) {
                batch = coord.getNext();
                Preconditions.checkNotNull(batch, "Batch is Null.");
                // Collect BEFORE the EOS check, exactly like the streaming path sends the
                // batch before checking EOS: when the query's own LIMIT is reached the
                // coordinator cancels the - already complete - query and marks THIS batch
                // EOS, so breaking first DROPPED that final batch's rows. An internal
                // query whose result reached its LIMIT then silently returned fewer rows
                // (or none at all: a LIMIT 2000 page over a 2,022-row table came back
                // empty, and the paginated SPM baseline snapshot was published truncated).
                if (batch.getBatch() != null) {
                    context.updateReturnRows(batch.getBatch().getRows().size());
                    resultRows.addAll(convertResultBatchToResultRows(batch.getBatch()));
                }
                if (batch.isEos()) {
                    break;
                }
            }
            LOG.info("Result rows for query {} is {}", DebugUtil.printId(queryId), resultRows.size());
            return resultRows;
        } catch (Exception e) {
            if (context.getState().getStateType() != MysqlStateType.ERR) {
                String msg = e.getMessage();
                if (Strings.isNullOrEmpty(msg)) {
                    msg = Util.getRootCauseMessage(e);
                }
                context.getState().setError(ErrorCode.ERR_INTERNAL_ERROR, msg);
            }
            throw e;
        } finally {
            if (collectMode && coord != null) {
                coord.close();
            }
            AuditLogHelper.logAuditLog(context, originStmt == null ? null : originStmt.originStmt,
                    parsedStmt, getQueryStatisticsForAuditLog(), true);
            scanTaskScope.close();
            QeProcessorImpl.INSTANCE.unregisterQuery(context.queryId());
            updateProfile(true);
        }
    }

    private List<ResultRow> convertResultBatchToResultRows(TResultBatch batch) {
        List<String> columns = parsedStmt.getColLabels();
        List<ResultRow> resultRows = new ArrayList<>();
        List<ByteBuffer> rows = batch.getRows();
        for (ByteBuffer buffer : rows) {
            List<String> values = Lists.newArrayList();
            InternalQueryBuffer queryBuffer = new InternalQueryBuffer(buffer.slice());

            for (int i = 0; i < columns.size(); i++) {
                String value = queryBuffer.readStringWithLength();
                values.add(value);
            }
            ResultRow resultRow = new ResultRow(values);
            resultRows.add(resultRow);
        }
        return resultRows;
    }

    public Coordinator getCoord() {
        return coord;
    }

    public List<Type> getReturnTypes(Queriable stmt) {
        if (isShortCircuitedWithCtx()) {
            return statementContext.getShortCircuitQueryContext().getReturnTypes();
        }
        return exprToType(stmt.getResultExprs());
    }

    private HttpStreamParams generateHttpStreamNereidsPlan(TUniqueId queryId) {
        LOG.info("TUniqueId: {} generate stream load plan", DebugUtil.printId(queryId));
        context.setQueryId(queryId);
        context.setStmtId(STMT_ID_GENERATOR.incrementAndGet());

        parseByNereids();
        Preconditions.checkState(parsedStmt instanceof LogicalPlanAdapter,
                "Nereids only process LogicalPlanAdapter, but parsedStmt is " + parsedStmt.getClass().getName());
        context.getState().setNereids(true);
        InsertIntoTableCommand insert = (InsertIntoTableCommand) ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();

        try {
            if (!StringUtils.isEmpty(context.getSessionVariable().groupCommit)) {
                if (!Config.wait_internal_group_commit_finish && insert.getLabelName().isPresent()) {
                    throw new AnalysisException("label and group_commit can't be set at the same time");
                }
                context.setGroupCommit(true);
            }
            OlapInsertExecutor insertExecutor = (OlapInsertExecutor) insert.initPlan(context, this);
            HttpStreamParams httpStreamParams = new HttpStreamParams();
            httpStreamParams.setTxnId(insertExecutor.getTxnId());
            httpStreamParams.setDb(insertExecutor.getDatabase());
            httpStreamParams.setTable(insertExecutor.getTable());
            httpStreamParams.setLabel(insertExecutor.getLabelName());

            PlanNode planRoot = planner.getFragments().get(0).getPlanRoot();
            boolean isValidPlan = !planner.getScanNodes().isEmpty();
            for (ScanNode scanNode : planner.getScanNodes()) {
                if (!(scanNode instanceof TVFScanNode || planRoot instanceof GroupCommitScanNode)) {
                    isValidPlan = false;
                    break;
                }
            }
            if (!isValidPlan) {
                throw new AnalysisException("plan is invalid: " + planRoot.getExplainString());
            }
            return httpStreamParams;
        } catch (QueryStateException e) {
            LOG.debug("Command({}) process failed ({})",
                    getStmtForLogging(originStmt.originStmt), e.getClass().getSimpleName());
            context.setState(e.getQueryState());
            throw new NereidsException("Command(" + getStmtForLogging(originStmt.originStmt) + ") process failed",
                    new AnalysisException(e.getMessage(), e));
        } catch (UserException e) {
            // Return message to info client what happened.
            LOG.debug("Command({}) process failed ({})",
                    getStmtForLogging(originStmt.originStmt), e.getClass().getSimpleName());
            context.getState().setError(e.getMysqlErrorCode(), e.getMessage());
            throw new NereidsException("Command (" + getStmtForLogging(originStmt.originStmt) + ") process failed",
                    new AnalysisException(e.getMessage(), e));
        } catch (Exception e) {
            // Maybe our bug
            LOG.debug("Command({}) process failed ({})",
                    getStmtForLogging(originStmt.originStmt), e.getClass().getSimpleName());
            context.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, e.getMessage());
            throw new NereidsException("Command (" + getStmtForLogging(originStmt.originStmt) + ") process failed.",
                    new AnalysisException(e.getMessage(), e));
        }
    }

    public HttpStreamParams generateHttpStreamPlan(TUniqueId queryId) throws Exception {
        SessionVariable sessionVariable = context.getSessionVariable();
        try {
            try {
                // disable shuffle for http stream (only 1 sink)
                sessionVariable.setVarOnce(SessionVariable.ENABLE_STRICT_CONSISTENCY_DML, "false");
                return generateHttpStreamNereidsPlan(queryId);
            } catch (NereidsException | ParseException e) {
                // try to fall back to legacy planner
                if (LOG.isDebugEnabled()) {
                    if (e instanceof ParseException) {
                        LOG.debug("nereids cannot parse statement\n{} ({})",
                                getStmtForLoggingBeforeParse(), e.getClass().getSimpleName());
                    } else {
                        LOG.debug("nereids cannot process statement\n{} ({})",
                                getStmtForLogging(originStmt.originStmt), e.getClass().getSimpleName());
                    }
                }
                if (e instanceof NereidsException) {
                    LOG.warn("Analyze failed. {} ({})", context.getQueryIdentifier(), e.getClass().getSimpleName());
                }
                throw e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        } finally {
            // revert Session Value
            try {
                VariableMgr.revertSessionValue(sessionVariable);
            } catch (DdlException e) {
                LOG.warn("failed to revert Session value. {}", context.getQueryIdentifier(), e);
                context.getState().setError(e.getMysqlErrorCode(), e.getMessage());
            } finally {
                sessionVariable.setIsSingleSetVar(false);
                sessionVariable.clearSessionOriginValue();
            }
        }
    }

    public SummaryProfile getSummaryProfile() {
        return profile.getSummaryProfile();
    }

    public Profile getProfile() {
        return profile;
    }

    public void setProfileType(ProfileType profileType) {
        this.profileType = profileType;
    }


    public void setProxyShowResultSet(ShowResultSet proxyShowResultSet) {
        this.proxyShowResultSet = proxyShowResultSet;
    }

    public ConnectContext getContext() {
        return context;
    }

    public OriginStatement getOriginStmt() {
        return originStmt;
    }

    public String getOriginStmtInString() {
        if (originStmt != null && originStmt.originStmt != null) {
            return originStmt.originStmt;
        }
        return "";
    }

    private String getStmtForLogging(String stmt) {
        if (stmt == null) {
            return stmt;
        }
        // Internal export outfile tasks use an empty origin SQL, so audit masking must skip reparsing here.
        if (stmt.isEmpty()) {
            return stmt;
        }
        try {
            long sqlMode = statementContext.getParsedSqlMode(SqlModeHelper.readingMode());
            return SqlModeHelper.withSqlMode(sqlMode, () -> NeedAuditEncryption.maskSql(stmt, true));
        } catch (Exception e) {
            // Logging must not leak plaintext or change command behavior when masking fails.
            LOG.warn("failed to mask statement for FE logging ({})", e.getClass().getSimpleName());
            return MASKED_STMT_FALLBACK;
        }
    }

    private String getStmtForLoggingBeforeParse() {
        return getStmtForLogging(originStmt == null ? null : originStmt.originStmt);
    }

    public void sendProxyQueryResult() throws IOException {
        if (masterOpExecutor == null) {
            return;
        }
        masterOpExecutor.prepareQueryResultForClient();
        List<ByteBuffer> queryResultBufList = masterOpExecutor.getQueryResultBufList();
        ResultSender sender = context.getResultSender();
        for (ByteBuffer byteBuffer : queryResultBufList) {
            sender.sendRow(byteBuffer);
        }
    }

    public String getPrepareStmtName() {
        return this.prepareStmtName;
    }
}
