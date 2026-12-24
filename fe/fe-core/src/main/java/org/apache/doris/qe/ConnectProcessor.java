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

import org.apache.doris.analysis.ExplainOptions;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ConnectionException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.NotImplementedException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.SqlUtils;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.DelegatedCredential;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.MysqlCapability;
import org.apache.doris.mysql.MysqlChannel;
import org.apache.doris.mysql.MysqlCommand;
import org.apache.doris.mysql.MysqlPacket;
import org.apache.doris.mysql.MysqlResultSetEndPacket;
import org.apache.doris.mysql.MysqlSerializer;
import org.apache.doris.mysql.MysqlServerStatusFlag;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.SqlCacheContext.CacheKeyType;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.exceptions.SyntaxParseException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.minidump.MinidumpUtils;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.parser.SqlDialectHelper;
import org.apache.doris.nereids.stats.StatsErrorEstimator;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.commands.PrepareCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSqlCache;
import org.apache.doris.proto.Data;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.cache.CacheAnalyzer;
import org.apache.doris.resource.workloadgroup.WorkloadGroupMgr;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.transaction.TransactionEntry;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.UnaryOperator;

/**
 * Process one connection, the life cycle is the same as connection
 */
public abstract class ConnectProcessor {
    private static final Logger LOG = LogManager.getLogger(ConnectProcessor.class);
    protected final ConnectContext ctx;
    protected StmtExecutor executor;
    protected ConnectType connectType;
    protected ArrayList<StmtExecutor> returnResultFromRemoteExecutor = new ArrayList<>();

    public ConnectProcessor(ConnectContext context) {
        this.ctx = context;
    }

    public ConnectContext getConnectContext() {
        return ctx;
    }

    public boolean isHandleQueryInFe() {
        return executor.isHandleQueryInFe();
    }

    // change current database of this session.
    protected void handleInitDb(String fullDbName) {
        Optional<Pair<ErrorCode, String>> res = ConnectContextUtil.initCatalogAndDb(ctx, fullDbName);
        if (res.isPresent()) {
            ctx.getState().setError(res.get().first, res.get().second);
        }
    }

    // set killed flag
    protected void handleQuit() {
        ctx.setKilled();
        ctx.getState().setOk();
    }

    // do nothing
    protected void handlePing() {
        ctx.getState().setOk();
    }

    // Do nothing for now.
    protected void handleStatistics() {
        ctx.getState().setOk();
    }

    // Do nothing for now.
    protected void handleDebug() {
        ctx.getState().setOk();
    }

    protected void handleResetConnection() {
        try {
            ctx.resetConnection();
            ctx.getState().setOk();
        } catch (UserException e) {
            ctx.getState().setError(e.getMysqlErrorCode(), e.getMessage());
        }
    }

    protected void handleStmtResetById(int stmtId) {
        PreparedStatementContext prepared = ctx.getPreparedStementContext(String.valueOf(stmtId));
        if (prepared == null) {
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_STMT_HANDLER,
                    String.format("Unknown prepared statement handler (%s) given to mysqld_stmt_reset", stmtId));
            return;
        }
        prepared.clearLongData();
        prepared.setEmptyCursorOpen(false);
        ctx.getState().setOk();
    }

    protected void handleStmtClose(int stmtId) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("close stmt id: {}", stmtId);
        }
        ConnectContext.get().removePrepareStmt(String.valueOf(stmtId));
        // No response packet is sent back to the client, see
        // https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_close.html
        ctx.getState().setNoop();
    }

    protected static boolean isNull(byte[] bitmap, int position) {
        return (bitmap[position / 8] & (1 << (position & 7))) != 0;
    }

    protected void auditAfterExec(String origStmt, StatementBase parsedStmt,
            Data.PQueryStatistics statistics, boolean printFuzzyVariables) {
        auditAfterExec(origStmt, parsedStmt, statistics, printFuzzyVariables, null, null);
    }

    protected void auditAfterExec(String origStmt, StatementBase parsedStmt, Data.PQueryStatistics statistics,
            boolean printFuzzyVariables, String sqlHash, UnaryOperator<String> auditSqlRedactor) {
        if (Config.enable_bdbje_debug_mode) {
            return;
        }
        if (sqlHash == null && auditSqlRedactor == null) {
            AuditLogHelper.logAuditLog(ctx, origStmt, parsedStmt, statistics, printFuzzyVariables);
        } else {
            AuditLogHelper.logAuditLog(ctx, origStmt, parsedStmt, statistics, printFuzzyVariables,
                    auditSqlRedactor, sqlHash);
        }
    }

    /**
     * Pre-resolve the workload group name and set it on ConnectContext.
     * This ensures the workload group is available for audit logging even if the query
     * fails when analysing and before reaching Coordinator.exec (where it is normally
     * set). The resolution follows the same priority as WorkloadGroupMgr:
     * session variable -> user property -> default group.
     * Callers should invoke this at the start of any command dispatch path that may
     * emit an audit log (COM_QUERY / COM_STMT_EXECUTE / COM_FIELD_LIST / FlightSql
     * handleQuery). It is also re-invoked at the top of every iteration of
     * {@link #executeQuery}'s per-statement loop so multi-statement requests that
     * change {@code @@workload_group} mid-batch still audit later statements with
     * the effective value.
     */
    protected void resolveWorkloadGroupName() {
        ctx.setWorkloadGroupName("");
        if (!Config.enable_workload_group) {
            return;
        }
        String groupName = ctx.getSessionVariable().getWorkloadGroup();
        if (Strings.isNullOrEmpty(groupName)) {
            groupName = Env.getCurrentEnv().getAuth().getWorkloadGroup(ctx.getQualifiedUser());
        }
        if (Strings.isNullOrEmpty(groupName)) {
            groupName = WorkloadGroupMgr.DEFAULT_GROUP_NAME;
        }
        ctx.setWorkloadGroupName(groupName);
    }

    // only throw an exception when there is a problem interacting with the requesting client
    protected void handleQuery(String originStmt) throws ConnectionException {
        // Before executing the query, the queryId should be set to empty.
        // Otherwise, if SQL parsing fails, the audit log will record the queryId from the previous query.
        ctx.resetQueryId();
        if (Config.isCloudMode()) {
            if (!ctx.getCurrentUserIdentity().isRootUser()
                    && ((CloudSystemInfoService) Env.getCurrentSystemInfo()).getInstanceStatus()
                        == Cloud.InstanceInfoPB.Status.OVERDUE) {
                Exception exception = new Exception("warehouse is overdue!");
                try {
                    handleQueryException(exception, originStmt, null, null);
                } catch (ConnectionException ignore) {
                    // ignore, should not happen
                }
                return;
            }
        }
        try {
            executeQuery(originStmt);
        } catch (ConnectionException exception) {
            throw exception;
        } catch (UserException exception) {
            LOG.warn("execute query exception", exception);
        } catch (Exception ignored) {
            // saved use handleQueryException
        }
    }

    public void executeQuery(String originStmt) throws Exception {
        if (MetricRepo.isInit && !ctx.getState().isInternal()) {
            MetricRepo.COUNTER_REQUEST_ALL.increase(1L);
            if (Config.isCloudMode()) {
                try {
                    String clusterName = ctx.getCloudCluster(false);
                    String physicalClusterName = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                            .getPhysicalCluster(clusterName);
                    if (clusterName.equals(physicalClusterName)) {
                        // not vcg
                        MetricRepo.increaseClusterRequestAll(clusterName);
                    } else {
                        // vcg
                        MetricRepo.increaseClusterRequestAll(clusterName);
                        MetricRepo.increaseClusterRequestAll(physicalClusterName);
                    }
                } catch (ComputeGroupException e) {
                    LOG.warn("metrics get cluster exception", e);
                }
            }
        }

        String convertedStmt = SqlDialectHelper.convertSqlByDialect(originStmt, ctx.getSessionVariable());
        String sqlHash = DigestUtils.md5Hex(convertedStmt);
        ctx.setSqlHash(sqlHash);

        SessionVariable sessionVariable = ctx.getSessionVariable();
        // The sql cache keeps the result rows in MySQL wire format and replays them through a
        // MysqlChannel (StmtExecutor.sendCachedValues -> sendFields), which only exists on a MySQL
        // connection. An Arrow Flight SQL connection has no channel and needs Arrow batches built by
        // the BE, and the cached rows would be wrong for it anyway (object types such as HLL /
        // BITMAP / QUANTILE_STATE were serialized as NULL under return_object_data_as_binary=false).
        // So a non-MySQL connection must always re-execute the query instead of replaying the cache.
        // The cache is never populated by such a connection either, see StmtExecutor.handleQueryStmt.
        boolean wantToParseSqlFromSqlCache = connectType.equals(ConnectType.MYSQL)
                && CacheAnalyzer.canUseSqlCache(sessionVariable);
        List<StatementBase> stmts = null;
        long parseSqlStartTime = System.currentTimeMillis();
        List<StatementBase> cachedStmts = null;
        CacheKeyType cacheKeyType = null;
        if (wantToParseSqlFromSqlCache) {
            cachedStmts = parseFromSqlCache(originStmt);
            Optional<SqlCacheContext> sqlCacheContext = ConnectContext.get()
                    .getStatementContext().getSqlCacheContext();
            if (sqlCacheContext.isPresent()) {
                cacheKeyType = sqlCacheContext.get().getCacheKeyType();
            }
            if (cachedStmts != null) {
                stmts = cachedStmts;
            }
        }

        if (stmts == null) {
            stmts = parseWithFallback(originStmt, convertedStmt, sessionVariable);
            if (stmts == null || stmts.isEmpty()) {
                return;
            }
        }

        List<String> origSingleStmtList = null;
        // if stmts.size() > 1, split originStmt to multi singleStmts
        if (stmts.size() > 1) {
            try {
                origSingleStmtList = SqlUtils.splitMultiStmts(convertedStmt);
            } catch (Exception ignore) {
                LOG.warn("Try to parse multi origSingleStmt failed, originStmt: \"{}\"", convertedStmt);
            }
        }
        long parseSqlFinishTime = System.currentTimeMillis();

        boolean usingOrigSingleStmt = origSingleStmtList != null && origSingleStmtList.size() == stmts.size();
        for (int i = 0; i < stmts.size(); ++i) {
            String auditStmt = usingOrigSingleStmt ? origSingleStmtList.get(i) : convertedStmt;
            if (stmts.size() > 1 && usingOrigSingleStmt) {
                ctx.setSqlHash(DigestUtils.md5Hex(auditStmt));
            }
            try {
                ctx.getState().reset();
                if (i > 0) {
                    ctx.resetReturnRows();
                }
                // Re-resolve per statement: an earlier statement in the same multi-stmt
                // request (e.g. SET workload_group=...) may have changed the effective
                // workload group, and later statements that fail before Coordinator.exec
                // would otherwise be audited with the stale value picked up once per
                // packet in dispatch().
                resolveWorkloadGroupName();

                StatementBase parsedStmt = stmts.get(i);
                parsedStmt.setOrigStmt(new OriginStatement(auditStmt, usingOrigSingleStmt ? 0 : i));
                parsedStmt.setUserInfo(ctx.getCurrentUserIdentity());
                executor = new StmtExecutor(ctx, parsedStmt);
                executor.getProfile().getSummaryProfile().setParseSqlStartTime(parseSqlStartTime);
                executor.getProfile().getSummaryProfile().setParseSqlFinishTime(parseSqlFinishTime);
                executor.getProfile().getSummaryProfile().parsedByConnectionProcess = true;
                // Here we set the MoreStmtExists flag without considering CLIENT_MULTI_STATEMENTS.
                // So the master will always set SERVER_MORE_RESULTS_EXISTS when the statement is not the last one.
                // When the Follower/Observer received the return result of Master, the Follower/Observer
                // will check CLIENT_MULTI_STATEMENTS is set or not. It sends SERVER_MORE_RESULTS_EXISTS back to client
                // only when CLIENT_MULTI_STATEMENTS is set.
                // See the code below : if (getConnectContext().getMysqlChannel().clientMultiStatements())
                if (i != stmts.size() - 1 && connectType.equals(ConnectType.MYSQL)) {
                    executor.setMoreStmtExists(true);
                }
                if (MetricRepo.isInit) {
                    MetricRepo.HISTO_PLAN_PARSE_DURATION.update(
                            executor.getProfile().getSummaryProfile().getParseSqlTimeMs());
                }
                ctx.setExecutor(executor);

                if (cacheKeyType != null) {
                    SqlCacheContext sqlCacheContext =
                            executor.getContext().getStatementContext().getSqlCacheContext().get();
                    sqlCacheContext.setCacheKeyType(cacheKeyType);
                }

                try {
                    executor.execute();
                    if (connectType.equals(ConnectType.MYSQL)) {
                        if (i != stmts.size() - 1) {
                            ctx.getState().serverStatus |= MysqlServerStatusFlag.SERVER_MORE_RESULTS_EXISTS;
                            if (ctx.getState().getStateType() != MysqlStateType.ERR) {
                                // here, doris do different with mysql.
                                // when client not request CLIENT_MULTI_STATEMENTS, mysql treat all query as
                                // single statement. Doris treat it with multi statement, but only return
                                // the last statement result.
                                if (getConnectContext().getMysqlChannel().clientMultiStatements()) {
                                    finalizeCommand();
                                }
                            }
                        }
                    } else if (connectType.equals(ConnectType.ARROW_FLIGHT_SQL)) {
                        if (executor.hasForwardedToMaster()) {
                            carryForwardedOutcomeToFlightSession(executor);
                        }
                        if (!ctx.isReturnResultFromLocal()) {
                            returnResultFromRemoteExecutor.add(executor);
                        }
                        Preconditions.checkState(ctx.getFlightSqlChannel().resultNum() <= 1);
                        if (ctx.getFlightSqlChannel().resultNum() == 1 && i != stmts.size() - 1) {
                            String errMsg = "Only be one stmt that returns the result and it is at the end. "
                                    + "stmts.size(): " + stmts.size();
                            LOG.warn(errMsg);
                            ctx.getState().setError(ErrorCode.ERR_ARROW_FLIGHT_SQL_MUST_ONLY_RESULT_STMT, errMsg);
                            ctx.getState().setErrType(QueryState.ErrType.OTHER_ERR);
                            break;
                        }
                    }
                    auditAfterExec(auditStmt, executor.getParsedStmt(), executor.getQueryStatisticsForAuditLog(),
                            true);
                    // execute failed, skip remaining stmts
                    if (ctx.getState().getStateType() == MysqlStateType.ERR || (!Env.getCurrentEnv().isMaster()
                            && ctx.executor != null && ctx.executor.hasForwardedToMaster()
                            && ctx.executor.getProxyStatusCode() != 0)) {
                        break;
                    }
                } catch (Throwable throwable) {
                    handleQueryException(throwable, auditStmt, executor.getParsedStmt(),
                            executor.getQueryStatisticsForAuditLog());
                    // execute failed, skip remaining stmts
                    throw throwable;
                }
            } finally {
                StatementContext statementContext = ctx.getStatementContext();
                if (statementContext != null) {
                    statementContext.close();
                }
            }
        }
    }

    private List<StatementBase> parseFromSqlCache(String originStmt) {
        StatementContext statementContext = new StatementContext(ctx, new OriginStatement(originStmt, 0));
        ctx.setStatementContext(statementContext);

        // the mysql protocol has different between COM_QUERY and COM_STMT_EXECUTE,
        // the sql cache use the result of COM_QUERY, so we can not provide the
        // result of sql cache for COM_STMT_EXECUTE/COM_STMT_PREPARE
        switch (ctx.getCommand()) {
            case COM_STMT_EXECUTE:
            case COM_STMT_PREPARE:
                return null;
            default: { }
        }

        try {
            Optional<Pair<ExplainOptions, String>> explainPlan = NereidsParser.tryParseExplainPlan(originStmt);
            String cacheSqlKey = originStmt;
            if (explainPlan.isPresent()) {
                cacheSqlKey = explainPlan.get().second;
            }
            Env env = ctx.getEnv();
            Optional<LogicalSqlCache> sqlCachePlanOpt = env.getSqlCacheManager().tryParseSql(ctx, cacheSqlKey);
            if (MetricRepo.isInit) {
                if (sqlCachePlanOpt.isPresent()) {
                    MetricRepo.COUNTER_SQL_CACHE_HIT.increase(1L);
                }
                MetricRepo.COUNTER_SQL_SQL_CACHE_TOTAL_SEARCH_TIMES.increase(1L);
            }
            if (sqlCachePlanOpt.isPresent()) {
                LogicalSqlCache logicalSqlCache = sqlCachePlanOpt.get();
                LogicalPlan parsedPlan = logicalSqlCache;
                if (explainPlan.isPresent()) {
                    ExplainOptions explainOptions = explainPlan.get().first;
                    parsedPlan = new ExplainCommand(
                            explainOptions.getExplainLevel(),
                            parsedPlan,
                            explainOptions.showPlanProcess()
                    );
                }

                LogicalPlanAdapter logicalPlanAdapter = new LogicalPlanAdapter(parsedPlan, statementContext);
                logicalPlanAdapter.setColLabels(
                        Lists.newArrayList(logicalSqlCache.getColumnLabels())
                );
                logicalPlanAdapter.setFieldInfos(Lists.newArrayList(logicalSqlCache.getFieldInfos()));
                logicalPlanAdapter.setResultExprs(logicalSqlCache.getResultExprs());
                logicalPlanAdapter.setOrigStmt(statementContext.getOriginStatement());
                logicalPlanAdapter.setUserInfo(ctx.getCurrentUserIdentity());
                return ImmutableList.of(logicalPlanAdapter);
            }
        } catch (Throwable t) {
            LOG.warn("Parse from sql cache failed with unexpected exception: {}", Util.getRootCauseMessage(t), t);
        } finally {
            statementContext.releasePlannerResources();
        }
        return null;
    }

    /**
     * Parse converted SQL statement with fallback to original SQL
     */
    protected List<StatementBase> parseWithFallback(String originStmt, String convertedStmt,
            SessionVariable sessionVariable) throws ConnectionException {
        try {
            return new NereidsParser().parseSQL(convertedStmt, sessionVariable);
        } catch (Exception e) {
            if (VariableMgr.isAuditPolicyRejection(e)) {
                handleAuditPolicyParseRejection(e, convertedStmt, sessionVariable);
                return null;
            }
            List<StatementBase> stmts;
            try {
                stmts = tryRetryOriginalSql(originStmt, convertedStmt, sessionVariable);
            } catch (RuntimeException auditRejection) {
                handleAuditPolicyParseRejection(auditRejection, originStmt, sessionVariable);
                return null;
            }
            if (stmts != null) {
                return stmts;
            }
            if (e instanceof NotSupportedException || e instanceof SyntaxParseException) {
                handleQueryException(e, convertedStmt, null, null);
            } else {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Nereids parse sql failed. Reason: {}. Statement: \"{}\".",
                            e.getMessage(), convertedStmt, e);
                }
                handleQueryException(new AnalysisException(e.getMessage(), e), originStmt, null, null);
            }
            return null;
        }
    }

    private void handleAuditPolicyParseRejection(Throwable error, String sql, SessionVariable session)
            throws ConnectionException {
        // The parser may already have applied SET_VAR values. No executor will run to restore them.
        VariableMgr.restoreTemporaryAuditHintValues(session);
        executor = null;
        ctx.setExecutor(null);
        ctx.setEffectiveCloudCluster("");
        ctx.setStmtId(0);
        ctx.setSqlHash(DigestUtils.md5Hex(sql));
        handleQueryException(new AnalysisException(error.getMessage(), error), sql, null, null);
    }

    /**
     * Try to retry SQL parsing with original SQL when conversion fails
     */
    protected List<StatementBase> tryRetryOriginalSql(String originStmt, String convertedStmt,
            SessionVariable sessionVariable) {
        // Try to retry with original SQL if enabled and convertedStmt is different from originStmt
        if (sessionVariable.isRetryOriginSqlOnConvertFail()
                && !convertedStmt.equals(originStmt)) {
            try {
                List<StatementBase> stmts = new NereidsParser().parseSQL(originStmt, sessionVariable);
                // Update sqlHash to use original statement hash when retry succeeds
                String originalSqlHash = DigestUtils.md5Hex(originStmt);
                ctx.setSqlHash(originalSqlHash);
                return stmts;
            } catch (Exception e) {
                if (VariableMgr.isAuditPolicyRejection(e)) {
                    throw new org.apache.doris.nereids.exceptions.AnalysisException(e.getMessage(), e);
                }
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Retry with original SQL failed. "
                                    + "Reason: {}. Original Statement: \"{}\". Converted Statement: \"{}\".",
                            e.getMessage(), originStmt, convertedStmt, e);
                }
                // Retry failed, return null
                return null;
            }
        }
        return null;
    }

    // Use a handler for exception to avoid big try catch block which is a little hard to understand
    protected void handleQueryException(Throwable throwable, String origStmt,
            StatementBase parsedStmt, Data.PQueryStatistics statistics) throws ConnectionException {
        if (ctx.getMinidump() != null) {
            MinidumpUtils.saveMinidumpString(ctx.getMinidump(), DebugUtil.printId(ctx.queryId()));
        }
        if (throwable instanceof SyntaxParseException) {
            // Syntax parse exception.
            Throwable e = new AnalysisException(throwable.getMessage(), throwable);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, e.getMessage());
            ctx.getState().setErrType(QueryState.ErrType.SYNTAX_PARSE_ERR);
        } else if (throwable instanceof ConnectionException) {
            // Throw this exception to close the connection outside.
            throw (ConnectionException) throwable;
        } else if (throwable instanceof IOException) {
            // Client failed.
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "Doris process failed: " + throwable.getMessage());
        } else if (throwable instanceof UserException) {
            ctx.getState().setError(((UserException) throwable).getMysqlErrorCode(), throwable.getMessage());
            // set it as ANALYSIS_ERR so that it won't be treated as a query failure.
            ctx.getState().setErrType(QueryState.ErrType.ANALYSIS_ERR);
        } else if (throwable instanceof NotSupportedException) {
            ctx.getState().setError(ErrorCode.ERR_NOT_SUPPORTED_YET, throwable.getMessage());
            // set it as ANALYSIS_ERR so that it won't be treated as a query failure.
            ctx.getState().setErrType(QueryState.ErrType.ANALYSIS_ERR);
        } else {
            // Catch all throwable.
            // If reach here, maybe palo bug.
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR,
                    throwable.getClass().getSimpleName() + ", msg: " + throwable.getMessage());
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("Process one query failed because: {}", throwable.getMessage());
        }
        if (parsedStmt == null && VariableMgr.isAuditPolicyRejection(throwable)) {
            auditAfterExec(origStmt, null, statistics, true, null, NeedAuditEncryption::maskSqlForAudit);
        } else {
            auditAfterExec(origStmt, parsedStmt, statistics, true);
        }
    }

    // Get the column definitions of a table
    @SuppressWarnings("rawtypes")
    protected void handleFieldList(String tableName) throws ConnectionException {
        // Already get command code.
        if (Strings.isNullOrEmpty(tableName)) {
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_TABLE, "Empty tableName");
            return;
        }
        DatabaseIf db = ctx.getCurrentCatalog().getDbNullable(ctx.getDatabase());
        if (db == null) {
            ctx.getState().setError(ErrorCode.ERR_BAD_DB_ERROR, "Unknown database(" + ctx.getDatabase() + ")");
            return;
        }
        TableIf table = db.getTableNullable(tableName);
        if (table == null) {
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_TABLE, "Unknown table(" + tableName + ")");
            return;
        }

        table.readLock();
        try {
            if (connectType.equals(ConnectType.MYSQL)) {
                MysqlChannel channel = ctx.getMysqlChannel();
                MysqlSerializer serializer = channel.getSerializer();

                // Send fields
                // NOTE: Field list doesn't send number of fields
                List<Column> baseSchema = table.getBaseSchema();
                for (Column column : baseSchema) {
                    serializer.reset();
                    serializer.writeField(db.getFullName(), table.getName(), column, true);
                    channel.sendOnePacket(serializer.toByteBuffer());
                }
            } else if (connectType.equals(ConnectType.ARROW_FLIGHT_SQL)) {
                // TODO
            }
        } catch (Throwable throwable) {
            handleQueryException(throwable, "", null, null);
        } finally {
            table.readUnlock();
        }
        ctx.getState().setEof();
    }

    // only Mysql protocol
    protected ByteBuffer getResultPacket() {
        Preconditions.checkState(connectType.equals(ConnectType.MYSQL));
        MysqlPacket packet;
        // When CLIENT_DEPRECATE_EOF is set and the state is EOF (end of result set),
        // we need to send a "ResultSet OK" packet (0xFE header with payload > 5 bytes)
        // instead of the traditional EOF packet. This is required by the MySQL protocol
        // and expected by MySQL Connector/J 9.5.0+.
        if (ctx.getState().getStateType() == QueryState.MysqlStateType.EOF
                && ctx.getMysqlChannel().clientDeprecatedEOF()) {
            if (ctx.isEmptyCursorSupported() && ctx.isCursorFetchRequested() && !ctx.hasMysqlResultRows()) {
                ctx.getState().serverStatus |= MysqlServerStatusFlag.SERVER_STATUS_CURSOR_EXISTS;
            }
            packet = new MysqlResultSetEndPacket(ctx.getState());
        } else {
            packet = ctx.getState().toResponsePacket();
        }
        if (packet == null) {
            // possible two cases:
            // 1. handler has send request
            // 2. this command need not to send response
            return null;
        }

        MysqlSerializer serializer = ctx.getMysqlChannel().getSerializer();
        serializer.reset();
        packet.writeTo(serializer);
        return serializer.toByteBuffer();
    }

    // When any request is completed, it will generally need to send a response packet to the client
    // This method is used to send a response packet to the client
    // only Mysql protocol
    public void finalizeCommand() throws IOException {
        LOG.debug("Finalize command for query {}", DebugUtil.printId(ctx.queryId));
        Preconditions.checkState(connectType.equals(ConnectType.MYSQL));
        ByteBuffer packet;
        if (executor != null && executor.hasForwardedToMaster()
                && ctx.getState().getStateType() != QueryState.MysqlStateType.ERR) {
            ShowResultSet resultSet = executor.getShowResultSet();
            if (resultSet == null) {
                executor.sendProxyQueryResult();
                packet = executor.getOutputPacket();
            } else {
                executor.sendResultSet(resultSet);
                packet = getResultPacket();
            }
        } else {
            packet = getResultPacket();
        }

        if (packet == null) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("packet == null");
            }
            return;
        }

        PreparedStatementContext prepared = ctx.getExecutingPreparedStatement();
        if (prepared != null) {
            // The master encoded a forwarded EXECUTE's final packet. Retain its empty cursor
            // on the client-facing FE so the following FETCH can complete without another RPC.
            boolean cursorOpen = Byte.toUnsignedInt(packet.get(packet.position())) == 0xFE
                    && (packet.get(packet.position() + 3) & MysqlServerStatusFlag.SERVER_STATUS_CURSOR_EXISTS) != 0;
            prepared.setEmptyCursorOpen(cursorOpen);
        }
        LOG.debug("Send to mysql channel for query {}", DebugUtil.printId(ctx.queryId));
        MysqlChannel channel = ctx.getMysqlChannel();
        channel.sendAndFlush(packet);
        // note(wb) we should write profile after return result to mysql client
        // because write profile maybe take too much time
        // explain query stmt do not have profile
        if (executor != null && executor.getParsedStmt() != null && !executor.getParsedStmt().isExplain()
                && (executor.getParsedStmt() instanceof LogicalPlanAdapter)) {
            executor.updateProfile(true);
            StatsErrorEstimator statsErrorEstimator = ConnectContext.get().getStatsErrorEstimator();
            if (statsErrorEstimator != null) {
                statsErrorEstimator.updateProfile(ConnectContext.get().queryId());
            }
        }
        LOG.debug("End finalizing command for query {}", DebugUtil.printId(ctx.queryId));
    }

    // Arrow Flight SQL counterpart of the forwarded-statement branch of finalizeCommand(). That
    // method is the only place a forwarded statement's status and result set are replayed to the
    // client, and it is MySQL-only: it opens with
    // Preconditions.checkState(connectType.equals(ConnectType.MYSQL)). Without this method a
    // forwarded statement leaves ctx.getState() at the OK that executeQuery() set with reset() and
    // leaves the FlightSqlChannel empty, so DorisFlightSqlProducer answers with addOKResult()'s
    // synthesized StatusResult=0 -- reporting success for a statement that failed on the master,
    // and an empty status row instead of the rows a forwarded SHOW produced.
    @VisibleForTesting
    void carryForwardedOutcomeToFlightSession(StmtExecutor executor) throws IOException {
        if (executor.getProxyStatusCode() != 0) {
            // The master rejected the statement, e.g. CREATE TABLE on a table that already exists.
            // TMasterOpResult carries the master's error code as a plain int and ErrorCode has no
            // reverse lookup, so the master's code travels in the message instead.
            String errMsg = "forwarded statement failed on master FE, error code: "
                    + executor.getProxyStatusCode() + ", error message: " + executor.getProxyErrMsg();
            LOG.warn(errMsg);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, errMsg);
            return;
        }
        // Set exactly when the forwarded statement produced rows: proxyExecute() fills
        // TMasterOpResult.resultSet from getProxyShowResultSet(). A forwarded DDL produces none,
        // and the synthesized StatusResult=0 is the right answer for it.
        ShowResultSet resultSet = executor.getShowResultSet();
        if (resultSet != null) {
            executor.sendResultSet(resultSet);
        }
    }

    static void restoreForwardedIdentity(ConnectContext ctx, TMasterOpRequest request) {
        if (request.isSetCurrentUserIdent()) {
            UserIdentity currentUserIdentity = UserIdentity.fromThrift(request.getCurrentUserIdent());
            ctx.setCurrentUserIdentity(currentUserIdentity);
        } else {
            ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(request.user, "%"));
        }
        // A legacy sender supplies no mapped roles. Never retain the previous request's roles.
        ctx.setAuthenticatedRoles(request.isSetCurrentUserIdent()
                && request.getCurrentUserIdent().isSetAuthenticatedRoles()
                ? request.getCurrentUserIdent().getAuthenticatedRoles() : Collections.emptySet());
    }

    public TMasterOpResult proxyExecute(TMasterOpRequest request) throws TException {
        ctx.setDatabase(request.db);
        ctx.setEnv(Env.getCurrentEnv());
        ctx.getState().reset();
        if (request.isSetUserIp()) {
            ctx.setRemoteIP(request.getUserIp());
        }
        if (request.isSetStmtId()) {
            ctx.setForwardedStmtId(request.getStmtId());
        }
        restoreForwardedIdentity(ctx, request);
        if (request.isFoldConstantByBe()) {
            ctx.getSessionVariable().setEnableFoldConstantByBe(request.foldConstantByBe);
        }

        ctx.setPreparedAuditByReceiver(request.isSetSessionVariables() && Boolean.parseBoolean(
                request.getSessionVariables().get(QueryAuditPolicy.PREPARED_AUDIT_BY_RECEIVER)));
        if (request.isSetSessionVariables()) {
            ctx.getSessionVariable().setForwardedSessionVariables(request.getSessionVariables());
        }

        if (request.isSetUserVariables()) {
            ctx.setUserVars(userVariableFromThrift(request.getUserVariables()));
        }

        if (request.isSetConnectAttributes()) {
            ctx.setConnectAttributes(request.getConnectAttributes());
        }
        restoreForwardedSessionContext(ctx, request);

        // set compute group
        ctx.setComputeGroup(Env.getCurrentEnv().getAuth().getComputeGroup(ctx.getQualifiedUser()));

        ctx.setThreadLocalInfo();
        StmtExecutor executor = null;
        try {
            restoreForwardedMysqlContext(ctx, request);
            // 0 for compatibility.
            int idx = request.isSetStmtIdx() ? request.getStmtIdx() : 0;
            executor = new StmtExecutor(ctx, new OriginStatement(request.getSql(), idx), true);
            // Set default catalog only if the catalog exists.
            if (request.isSetDefaultCatalog()) {
                CatalogIf catalog = ctx.getEnv().getCatalogMgr().getCatalog(request.getDefaultCatalog());
                if (catalog != null) {
                    ctx.getEnv().changeCatalog(ctx, request.getDefaultCatalog());
                    // Set default db only when the default catalog is set and the dbname exists in default catalog.
                    if (request.isSetDefaultDatabase()) {
                        DatabaseIf db = ctx.getCurrentCatalog().getDbNullable(request.getDefaultDatabase());
                        if (db != null) {
                            ctx.getEnv().changeDb(ctx, request.getDefaultDatabase());
                        }
                    }
                }
            }

            // set transaction entry for transaction load
            if (request.isSetTxnLoadInfo()) {
                TransactionEntry transactionEntry = new TransactionEntry();
                transactionEntry.setTxnInfoInMaster(request.getTxnLoadInfo());
                ctx.setTxnEntry(transactionEntry);
            }

            TUniqueId queryId; // This query id will be set in ctx
            if (request.isSetQueryId()) {
                queryId = request.getQueryId();
            } else {
                UUID uuid = UUID.randomUUID();
                queryId = new TUniqueId(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits());
            }
            if (request.isSetPrepareExecuteBuffer()) {
                ctx.setCommand(MysqlCommand.COM_STMT_PREPARE);
                executor.execute();
                ctx.setCommand(MysqlCommand.COM_STMT_EXECUTE);
                String preparedStmtId = executor.getPrepareStmtName();
                PreparedStatementContext preparedStatementContext = ctx.getPreparedStementContext(preparedStmtId);
                if (preparedStatementContext == null) {
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("Something error, just support nereids preparedStmtId:{}", preparedStmtId);
                    }
                    throw new RuntimeException("Prepare failed when proxy execute");
                }
                handleExecute(preparedStatementContext.command, Long.parseLong(preparedStmtId),
                        preparedStatementContext,
                        ByteBuffer.wrap(request.getPrepareExecuteBuffer()).order(ByteOrder.LITTLE_ENDIAN), queryId);
            } else {
                executor.queryRetry(queryId);
            }
        } catch (IOException e) {
            // Client failed.
            LOG.warn("Process one query failed because IOException: ", e);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "Doris process failed: " + e.getMessage());
        } catch (Throwable e) {
            // Catch all throwable.
            // If reach here, maybe Doris bug.
            LOG.warn("Process one query failed because unknown reason: ", e);
            ctx.getState().setError(ErrorCode.ERR_UNKNOWN_ERROR, "Unexpected exception: " + e.getMessage());
        }
        // no matter the master execute success or fail, the master must transfer the result to follower
        // and tell the follower the current journalID.
        TMasterOpResult result = new TMasterOpResult();
        if (ctx.queryId() != null
                // If none master FE not set query id or query id was reset in StmtExecutor
                // when a query exec more than once, return it to none master FE.
                && (!request.isSetQueryId() || !request.getQueryId().equals(ctx.queryId()))
        ) {
            result.setQueryId(ctx.queryId());
        }
        result.setMaxJournalId(Env.getCurrentEnv().getMaxJournalId());
        if (request.moreResultExists) {
            ctx.getState().serverStatus |= MysqlServerStatusFlag.SERVER_MORE_RESULTS_EXISTS;
        }
        result.setPacket(getResultPacket());
        result.setClientDeprecatedEofApplied(ctx.getMysqlChannel().clientDeprecatedEOF());
        setProxyResultState(result);
        if (request.isSetTxnLoadInfo()) {
            TransactionEntry transactionEntry = ConnectContext.get().getTxnEntry();
            // null if this is a commit or rollback command
            if (transactionEntry != null) {
                result.setTxnLoadInfo(transactionEntry.getTxnInfoInMaster());
            }
        }
        if (executor != null) {
            StmtExecutor auditExecutor = request.isSetPrepareExecuteBuffer() ? ctx.getExecutor() : executor;
            List<Long> auditStatisticsBackendIds = Lists.newArrayList(
                    AuditLogHelper.getAuditStatisticsBackendIds(auditExecutor));
            if (!auditStatisticsBackendIds.isEmpty()) {
                result.setAuditStatisticsBackendIds(auditStatisticsBackendIds);
            }
            if (executor.getProxyShowResultSet() != null) {
                result.setResultSet(executor.getProxyShowResultSet().tothrift());
            } else if (!executor.getProxyQueryResultBufList().isEmpty()) {
                result.setQueryResultBufList(executor.getProxyQueryResultBufList());
            }
        }
        return result;
    }

    void setProxyResultState(TMasterOpResult result) {
        result.setStatus(ctx.getState().toString());
        MysqlStateType state = ctx.getState().getStateType();
        if (state == MysqlStateType.OK) {
            result.setStatusCode(0);
            result.setAffectedRows(ctx.getState().getAffectedRows());
        } else if (state == MysqlStateType.EOF && ctx.getCommand() == MysqlCommand.COM_STMT_EXECUTE
                && ctx.isPreparedAuditByReceiver()) {
            // The receiving FE writes the audit record before sending the buffered rows to the client.
            result.setStatusCode(0);
            result.setAffectedRows(ctx.getReturnRows());
        } else {
            ErrorCode errorCode = ctx.getState().getErrorCode();
            if (errorCode != null) {
                result.setStatusCode(errorCode.getCode());
            } else {
                result.setStatusCode(ErrorCode.ERR_UNKNOWN_ERROR.getCode());
            }
            result.setErrMessage(ctx.getState().getErrorMessage());
        }
    }

    static void restoreForwardedMysqlContext(ConnectContext context, TMasterOpRequest request) {
        int flags = request.isSetMysqlCapability() ? request.getMysqlCapability()
                : MysqlCapability.DEFAULT_CAPABILITY.getFlags()
                        & ~MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
        if (request.isSetClientDeprecatedEOF() && request.isClientDeprecatedEOF()) {
            flags |= MysqlCapability.Flag.CLIENT_DEPRECATE_EOF.getFlagBit();
        }
        MysqlCapability capability = new MysqlCapability(flags);
        context.setCapability(capability);
        context.getMysqlChannel().getSerializer().setCapability(capability);
        if (capability.isDeprecatedEOF()) {
            context.getMysqlChannel().setClientDeprecatedEOF();
        }
        // Old followers do not carry the cursor flag. Keep their existing behavior; they must
        // be upgraded to preserve cursor intent. Do not reject their ordinary prepared statements.
        context.setCursorFetchRequested(request.isSetCursorFetchRequested() && request.isCursorFetchRequested());
        context.setEmptyCursorSupported(request.isSetEmptyCursorSupported() && request.isEmptyCursorSupported());
    }

    static void restoreForwardedSessionContext(ConnectContext context, TMasterOpRequest request) {
        if (!request.isSetDelegatedCredentialToken()) {
            return;
        }
        Preconditions.checkState(request.isSetDelegatedCredentialType(),
                "delegated credential type is required");
        Preconditions.checkState(request.isSetDelegatedCredentialSessionId(),
                "delegated credential session id is required");
        OptionalLong expiresAtMillis = request.isSetDelegatedCredentialExpiresAtMillis()
                ? OptionalLong.of(request.getDelegatedCredentialExpiresAtMillis())
                : OptionalLong.empty();
        String sessionId = request.getDelegatedCredentialSessionId();
        context.setSessionContext(SessionContext.of(sessionId, new DelegatedCredential(
                DelegatedCredential.Type.valueOf(request.getDelegatedCredentialType()),
                request.getDelegatedCredentialToken(),
                expiresAtMillis)));
    }

    // only Mysql protocol
    public void processOnce() throws IOException, NotImplementedException {
        throw new NotImplementedException("Not Impl processOnce");
    }

    private Map<String, LiteralExpr> userVariableFromThrift(Map<String, TExprNode> thriftMap) throws TException {
        try {
            Map<String, LiteralExpr> userVariables = Maps.newHashMap();
            for (Map.Entry<String, TExprNode> entry : thriftMap.entrySet()) {
                TExprNode tExprNode = entry.getValue();
                LiteralExpr literalExpr = LiteralExpr.getLiteralExprFromThrift(tExprNode);
                userVariables.put(entry.getKey(), literalExpr);
            }
            return userVariables;
        } catch (AnalysisException e) {
            throw new TException(e.getMessage());
        }
    }


    protected void handleExecute(PrepareCommand prepareCommand, long stmtId, PreparedStatementContext prepCtx,
            ByteBuffer packetBuf, TUniqueId queryId) {
        throw new NotSupportedException("Just MysqlConnectProcessor support execute");
    }
}
