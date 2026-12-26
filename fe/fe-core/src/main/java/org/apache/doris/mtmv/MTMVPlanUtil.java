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

import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.DistributionInfo.DistributionInfoType;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.qe.ComputeGroupException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.FeNameFormat;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.job.exception.JobException;
import org.apache.doris.job.task.AbstractTask;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.ivm.IvmRewriteContext;
import org.apache.doris.mtmv.ivm.IvmRewriteResult;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.exploration.mv.MaterializedViewUtils;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.Command;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.CreateMTMVInfo;
import org.apache.doris.nereids.trees.plans.commands.info.CreateTableInfo;
import org.apache.doris.nereids.trees.plans.commands.info.DistributionDescriptor;
import org.apache.doris.nereids.trees.plans.commands.info.MTMVPartitionDefinition;
import org.apache.doris.nereids.trees.plans.commands.info.SimpleColumnDefinition;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.types.coercion.CharacterType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.AuditLogHelper;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState.MysqlStateType;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.VarAttrDef;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.resource.computegroup.ComputeGroupBindingUtil;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

public class MTMVPlanUtil {
    private static final Logger LOG = LogManager.getLogger(MTMVPlanUtil.class);
    // The rules should be disabled when generate MTMV cache
    // Because these rules may change the plan structure and cause the plan can not match the mv
    // this is mainly for final CBO phase rewrite, pre RBO phase does not need to consider, because
    // maintain tmp plan alone for rewrite when pre RBO rewrite
    public static final List<RuleType> DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE = ImmutableList.of(
            RuleType.COMPRESSED_MATERIALIZE_AGG,
            RuleType.COMPRESSED_MATERIALIZE_SORT,
            RuleType.ELIMINATE_CONST_JOIN_CONDITION,
            RuleType.CONSTANT_PROPAGATION,
            RuleType.ADD_DEFAULT_LIMIT,
            RuleType.ELIMINATE_JOIN_BY_FK,
            RuleType.ELIMINATE_JOIN_BY_UK,
            RuleType.ELIMINATE_GROUP_BY_KEY_BY_UNIFORM,
            RuleType.ELIMINATE_GROUP_BY_KEY,
            RuleType.ELIMINATE_GROUP_BY,
            // Preserve the join structure used by FK-based MV matching.
            RuleType.REORDER_JOIN_BEFORE_EAGER_AGG,
            RuleType.SALT_JOIN
    );
    // The rules should be disabled when run MTMV task
    public static final List<RuleType> DISABLE_RULES_WHEN_RUN_MTMV_TASK = DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE;

    public static ConnectContext createMTMVContext(MTMV mtmv, List<RuleType> disableRules) {
        return createMTMVContext(mtmv, disableRules, mtmv.getOwner());
    }

    public static ConnectContext createMTMVContext(MTMV mtmv, List<RuleType> disableRules,
            UserIdentity userIdentity) {
        ConnectContext ctx = createBasicMvContext(null, disableRules, mtmv.getSessionVariables(), userIdentity);
        Optional<String> workloadGroup = mtmv.getWorkloadGroup();
        if (workloadGroup.isPresent()) {
            ctx.getSessionVariable().setWorkloadGroup(workloadGroup.get());
        }
        // Set db&catalog to be used when creating materialized views to avoid SQL statements not writing the full path
        // After https://github.com/apache/doris/pull/36543,
        // After 1, this logic is no longer needed. This is to be compatible with older versions
        setCatalogAndDb(ctx, mtmv);
        return ctx;
    }

    /**
     * Checks that the MV owner exists before creating, refreshing, or dry-running an MV.
     * Supports both local accounts and LDAP-authenticated accounts.
     */
    public static void checkOwnerExists(UserIdentity owner) throws UserException {
        UserIdentity effectiveOwner = owner != null ? owner : UserIdentity.ADMIN;
        Auth auth = Env.getCurrentEnv().getAuth();
        boolean exists = auth.doesUserExist(effectiveOwner)
                || (auth.isLdapAuthEnabled()
                && auth.getLdapManager().doesUserExist(effectiveOwner.getQualifiedUser()));
        if (!exists) {
            throw new UserException("Owner user '" + effectiveOwner.getQualifiedUser() + "' does not exist");
        }
    }

    /**
     * Create an internal MTMV context for refresh execution, dry run, or EXPLAIN REFRESH.
     * Session variable overrides are applied in precedence order:
     * {@code explicit REFRESH SET_VAR hint > MV property refresh_hints > MV query SQL SET_VAR hint
     * > MV defaults}. Materialized view rewrite remains forcibly disabled to prevent self-rewrite
     * during refresh and keep REFRESH, DRY RUN, and EXPLAIN REFRESH behavior consistent.
     */
    public static ConnectContext createMTMVRefreshContext(MTMV mtmv, List<RuleType> disableRules,
            @Nullable Map<String, String> refreshSessionVariables) {
        return createMTMVRefreshContext(mtmv, disableRules, refreshSessionVariables, mtmv.getOwner());
    }

    public static ConnectContext createMTMVRefreshContext(MTMV mtmv, List<RuleType> disableRules,
            @Nullable Map<String, String> refreshSessionVariables, UserIdentity userIdentity) {
        ConnectContext previousContext = ConnectContext.get();
        ConnectContext ctx = createMTMVContext(mtmv, disableRules, userIdentity);
        try {
            MTMVRefreshHints mvRefreshHints = mtmv.getRefreshHints();
            Map<String, String> effectiveSessionVariables = mergeRefreshSessionVariables(
                    mvRefreshHints != null ? mvRefreshHints.getSessionVariables() : null,
                    refreshSessionVariables);
            applyRefreshSessionVariables(ctx, null, effectiveSessionVariables);
            ctx.getSessionVariable().setEnableMaterializedViewRewrite(false);
            ctx.getSessionVariable().setEnableDmlMaterializedViewRewrite(false);
            ctx.addOverriddenSessionVars(ImmutableSet.of(
                    SessionVariable.ENABLE_MATERIALIZED_VIEW_REWRITE,
                    SessionVariable.ENABLE_DML_MATERIALIZED_VIEW_REWRITE));
            return ctx;
        } catch (RuntimeException | Error e) {
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
            throw e;
        }
    }

    /**
     * Merge MV-level {@code refresh_hints} and explicit {@code REFRESH} session variables by
     * canonical name so an explicit override shadows the stored value before setters run, while
     * preserving relative order for distinct or coupled settings.
     */
    @Nullable
    private static Map<String, String> mergeRefreshSessionVariables(
            @Nullable Map<String, String> mvRefreshHints,
            @Nullable Map<String, String> explicitRefreshSessionVariables) {
        if (mvRefreshHints == null || mvRefreshHints.isEmpty()) {
            return explicitRefreshSessionVariables;
        }
        if (explicitRefreshSessionVariables == null || explicitRefreshSessionVariables.isEmpty()) {
            return mvRefreshHints;
        }
        Map<String, String> merged = Maps.newLinkedHashMap();
        Map<String, String> keyByCanonical = Maps.newHashMap();
        for (Map.Entry<String, String> entry : mvRefreshHints.entrySet()) {
            String canonical = VariableMgr.getCanonicalVarName(entry.getKey()).toLowerCase(Locale.ROOT);
            String prevKey = keyByCanonical.put(canonical, entry.getKey());
            if (prevKey != null) {
                merged.remove(prevKey);
            }
            merged.put(entry.getKey(), entry.getValue());
        }
        for (Map.Entry<String, String> entry : explicitRefreshSessionVariables.entrySet()) {
            String canonical = VariableMgr.getCanonicalVarName(entry.getKey()).toLowerCase(Locale.ROOT);
            String prevKey = keyByCanonical.put(canonical, entry.getKey());
            if (prevKey != null) {
                merged.remove(prevKey);
            }
            merged.put(entry.getKey(), entry.getValue());
        }
        return merged;
    }

    /**
     * Validate SET_VAR hint parameters from REFRESH MATERIALIZED VIEW against a throwaway
     * ConnectContext carrying the caller's identity, so invalid variables and privilege-gated
     * overrides fail fast without mutating the caller's session or query state.
     */
    public static void validateRefreshSessionVariables(ConnectContext callerCtx,
            @Nullable Map<String, String> refreshSessionVariables) {
        if (refreshSessionVariables == null || refreshSessionVariables.isEmpty()) {
            return;
        }
        ConnectContext validationCtx = new ConnectContext();
        validationCtx.setEnv(callerCtx.getEnv());
        validationCtx.setCurrentUserIdentity(callerCtx.getCurrentUserIdentity());
        validationCtx.setSessionVariable(VariableMgr.newSessionVariable());
        applyRefreshSessionVariables(validationCtx, null, refreshSessionVariables);
        validateRefreshPrivilegedSessionVariables(callerCtx, validationCtx);
    }

    private static void validateRefreshPrivilegedSessionVariables(ConnectContext callerCtx,
            ConnectContext validationCtx) {
        SessionVariable sv = validationCtx.getSessionVariable();
        if (validationCtx.isSessionVarOverridden(SessionVariable.CLOUD_CLUSTER) && Config.isCloudMode()) {
            String targetCluster = sv.getCloudCluster();
            if (Strings.isNullOrEmpty(targetCluster)) {
                throw new AnalysisException(
                        "Session variable 'cloud_cluster' cannot be empty in REFRESH MATERIALIZED VIEW");
            }
            try {
                ComputeGroupBindingUtil.validateDeclaredComputeGroup(callerCtx, targetCluster);
            } catch (UserException e) {
                throw new AnalysisException(e.getMessage(), e);
            }
        }
        if (validationCtx.isSessionVarOverridden(SessionVariable.WORKLOAD_VARIABLE)) {
            String targetWorkloadGroup = sv.getWorkloadGroup();
            if (Strings.isNullOrEmpty(targetWorkloadGroup)) {
                throw new AnalysisException(
                        "Session variable 'workload_group' cannot be empty in REFRESH MATERIALIZED VIEW");
            }
            if (!Env.getCurrentEnv().getAccessManager()
                    .checkWorkloadGroupPriv(callerCtx, targetWorkloadGroup, PrivPredicate.USAGE)) {
                throw new AnalysisException(String.format(
                        "Access denied; you need (at least one of) the %s privilege(s) to use workload group '%s'.",
                        "USAGE/ADMIN", targetWorkloadGroup));
            }
        }
        if (validationCtx.isSessionVarOverridden(SessionVariable.DEFAULT_AI_RESOURCE)) {
            String targetAiResource = sv.defaultAIResource;
            if (!Strings.isNullOrEmpty(targetAiResource)
                    && !Env.getCurrentEnv().getAccessManager()
                            .checkResourcePriv(callerCtx, targetAiResource, PrivPredicate.USAGE)) {
                throw new AnalysisException(ErrorCode.ERR_RESOURCE_ACCESS_DENIED_ERROR.formatErrorMsg(
                        PrivPredicate.USAGE.getPrivs().toString(), targetAiResource));
            }
        }
    }

    /**
     * Apply REFRESH SET_VAR hints to an internal refresh ConnectContext and mark their
     * canonical names as overridden so MV definition SQL SET_VAR hints cannot clobber them.
     */
    public static void applyRefreshSessionVariables(ConnectContext ctx, @Nullable StatementContext statementContext,
            @Nullable Map<String, String> refreshSessionVariables) {
        if (refreshSessionVariables == null || refreshSessionVariables.isEmpty()) {
            return;
        }
        // Reject static-backed and result-affecting session variables before applying any entry
        // so hints cannot mutate FE-wide static state or diverge from the MV's maintained baseline
        // semantics (e.g. timezone/sql_mode/skip_delete_* changes breaking IVM retractions or
        // transparent rewrite equivalence).
        for (String key : refreshSessionVariables.keySet()) {
            VariableMgr.VarContext varCtx = VariableMgr.getVarContext(key);
            if (varCtx != null) {
                if (Modifier.isStatic(varCtx.getField().getModifiers())) {
                    throw new AnalysisException(
                            "Static session variable '" + key + "' is not supported in REFRESH MATERIALIZED VIEW");
                }
                VarAttrDef.VarAttr varAttr = varCtx.getField().getAnnotation(VarAttrDef.VarAttr.class);
                if (varAttr != null && (varAttr.affectQueryResultInPlan() || varAttr.affectQueryResultInExecution())) {
                    throw new AnalysisException("Result-affecting session variable '" + key
                            + "' is not supported in REFRESH MATERIALIZED VIEW");
                }
            }
        }
        ConnectContext previousContext = ConnectContext.get();
        boolean switched = previousContext != ctx;
        if (switched) {
            ctx.setThreadLocalInfo();
        }
        try {
            Set<String> overriddenCanonicalNames = Sets.newHashSetWithExpectedSize(refreshSessionVariables.size());
            SessionVariable sessionVariable = ctx.getSessionVariable();
            for (Map.Entry<String, String> entry : refreshSessionVariables.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                try {
                    VariableMgr.setVar(sessionVariable, new SetVar(key, new StringLiteral(value)));
                    if (statementContext != null) {
                        statementContext.invalidCache(key);
                    }
                    overriddenCanonicalNames.add(VariableMgr.getCanonicalVarName(key));
                } catch (Throwable t) {
                    throw new AnalysisException("Can not set session variable '"
                            + key + "' = '" + value + "'", t);
                }
            }
            ctx.addOverriddenSessionVars(overriddenCanonicalNames);
        } finally {
            if (switched) {
                if (previousContext == null) {
                    ConnectContext.remove();
                } else {
                    previousContext.setThreadLocalInfo();
                }
            }
        }
    }

    /**
     * Bind the compute group on a refresh ConnectContext with precedence
     * {@code REFRESH SET_VAR hint > MV declared compute_group > fallback (task/session)} and return
     * the explicit compute group that must be re-checked before execution (the hint group when
     * overridden, otherwise the MV's declared group).
     */
    public static Optional<String> bindRefreshComputeGroup(ConnectContext ctx,
            Optional<String> declaredComputeGroup, @Nullable String fallbackComputeGroup) {
        if (ctx.isSessionVarOverridden(SessionVariable.CLOUD_CLUSTER)) {
            return Optional.ofNullable(Strings.emptyToNull(ctx.getSessionVariable().getCloudCluster()));
        }
        String computeGroup = declaredComputeGroup.orElse(fallbackComputeGroup);
        if (!Strings.isNullOrEmpty(computeGroup)) {
            // A no-op outside cloud mode.
            ctx.setCloudCluster(computeGroup);
        }
        return declaredComputeGroup;
    }

    /**
     * The compute group of the current session, which a manual refresh of an MV that declares none
     * borrows. Null outside cloud mode, without a session, or when the session resolves none.
     */
    @Nullable
    public static String getSessionComputeGroup() {
        if (!Config.isCloudMode()) {
            return null;
        }
        ConnectContext ctx = ConnectContext.get();
        if (ctx == null) {
            return null;
        }
        try {
            return ctx.getCloudCluster(false);
        } catch (ComputeGroupException e) {
            LOG.warn("failed to resolve compute group for refresh mtmv", e);
            return null;
        }
    }

    /**
     * Execute a Nereids command in an MTMV context with optional audit logging and an
     * executor registration callback. The callback is invoked right before the command
     * starts running (with the executing {@link StmtExecutor}) and once more after it
     * finishes (with {@code null}), so callers can expose the currently executing
     * statement to cancellation paths.
     */
    public static void executeCommand(MTMV mtmv, Command command,
            StatementContext stmtCtx, @Nullable String auditStmt,
            @Nullable Consumer<StmtExecutor> executorConsumer) throws Exception {
        ConnectContext ctx = createMTMVRefreshContext(mtmv, DISABLE_RULES_WHEN_RUN_MTMV_TASK, null);
        stmtCtx.setConnectContext(ctx);
        executeCommand(ctx, command, stmtCtx, auditStmt, executorConsumer);
    }

    /**
     * Execute a Nereids command using a pre-created ConnectContext, registering the
     * executing {@link StmtExecutor} through {@code executorConsumer} before the command
     * runs and clearing it (with {@code null}) after the command finishes, so task
     * cancellation can interrupt the running statement.
     *
     * <p>The supplied statement context must contain the originating SQL statement.
     */
    public static void executeCommand(ConnectContext ctx, Command command,
            StatementContext stmtCtx, @Nullable String auditStmt,
            @Nullable Consumer<StmtExecutor> executorConsumer) throws Exception {
        ctx.setStatementContext(stmtCtx);
        ctx.getState().setNereids(true);
        ctx.getSessionVariable().setEnableMaterializedViewRewrite(false);
        ctx.getSessionVariable().setEnableDmlMaterializedViewRewrite(false);
        LogicalPlanAdapter adapter = new LogicalPlanAdapter(command, stmtCtx);
        adapter.setOrigStmt(Preconditions.checkNotNull(stmtCtx.getOriginStatement(),
                "MTMV command origin statement must not be null"));
        StmtExecutor executor = new StmtExecutor(ctx, adapter);
        ctx.setExecutor(executor);
        ctx.setQueryId(AbstractTask.generateQueryId());
        if (executorConsumer != null) {
            executorConsumer.accept(executor);
        }
        try {
            command.run(ctx, executor);
            if (ctx.getState().getStateType() != MysqlStateType.OK) {
                throw new UserException(ctx.getState().getErrorMessage());
            }
        } finally {
            if (executorConsumer != null) {
                executorConsumer.accept(null);
            }
            if (auditStmt != null) {
                AuditLogHelper.logAuditLog(ctx, auditStmt,
                        executor.getParsedStmt(), executor.getQueryStatisticsForAuditLog(), true);
            }
        }
    }

    public static ConnectContext createBasicMvContext(@Nullable ConnectContext parentContext,
            List<RuleType> disableRules, Map<String, String> sessionVariables, UserIdentity userIdentity) {
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setCurrentUserIdentity(userIdentity != null ? userIdentity : UserIdentity.ADMIN);
        ctx.getState().reset();
        ctx.getState().setInternal(true);
        ConnectContext previousContext = ConnectContext.get();
        try {
            ctx.setThreadLocalInfo();
            ctx.getSessionVariable().setAffectQueryResultInPlanSessionVariables(sessionVariables);
            // Debug session variable should be disabled when refreshed
            ctx.getSessionVariable().skipDeletePredicate = false;
            ctx.getSessionVariable().skipDeleteBitmap = false;
            ctx.getSessionVariable().skipDeleteSign = false;
            ctx.getSessionVariable().skipStorageEngineMerge = false;
            ctx.getSessionVariable().showHiddenColumns = false;
            ctx.getSessionVariable().allowModifyMaterializedViewData = true;
            ctx.getSessionVariable().setDisableNereidsRules(
                    disableRules.stream().map(RuleType::name).collect(Collectors.joining(",")));
            ctx.setStartTime();
            if (parentContext != null) {
                ctx.changeDefaultCatalog(parentContext.getDefaultCatalog());
                ctx.setDatabase(parentContext.getDatabase());
            }
            return ctx;
        } catch (RuntimeException | Error e) {
            // Initialization can fail before MTMVCache takes responsibility for context cleanup.
            if (previousContext == null) {
                ConnectContext.remove();
            } else {
                previousContext.setThreadLocalInfo();
            }
            throw e;
        }
    }


    private static void setCatalogAndDb(ConnectContext ctx, MTMV mtmv) {
        EnvInfo envInfo = mtmv.getEnvInfo();
        if (envInfo == null) {
            return;
        }
        // switch catalog;
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(envInfo.getCtlId());
        // if catalog not exist, it may not have any impact, so there is no error and it will be returned directly
        if (catalog == null) {
            return;
        }
        ctx.changeDefaultCatalog(catalog.getName());
        // use db
        Optional<? extends DatabaseIf<? extends TableIf>> databaseIf = catalog.getDb(envInfo.getDbId());
        // if db not exist, it may not have any impact, so there is no error and it will be returned directly
        if (!databaseIf.isPresent()) {
            return;
        }
        ctx.setDatabase(databaseIf.get().getFullName());
    }

    public static MTMVRelation generateMTMVRelation(Set<TableIf> tablesInPlan, Set<TableIf> oneLevelTablesInPlan) {
        Set<BaseTableInfo> oneLevelTables = Sets.newHashSet();
        Set<BaseTableInfo> allLevelTables = Sets.newHashSet();
        Set<BaseTableInfo> oneLevelViews = Sets.newHashSet();
        Set<BaseTableInfo> allLevelViews = Sets.newHashSet();
        Set<BaseTableInfo> oneLevelTablesAndFromView = Sets.newHashSet();
        for (TableIf table : tablesInPlan) {
            BaseTableInfo baseTableInfo = new BaseTableInfo(table);
            if (table.getType() == TableType.VIEW) {
                allLevelViews.add(baseTableInfo);
            } else {
                oneLevelTablesAndFromView.add(baseTableInfo);
                allLevelTables.add(baseTableInfo);
                if (table instanceof MTMV) {
                    allLevelTables.addAll(((MTMV) table).getRelation().getBaseTables());
                }
            }
        }
        for (TableIf table : oneLevelTablesInPlan) {
            BaseTableInfo baseTableInfo = new BaseTableInfo(table);
            if (table.getType() == TableType.VIEW) {
                oneLevelViews.add(baseTableInfo);
            } else {
                oneLevelTables.add(baseTableInfo);
            }
        }
        return new MTMVRelation(allLevelTables, oneLevelTables, oneLevelTablesAndFromView, allLevelViews,
                oneLevelViews);
    }

    public static class QueryAnalysisResult {
        private final Set<TableIf> allLevelTables;
        private final Set<TableIf> oneLevelTables;
        private final boolean containsOneRowRelation;
        private final boolean hasDuplicateBaseTable;

        public QueryAnalysisResult(Set<TableIf> allLevelTables, Set<TableIf> oneLevelTables,
                boolean containsOneRowRelation) {
            this(allLevelTables, oneLevelTables, containsOneRowRelation, false);
        }

        public QueryAnalysisResult(Set<TableIf> allLevelTables, Set<TableIf> oneLevelTables,
                boolean containsOneRowRelation, boolean hasDuplicateBaseTable) {
            this.allLevelTables = allLevelTables;
            this.oneLevelTables = oneLevelTables;
            this.containsOneRowRelation = containsOneRowRelation;
            this.hasDuplicateBaseTable = hasDuplicateBaseTable;
        }

        public Set<TableIf> getAllLevelTables() {
            return allLevelTables;
        }

        public Set<TableIf> getOneLevelTables() {
            return oneLevelTables;
        }

        public boolean containsOneRowRelation() {
            return containsOneRowRelation;
        }

        public boolean hasDuplicateBaseTable() {
            return hasDuplicateBaseTable;
        }
    }

    public static QueryAnalysisResult getBaseTableFromQuery(String querySql, ConnectContext ctx) {
        List<StatementBase> statements;
        try {
            statements = new NereidsParser().parseSQL(querySql);
        } catch (Exception e) {
            throw new ParseException("Nereids parse failed. " + e.getMessage());
        }
        StatementBase parsedStmt = statements.get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
        StatementContext original = ctx.getStatementContext();
        try (StatementContext tempCtx = new StatementContext()) {
            if (ctx.getState().isInternal()) {
                tempCtx.setMtmvRefreshTargetId(0L);
            }
            ctx.setStatementContext(tempCtx);
            try {
                NereidsPlanner planner = new NereidsPlanner(ctx.getStatementContext());
                planner.planWithLock(logicalPlan, PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
                Set<Long> seenTableIds = Sets.newHashSet();
                boolean[] hasDuplicateBaseTable = {false};
                planner.getAnalyzedPlan().foreach(node -> {
                    if (node instanceof LogicalCatalogRelation) {
                        long tableId = ((LogicalCatalogRelation) node).getTable().getId();
                        if (!seenTableIds.add(tableId)) {
                            hasDuplicateBaseTable[0] = true;
                        }
                    }
                });
                return new QueryAnalysisResult(Sets.newHashSet(ctx.getStatementContext().getTables().values()),
                        Sets.newHashSet(ctx.getStatementContext().getOneLevelTables().values()),
                        planner.getAnalyzedPlan().containsType(LogicalOneRowRelation.class),
                        hasDuplicateBaseTable[0]);
            } finally {
                ctx.setStatementContext(original);
            }
        }
    }

    /**
     * Derive the MTMV columns based on the query statement.
     *
     * @param querySql
     * @param ctx
     * @param partitionCol partition column name of MTMV
     * @param distributionColumnNames distribution column names of MTMV
     * @param simpleColumnDefinitions Use custom column names if provided (non-empty);
     *         otherwise, auto-generate the column names.
     * @param properties properties of MTMV, it determines whether row storage needs to be generated based on this.
     * @return ColumnDefinitions of MTMV
     */
    public static List<ColumnDefinition> generateColumnsBySql(String querySql, ConnectContext ctx, String partitionCol,
            Set<String> distributionColumnNames, List<SimpleColumnDefinition> simpleColumnDefinitions,
            Map<String, String> properties) {
        List<StatementBase> statements;
        try {
            statements = new NereidsParser().parseSQL(querySql);
        } catch (Exception e) {
            throw new ParseException("Nereids parse failed. " + e.getMessage());
        }
        StatementBase parsedStmt = statements.get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
        StatementContext original = ctx.getStatementContext();
        try (StatementContext tempCtx = new StatementContext()) {
            ctx.setStatementContext(tempCtx);
            try {
                NereidsPlanner planner = new NereidsPlanner(ctx.getStatementContext());
                Plan plan = planner.planWithLock(logicalPlan, PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
                return generateColumns(plan, ctx, partitionCol, distributionColumnNames, simpleColumnDefinitions,
                        properties);
            } finally {
                ctx.setStatementContext(original);
            }
        }
    }

    /**
     * Derive the MTMV columns based on the analyzed plan.
     *
     * @param plan should be analyzed plan
     * @param ctx
     * @param partitionCol partition column name of MTMV
     * @param distributionColumnNames distribution column names of MTMV
     * @param simpleColumnDefinitions Use custom column names if provided (non-empty);
     *         otherwise, auto-generate the column names.
     * @param properties properties of MTMV, it determines whether row storage needs to be generated based on this.
     * @return ColumnDefinitions of MTMV
     */
    public static List<ColumnDefinition> generateColumns(Plan plan, ConnectContext ctx, String partitionCol,
            Set<String> distributionColumnNames, List<SimpleColumnDefinition> simpleColumnDefinitions,
            Map<String, String> properties) {
        return generateColumns(plan, null, ctx, partitionCol, distributionColumnNames,
                simpleColumnDefinitions, properties);
    }

    private static List<ColumnDefinition> generateColumns(Plan plan, Plan analyzedPlan, ConnectContext ctx,
            String partitionCol, Set<String> distributionColumnNames,
            List<SimpleColumnDefinition> simpleColumnDefinitions, Map<String, String> properties) {
        List<ColumnDefinition> columns = Lists.newArrayList();
        List<Slot> slots = plan.getOutput();
        if (slots.isEmpty()) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException("table should contain at least one column");
        }
        // Separate IVM hidden columns from user-visible columns. The final physical schema is
        // adjusted in analyzeIvmKeys() after final key columns are known.
        Slot rowIdSlot = null;
        List<Slot> trailingHiddenSlots = new ArrayList<>();
        List<Slot> userSlots = new ArrayList<>();
        Set<String> seenHidden = new HashSet<>();
        for (Slot slot : slots) {
            if (Column.IVM_ROW_ID_COL.equals(slot.getName())) {
                rowIdSlot = slot;
            } else if (IvmUtil.isIvmHiddenColumn(slot.getName())) {
                // IVM aggregate hidden columns may be shared across targets (visible column reuse or
                // pooled hidden columns), so a name may appear once even though multiple targets
                // reference it. Keep one physical column per name.
                if (seenHidden.add(slot.getName())) {
                    trailingHiddenSlots.add(slot);
                }
            } else {
                userSlots.add(slot);
            }
        }
        int userSlotSize = userSlots.size();
        if (!CollectionUtils.isEmpty(simpleColumnDefinitions) && simpleColumnDefinitions.size() != userSlotSize) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "simpleColumnDefinitions size is not equal to the query's");
        }
        // 1. User-visible column definitions
        Map<ExprId, Expression> exprDefinitions = null;
        List<Slot> analyzedUserSlots = null;
        Set<String> colNames = Sets.newHashSet();
        for (int i = 0; i < userSlots.size(); i++) {
            Slot userSlot = userSlots.get(i);
            String colName = CollectionUtils.isEmpty(simpleColumnDefinitions) ? userSlot.getName()
                    : simpleColumnDefinitions.get(i).getName();
            try {
                FeNameFormat.checkColumnName(colName);
            } catch (org.apache.doris.common.AnalysisException e) {
                throw new org.apache.doris.nereids.exceptions.AnalysisException(e.getMessage(), e);
            }
            if (colNames.contains(colName)) {
                throw new org.apache.doris.nereids.exceptions.AnalysisException("repeat cols:" + colName);
            } else {
                colNames.add(colName);
            }
            Slot slotForVariant = userSlot;
            if (userSlot.getDataType().conversion() instanceof VariantType) {
                Plan sourcePlan = analyzedPlan != null ? analyzedPlan : plan;
                if (exprDefinitions == null) {
                    exprDefinitions = VariantType.collectExprDefinitions(sourcePlan);
                }
                if (analyzedPlan != null) {
                    if (analyzedUserSlots == null) {
                        analyzedUserSlots = getAnalyzedUserSlots(analyzedPlan);
                        Preconditions.checkState(analyzedUserSlots.size() == userSlots.size(),
                                "analyzed user output size %s does not match user output size %s",
                                analyzedUserSlots.size(), userSlots.size());
                    }
                    slotForVariant = analyzedUserSlots.get(i);
                }
            }
            DataType dataType = getDataType(userSlot, slotForVariant,
                    exprDefinitions == null ? ImmutableMap.of() : exprDefinitions,
                    i, ctx, partitionCol, distributionColumnNames);
            // If datatype is AggStateType, AggregateType should be generic, or column definition check will fail
            columns.add(new ColumnDefinition(
                    colName,
                    dataType,
                    false,
                    userSlot.getDataType() instanceof AggStateType ? AggregateType.GENERIC : null,
                    userSlot.nullable(),
                    Optional.empty(),
                    CollectionUtils.isEmpty(simpleColumnDefinitions) ? null
                            : simpleColumnDefinitions.get(i).getComment()));
        }
        // 2. IVM row-id column, placed temporarily after visible columns. analyzeIvmKeys()
        // will move it behind the final visible key prefix.
        if (rowIdSlot != null) {
            columns.add(IvmUtil.newIvmRowIdColumnDefinition(
                    rowIdSlot.getDataType().conversion(), rowIdSlot.nullable()));
        }
        // 3. Trailing hidden agg state columns (after row-id)
        for (Slot hiddenSlot : trailingHiddenSlots) {
            columns.add(IvmUtil.newIvmAggHiddenColumnDefinition(
                    hiddenSlot.getName(), hiddenSlot.getDataType().conversion(), hiddenSlot.nullable()));
        }
        // Preserve existing generateColumns()/generateColumnsBySql behavior for row-store properties.
        if (properties != null) {
            try {
                boolean storeRowColumn =
                        PropertyAnalyzer.analyzeStoreRowColumn(Maps.newHashMap(properties));
                if (storeRowColumn) {
                    columns.add(ColumnDefinition.newRowStoreColumnDefinition(null));
                }
            } catch (Exception e) {
                throw new org.apache.doris.nereids.exceptions.AnalysisException(e.getMessage(), e.getCause());
            }
        }
        return columns;
    }

    /**
     * generate DataType by Slot
     *
     * @param s
     * @param i
     * @param ctx
     * @param partitionCol
     * @param distributionColumnNames
     * @return
     */
    public static DataType getDataType(Slot s, int i, ConnectContext ctx, String partitionCol,
            Set<String> distributionColumnNames) {
        return getDataType(s, s, ImmutableMap.of(), i, ctx, partitionCol, distributionColumnNames);
    }

    private static DataType getDataType(Slot s, Slot analyzedSlot, Map<ExprId, Expression> exprDefinitions, int i,
            ConnectContext ctx, String partitionCol, Set<String> distributionColumnNames) {
        DataType dataType = VariantType.resolveForNewColumn(analyzedSlot, exprDefinitions, ctx, true);
        // first column can not be TEXT, should transfer to varchar
        if (i == 0 && dataType.isStringType()) {
            dataType = VarcharType.createVarcharType(ScalarType.MAX_VARCHAR_LENGTH);
        } else {
            dataType = TypeCoercionUtils.replaceSpecifiedType(dataType,
                    NullType.class, TinyIntType.INSTANCE);
            dataType = TypeCoercionUtils.replaceSpecifiedType(dataType,
                    DecimalV2Type.class, DecimalV2Type.SYSTEM_DEFAULT);
            if (s.isColumnFromTable()) {
                // check if external table
                if ((!((SlotReference) s).getOriginalTable().isPresent()
                        || !((SlotReference) s).getOriginalTable().get().isManagedTable())) {
                    if (s.getName().equals(partitionCol) || distributionColumnNames.contains(s.getName())) {
                        // String type can not be used in partition/distributed column
                        // so we replace it to varchar
                        dataType = TypeCoercionUtils.replaceSpecifiedType(dataType,
                                CharacterType.class, VarcharType.MAX_VARCHAR_TYPE);
                    } else {
                        dataType = TypeCoercionUtils.replaceSpecifiedType(dataType,
                                CharacterType.class, StringType.INSTANCE);
                    }
                }
            } else {
                if (ctx.getSessionVariable().useMaxLengthOfVarcharInCtas) {
                    // The calculation of columns that are not from the original table will become VARCHAR(65533)
                    dataType = TypeCoercionUtils.replaceSpecifiedType(dataType,
                            VarcharType.class, VarcharType.MAX_VARCHAR_TYPE);
                    dataType = TypeCoercionUtils.replaceSpecifiedType(dataType,
                            CharType.class, VarcharType.MAX_VARCHAR_TYPE);
                }
            }
        }
        return dataType;
    }

    public static MTMVAnalyzeQueryInfo analyzeQueryWithSql(MTMV mtmv, ConnectContext ctx,
            Optional<IvmRewriteContext> ivmRewriteContext) throws UserException {
        return analyzeQueryWithSql(mtmv, ctx, mtmv.getMvProperties(), ivmRewriteContext);
    }

    public static MTMVAnalyzeQueryInfo analyzeQueryWithSql(MTMV mtmv, ConnectContext ctx,
            Map<String, String> mvProperties, Optional<IvmRewriteContext> ivmRewriteContext) throws UserException {
        String querySql = mtmv.getQuerySql();
        MTMVPartitionDefinition mtmvPartitionDefinition =
                MTMVPartitionDefinition.forReanalysis(mtmv.getMvPartitionInfo());
        List<String> keys = mtmv.getBaseSchema(false).stream()
                .filter(Column::isKey)
                .map(Column::getName)
                .collect(Collectors.toList());
        List<StatementBase> statements;
        try {
            statements = new NereidsParser().parseSQL(querySql);
        } catch (Exception e) {
            throw new ParseException("Nereids parse failed. " + e.getMessage());
        }
        StatementBase parsedStmt = statements.get(0);
        LogicalPlan logicalPlan = ((LogicalPlanAdapter) parsedStmt).getLogicalPlan();
        if (ctx.getState().isInternal() && ctx.getStatementContext() != null) {
            ctx.getStatementContext().setMtmvRefreshTargetId(mtmv.getId());
            ctx.getStatementContext().setMvCacheOwnerIdentity(mtmv.getOwner());
        }
        DistributionInfo defaultDistributionInfo = mtmv.getDefaultDistributionInfo();
        DistributionDescriptor distribution = new DistributionDescriptor(defaultDistributionInfo.getType().equals(
                DistributionInfoType.HASH), defaultDistributionInfo.getAutoBucket(),
                defaultDistributionInfo.getBucketNum(), Lists.newArrayList(mtmv.getDistributionColumnNames()));
        return analyzeQuery(ctx, mvProperties, mtmvPartitionDefinition, distribution, null,
                Maps.newHashMap(mtmv.getTableProperty().getProperties()), keys, logicalPlan, ivmRewriteContext);
    }

    public static MTMVAnalyzeQueryInfo analyzeQuery(ConnectContext ctx, Map<String, String> mvProperties,
            MTMVPartitionDefinition mvPartitionDefinition, DistributionDescriptor distribution,
            List<SimpleColumnDefinition> simpleColumnDefinitions, Map<String, String> properties, List<String> keys,
            LogicalPlan logicalQuery, Optional<IvmRewriteContext> ivmRewriteContext) throws UserException {
        return analyzeQueryInternal(ctx, mvProperties, mvPartitionDefinition, distribution,
                simpleColumnDefinitions, properties, keys, logicalQuery, ivmRewriteContext);
    }

    private static MTMVAnalyzeQueryInfo analyzeQueryInternal(ConnectContext ctx, Map<String, String> mvProperties,
            MTMVPartitionDefinition mvPartitionDefinition, DistributionDescriptor distribution,
            List<SimpleColumnDefinition> simpleColumnDefinitions, Map<String, String> properties, List<String> keys,
            LogicalPlan logicalQuery, Optional<IvmRewriteContext> ivmRewriteContext)
            throws UserException {
        boolean isIvm = ivmRewriteContext.isPresent();
        Set<TableNameInfo> excludedTriggerTables = getExcludedTriggerTables(mvProperties);
        // Reuse the StatementContext already on the ConnectContext (set by NereidsParser during
        // SQL parsing or by the user session). Do NOT create a new StatementContext here.
        // IVM planning needs ExprId allocations and other statement-local state to stay on the
        // same StatementContext for the whole analyze flow.
        try (StatementContext statementContext = ctx.getStatementContext()) {
            statementContext.setIvmRewriteContext(ivmRewriteContext);
            statementContext.setExcludedTriggerTables(excludedTriggerTables);
            ivmRewriteContext.ifPresent(rewriteContext -> {
                rewriteContext.setUseFullKeys(MTMVPropertyUtil.isIvmUseFullKeys(mvProperties));
                rewriteContext.setForceMow(MTMVPropertyUtil.isIvmForceMow(mvProperties));
                rewriteContext.setMinMaxTopK(MTMVPropertyUtil.getIvmMinMaxTopK(mvProperties).orElse(null));
            });
            NereidsPlanner planner = new NereidsPlanner(statementContext);
            // this is for expression column name infer when not use alias
            LogicalSink<Plan> logicalSink = new UnboundResultSink<>(logicalQuery);
            // Should not make table without data to empty relation when analyze the related table,
            // so add disable rules
            Set<String> tempDisableRules = ctx.getSessionVariable().getDisableNereidsRuleNames();
            ctx.getSessionVariable().setDisableNereidsRules(CreateMTMVInfo.MTMV_PLANER_DISABLE_RULES);
            statementContext.invalidCache(SessionVariable.DISABLE_NEREIDS_RULES);
            Plan plan;
            try {
                // must disable constant folding by be, because be constant folding may return wrong type
                ctx.getSessionVariable().setVarOnce(SessionVariable.ENABLE_FOLD_CONSTANT_BY_BE, "false");
                plan = planner.planWithLock(logicalSink, PhysicalProperties.ANY, ExplainLevel.ALL_PLAN);
            } finally {
                // after operate, roll back the disable rules
                ctx.getSessionVariable().setDisableNereidsRules(String.join(",", tempDisableRules));
                statementContext.invalidCache(SessionVariable.DISABLE_NEREIDS_RULES);
            }
            Plan analyzedPlan = planner.getAnalyzedPlan();
            Set<TableIf> baseTables = Sets.newHashSet(statementContext.getTables().values());
            Set<TableIf> oneLevelTables = Sets.newHashSet(statementContext.getOneLevelTables().values());
            MTMVRelation relation = generateMTMVRelation(baseTables, oneLevelTables);
            // Row TTL injects a time-dependent internal predicate. Report the unsupported table policy before
            // the generic nondeterministic-expression check so the policy cannot be bypassed by MV properties.
            MTMVUtil.checkNoRowTtlBaseTable(relation);
            // can not contain Random function
            analyzeExpressions(analyzedPlan, mvProperties);
            // can not contain partition or tablets
            boolean containTableQueryOperator = MaterializedViewUtils.containTableQueryOperator(
                    analyzedPlan);
            if (containTableQueryOperator) {
                throw new AnalysisException("can not contain invalid expression");
            }

            for (TableIf table : baseTables) {
                if (table.isTemporary()) {
                    throw new AnalysisException("do not support create materialized view on temporary table ("
                            + Util.getTempTableDisplayName(table.getName()) + ")");
                }
                if (table instanceof ExternalTable) {
                    ExternalTable externalTable = (ExternalTable) table;
                    if (externalTable.isView()) {
                        throw new AnalysisException("can not contain external VIEW");
                    }
                }
            }
            MTMVPartitionInfo mvPartitionInfo = mvPartitionDefinition.analyzeAndTransferToMTMVPartitionInfo(planner);
            List<ColumnDefinition> columns = MTMVPlanUtil.generateColumns(
                    plan, analyzedPlan, ctx, mvPartitionInfo.getPartitionCol(),
                    (distribution == null || CollectionUtils.isEmpty(distribution.getCols())) ? Sets.newHashSet()
                            : Sets.newHashSet(distribution.getCols()),
                    simpleColumnDefinitions, properties);
            Optional<IvmRewriteResult> ivmRewriteResult = planner.getCascadesContext().getIvmRewriteResult();
            // CREATE persists the capacity normalize resolved, so a later refresh reads the same
            // value instead of re-deriving it. NORMALIZE/INCREMENTAL read the MV's own property and
            // must not mutate it here (the change would bypass journaling).
            ivmRewriteContext.ifPresent(rewriteContext -> {
                Long resolved = rewriteContext.getResolvedMinMaxTopK();
                if (rewriteContext.isCreate() && resolved != null
                        && !mvProperties.containsKey(PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK)) {
                    mvProperties.put(PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK, String.valueOf(resolved));
                }
            });
            boolean appendOnlyDup = isAppendOnlyDup(ivmRewriteResult.orElse(null));
            // The table model decides both: only the unique-key model merges on write, and only it has IVM
            // hidden columns to lay out. An append-only detail MV is laid out as a plain DUP table.
            KeysType mvKeysType = isIvm && !appendOnlyDup ? KeysType.UNIQUE_KEYS : KeysType.DUP_KEYS;
            final boolean finalEnableMergeOnWrite = isIvm && !appendOnlyDup;
            keys = analyzeKeys(keys, properties, mvProperties, columns, isIvm, mvPartitionInfo, distribution,
                    ivmRewriteResult.orElse(null));
            properties = CreateTableInfo.addOlapHiddenColumns(columns, mvKeysType,
                    finalEnableMergeOnWrite, properties, false);
            // A changelog table carries hidden columns on top of the OLAP ones above, added by
            // InternalCatalog#createOlapTable just before the table is built. The analyzed list has
            // to carry them too: an MTMV re-validates its schema against it whenever a base table
            // changes (MTMVPlanUtil#checkColumnIfChange), and a column missing here is
            // indistinguishable from a real schema change. Idempotent, so the table still gets one.
            CreateTableInfo.addChangelogHiddenColumns(columns, mvKeysType, finalEnableMergeOnWrite,
                    ChangelogConfig.fromProperties(properties));
            // analyze column
            Set<String> keysSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            keysSet.addAll(keys);
            validateColumns(columns, keysSet, finalEnableMergeOnWrite);
            return new MTMVAnalyzeQueryInfo(columns, keys, mvPartitionInfo, relation, properties,
                    isIvm ? ivmRewriteResult.orElse(null) : null, planner.getAnalyzedPlan());
        }
    }

    private static Set<TableNameInfo> getExcludedTriggerTables(Map<String, String> mvProperties) {
        if (mvProperties == null) {
            return Sets.newHashSet();
        }
        return MTMVPropertyUtil.parseTableNameInfos(
                mvProperties.get(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES));
    }

    public static void validateAlterExcludedTriggerTables(MTMV mtmv, Map<String, String> mvProperties,
            ConnectContext ctx) {
        Set<TableNameInfo> oldExcludedTriggerTables = mtmv.getExcludedTriggerTables();
        Set<TableNameInfo> newExcludedTriggerTables = getExcludedTriggerTables(mvProperties);
        MTMVRelation relation = mtmv.getRelation();
        if (relation == null || relation.getBaseTables() == null) {
            return;
        }
        // A base table removed from excluded_trigger_tables starts participating in incremental refresh.
        boolean includesNewTriggerTable = relation.getBaseTables().stream().anyMatch(baseTableInfo -> {
            TableNameInfo baseTableName = new TableNameInfo(baseTableInfo.getCtlName(),
                    baseTableInfo.getDbName(), baseTableInfo.getTableName());
            return MTMVPartitionUtil.isTableExcluded(oldExcludedTriggerTables, baseTableName)
                    && !MTMVPartitionUtil.isTableExcluded(newExcludedTriggerTables, baseTableName);
        });
        if (!includesNewTriggerTable) {
            return;
        }
        try {
            // Exclusions affect IVM normalization, so validate the complete MV plan with the new properties.
            analyzeQueryWithSql(mtmv, ctx, mvProperties, Optional.of(IvmRewriteContext.normalize(mtmv)));
        } catch (UserException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    /**
     * validate column name
     */
    private static void validateColumns(List<ColumnDefinition> columns, Set<String> keysSet,
            boolean finalEnableMergeOnWrite) throws UserException {
        KeysType keysType = finalEnableMergeOnWrite ? KeysType.UNIQUE_KEYS : KeysType.DUP_KEYS;
        Set<String> colSets = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (ColumnDefinition col : columns) {
            if (!colSets.add(col.getName())) {
                ErrorReport.reportAnalysisException(ErrorCode.ERR_DUP_FIELDNAME, col.getName());
            }
            if (col.getType().isVarBinaryType()) {
                throw new AnalysisException("MTMV do not support varbinary type : " + col.getName());
            }
            col.validate(true, keysSet, Sets.newHashSet(), finalEnableMergeOnWrite, keysType, true);
        }
    }

    private static List<String> analyzeKeys(List<String> keys, Map<String, String> properties,
            Map<String, String> mvProperties, List<ColumnDefinition> columns, boolean isIvm,
            MTMVPartitionInfo mvPartitionInfo, DistributionDescriptor distribution,
            IvmRewriteResult ivmRewriteResult) {
        // An append-only detail MV is keyed like any other DUP table: it has no row-id to require, no
        // identity key to add and no physical layout to reorder, so its key analysis is the ordinary one.
        if (isIvm && !isAppendOnlyDup(ivmRewriteResult)) {
            return analyzeIvmKeys(keys, columns, mvPartitionInfo, distribution, ivmRewriteResult, mvProperties);
        }
        boolean enableDuplicateWithoutKeysByDefault = false;
        try {
            if (properties != null) {
                enableDuplicateWithoutKeysByDefault =
                        PropertyAnalyzer.analyzeEnableDuplicateWithoutKeysByDefault(properties);
            }
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e.getCause());
        }
        if (keys.isEmpty() && !enableDuplicateWithoutKeysByDefault) {
            keys = Lists.newArrayList();
            int keyLength = 0;
            for (ColumnDefinition column : columns) {
                DataType type = column.getType();
                Type catalogType = column.getType().toCatalogDataType();
                keyLength += catalogType.getIndexSize();
                if (keys.size() >= FeConstants.shortkey_max_column_count
                        || keyLength > FeConstants.shortkey_maxsize_bytes) {
                    if (keys.isEmpty() && type.isStringLikeType()) {
                        keys.add(column.getName());
                        column.setIsKey(true);
                    }
                    break;
                }
                if (column.getAggType() != null) {
                    break;
                }
                if (!catalogType.couldBeShortKey()) {
                    break;
                }
                keys.add(column.getName());
                column.setIsKey(true);
                if (type.isVarcharType()) {
                    break;
                }
            }
        }
        return keys;
    }

    /**
     * Whether the statement being laid out builds an append-only detail MV. A statement whose rewrite
     * carried no key type is not one: the model is settled before anything is laid out, and its absence
     * means the statement is one of the unique-key model's own, which is what it was before this model
     * existed.
     */
    private static boolean isAppendOnlyDup(IvmRewriteResult ivmRewriteResult) {
        return ivmRewriteResult != null && ivmRewriteResult.isAppendOnlyDupTable();
    }

    private static List<String> analyzeIvmKeys(List<String> keys, List<ColumnDefinition> columns,
            MTMVPartitionInfo mvPartitionInfo, DistributionDescriptor distribution,
            IvmRewriteResult ivmRewriteResult, Map<String, String> mvProperties) {
        Map<String, ColumnDefinition> columnMap = columns.stream()
                .collect(Collectors.toMap(ColumnDefinition::getName, column -> column,
                        (left, right) -> left, () -> new TreeMap<>(String.CASE_INSENSITIVE_ORDER)));
        if (!columnMap.containsKey(Column.IVM_ROW_ID_COL)) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "IVM row-id column not found in generated columns; IVM normalization may have failed.");
        }

        List<ColumnDefinition> visibleColumns = columns.stream()
                .filter(ColumnDefinition::isVisible)
                .collect(Collectors.toList());
        List<String> visibleOutputNames = visibleColumns.stream()
                .map(ColumnDefinition::getName)
                .collect(Collectors.toList());
        LinkedHashSet<String> visibleKeys = new LinkedHashSet<>();
        boolean hasExplicitKeys = !CollectionUtils.isEmpty(keys);
        validateIvmPartition(mvPartitionInfo);
        if (hasExplicitKeys) {
            for (String key : keys) {
                validateIvmKeyColumn(columnMap, key);
                addIvmFinalKey(visibleKeys, columnMap.get(key).getName());
            }
        } else {
            Set<String> requiredVisibleKeys = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            addIvmPartitionKeyIfNeeded(requiredVisibleKeys, columnMap, mvPartitionInfo);
            addIvmHashDistributionKeysIfNeeded(requiredVisibleKeys, columnMap, distribution);
            for (ColumnDefinition column : visibleColumns) {
                if (requiredVisibleKeys.contains(column.getName())) {
                    addIvmFinalKey(visibleKeys, column.getName());
                }
            }
        }

        boolean useFullKeys = MTMVPropertyUtil.isIvmUseFullKeys(mvProperties);
        List<Slot> identityKeySlots = useFullKeys && ivmRewriteResult != null
                ? ivmRewriteResult.getIdentityKeySlots() : null;
        LinkedHashSet<String> hiddenIdentityKeys = new LinkedHashSet<>();
        if (identityKeySlots != null && !identityKeySlots.isEmpty()) {
            Set<String> visibleKeySet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            visibleKeySet.addAll(visibleKeys);
            for (int i = visibleKeys.size(); i < visibleOutputNames.size(); i++) {
                String columnName = visibleOutputNames.get(i);
                if (!visibleKeySet.contains(columnName) && isVisibleIdentityKey(identityKeySlots, columnMap,
                        columnName)) {
                    addIvmFinalKey(visibleKeys, columnName);
                } else {
                    break;
                }
            }
            for (Slot keySlot : identityKeySlots) {
                String slotName = keySlot.getName();
                if (Column.IVM_ROW_ID_COL.equalsIgnoreCase(slotName) || !IvmUtil.isIvmHiddenColumn(slotName)) {
                    continue;
                }
                ColumnDefinition keyColumn = columnMap.get(slotName);
                if (keyColumn == null || !ColumnDefinition.isEligibleKeyType(keyColumn.getType())) {
                    continue;
                }
                addIvmFinalKey(hiddenIdentityKeys, slotName);
            }
        }

        LinkedHashSet<String> finalKeys = new LinkedHashSet<>(visibleKeys);
        finalKeys.addAll(hiddenIdentityKeys);
        addIvmFinalKey(finalKeys, Column.IVM_ROW_ID_COL);
        validateIvmAggregateKeys(finalKeys, visibleColumns, ivmRewriteResult);
        validateIvmVisibleKeyPrefix(Lists.newArrayList(visibleKeys), visibleOutputNames, hasExplicitKeys);
        applyIvmPhysicalKeyLayout(columns, columnMap, Lists.newArrayList(visibleKeys),
                Lists.newArrayList(finalKeys));
        return Lists.newArrayList(finalKeys);
    }

    private static boolean isVisibleIdentityKey(List<Slot> identityKeySlots,
            Map<String, ColumnDefinition> columnMap, String columnName) {
        for (Slot keySlot : identityKeySlots) {
            if (keySlot.getName().equalsIgnoreCase(columnName)) {
                ColumnDefinition keyColumn = columnMap.get(columnName);
                return keyColumn != null && ColumnDefinition.isEligibleKeyType(keyColumn.getType());
            }
        }
        return false;
    }

    private static void addIvmHashDistributionKeysIfNeeded(Set<String> requiredVisibleKeys,
            Map<String, ColumnDefinition> columnMap, DistributionDescriptor distribution) {
        if (distribution == null || !distribution.isHash()) {
            return;
        }
        for (String columnName : distribution.getCols()) {
            if (!columnMap.containsKey(columnName)) {
                throw new AnalysisException(String.format("Distribution column(%s) doesn't exist", columnName));
            }
            ColumnDefinition column = columnMap.get(columnName);
            if (IvmUtil.isIvmHiddenColumn(column.getName())) {
                continue;
            }
            if (!column.isVisible()) {
                throw new AnalysisException("IVM hidden column can not be distribution column: " + columnName);
            }
            validateIvmKeyColumn(columnMap, columnName);
            requiredVisibleKeys.add(column.getName());
        }
    }

    private static void addIvmPartitionKeyIfNeeded(Set<String> requiredVisibleKeys,
            Map<String, ColumnDefinition> columnMap, MTMVPartitionInfo mvPartitionInfo) {
        if (mvPartitionInfo == null || mvPartitionInfo.getPartitionType() == MTMVPartitionType.SELF_MANAGE) {
            return;
        }
        validateIvmKeyColumn(columnMap, mvPartitionInfo.getPartitionCol());
        requiredVisibleKeys.add(columnMap.get(mvPartitionInfo.getPartitionCol()).getName());
    }

    private static void validateIvmVisibleKeyPrefix(List<String> visibleKeys, List<String> visibleOutputNames,
            boolean hasExplicitKeys) {
        for (int i = 0; i < visibleKeys.size(); i++) {
            if (i >= visibleOutputNames.size() || !visibleKeys.get(i).equalsIgnoreCase(visibleOutputNames.get(i))) {
                String keySource = hasExplicitKeys ? "IVM key columns " : "IVM generated key columns ";
                String suggestion = hasExplicitKeys
                        ? " Please reorder SELECT columns to match KEY order."
                        : " Please reorder SELECT columns or specify KEY explicitly.";
                throw new AnalysisException(keySource + visibleKeys
                        + " must be an ordered prefix of SELECT output " + visibleOutputNames + "."
                        + suggestion);
            }
        }
    }

    private static void applyIvmPhysicalKeyLayout(List<ColumnDefinition> columns,
            Map<String, ColumnDefinition> columnMap, List<String> visibleKeys, List<String> finalKeys) {
        Set<String> keyNameSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        keyNameSet.addAll(finalKeys);
        List<ColumnDefinition> reorderedColumns = new ArrayList<>(columns.size());
        for (String key : finalKeys) {
            ColumnDefinition keyColumn = columnMap.get(key);
            Preconditions.checkState(keyColumn != null, "IVM key column must exist: %s", key);
            boolean isHidden = IvmUtil.isIvmHiddenColumn(key);
            Preconditions.checkState(keyColumn.isVisible() != isHidden,
                    "IVM key column visibility mismatch: %s", key);
            keyColumn.setIsKey(true);
            reorderedColumns.add(keyColumn);
        }

        for (ColumnDefinition column : columns) {
            if (keyNameSet.contains(column.getName())) {
                continue;
            }
            column.setIsKey(false);
            reorderedColumns.add(column);
        }
        Preconditions.checkState(reorderedColumns.size() == columns.size(),
                "reordered IVM schema size must match original schema size");
        columns.clear();
        columns.addAll(reorderedColumns);
        assertIvmPhysicalKeyPrefix(columns, finalKeys);
    }

    private static void assertIvmPhysicalKeyPrefix(List<ColumnDefinition> columns, List<String> finalKeys) {
        Preconditions.checkState(finalKeys.size() <= columns.size(),
                "IVM key size must be no larger than schema size");
        for (int i = 0; i < finalKeys.size(); i++) {
            Preconditions.checkState(finalKeys.get(i).equalsIgnoreCase(columns.get(i).getName()),
                    "IVM key columns must be the physical schema prefix");
        }
    }

    private static void validateIvmPartition(MTMVPartitionInfo mvPartitionInfo) {
        if (mvPartitionInfo == null || mvPartitionInfo.getPartitionType() == MTMVPartitionType.SELF_MANAGE) {
            return;
        }
        if (mvPartitionInfo.getPartitionType() == MTMVPartitionType.EXPR) {
            throw new AnalysisException("IVM materialized view only supports column partition");
        }
    }

    private static void addIvmFinalKey(LinkedHashSet<String> finalKeys, String columnName) {
        if (!containsIgnoreCase(finalKeys, columnName)) {
            finalKeys.add(columnName);
        }
    }

    private static void validateIvmAggregateKeys(Set<String> keySet, List<ColumnDefinition> visibleColumns,
            IvmRewriteResult ivmRewriteResult) {
        if (ivmRewriteResult == null || !ivmRewriteResult.isAggMv()) {
            return;
        }
        List<String> visibleKeys = keySet.stream()
                .filter(key -> !IvmUtil.isIvmHiddenColumn(key))
                .collect(Collectors.toList());
        if (visibleKeys.isEmpty()) {
            return;
        }

        Plan normalizedPlan = Preconditions.checkNotNull(ivmRewriteResult.getNormalizedPlan(),
                "IVM aggregate key validation requires normalized plan");
        Map<String, Slot> visibleOutputSlotByColumn = buildVisibleOutputSlotByColumn(visibleColumns, normalizedPlan);

        List<Expression> expressions = new ArrayList<>(visibleKeys.size());
        for (String key : visibleKeys) {
            expressions.add(visibleOutputSlotByColumn.get(key));
        }

        List<? extends Expression> shuttledExpressions =
                ExpressionUtils.shuttleExpressionWithLineage(expressions, normalizedPlan);
        for (int i = 0; i < visibleKeys.size(); i++) {
            Expression keyLineage = shuttledExpressions.get(i);
            if (keyLineage.containsType(AggregateFunction.class)) {
                throw new AnalysisException(
                        "IVM aggregate materialized view key can not depend on aggregate result column: "
                        + visibleKeys.get(i));
            }
        }
    }

    private static Map<String, Slot> buildVisibleOutputSlotByColumn(List<ColumnDefinition> visibleColumns,
            Plan normalizedPlan) {
        List<Slot> visibleOutputSlots = normalizedPlan.getOutput().stream()
                .filter(slot -> !IvmUtil.isIvmHiddenColumn(slot.getName()))
                .collect(Collectors.toList());
        if (visibleOutputSlots.size() != visibleColumns.size()) {
            throw new AnalysisException("IVM aggregate key validation failed to map MV columns to normalized output");
        }

        Map<String, Slot> visibleOutputSlotByColumn = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 0; i < visibleColumns.size(); i++) {
            visibleOutputSlotByColumn.put(visibleColumns.get(i).getName(), visibleOutputSlots.get(i));
        }
        return visibleOutputSlotByColumn;
    }

    private static void validateIvmKeyColumn(Map<String, ColumnDefinition> columnMap, String columnName) {
        if (!columnMap.containsKey(columnName)) {
            throw new AnalysisException("IVM key column does not exist in MV output: " + columnName);
        }
        ColumnDefinition column = columnMap.get(columnName);
        if (!column.isVisible()) {
            throw new AnalysisException("IVM hidden column can not be key column: " + columnName);
        }
    }

    private static boolean containsIgnoreCase(Set<String> values, String value) {
        for (String item : values) {
            if (item.equalsIgnoreCase(value)) {
                return true;
            }
        }
        return false;
    }

    private static void analyzeExpressions(Plan plan, Map<String, String> mvProperties) {
        boolean enableNondeterministicFunction = Boolean.parseBoolean(
                mvProperties.get(PropertyAnalyzer.PROPERTIES_ENABLE_NONDETERMINISTIC_FUNCTION));
        if (enableNondeterministicFunction) {
            return;
        }
        List<Expression> functionCollectResult = MaterializedViewUtils.extractMvNondeterministicFunction(plan);
        if (!CollectionUtils.isEmpty(functionCollectResult)) {
            throw new AnalysisException(String.format(
                    "can not contain nonDeterministic expression, the expression is %s. "
                            + "Should add 'enable_nondeterministic_function'  = 'true' property "
                            + "when create materialized view if you know the property real meaning entirely",
                    functionCollectResult.stream().map(Expression::toString).collect(Collectors.joining(","))));
        }
    }

    public static MTMVAnalyzeQueryInfo ensureMTMVQueryUsable(MTMV mtmv, ConnectContext ctx) throws JobException {
        MTMVAnalyzeQueryInfo mtmvAnalyzedQueryInfo;
        try {
            mtmvAnalyzedQueryInfo = MTMVPlanUtil.analyzeQueryWithSql(mtmv, ctx,
                    mtmv.isIvm() ? Optional.of(IvmRewriteContext.normalize(mtmv)) : Optional.empty());
        } catch (Exception e) {
            throw new JobException(e.getMessage(), e);
        }
        checkColumnIfChange(mtmv, mtmvAnalyzedQueryInfo);
        checkMTMVPartitionInfo(mtmv, mtmvAnalyzedQueryInfo.getMvPartitionInfo());
        checkVariantEscapeDotsInKeys(mtmv, mtmvAnalyzedQueryInfo.getRelation());
        return mtmvAnalyzedQueryInfo;
    }

    private static void checkVariantEscapeDotsInKeys(MTMV mtmv, MTMVRelation relation) throws JobException {
        try {
            List<TableIf> baseTables = Lists.newArrayList();
            for (BaseTableInfo baseTable : relation.getBaseTables()) {
                baseTables.add(MTMVUtil.getTable(baseTable));
            }
            PropertyAnalyzer.inheritVariantEscapeDotsInKeys(ImmutableMap.of(
                    PropertyAnalyzer.PROPERTIES_VARIANT_ESCAPE_DOTS_IN_KEYS,
                    Boolean.toString(mtmv.getVariantEscapeDotsInKeys())), baseTables, true);
        } catch (org.apache.doris.common.AnalysisException e) {
            throw new JobException(e.getMessage(), e);
        }
    }

    private static void checkMTMVPartitionInfo(MTMV mtmv, MTMVPartitionInfo analyzedMvPartitionInfo)
            throws JobException {
        MTMVPartitionInfo originalMvPartitionInfo = mtmv.getMvPartitionInfo();
        if (!checkMTMVPartitionInfoLike(originalMvPartitionInfo, analyzedMvPartitionInfo)) {
            throw new JobException("async materialized view partition info changed, analyzed: %s, original: %s",
                    analyzedMvPartitionInfo.toInfoString(), originalMvPartitionInfo.toInfoString());
        }
    }

    private static boolean checkMTMVPartitionInfoLike(MTMVPartitionInfo originalMvPartitionInfo,
            MTMVPartitionInfo analyzedMvPartitionInfo) {
        if (!originalMvPartitionInfo.getPartitionType().equals(analyzedMvPartitionInfo.getPartitionType())) {
            return false;
        }
        if (originalMvPartitionInfo.getPartitionType() == MTMVPartitionType.SELF_MANAGE) {
            return true;
        }
        // because old version only support one pct table, so can not use equal
        if (!analyzedMvPartitionInfo.getPctInfos().containsAll(originalMvPartitionInfo.getPctInfos())) {
            return false;
        }
        if (originalMvPartitionInfo.getPartitionType() == MTMVPartitionType.EXPR) {
            try {
                MTMVPartitionExprService originalExprService = MTMVPartitionExprFactory.getExprService(
                        originalMvPartitionInfo.getExpr());
                MTMVPartitionExprService analyzedExprService = MTMVPartitionExprFactory.getExprService(
                        analyzedMvPartitionInfo.getExpr());
                return originalExprService.equals(analyzedExprService);
            } catch (org.apache.doris.common.AnalysisException e) {
                LOG.warn(e);
                return false;
            }
        }
        return true;
    }

    private static List<Slot> getAnalyzedUserSlots(Plan analyzedPlan) {
        return analyzedPlan.getOutput().stream()
                .filter(slot -> !Column.IVM_ROW_ID_COL.equals(slot.getName())
                        && !IvmUtil.isIvmHiddenColumn(slot.getName()))
                .collect(Collectors.toList());
    }

    private static void checkColumnIfChange(MTMV mtmv, MTMVAnalyzeQueryInfo analyzedQueryInfo)
            throws JobException {
        List<Column> analyzedColumns = buildExpectedPhysicalSchema(mtmv, analyzedQueryInfo.getColumnDefinitions());
        List<Column> originalColumns = mtmv.getBaseSchema(true);
        if (analyzedColumns.size() != originalColumns.size()) {
            throw new JobException(String.format(
                    "column length not equals, please check whether columns of base table have changed, "
                            + "original length is: %s, current length is: %s",
                    originalColumns.size(), analyzedColumns.size()));
        }
        Plan analyzedPlan = analyzedQueryInfo.getAnalyzedPlan();
        List<Slot> analyzedUserSlots = analyzedPlan == null ? ImmutableList.of() : getAnalyzedUserSlots(analyzedPlan);
        Map<ExprId, Expression> exprDefinitions = null;
        if (!mtmv.isIvm()) {
            // Positional, as this check has always been for a plain MV: nothing lays its schema out twice,
            // so the analysed list is the stored one in order. Matching these by name is not a refinement
            // -- it is a different answer -- because a plain MV keeps the query as it was written, and an
            // MV created with column names of its own (`CREATE MATERIALIZED VIEW mv (x, y) AS SELECT a, b`)
            // persists x/y while re-analysing that query yields a/b. The change this check is for is a
            // column that disappeared or changed type, and position plus type is what detects it.
            for (int i = 0; i < originalColumns.size(); i++) {
                boolean allowLegacyDerivedTemplateDrop = false;
                if (analyzedPlan != null && i < analyzedUserSlots.size()
                        && needsLegacyDerivedCheck(originalColumns.get(i).getType(),
                                analyzedColumns.get(i).getType())) {
                    if (exprDefinitions == null) {
                        exprDefinitions = VariantType.collectExprDefinitions(analyzedPlan);
                    }
                    allowLegacyDerivedTemplateDrop = VariantType.isLegacyDerivedVariantOutput(
                            analyzedUserSlots.get(i), exprDefinitions);
                }
                if (!isTypeLike(originalColumns.get(i).getType(), analyzedColumns.get(i).getType(),
                        allowLegacyDerivedTemplateDrop)) {
                    throw new JobException(String.format(
                            "column type not same, please check whether columns of base table have changed, "
                                    + "column name is: %s, original type is: %s, current type is: %s",
                            originalColumns.get(i).getName(), originalColumns.get(i).getType().toSql(),
                            analyzedColumns.get(i).getType().toSql()));
                }
            }
            return;
        }
        // An IVM MV is matched by name, not by position. Its schema is laid out by two passes:
        // MTMVPlanUtil#applyIvmPhysicalKeyLayout puts the final key columns first when the MV is created,
        // and the analysed list comes from running that same layout again with the stored key columns as
        // its input. The two agree except for a chained IVM MV whose base tables carry row-id columns of
        // their own: the create pass derives the visible key prefix from the identity key slots, the
        // analysed one takes it from the stored keys, and the base tables' row-id columns end up in a
        // different block. Where a column sits is not part of what this check is for.
        Map<String, Column> originalByName = Maps.newHashMap();
        for (Column column : originalColumns) {
            originalByName.put(column.getName().toLowerCase(Locale.ROOT), column);
        }
        Map<String, Slot> analyzedSlotByName = null;
        for (Column analyzedColumn : analyzedColumns) {
            String lowerName = analyzedColumn.getName().toLowerCase(Locale.ROOT);
            Column originalColumn = originalByName.get(lowerName);
            if (originalColumn == null) {
                throw new JobException(String.format(
                        "column not found, please check whether columns of base table have changed, "
                                + "column name is: %s",
                        analyzedColumn.getName()));
            }
            boolean allowLegacyDerivedTemplateDrop = false;
            if (analyzedPlan != null
                    && needsLegacyDerivedCheck(originalColumn.getType(), analyzedColumn.getType())) {
                if (exprDefinitions == null) {
                    exprDefinitions = VariantType.collectExprDefinitions(analyzedPlan);
                }
                if (analyzedSlotByName == null) {
                    analyzedSlotByName = Maps.newHashMap();
                    for (Slot slot : analyzedUserSlots) {
                        analyzedSlotByName.put(slot.getName().toLowerCase(Locale.ROOT), slot);
                    }
                }
                Slot analyzedSlot = analyzedSlotByName.get(lowerName);
                allowLegacyDerivedTemplateDrop = analyzedSlot != null
                        && VariantType.isLegacyDerivedVariantOutput(analyzedSlot, exprDefinitions);
            }
            if (!isTypeLike(originalColumn.getType(), analyzedColumn.getType(),
                    allowLegacyDerivedTemplateDrop)) {
                throw new JobException(String.format(
                        "column type not same, please check whether columns of base table have changed, "
                                + "column name is: %s, original type is: %s, current type is: %s",
                        analyzedColumn.getName(), originalColumn.getType().toSql(),
                        analyzedColumn.getType().toSql()));
            }
        }
    }

    private static List<Column> buildExpectedPhysicalSchema(MTMV mtmv,
            List<ColumnDefinition> analyzedColumnDefinitions) {
        List<Column> analyzedColumns = analyzedColumnDefinitions.stream()
                .map(ColumnDefinition::translateToCatalogStyle)
                .collect(Collectors.toList());
        if (mtmv.isIvmUniqueKeysTable()) {
            // Only the unique-key model carries a sequence column, and this reads its type from the MV's
            // own schema.
            analyzedColumns.add(ColumnDefinition.newSequenceColumnDefinition(
                    DataType.fromCatalogType(mtmv.getColumn(Column.SEQUENCE_COL).getType()),
                    AggregateType.NONE).translateToCatalogStyle());
        }
        return analyzedColumns;
    }

    private static boolean needsLegacyDerivedCheck(Type storedType, Type analyzedType) {
        if (!(storedType instanceof org.apache.doris.catalog.VariantType)
                || !(analyzedType instanceof org.apache.doris.catalog.VariantType)) {
            return false;
        }
        org.apache.doris.catalog.VariantType storedVariant = (org.apache.doris.catalog.VariantType) storedType;
        org.apache.doris.catalog.VariantType analyzedVariant = (org.apache.doris.catalog.VariantType) analyzedType;
        return storedVariant.getVariantSerializeType() == TVariantSerializeType.V1
                && analyzedVariant.getVariantSerializeType() == TVariantSerializeType.V2
                && (!Objects.equals(storedVariant.getPredefinedFields(), analyzedVariant.getPredefinedFields())
                        || storedVariant.getEnableNestedGroup() != analyzedVariant.getEnableNestedGroup());
    }

    private static boolean isTypeLike(Type type, Type typeOther, boolean allowLegacyDerivedTemplateDrop) {
        if (type.isStringType()) {
            return typeOther.isStringType();
        } else if (type instanceof org.apache.doris.catalog.VariantType
                && typeOther instanceof org.apache.doris.catalog.VariantType) {
            // Storage layout knobs (serialize type, subcolumn budget, doc/sparse mode, shard count,
            // row threshold, stats size) only govern how each table shreds its own physical column;
            // they can differ across upgrades, internal reanalysis contexts, or light schema changes
            // without changing the query's logical VARIANT type.
            org.apache.doris.catalog.VariantType storedVariant = (org.apache.doris.catalog.VariantType) type;
            org.apache.doris.catalog.VariantType analyzedVariant = (org.apache.doris.catalog.VariantType) typeOther;
            if (allowLegacyDerivedTemplateDrop
                    && storedVariant.getVariantSerializeType() == TVariantSerializeType.V1
                    && analyzedVariant.getVariantSerializeType() == TVariantSerializeType.V2
                    && analyzedVariant.getPredefinedFields().isEmpty()
                    && !analyzedVariant.getEnableNestedGroup()) {
                // Pre-4.2 MVs persisted parent-column templates or NestedGroup onto derived VARIANT
                // outputs such as pruned sub-paths (stored as V1), whereas 4.2 resolves derived
                // expressions to fresh V2 defaults; direct column projections retain template checks.
                return true;
            }
            return Objects.equals(storedVariant.getPredefinedFields(), analyzedVariant.getPredefinedFields())
                    && storedVariant.getEnableNestedGroup() == analyzedVariant.getEnableNestedGroup();
        } else {
            return type.equals(typeOther);
        }
    }
}
