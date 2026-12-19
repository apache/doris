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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DebugUtil;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.analyzer.UnboundTableSink;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Sink;
import org.apache.doris.nereids.trees.plans.commands.info.DMLCommandType;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTE;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.OutputPrunable;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.thrift.TPartialUpdateNewRowPolicy;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Minimal orchestration entry point for incremental refresh.
 */
public class IvmIncrRefreshManager {
    private static final Logger LOG = LogManager.getLogger(IvmIncrRefreshManager.class);
    public static final String DEBUG_POINT_FORCE_FALLBACK_REASON =
            "IvmIncrRefreshManager.doRefresh.force_fallback_reason";

    public IvmIncrRefreshManager() {
    }

    public IvmIncrRefreshResult doRefresh(IvmIncrRefreshContext context) throws Exception {
        Objects.requireNonNull(context, "context can not be null");
        MTMV mtmv = context.getMtmv();
        Objects.requireNonNull(context.getAuditStmt(), "auditStmt can not be null");
        Objects.requireNonNull(context.getQueryIdConsumer(), "queryIdConsumer can not be null");
        String forceFallbackReason = DebugPointUtil.getDebugParamOrDefault(
                DEBUG_POINT_FORCE_FALLBACK_REASON, "reason", "");
        if (!forceFallbackReason.isEmpty()) {
            return IvmIncrRefreshResult.fallback(
                    IvmFailureReason.valueOf(forceFallbackReason), "forced by debug point");
        }
        try {
            executeInternalRefresh(context);
            return IvmIncrRefreshResult.success();
        } catch (IvmException e) {
            IvmIncrRefreshResult result = IvmIncrRefreshResult.fallback(
                    e.getFailureReason(), e.getMessage());
            LOG.warn("IVM refresh fell back for mv={}, result={}", mtmv.getName(), result, e);
            return result;
        } catch (Exception e) {
            String detail = Util.getRootCauseMessage(e);
            Optional<IvmFailureReason> failureReason = IvmFailureClassifier.classifyExecutionFailure(detail);
            if (failureReason.isEmpty()) {
                throw e;
            }
            IvmIncrRefreshResult result = IvmIncrRefreshResult.fallback(failureReason.get(), detail);
            LOG.warn("IVM execution guard fell back for mv={}, result={}", mtmv.getName(), result, e);
            return result;
        } finally {
            context.getQueryIdConsumer().accept(DebugUtil.printId(context.getConnectContext().queryId()));
        }
    }

    @VisibleForTesting
    void executeInternalRefresh(IvmIncrRefreshContext context) throws Exception {
        MTMV mtmv = context.getMtmv();
        StatementContext statementContext = new StatementContext(
                context.getConnectContext(), new OriginStatement(mtmv.getQuerySql(), 0));
        // SET_VAR hints are applied while parsing the MV query, before executeCommand runs.
        context.getConnectContext().setStatementContext(statementContext);
        // The delta may only read the base partitions the MV's partition definition keeps. A base
        // partition outside that set, expired by partition_sync_limit, would otherwise still be
        // read through the delta and the join-opposite snapshot, and its rows would have no MV
        // partition to land in. A base partition inside the set stays readable even when its MV
        // partition is not there yet, so that the refresh still reports the missing partition and
        // recovers it by syncing.
        Map<BaseTableInfo, Set<Long>> scopePartitionIds =
                MTMVPartitionUtil.generateRelatedBasePartitionIds(mtmv).orElse(Collections.emptyMap());
        statementContext.setIvmRewriteContext(
                Optional.of(IvmRewriteContext.incremental(mtmv, scopePartitionIds)));
        // Excluded trigger tables do not produce delta and must not be validated for
        // changelog / key-type support during the incremental analyze.
        statementContext.setExcludedTriggerTables(mtmv.getExcludedTriggerTables());
        InsertIntoTableCommand command = buildInsertCommand(mtmv);
        MTMVPlanUtil.executeCommand(context.getConnectContext(), command,
                statementContext, context.getAuditStmt(), context.getExecutorConsumer());
    }

    @VisibleForTesting
    public InsertIntoTableCommand buildInsertCommand(MTMV mtmv) {
        return buildInsertCommand(parseInsertQueryPlan(mtmv), mtmv);
    }

    /**
     * Build the result-producing query for REFRESH ... INCREMENTAL WITH DRY RUN.
     */
    public LogicalPlan buildQueryPlan(MTMV mtmv) {
        return new UnboundResultSink<>(parseInsertQueryPlan(mtmv));
    }

    @VisibleForTesting
    InsertIntoTableCommand buildInsertCommand(LogicalPlan queryPlan, MTMV mtmv) {
        Objects.requireNonNull(queryPlan, "queryPlan can not be null");
        Objects.requireNonNull(mtmv, "mtmv can not be null");
        List<String> sinkColumns = mtmv.getInsertedColumnNames();
        List<String> mvNameParts = ImmutableList.of(
                InternalCatalog.INTERNAL_CATALOG_NAME,
                mtmv.getQualifiedDbName(),
                mtmv.getName());
        UnboundTableSink<LogicalPlan> sink = new UnboundTableSink<>(
                mvNameParts, sinkColumns, ImmutableList.of(),
                false, ImmutableList.of(), false,
                TPartialUpdateNewRowPolicy.APPEND, DMLCommandType.INSERT,
                Optional.empty(), Optional.empty(), queryPlan);
        return new InsertIntoTableCommand(sink, Optional.empty(), Optional.empty(), Optional.empty());
    }

    private LogicalPlan parseInsertQueryPlan(MTMV mtmv) {
        Plan plan = new NereidsParser().parseSingle(mtmv.getQuerySql());
        if (plan instanceof Sink) {
            plan = plan.child(0);
        }
        if (!mtmv.isIvmAppendOnlyDupTable()) {
            plan = bindGeneratedOutputNames(plan, mtmv);
        }
        return (LogicalPlan) plan;
    }

    private Plan bindGeneratedOutputNames(Plan query, MTMV mtmv) {
        if (query instanceof LogicalSelectHint || query instanceof LogicalCTE) {
            return query.withChildren(child -> bindGeneratedOutputNames(child, mtmv));
        }
        if (!(query instanceof OutputPrunable)) {
            return query;
        }
        OutputPrunable projection = (OutputPrunable) query;
        List<NamedExpression> outputs = projection.getOutputs();
        if (outputs.stream().noneMatch(IvmIncrRefreshManager::hasGeneratedName)) {
            return query;
        }
        List<Column> visibleColumns = mtmv.getBaseSchema(false);
        List<NamedExpression> renamed = new ArrayList<>(outputs);
        for (int index = 0; index < outputs.size(); index++) {
            NamedExpression output = outputs.get(index);
            if (hasGeneratedName(output)) {
                renamed.set(index, new UnboundAlias(output.child(0), visibleColumns.get(index).getName()));
            }
        }
        return projection.pruneOutputs(renamed);
    }

    private static boolean hasGeneratedName(NamedExpression output) {
        return output instanceof UnboundAlias && ((UnboundAlias) output).isNameFromChild();
    }
}
