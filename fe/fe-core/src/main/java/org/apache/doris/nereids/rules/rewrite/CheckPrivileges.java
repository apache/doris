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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.ExternalView;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.SqlCacheContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.rules.analysis.UserAuthentication;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.table.TableValuedFunction;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalView;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;
import org.roaringbitmap.RoaringBitmap;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * CheckPrivileges
 *
 * The privChecked flag is on StatementContext to support view permission passthrough:
 * when InlineLogicalView expands a view, the outer CheckPrivileges has already verified
 * the view-level permission, so the inner tables should not be re-checked.
 *
 * For CTEs, since LogicalCTEConsumer is a leaf node and the producer subtree is not
 * traversed by ColumnPruning, we override visitLogicalCTEConsumer to explicitly
 * traverse the producer plan and check privileges on its tables.
 */
public class CheckPrivileges extends ColumnPruning {
    private JobContext jobContext;
    private final Set<CTEId> checkedCteIds = new HashSet<>();

    public CheckPrivileges() {
        // Authorization precedes scan elimination and must preserve its historical column requirements.
        super(false);
    }

    @Override
    public Plan rewriteRoot(Plan plan, JobContext jobContext) {
        StatementContext stmtCtx = jobContext.getCascadesContext().getStatementContext();
        if (stmtCtx.isPrivChecked()) {
            return plan;
        }
        this.jobContext = jobContext;
        super.rewriteRoot(plan, jobContext);
        stmtCtx.setPrivChecked(true);
        // don't rewrite plan, because Reorder expect no LogicalProject on LogicalJoin
        return plan;
    }

    @Override
    public Plan visitLogicalView(LogicalView<? extends Plan> view, PruneContext context) {
        checkColumnPrivileges(view.getView(), computeUsedColumns(view, context.requiredSlotsIds));

        if (view.getView() instanceof ExternalView external && external.usesInvokerPrivileges()) {
            return super.visitLogicalView(view, context);
        }
        // Internal views and legacy connector views keep their existing privilege contract.
        return view;
    }

    @Override
    public Plan visitLogicalTVFRelation(LogicalTVFRelation tvfRelation, PruneContext context) {
        TableValuedFunction tvf = tvfRelation.getFunction();
        tvf.checkAuth(jobContext.getCascadesContext().getConnectContext());
        return super.visitLogicalTVFRelation(tvfRelation, context);
    }

    @Override
    public Plan visitLogicalRelation(LogicalRelation relation, PruneContext context) {
        if (relation instanceof LogicalCatalogRelation) {
            TableIf table = ((LogicalCatalogRelation) relation).getTable();
            StatementContext stmtCtx = jobContext.getCascadesContext().getStatementContext();
            if (stmtCtx.isIvmMTMVRewrite()) {
                if (table instanceof OlapTableStreamWrapper) {
                    table = ((OlapTableStreamWrapper) table).getBaseTable();
                } else if (table instanceof MTMV && table.getId() == stmtCtx.getMtmvRefreshTargetId()) {
                    // Aggregate IVM refresh injects an internal self-read of the target MV's aggregate state;
                    // the refresh target already passed its CREATE privilege check at the command entry.
                    return super.visitLogicalRelation(relation, context);
                }
            }
            checkColumnPrivileges(table, computeUsedColumns(relation, context.requiredSlotsIds));
        }
        return super.visitLogicalRelation(relation, context);
    }

    @Override
    public Plan visitLogicalCTEConsumer(LogicalCTEConsumer consumer, PruneContext context) {
        CTEId cteId = consumer.getCteId();
        StatementContext stmtCtx = jobContext.getCascadesContext().getStatementContext();
        Plan producerPlan = stmtCtx.getCteProducerByCteId(cteId);
        if (producerPlan != null && checkedCteIds.add(cteId)) {
            PruneContext producerContext = new PruneContext(
                    null, producerPlan.getOutputExprIdBitSet(), ImmutableList.of(), true);
            producerPlan.accept(this, producerContext);
        }
        return super.visitLogicalCTEConsumer(consumer, context);
    }

    private Set<String> computeUsedColumns(Plan plan, RoaringBitmap requiredSlotIds) {
        List<Slot> outputs = plan.getOutput();
        Map<Integer, Slot> idToSlot = new LinkedHashMap<>(outputs.size());
        for (Slot output : outputs) {
            idToSlot.putIfAbsent(output.getExprId().asInt(), output);
        }

        Set<String> usedColumns = Sets.newLinkedHashSetWithExpectedSize(idToSlot.size());
        for (Integer requiredSlotId : requiredSlotIds) {
            Slot slot = idToSlot.get(requiredSlotId);
            if (slot != null) {
                // don't check privilege for hidden column, e.g. __DORIS_DELETE_SIGN__
                if (slot instanceof SlotReference && ((SlotReference) slot).getOriginalColumn().isPresent()
                        && !((SlotReference) slot).getOriginalColumn().get().isVisible()) {
                    continue;
                }
                usedColumns.add(slot.getName());
            }
        }
        return usedColumns;
    }

    private void checkColumnPrivileges(TableIf table, Set<String> usedColumns) {
        CascadesContext cascadesContext = jobContext.getCascadesContext();
        ConnectContext connectContext = cascadesContext.getConnectContext();
        try {
            UserAuthentication.checkPermission(table, connectContext, usedColumns);
        } catch (UserException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
        StatementContext statementContext = cascadesContext.getStatementContext();
        Optional<SqlCacheContext> sqlCacheContext = statementContext.getSqlCacheContext();
        if (sqlCacheContext.isPresent()) {
            sqlCacheContext.get().addCheckPrivilegeTablesOrViews(table, usedColumns);
        }
    }
}
