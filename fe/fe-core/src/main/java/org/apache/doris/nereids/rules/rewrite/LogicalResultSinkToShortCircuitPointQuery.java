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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.datasource.doris.RemoteOlapTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.types.coercion.ComplexDataType;
import org.apache.doris.qe.ConnectContext;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;

import java.util.List;
import java.util.Set;

/**
 * short circuit query optimization
 * pattern : select xxx from tbl where key = ?
 */
public class LogicalResultSinkToShortCircuitPointQuery implements RewriteRuleFactory {

    private Expression removeCast(Expression expression) {
        if (expression instanceof Cast) {
            return expression.child(0);
        }
        return expression;
    }

    private boolean filterMatchShortCircuitCondition(LogicalFilter<LogicalOlapScan> filter) {
        return filter.getConjuncts().stream().allMatch(
                // all conjuncts match with pattern `key = ?`
                expression -> (expression instanceof EqualTo)
                        && (removeCast(expression.child(0)).isKeyColumnFromTable()
                        || (expression.child(0) instanceof SlotReference
                        && ((SlotReference) expression.child(0)).getName().equals(Column.DELETE_SIGN)))
                        && expression.child(1).isLiteral());
    }

    @VisibleForTesting
    boolean scanMatchShortCircuitCondition(LogicalOlapScan olapScan) {
        ConnectContext connectContext = ConnectContext.get();
        if (!connectContext.getSessionVariable().isEnableShortCircuitQuery()) {
            return false;
        }
        // A protocol whose client pulls the result from the backend has no result to pull for a
        // short circuit (see FlightProtocolAdapter.supportsShortCircuitPointQuery). This has to be
        // decided here at plan time rather than when picking the executor: OlapScanNode.computeTabletInfo
        // and several rewrite and property rules read StatementContext.isShortCircuitQuery() while
        // building the plan. See #67368.
        if (!connectContext.getProtocolAdapter().supportsShortCircuitPointQuery()) {
            return false;
        }
        // Lazy point-query pruning does not preserve explicit PARTITION/TABLET restrictions.
        // Keep these queries on the normal execution path so the physical scan enforces them.
        if (!olapScan.getManuallySpecifiedPartitions().isEmpty()
                || !olapScan.getManuallySpecifiedTabletIds().isEmpty()) {
            return false;
        }
        OlapTable olapTable = olapScan.getTable();
        // Remote Doris metadata refresh replaces the RemoteOlapTable instance. A prepared context retains the old
        // instance, so its table-local topology version cannot observe remote partition changes.
        if (olapTable instanceof RemoteOlapTable) {
            return false;
        }
        if (olapTable.hasVariantColumns() || olapTable.hasRowTtl()) {
            return false;
        }
        if (!olapTable.getEnableLightSchemaChange() || !olapTable.getEnableUniqueKeyMergeOnWrite()
                || !olapTable.storeRowColumn()) {
            return false;
        }
        // The point query executor only fills visible key columns from the predicates, so a table
        // with hidden key columns (unique-key IVM MVs carry __DORIS_IVM_ROW_ID_COL__) cannot build
        // a complete BE key.
        return olapTable.getBaseSchema(true).stream().noneMatch(column -> column.isKey() && !column.isVisible());
    }

    private boolean supportsProjection(Set<Slot> slots) {
        // Row-store blobs can predate a nested schema change. Check input columns, since even
        // a scalar result can decode an old layout. Binary aggregate states have no nested fields.
        for (Slot slot : slots) {
            if (!(slot instanceof SlotReference)) {
                return false;
            }
            SlotReference ref = (SlotReference) slot;
            if (!ref.isVisible() || ref.hasSubColPath() || ref.getDataType() instanceof ComplexDataType
                    || ref.getOriginalColumn().map(c -> c.getType().isComplexType()).orElse(false)) {
                return false;
            }
        }
        return true;
    }

    // set short circuit flag and return the original plan
    private Plan shortCircuit(Plan root, OlapTable olapTable,
                Set<Expression> conjuncts, StatementContext statementContext) {
        // All key columns in conjuncts
        Set<String> colNames = Sets.newHashSet();
        for (Expression expr : conjuncts) {
            SlotReference slot = ((SlotReference) removeCast((expr.child(0))));
            if (slot.isKeyColumnFromTable()) {
                colNames.add(slot.getName());
            }
        }
        // set short circuit flag and modify nothing to the plan
        if (olapTable.getBaseSchemaKeyColumns().size() <= colNames.size()) {
            statementContext.setShortCircuitQuery(true);
        }
        return root;
    }

    @Override
    public List<Rule> buildRules() {
        return ImmutableList.of(
                RuleType.SHOR_CIRCUIT_POINT_QUERY.build(
                        logicalResultSink(logicalProject(logicalFilter(logicalOlapScan()
                            .when(this::scanMatchShortCircuitCondition)
                    ).when(this::filterMatchShortCircuitCondition))
                        .when(project -> supportsProjection(project.getInputSlots())
                                && project.getProjects().stream().noneMatch(expr -> expr.anyMatch(
                                        e -> e instanceof Match && ((Match) e).getOptions() != null))))
                        .thenApply(ctx -> {
                            return shortCircuit(ctx.root, ctx.root.child().child().child().getTable(),

                                        ctx.root.child().child().getConjuncts(), ctx.statementContext);
                        })),
                RuleType.SHOR_CIRCUIT_POINT_QUERY.build(
                        logicalResultSink(logicalFilter(logicalOlapScan()
                                .when(this::scanMatchShortCircuitCondition)
                        ).when(this::filterMatchShortCircuitCondition))
                                .when(sink -> supportsProjection(sink.getInputSlots()))
                                .thenApply(ctx -> {
                                    return shortCircuit(ctx.root, ctx.root.child().child().getTable(),
                                            ctx.root.child().getConjuncts(), ctx.statementContext);
                                }))
        );
    }
}
