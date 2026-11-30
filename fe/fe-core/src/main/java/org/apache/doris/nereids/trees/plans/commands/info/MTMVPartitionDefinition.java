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
// This file is copied from
// https://github.com/apache/impala/blob/branch-2.9.0/fe/src/main/java/org/apache/impala/Expr.java
// and modified by Doris

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToSqlVisitor;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.ToSqlParams;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.mtmv.BaseColInfo;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVPartitionExprFactory;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.mtmv.MTMVUtil;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.rules.exploration.mv.MaterializedViewUtils;
import org.apache.doris.nereids.rules.exploration.mv.PartitionIncrementMaintainer;
import org.apache.doris.nereids.rules.exploration.mv.RelatedTableInfo;
import org.apache.doris.nereids.rules.exploration.mv.RelatedTableInfo.RelatedTableColumnInfo;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DateTrunc;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.types.DataType;

import com.google.common.collect.Lists;

import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * MTMVPartitionDefinition
 */
public class MTMVPartitionDefinition {
    public static final String PARTITION_BY_FUNCTION_NAME = "date_trunc";
    private MTMVPartitionType partitionType;
    private String partitionCol;
    private Expression functionCallExpression;
    private MTMVPartitionInfo storedPartitionInfo;
    private int storedPartitionColumnIndex = -1;

    /** Use the stored MV partition name and its position in the physical column list. */
    public static MTMVPartitionDefinition forReanalysis(MTMVPartitionInfo storedPartitionInfo, List<Column> columns) {
        MTMVPartitionDefinition definition = new MTMVPartitionDefinition();
        definition.partitionType = storedPartitionInfo.getPartitionType();
        definition.partitionCol = storedPartitionInfo.getPartitionCol();
        definition.storedPartitionInfo = storedPartitionInfo;
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).getName().equalsIgnoreCase(definition.partitionCol)) {
                definition.storedPartitionColumnIndex = i;
                break;
            }
        }
        return definition;
    }

    /**
     * analyzeAndTransferToMTMVPartitionInfo
     *
     * @param planner planner
     * @return MTMVPartitionInfo
     */
    public MTMVPartitionInfo analyzeAndTransferToMTMVPartitionInfo(NereidsPlanner planner) {
        if (partitionType == MTMVPartitionType.SELF_MANAGE) {
            return new MTMVPartitionInfo(partitionType);
        }
        if (partitionType == MTMVPartitionType.EXPR && storedPartitionInfo != null) {
            return reanalyzeExpressionPartition(planner);
        }
        return analyzePartition(planner, functionCallExpression);
    }

    private MTMVPartitionInfo analyzePartition(NereidsPlanner planner, Expression functionCallExpression) {
        String partitionColName;
        String timeUnit;
        if (this.partitionType == MTMVPartitionType.EXPR) {
            if (functionCallExpression instanceof UnboundFunction && PARTITION_BY_FUNCTION_NAME
                    .equalsIgnoreCase(((UnboundFunction) functionCallExpression).getName())) {
                partitionColName = functionCallExpression.getArgument(0) instanceof UnboundSlot
                        ? ((UnboundSlot) functionCallExpression.getArgument(0)).getName() : null;
                timeUnit = functionCallExpression.getArguments().get(1).isLiteral()
                        ? ((Literal) functionCallExpression.getArgument(1)).getStringValue() : null;
            } else {
                throw new AnalysisException(
                        "unsupported auto partition expr " + functionCallExpression.toString());
            }
        } else {
            partitionColName = this.partitionCol;
            timeUnit = null;
        }
        return buildPartitionInfo(partitionColName, findRelatedTables(planner, partitionColName, timeUnit, null));
    }

    private MTMVPartitionInfo reanalyzeExpressionPartition(NereidsPlanner planner) {
        Expr storedExpression = storedPartitionInfo.getExpr();
        AnalysisException legacyFailure;
        try {
            Expression oldDefinition = new NereidsParser().parseExpression(
                    storedExpression.accept(ExprToSqlVisitor.INSTANCE, ToSqlParams.WITH_TABLE));
            MTMVPartitionInfo analyzed = analyzePartition(planner, oldDefinition);
            if (MTMVPlanUtil.checkMTMVPartitionInfoLike(storedPartitionInfo, analyzed)) {
                return analyzed;
            }
            legacyFailure = new AnalysisException(String.format("async materialized view partition info changed,"
                    + " analyzed: %s, original: %s", analyzed.toInfoString(), storedPartitionInfo.toInfoString()));
        } catch (AnalysisException e) {
            legacyFailure = e;
        }

        // An explicit MV column list names physical columns by position.
        if (!isStoredPartitionOutput(planner.getRewrittenPlan().getOutput())) {
            throw new AnalysisException("MV partition alias does not match the stored output position: "
                    + partitionCol, legacyFailure);
        }
        // Refresh can disable rules that removed an unsafe operator from the unrestricted rewritten query.
        if (!PartitionIncrementMaintainer.supportsAliasReanalysis(planner.getAnalyzedPlan())
                || !PartitionIncrementMaintainer.supportsAliasReanalysis(planner.getRewrittenPlan())) {
            throw new AnalysisException("Unable to recover the stored partition lineage for " + partitionCol
                    + " through an unsupported query plan", legacyFailure);
        }

        // Old metadata has a single inferred unit. Recover through the output only when every tracked
        // expression and the complete set of sources agree with the stored partition mapping.
        String unit = ((FunctionCallExpr) storedExpression).getParams().exprs().get(1).getStringValue();
        // FE and BE calculate WEEK boundaries differently for civil dates early in year zero.
        if ("week".equalsIgnoreCase(unit)) {
            throw new AnalysisException("Unable to recover the stored partition lineage for WEEK partitions",
                    legacyFailure);
        }
        Set<BaseColInfo> storedSources = new HashSet<>(storedPartitionInfo.getPctInfos());
        Predicate<RelatedTableColumnInfo> matchesUnit = info -> isCivilDate(info) && hasTruncationUnit(info, unit);
        RelatedTableInfo recovered = findRelatedTables(planner, partitionCol, null, matchesUnit);
        if (!recovered.isPctPossible()) {
            // A bare date output needs the explicit rollup stored in the metadata.
            RelatedTableInfo bare = findRelatedTables(planner, partitionCol, null, info ->
                    isCivilDate(info) && info.getPartitionExpression().map(Slot.class::isInstance).orElse(true));
            if (bare.isPctPossible()) {
                recovered = findRelatedTables(planner, partitionCol, unit, matchesUnit);
            }
        }
        if (!recovered.isPctPossible()) {
            throw new AnalysisException("Unable to recover the stored partition lineage for " + partitionCol
                    + ": " + recovered.getFailReason(), legacyFailure);
        }
        MTMVPartitionInfo analyzed = buildPartitionInfo(partitionCol, recovered);
        if (!storedSources.equals(new HashSet<>(analyzed.getPctInfos()))) {
            throw new AnalysisException("Recovered partition sources differ from the stored sources for "
                    + partitionCol, legacyFailure);
        }
        return analyzed;
    }

    private boolean isStoredPartitionOutput(List<Slot> queryOutput) {
        for (int i = 0; i < queryOutput.size(); i++) {
            if (queryOutput.get(i).getName().equalsIgnoreCase(partitionCol)) {
                return i == storedPartitionColumnIndex;
            }
        }
        return false;
    }

    private static boolean isCivilDate(RelatedTableColumnInfo info) {
        // TIMESTAMPTZ truncates at local boundaries in SQL and at UTC boundaries in partition metadata.
        DataType type = info.getPartitionNamedExpression().getDataType();
        return type.isDateType() || type.isDateV2Type() || type.isDateTimeType() || type.isDateTimeV2Type();
    }

    private static boolean hasTruncationUnit(RelatedTableColumnInfo info, String expectedUnit) {
        Expression expression = info.getPartitionExpression().orElse(null);
        if (expression instanceof DateTrunc) {
            DateTrunc trunc = (DateTrunc) expression;
            Expression unit = trunc.getArgument(1 - trunc.getMonotonicFunctionChildIndex());
            return unit instanceof Literal && expectedUnit.equalsIgnoreCase(((Literal) unit).getStringValue());
        }
        return false;
    }

    private static RelatedTableInfo findRelatedTables(NereidsPlanner planner, String column, String timeUnit,
            Predicate<RelatedTableColumnInfo> partitionLineageCheck) {
        CascadesContext cascadesContext = planner.getCascadesContext();
        return MaterializedViewUtils.getRelatedTableInfos(column, timeUnit, planner.getRewrittenPlan(),
                cascadesContext, partitionLineageCheck);
    }

    private MTMVPartitionInfo buildPartitionInfo(String partitionColName, RelatedTableInfo relatedTableInfo) {
        MTMVPartitionInfo mtmvPartitionInfo = new MTMVPartitionInfo(partitionType, partitionColName);
        fillPctInfos(relatedTableInfo, mtmvPartitionInfo);
        if (this.partitionType == MTMVPartitionType.EXPR) {
            try {
                MTMVPartitionExprFactory.getExprService(mtmvPartitionInfo.getExpr()).analyze(mtmvPartitionInfo);
            } catch (org.apache.doris.common.AnalysisException e) {
                throw new AnalysisException(e.getMessage(), e);
            }
        }
        return mtmvPartitionInfo;
    }

    private void fillPctInfos(RelatedTableInfo relatedTableInfo, MTMVPartitionInfo mtmvPartitionInfo) {
        if (!relatedTableInfo.isPctPossible()) {
            throw new AnalysisException(String.format("Unable to find a suitable base table for partitioning,"
                    + " the fail reason is %s", relatedTableInfo.getFailReason()));
        }
        List<RelatedTableColumnInfo> tableColumnInfos = relatedTableInfo.getTableColumnInfos();
        List<BaseColInfo> pctInfos = Lists.newArrayList();
        for (RelatedTableColumnInfo tableColumnInfo : tableColumnInfos) {
            String columnStr = tableColumnInfo.getColumnStr();
            BaseTableInfo tableInfo = tableColumnInfo.getTableInfo();
            BaseColInfo baseColInfo = new BaseColInfo(columnStr, tableInfo);
            pctInfos.add(baseColInfo);
            Optional<Expression> partitionExpression = tableColumnInfo.getPartitionExpression();
            if (partitionExpression.isPresent() && partitionExpression.get().getExpressionName()
                    .equalsIgnoreCase(PARTITION_BY_FUNCTION_NAME)) {
                DateTrunc dateTrunc = (DateTrunc) partitionExpression.get();
                List<Pair<Integer, Expr>> paramPairs = convertDateTruncToLegacyArguments(dateTrunc.children());
                List<Expr> params = paramPairs.stream()
                        .sorted(Comparator.comparingInt(Pair::key))
                        .map(Pair::value)
                        .collect(Collectors.toList());
                mtmvPartitionInfo.setExpr(new FunctionCallExpr(dateTrunc.getName(), params, false));
                mtmvPartitionInfo.setPartitionType(MTMVPartitionType.EXPR);
                this.partitionType = MTMVPartitionType.EXPR;
            }

        }
        if (pctInfos.isEmpty()) {
            throw new AnalysisException(
                    "Unable to find a suitable base table for partitioning,the fail reason is pctInfosSet.size() is 0");
        }
        MTMVRelatedTableIf relatedTable = MTMVUtil.getRelatedTable(pctInfos.get(0).getTableInfo());
        PartitionType relatedTablePartitionType = relatedTable.getPartitionType(
                MvccUtil.getSnapshotFromContext(relatedTable));
        if (pctInfos.size() > 1) {
            // check all partition type of pct table is same
            for (BaseColInfo baseColInfo : pctInfos) {
                MTMVRelatedTableIf pctTable = MTMVUtil.getRelatedTable(baseColInfo.getTableInfo());
                PartitionType partitionType = pctTable.getPartitionType(
                        MvccUtil.getSnapshotFromContext(pctTable));
                if (!partitionType.equals(relatedTablePartitionType)) {
                    throw new AnalysisException("partition type of multi pctTables must be same, pctInfos:" + pctInfos);
                }
            }
        }
        if (relatedTablePartitionType.equals(PartitionType.RANGE)) {
            for (BaseColInfo baseColInfo : pctInfos) {
                MTMVRelatedTableIf pctTable = MTMVUtil.getRelatedTable(baseColInfo.getTableInfo());
                List<Column> partitionColumns = pctTable.getPartitionColumns(MvccUtil.getSnapshotFromContext(pctTable));
                if (partitionColumns.size() != 1) {
                    throw new AnalysisException(String.format(
                            "only List PartitionType support multi columns partition, "
                                    + "but [%s] have [%s] partitionColumns.",
                            baseColInfo.getTableInfo(), partitionColumns.size()));
                }
            }
        }
        // for compatible
        mtmvPartitionInfo.setRelatedCol(pctInfos.get(0).getColName());
        mtmvPartitionInfo.setRelatedTable(pctInfos.get(0).getTableInfo());
        mtmvPartitionInfo.setPctInfos(pctInfos);
    }

    private static List<Pair<Integer, Expr>> convertDateTruncToLegacyArguments(List<Expression> children) {
        return children.stream().map(MTMVPartitionDefinition::convertToLegacyRecursion).collect(Collectors.toList());
    }

    private static Pair<Integer, Expr> convertToLegacyRecursion(Expression expression) {
        if (expression instanceof Slot) {
            return Pair.of(1, new SlotRef(null, ((Slot) expression).getName()));
        } else if (expression instanceof Literal) {
            return Pair.of(2, new StringLiteral(((Literal) expression).getStringValue()));
        } else if (expression instanceof Cast) {
            // mv partition roll up only need the slot in cast
            return convertToLegacyRecursion(((Cast) expression).child());
        } else {
            throw new AnalysisException("unsupported argument " + expression.toString());
        }
    }

    public MTMVPartitionType getPartitionType() {
        return partitionType;
    }

    public void setPartitionType(MTMVPartitionType partitionType) {
        this.partitionType = partitionType;
    }

    public String getPartitionCol() {
        return partitionCol;
    }

    public void setPartitionCol(String partitionCol) {
        this.partitionCol = partitionCol;
    }

    public Expression getFunctionCallExpression() {
        return functionCallExpression;
    }

    public void setFunctionCallExpression(Expression functionCallExpression) {
        this.functionCallExpression = functionCallExpression;
    }
}
