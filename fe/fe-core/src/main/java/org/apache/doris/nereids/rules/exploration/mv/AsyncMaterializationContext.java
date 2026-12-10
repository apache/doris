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

package org.apache.doris.nereids.rules.exploration.mv;

import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Id;
import org.apache.doris.common.Pair;
import org.apache.doris.mtmv.MTMVCache;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.exploration.mv.mapping.ExpressionMapping;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NonNullable;
import org.apache.doris.nereids.trees.plans.ObjectId;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PreAggStatus;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.Relation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCatalogRelation;
import org.apache.doris.nereids.util.Utils;
import org.apache.doris.statistics.model.Statistics;

import com.google.common.collect.Multimap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Async context for query rewrite by materialized view
 */
public class AsyncMaterializationContext extends MaterializationContext {

    private static final Logger LOG = LogManager.getLogger(AsyncMaterializationContext.class);
    private final MTMV mtmv;
    private Map<MTMVRelatedTableIf, Map<String, Set<String>>> partitionMultiFlatMap;
    private final Map<List<String>, Set<String>> coveredQueryUsedBaseTablePartitionMap = new HashMap<>();

    /**
     * MaterializationContext, this contains necessary info for query rewriting by mv
     */
    public AsyncMaterializationContext(MTMV mtmv, Plan mvPlan, Plan mvOriginalPlan, List<Table> baseTables,
            List<Table> baseViews, CascadesContext cascadesContext, StructInfo structInfo) {
        super(mvPlan, mvOriginalPlan, cascadesContext, structInfo);
        this.mtmv = mtmv;
    }

    public MTMV getMtmv() {
        return mtmv;
    }

    @Override
    public void tryGenerateScanPlan(CascadesContext cascadesContext) {
        super.tryGenerateScanPlan(cascadesContext);
        if (!isAvailable()) {
            return;
        }
        Multimap<Expression, Expression> mapping = shuttledExprToScanExprMapping.getExpressionMapping();
        for (Expression expression : planOutputShuttledExpressions) {
            if (!(expression instanceof NonNullable) || !(expression.child(0) instanceof SlotReference)
                    || mapping.containsKey(expression.child(0))) {
                continue;
            }
            // A successful non_nullable(slot) materialization preserves the slot's values. This
            // mapping is local to the MV and does not make the source column globally non-nullable.
            for (Expression target : mapping.get(expression)) {
                if (!target.nullable() && target.getDataType().equals(expression.child(0).getDataType())) {
                    mapping.put(expression.child(0), target);
                    break;
                }
            }
        }
    }

    @Override
    Plan doGenerateScanPlan(CascadesContext cascadesContext) {
        return MaterializedViewUtils.generateMvScanPlan(this.mtmv, this.mtmv.getBaseIndexId(),
                this.mtmv.getPartitionIds(), PreAggStatus.on(), cascadesContext);
    }

    @Override
    public List<String> generateMaterializationIdentifier() {
        if (super.identifier == null) {
            super.identifier = MaterializationContext.generateMaterializationIdentifier(mtmv, null);
        }
        return super.identifier;
    }

    @Override
    String getStringInfo() {
        StringBuilder failReasonBuilder = new StringBuilder("[").append("\n");
        for (Map.Entry<ObjectId, Collection<Pair<String, String>>> reasonEntry : this.failReason.asMap().entrySet()) {
            failReasonBuilder
                    .append("\n")
                    .append("ObjectId : ").append(reasonEntry.getKey()).append(".\n");
            for (Pair<String, String> reason : reasonEntry.getValue()) {
                failReasonBuilder.append("Summary : ").append(reason.key()).append(".\n")
                        .append("Reason : ").append(reason.value()).append(".\n");
            }
        }
        failReasonBuilder.append("\n").append("]");
        return Utils.toSqlString("MaterializationContext[" + generateMaterializationIdentifier() + "]",
                "rewriteSuccess", this.success,
                "failReason", failReasonBuilder.toString());
    }

    @Override
    public Optional<Pair<Id, Statistics>> getPlanStatistics(CascadesContext cascadesContext) {
        MTMVCache mtmvCache;
        try {
            mtmvCache = mtmv.getOrGenerateCache(cascadesContext.getConnectContext());
        } catch (Exception e) {
            LOG.warn(String.format("get mv plan statistics fail, materialization qualifier is %s",
                    generateMaterializationIdentifier()), e);
            return Optional.empty();
        }
        if (mtmvCache == null) {
            return Optional.empty();
        }
        RelationId relationId = null;
        Optional<LogicalOlapScan> logicalOlapScan = this.getScanPlan(null, cascadesContext)
                .collectFirst(LogicalOlapScan.class::isInstance);
        if (logicalOlapScan.isPresent()) {
            relationId = logicalOlapScan.get().getRelationId();
        }
        return Optional.of(Pair.of(relationId, normalizeStatisticsColumnExpression(mtmvCache.getStatistics())));
    }

    @Override
    boolean isFinalChosen(Relation relation) {
        if (!(relation instanceof PhysicalCatalogRelation)) {
            return false;
        }
        if (!(((PhysicalCatalogRelation) relation).getTable() instanceof MTMV)) {
            return false;
        }
        return ((PhysicalCatalogRelation) relation).getTable().getFullQualifiers().equals(
                this.generateMaterializationIdentifier()
        );
    }

    @Override
    public Plan getScanPlan(StructInfo queryInfo, CascadesContext cascadesContext) {
        super.getScanPlan(queryInfo, cascadesContext);
        return scanPlan;
    }

    public List<Table> getBaseTables() {
        return baseTables;
    }

    public List<Table> getBaseViews() {
        return baseViews;
    }

    public ExpressionMapping getShuttledExprToScanExprMapping() {
        return shuttledExprToScanExprMapping;
    }

    public boolean isAvailable() {
        return available;
    }

    public Plan getPlan() {
        return plan;
    }

    public Multimap<ObjectId, Pair<String, String>> getFailReason() {
        return failReason;
    }

    public boolean isEnableRecordFailureDetail() {
        return enableRecordFailureDetail;
    }

    public void setSuccess(boolean success) {
        this.success = success;
        this.failReason.clear();
    }

    public StructInfo getStructInfo() {
        return structInfo;
    }

    public boolean isSuccess() {
        return success;
    }

    /**
     * Calculate partition mappings and cache
     */
    public Map<MTMVRelatedTableIf, Map<String, Set<String>>> calculatePartitionMappings(
            Map<List<String>, Set<String>> queryUsedBaseTablePartitionMap) throws AnalysisException {
        Map<List<String>, Set<String>> effectiveQueryUsedBaseTablePartitionMap
                = mtmv.getEffectiveQueryUsedBaseTablePartitionMap(queryUsedBaseTablePartitionMap);
        Set<MTMVRelatedTableIf> pctTables = mtmv.getMvPartitionInfo().getPctTables();
        if (isPartitionMappingsCovered(effectiveQueryUsedBaseTablePartitionMap, pctTables)) {
            return partitionMultiFlatMap;
        }
        if (partitionMultiFlatMap == null) {
            partitionMultiFlatMap = new HashMap<>();
        }
        Map<String, Map<MTMVRelatedTableIf, Set<String>>> partitionMultiMap
                = this.mtmv.calculatePartitionMappings(queryUsedBaseTablePartitionMap);
        for (Map.Entry<String, Map<MTMVRelatedTableIf, Set<String>>> entry : partitionMultiMap.entrySet()) {
            String partitionKey = entry.getKey();
            Map<MTMVRelatedTableIf, Set<String>> tableMap = entry.getValue();
            for (Map.Entry<MTMVRelatedTableIf, Set<String>> tableEntry : tableMap.entrySet()) {
                MTMVRelatedTableIf table = tableEntry.getKey();
                Set<String> set = tableEntry.getValue();
                partitionMultiFlatMap
                        .computeIfAbsent(table, k -> new HashMap<>())
                        .computeIfAbsent(partitionKey, k -> new HashSet<>())
                        .addAll(set);
            }
        }
        mergeCoveredPartitions(effectiveQueryUsedBaseTablePartitionMap, pctTables);
        return partitionMultiFlatMap;
    }

    private boolean isPartitionMappingsCovered(Map<List<String>, Set<String>> effectiveQueryUsedBaseTablePartitionMap,
            Set<MTMVRelatedTableIf> pctTables) {
        if (partitionMultiFlatMap == null) {
            return false;
        }
        for (MTMVRelatedTableIf pctTable : pctTables) {
            List<String> tableQualifiers = pctTable.getFullQualifiers();
            Set<String> queryUsedPartitions = effectiveQueryUsedBaseTablePartitionMap.containsKey(tableQualifiers)
                    ? effectiveQueryUsedBaseTablePartitionMap.get(tableQualifiers)
                    : null;
            if (!isTableCovered(tableQualifiers, queryUsedPartitions)) {
                return false;
            }
        }
        return true;
    }

    private boolean isTableCovered(List<String> tableQualifiers, Set<String> queryUsedPartitions) {
        if (!coveredQueryUsedBaseTablePartitionMap.containsKey(tableQualifiers)) {
            return false;
        }
        Set<String> coveredPartitions = coveredQueryUsedBaseTablePartitionMap.get(tableQualifiers);
        if (coveredPartitions == null) {
            return true;
        }
        return queryUsedPartitions != null && coveredPartitions.containsAll(queryUsedPartitions);
    }

    private void mergeCoveredPartitions(Map<List<String>, Set<String>> effectiveQueryUsedBaseTablePartitionMap,
            Set<MTMVRelatedTableIf> pctTables) {
        for (MTMVRelatedTableIf pctTable : pctTables) {
            List<String> tableQualifiers = pctTable.getFullQualifiers();
            Set<String> queryUsedPartitions = effectiveQueryUsedBaseTablePartitionMap.containsKey(tableQualifiers)
                    ? effectiveQueryUsedBaseTablePartitionMap.get(tableQualifiers)
                    : null;
            List<String> copiedQualifiers = new ArrayList<>(tableQualifiers);
            if (queryUsedPartitions == null) {
                coveredQueryUsedBaseTablePartitionMap.put(copiedQualifiers, null);
                continue;
            }
            if (!coveredQueryUsedBaseTablePartitionMap.containsKey(copiedQualifiers)) {
                coveredQueryUsedBaseTablePartitionMap.put(copiedQualifiers, new HashSet<>(queryUsedPartitions));
                continue;
            }
            Set<String> coveredPartitions = coveredQueryUsedBaseTablePartitionMap.get(copiedQualifiers);
            if (coveredPartitions != null) {
                coveredPartitions.addAll(queryUsedPartitions);
            }
        }
    }
}
