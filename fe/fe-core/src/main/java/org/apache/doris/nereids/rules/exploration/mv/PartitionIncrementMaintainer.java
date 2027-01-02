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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.exploration.mv.RelatedTableInfo.RelatedTableColumnInfo;
import org.apache.doris.nereids.rules.expression.ExpressionNormalization;
import org.apache.doris.nereids.rules.expression.ExpressionRewriteContext;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.DateTrunc;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.DefaultExpressionRewriter;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanVisitor;
import org.apache.doris.nereids.trees.plans.visitor.ExpressionLineageReplacer;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.util.ImmutableEqualSet;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Partition Increment Maintainer, this is used to check whether the materialized view can be partition level
 * increment maintained
 */
public class PartitionIncrementMaintainer {

    /**
     * Partition Increment Checker
     */
    public static class PartitionIncrementChecker extends
            DefaultPlanVisitor<Void, PartitionIncrementCheckContext> {
        public static final PartitionIncrementChecker INSTANCE = new PartitionIncrementChecker();
        public static final Set<Class<? extends Expression>> SUPPORT_EXPRESSION_TYPES =
                ImmutableSet.of(DateTrunc.class, SlotReference.class, Literal.class);

        @Override
        public Void visitLogicalProject(LogicalProject<? extends Plan> project,
                PartitionIncrementCheckContext context) {
            List<Slot> output = project.getOutput();
            boolean isValid = checkPartition(output, project, context);
            if (!isValid) {
                context.collectFailedTableSet(project);
            }
            return visit(project, context);
        }

        @Override
        public Void visitLogicalFilter(LogicalFilter<? extends Plan> filter, PartitionIncrementCheckContext context) {
            return visit(filter, context);
        }

        @Override
        public Void visitLogicalUnion(LogicalUnion union, PartitionIncrementCheckContext context) {
            Set<NamedExpression> checkingNamedExpressionSet = new HashSet<>(
                    context.getPartitionAndRefExpressionMap().keySet());
            List<Integer> matchedIndices = new ArrayList<>();
            List<Slot> output = union.getOutput();
            for (int j = 0; j < output.size(); j++) {
                if (checkingNamedExpressionSet.contains(output.get(j))) {
                    matchedIndices.add(j);
                }
            }
            if (matchedIndices.isEmpty()) {
                context.addFailReason("union all output doesn't contain the target partition");
                context.collectFailedTableSet(union);
                return null;
            }
            List<Plan> children = union.children();
            boolean anyMatchedIndexPassed = false;
            for (int index : matchedIndices) {
                List<PartitionIncrementCheckContext> childrenContextList = new ArrayList<>();
                Slot unionSlotToCheck = output.get(index);
                RelatedTableColumnInfo unionSlotInfo = context.getPartitionAndRefExpressionMap().get(unionSlotToCheck);
                for (int i = 0; i < children.size(); i++) {
                    List<SlotReference> regularChildOutput = union.getRegularChildOutput(i);
                    SlotReference childMvPartitionSlot = regularChildOutput.get(index);
                    Optional<Expression> childPartitionExpression = replace(childMvPartitionSlot, unionSlotToCheck,
                            unionSlotInfo.getPartitionExpression());
                    // Use arm-local original provenance so each arm distinguishes its own projected
                    // output path from extra join-derived keys even when this UNION is nested under a join.
                    PartitionIncrementCheckContext childContext = new PartitionIncrementCheckContext(
                            childMvPartitionSlot,
                            childPartitionExpression.orElse(null), context.getProducerCteIdToPlanMap(),
                            children.get(i), context.getCascadesContext(), true);
                    children.get(i).accept(this, childContext);
                    childrenContextList.add(childContext);
                }
                boolean allReachRelationCheck = true;
                boolean allIsFromTablePartitionColumn = true;
                Optional<String> expectedUnionUnit = null;
                for (PartitionIncrementCheckContext childContext : childrenContextList) {
                    if (childContext.isFailFast()) {
                        context.addFailReason(String.format(
                                "union all child partition increment check failed, fail reason is %s",
                                childContext.getFailReasons()));
                        context.setFailFast(true);
                        return null;
                    }
                    boolean childAnyIsFromTablePartitionColumn = false;
                    boolean childAnyReachRelationCheck = false;
                    List<Optional<String>> originalUnits = new ArrayList<>();
                    List<Optional<String>> derivedUnits = new ArrayList<>();
                    for (RelatedTableColumnInfo tableColumnInfo
                            : childContext.getPartitionAndRefExpressionMap().values()) {
                        if (tableColumnInfo.isReachRelationCheck()) {
                            childAnyReachRelationCheck = true;
                        }
                        if (tableColumnInfo.isFromTablePartitionColumn()) {
                            childAnyIsFromTablePartitionColumn = true;
                            Optional<String> unit = extractDateTruncUnit(tableColumnInfo);
                            if (unit == null) {
                                context.addFailReason("union all child partition expression has invalid date_trunc");
                                context.setFailFast(true);
                                return null;
                            }
                            if (tableColumnInfo.isOriginalPartition()) {
                                originalUnits.add(unit);
                            } else {
                                derivedUnits.add(unit);
                            }
                        }
                    }
                    List<Optional<String>> armUnits = originalUnits.isEmpty() ? derivedUnits : originalUnits;
                    for (Optional<String> unit : armUnits) {
                        if (expectedUnionUnit == null) {
                            expectedUnionUnit = unit;
                        } else if (!expectedUnionUnit.equals(unit)) {
                            context.addFailReason(String.format(
                                    "union all child partition date_trunc units do not match: %s vs %s",
                                    expectedUnionUnit.orElse("none"), unit.orElse("none")));
                            context.setFailFast(true);
                            return null;
                        }
                    }
                    if (!childAnyReachRelationCheck) {
                        context.addFailReason(String.format(
                                "union all output doesn't match the partition increment check, fail reason is %s",
                                childContext.getFailReasons()));
                        allReachRelationCheck = false;
                        break;
                    }
                    allIsFromTablePartitionColumn = allIsFromTablePartitionColumn && childAnyIsFromTablePartitionColumn;
                }
                if (allReachRelationCheck && allIsFromTablePartitionColumn) {
                    anyMatchedIndexPassed = true;
                    boolean unionIsOriginal = unionSlotInfo.isOriginalPartition();
                    for (PartitionIncrementCheckContext childContext : childrenContextList) {
                        context.getShouldFailCatalogRelation().addAll(childContext.getShouldFailCatalogRelation());
                        if (unionIsOriginal) {
                            Set<BaseTableInfo> armTables = childContext.getPartitionAndRefExpressionMap().values()
                                    .stream()
                                    .filter(RelatedTableColumnInfo::isFromTablePartitionColumn)
                                    .map(RelatedTableColumnInfo::getTableInfo)
                                    .filter(Objects::nonNull)
                                    .collect(Collectors.toSet());
                            if (!armTables.isEmpty()) {
                                context.addRequiredUnionArmTables(armTables);
                            }
                            context.addAllRequiredUnionArmTables(childContext.getRequiredUnionArmTables());
                        }
                        Map<NamedExpression, RelatedTableColumnInfo> childEntries
                                = childContext.getPartitionAndRefExpressionMap();
                        if (!unionIsOriginal) {
                            Map<NamedExpression, RelatedTableColumnInfo> demoted = new HashMap<>();
                            for (Entry<NamedExpression, RelatedTableColumnInfo> entry : childEntries.entrySet()) {
                                RelatedTableColumnInfo info = entry.getValue();
                                RelatedTableColumnInfo copy = RelatedTableColumnInfo.of(
                                        info.getPartitionNamedExpression(),
                                        info.getPartitionExpression().orElse(null),
                                        false,
                                        info.isFromTablePartitionColumn());
                                copy.setReachRelationCheck(info.isReachRelationCheck());
                                demoted.put(entry.getKey(), copy);
                            }
                            childEntries = demoted;
                        }
                        if (!context.putAllPartitionAndRefExpressions(childEntries)) {
                            return null;
                        }
                    }
                }
            }
            if (!anyMatchedIndexPassed) {
                context.collectFailedTableSet(union);
                context.addFailReason("not union all output pass partition increment check");
            }
            return null;
        }

        @Override
        public Void visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, PartitionIncrementCheckContext context) {
            Plan producerPlan = context.getProducerCteIdToPlanMap().get(cteConsumer.getCteId());
            if (producerPlan == null) {
                context.addFailReason(String.format("can't find cte producer producerPlan by cte id %s",
                        cteConsumer.getCteId()));
                return null;
            }
            Map<Slot, Slot> consumerToProducerOutputMap = cteConsumer.getConsumerToProducerOutputMap();
            List<Pair<NamedExpression, RelatedTableColumnInfo>> needAddList = new ArrayList<>();
            for (Map.Entry<NamedExpression, RelatedTableColumnInfo> entry
                    : context.getPartitionAndRefExpressionMap().entrySet()) {
                NamedExpression consumerSlot = entry.getKey();
                Slot producerSlot = consumerToProducerOutputMap.get(consumerSlot);
                if (producerSlot == null) {
                    continue;
                }
                needAddList.add(Pair.of(producerSlot, RelatedTableColumnInfo.of(producerSlot,
                        replace(producerSlot, consumerSlot, entry.getValue().getPartitionExpression()).orElse(null),
                        entry.getValue().isOriginalPartition(),
                        entry.getValue().isFromTablePartitionColumn())));
                // clac the equal set in context
                Set<Set<Slot>> shuttledEqualSlotSet = context.getShuttledEqualSlotSet();
                for (Set<Slot> equalSlotSet : shuttledEqualSlotSet) {
                    if (equalSlotSet.contains(consumerSlot)) {
                        Expression shuttledSlot = context.shuttleExpressionWithLineage(producerSlot, producerPlan);
                        if (shuttledSlot instanceof Slot) {
                            equalSlotSet.add((Slot) shuttledSlot);
                        }
                    }
                }
            }
            for (Pair<NamedExpression, RelatedTableColumnInfo> entry : needAddList) {
                if (!context.putPartitionAndRefExpression(entry.key(), entry.value())) {
                    return null;
                }
            }
            return super.visit(producerPlan, context);
        }

        @Override
        public Void visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> cteProducer,
                PartitionIncrementCheckContext context) {
            // should visit by logical cte consumer
            return null;
        }

        @Override
        public Void visitLogicalCTEAnchor(LogicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor,
                PartitionIncrementCheckContext context) {
            return super.visitLogicalCTEAnchor(cteAnchor, context);
        }

        @Override
        public Void visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join,
                PartitionIncrementCheckContext context) {
            if (join.isMarkJoin()) {
                context.addFailReason("partition track doesn't support mark join");
                return null;
            }
            // calculate equal slot set from join condition
            Map<NamedExpression, RelatedTableColumnInfo> toAdd = new HashMap<>();
            for (NamedExpression partitionSlotToCheck : context.getPartitionAndRefExpressionMap().keySet()) {
                if (!(partitionSlotToCheck instanceof SlotReference)) {
                    continue;
                }
                Pair<Set<Slot>, Set<Slot>> partitionEqualSlotPair =
                        calEqualSet((SlotReference) partitionSlotToCheck, join, context);
                if (!partitionEqualSlotPair.value().isEmpty()) {
                    context.getShuttledEqualSlotSet().add(partitionEqualSlotPair.value());
                }
                for (Slot partitionEqualSlot : partitionEqualSlotPair.key()) {
                    if (context.getPartitionAndRefExpressionMap().containsKey(partitionEqualSlot)) {
                        continue;
                    }
                    // If equal slot set founded, add the slot and ref expression to checker context
                    Optional<Expression> replacedPartitionExpression = replace(partitionEqualSlot, partitionSlotToCheck,
                            context.getPartitionAndRefExpressionMap().get(partitionSlotToCheck)
                                    .getPartitionExpression());
                    toAdd.put(partitionEqualSlot,
                            RelatedTableColumnInfo.of(partitionEqualSlot, replacedPartitionExpression.orElse(null),
                                    false, false));
                }
            }
            if (!toAdd.isEmpty()) {
                if (!context.putAllPartitionAndRefExpressions(toAdd)) {
                    return null;
                }
            }
            // check join type and partition column side
            Set<Slot> leftColumnSet = join.child(0).getOutputSet();
            Set<NamedExpression> namedExpressions = new HashSet<>(context.getPartitionAndRefExpressionMap().keySet());
            boolean needVisitJoinChildren = false;
            boolean needCollectInvalidRight = false;
            boolean needCollectInvalidLeft = false;
            for (NamedExpression partitionSlotToCheck : namedExpressions) {
                if (!(partitionSlotToCheck instanceof SlotReference)) {
                    continue;
                }
                boolean useLeft = leftColumnSet.contains(partitionSlotToCheck);
                JoinType joinType = join.getJoinType();
                if (joinType.isInnerJoin() || joinType.isCrossJoin()) {
                    needVisitJoinChildren = true;
                } else if ((joinType.isLeftJoin()
                        || joinType.isLeftSemiJoin()
                        || joinType.isLeftAntiJoin()) && useLeft) {
                    needCollectInvalidRight = true;
                    needVisitJoinChildren = true;
                } else if ((joinType.isRightJoin()
                        || joinType.isRightAntiJoin()
                        || joinType.isRightSemiJoin()) && !useLeft) {
                    needCollectInvalidLeft = true;
                    needVisitJoinChildren = true;
                } else {
                    context.addFailReason(String.format("partition column is in un supported join null generate side, "
                            + "current join type is %s, partitionSlot is %s", joinType, partitionSlotToCheck));
                }
            }
            if (needCollectInvalidRight) {
                context.collectInvalidTableSet(join.right());
            }
            if (needCollectInvalidLeft) {
                context.collectInvalidTableSet(join.left());
            }
            if (needVisitJoinChildren) {
                visit(join, context);
            }
            return null;
        }

        @Override
        public Void visitLogicalRelation(LogicalRelation relation, PartitionIncrementCheckContext context) {
            if (!(relation instanceof LogicalCatalogRelation)) {
                context.addFailReason(String.format("relation should be LogicalCatalogRelation, "
                        + "but now is %s", relation.getClass().getSimpleName()));
                return null;
            }
            LogicalCatalogRelation logicalCatalogRelation = (LogicalCatalogRelation) relation;
            TableIf table = logicalCatalogRelation.getTable();
            if (!(table instanceof MTMVRelatedTableIf)) {
                context.addFailReason(String.format("relation base table is not MTMVRelatedTableIf, the table is %s",
                        table.getName()));
                return null;
            }
            List<RelatedTableColumnInfo> relatedTableColumnInfosByTable = getRelatedTableColumnInfosByTable(context,
                    new BaseTableInfo(table));
            // mark reach relation check
            if (!context.getInvalidCatalogRelationToCheck().contains(relation)
                    && !context.getShouldFailCatalogRelation().contains(relation)) {
                relatedTableColumnInfosByTable.forEach(
                        tableColumnInfo -> tableColumnInfo.setReachRelationCheck(true));
            }
            MTMVRelatedTableIf relatedTable = (MTMVRelatedTableIf) table;
            PartitionType type = relatedTable.getPartitionType(MvccUtil.getSnapshotFromContext(relatedTable));
            if (PartitionType.UNPARTITIONED.equals(type)) {
                context.addFailReason(String.format("related base table is not partition table, the table is %s",
                        table.getName()));
                return null;
            }
            Set<String> relatedTablePartitionColumnSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
            relatedTablePartitionColumnSet.addAll(relatedTable.getPartitionColumns(
                    MvccUtil.getSnapshotFromContext(relatedTable)).stream()
                    .map(Column::getName).collect(Collectors.toSet()));
            for (Map.Entry<NamedExpression, RelatedTableColumnInfo> contextPartitionColumnEntry
                    : context.getPartitionAndRefExpressionMap().entrySet()) {
                NamedExpression partitionNamedExpression = contextPartitionColumnEntry.getKey();
                if (!(partitionNamedExpression instanceof SlotReference)) {
                    continue;
                }
                SlotReference contextPartitionColumn = (SlotReference) partitionNamedExpression;
                if (!contextPartitionColumn.getOriginalTable()
                        .map(TableIf::getFullQualifiers).orElse(ImmutableList.of())
                        .equals(((LogicalCatalogRelation) relation).getTable().getFullQualifiers())) {
                    // mv partition column name is not belonged to current table, continue check
                    continue;
                }
                RelatedTableColumnInfo mvReferenceColumnInfo = contextPartitionColumnEntry.getValue();
                Column mvReferenceColumnToCheck = mvReferenceColumnInfo.getColumn();
                if (mvReferenceColumnToCheck == null) {
                    context.addFailReason(String.format("related base table mvReferenceColumnToCheck is null"
                                    + " mvReferenceColumnInfo is %s", mvReferenceColumnInfo));
                    continue;
                }
                if (!relatedTablePartitionColumnSet.contains(mvReferenceColumnToCheck.getName())) {
                    context.addFailReason(String.format("related base table partition column doesn't contain the mv"
                                    + " partition, the mvReferenceColumnToCheck is %s",
                            mvReferenceColumnToCheck));
                    continue;
                }
                if ((mvReferenceColumnToCheck.isAllowNull() && !relatedTable.isPartitionColumnAllowNull())) {
                    context.addFailReason(String.format("related base table partition column"
                                    + " partition nullable check fail, the mvReferenceColumnToCheck is %s",
                            mvReferenceColumnToCheck));
                    continue;
                }
                SlotReference currentPartitionSlot = null;
                for (Slot catalogSlot : logicalCatalogRelation.getOutputSet()) {
                    if (catalogSlot instanceof SlotReference
                            && Objects.equals(((SlotReference) catalogSlot).getOriginalColumn().orElse(null),
                            mvReferenceColumnToCheck)) {
                        currentPartitionSlot = (SlotReference) catalogSlot;
                        break;
                    }
                }
                // If self join such as inner join
                // should also check the partition column is in the shuttled equal set
                boolean tableHasChecked = context.getPartitionAndRefExpressionMap().values().stream()
                        .anyMatch(tableColumnInfo ->
                                tableColumnInfo.isFromTablePartitionColumn()
                                        && new BaseTableInfo(((LogicalCatalogRelation) relation).getTable())
                                        .equals(tableColumnInfo.getTableInfo())
                        );
                if (tableHasChecked || context.getInvalidCatalogRelationToCheck().contains(relation)) {
                    boolean checkSuccess = false;
                    for (Set<Slot> equalSlotSet : context.getShuttledEqualSlotSet()) {
                        checkSuccess = equalSlotSet.contains(contextPartitionColumn)
                                && equalSlotSet.contains(currentPartitionSlot);
                        if (checkSuccess) {
                            break;
                        }
                    }
                    if (!checkSuccess) {
                        context.addFailReason(String.format("partition column is in join invalid side, "
                                        + "but is not in join condition, the mvReferenceColumnToCheck is %s",
                                mvReferenceColumnToCheck));
                        relatedTableColumnInfosByTable.forEach(
                                columnInfo -> columnInfo.setFromTablePartitionColumn(false));
                    } else {
                        mvReferenceColumnInfo.setReachRelationCheck(true);
                        mvReferenceColumnInfo.setFromTablePartitionColumn(true);
                    }
                }
                if (context.getShouldFailCatalogRelation().stream().noneMatch(catalog ->
                        new BaseTableInfo(catalog.getTable()).equals(mvReferenceColumnInfo.getTableInfo()))
                        && context.getInvalidCatalogRelationToCheck().stream().noneMatch(catalog ->
                        new BaseTableInfo(catalog.getTable()).equals(mvReferenceColumnInfo.getTableInfo()))) {
                    mvReferenceColumnInfo.setReachRelationCheck(true);
                    mvReferenceColumnInfo.setFromTablePartitionColumn(true);
                } else {
                    context.addFailReason(String.format("partition column is in invalid catalog relation to check, "
                                    + "InvalidCatalogRelationToCheck is %s, ShouldFailCatalogRelation is %s",
                            context.getInvalidCatalogRelationToCheck().stream()
                                    .map(LogicalCatalogRelation::getTable)
                                    .collect(Collectors.toList()),
                            context.getShouldFailCatalogRelation().stream()
                                    .map(LogicalCatalogRelation::getTable)
                                    .collect(Collectors.toList())));
                }
            }
            return visit(relation, context);
        }

        @Override
        public Void visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate,
                PartitionIncrementCheckContext context) {
            if (!planOutputContainsPartitionColumnToCheck(aggregate, context)) {
                return super.visitLogicalAggregate(aggregate, context);
            }
            Set<Expression> groupByExprSet = new HashSet<>(aggregate.getGroupByExpressions());
            if (groupByExprSet.isEmpty()) {
                context.addFailReason("group by sets is empty, doesn't contain the target partition");
                context.setFailFast(true);
                context.collectFailedTableSet(aggregate);
                return visit(aggregate, context);
            }
            if (!checkPartition(groupByExprSet, aggregate, context)) {
                context.setFailFast(true);
                context.collectFailedTableSet(aggregate);
            }
            return visit(aggregate, context);
        }

        @Override
        public Void visitLogicalWindow(LogicalWindow<? extends Plan> window, PartitionIncrementCheckContext context) {
            if (!planOutputContainsPartitionColumnToCheck(window, context)) {
                return super.visitLogicalWindow(window, context);
            }
            List<NamedExpression> windowExpressions = window.getWindowExpressions();
            if (windowExpressions.isEmpty()) {
                context.addFailReason("window expression is empty, doesn't contain the target partition");
                context.collectFailedTableSet(window);
                context.setFailFast(true);
                return visit(window, context);
            }
            for (NamedExpression namedExpression : windowExpressions) {
                if (!checkWindowPartition(namedExpression, window, context)) {
                    context.addFailReason("window partition sets doesn't contain the target partition");
                    context.collectFailedTableSet(window);
                    context.setFailFast(true);
                    break;
                }
            }
            return super.visitLogicalWindow(window, context);
        }

        @Override
        public Void visitLogicalPartitionTopN(LogicalPartitionTopN<? extends Plan> partitionTopN,
                PartitionIncrementCheckContext context) {
            if (!planOutputContainsPartitionColumnToCheck(partitionTopN, context)) {
                return super.visitLogicalPartitionTopN(partitionTopN, context);
            }
            if (partitionTopN.hasGlobalLimit()) {
                // A global limit/topN selects the top rows across all partitions rather than within
                // each partition, so a change in one source partition can move the global winner and
                // affect multiple MV partitions. That breaks partition-local maintenance, so reject it.
                context.addFailReason("partition topN has global limit, which is not partition local");
                context.collectFailedTableSet(partitionTopN);
                context.setFailFast(true);
                return super.visitLogicalPartitionTopN(partitionTopN, context);
            }
            if (!checkPartitionKeysContainPartitionToCheck(partitionTopN.getPartitionKeys(), partitionTopN, context)) {
                context.addFailReason("partition topN partition keys doesn't contain the target partition");
                context.collectFailedTableSet(partitionTopN);
                context.setFailFast(true);
            }
            return super.visitLogicalPartitionTopN(partitionTopN, context);
        }

        @Override
        public Void visit(Plan plan, PartitionIncrementCheckContext context) {
            if (plan instanceof LogicalProject
                    || plan instanceof LogicalLimit
                    || plan instanceof LogicalFilter
                    || plan instanceof LogicalJoin
                    || plan instanceof LogicalAggregate
                    || plan instanceof LogicalCatalogRelation
                    || plan instanceof LogicalResultSink
                    || plan instanceof LogicalWindow
                    || (plan instanceof LogicalUnion
                    && ((LogicalUnion) plan).getQualifier() == SetOperation.Qualifier.ALL)
                    || plan instanceof LogicalPartitionTopN
                    || plan instanceof LogicalCTEAnchor
                    || plan instanceof LogicalCTEConsumer
                    || plan instanceof LogicalCTEProducer
                    || plan instanceof LogicalSort
                    || plan instanceof LogicalTopN
            ) {
                return super.visit(plan, context);
            }
            context.addFailReason(String.format("Unsupported plan operate in track partition, "
                    + "the invalid plan node is %s", plan.getClass().getSimpleName()));
            context.setFailFast(true);
            context.collectFailedTableSet(plan);
            return super.visit(plan, context);
        }

        private boolean checkWindowPartition(Expression expression, Plan currentPlan,
                PartitionIncrementCheckContext context) {
            List<Object> windowExpressions =
                    expression.collectToList(expressionTreeNode -> expressionTreeNode instanceof WindowExpression);
            for (Object windowExpressionObj : windowExpressions) {
                WindowExpression windowExpression = (WindowExpression) windowExpressionObj;
                if (!checkPartitionKeysContainPartitionToCheck(windowExpression.getPartitionKeys(),
                        currentPlan, context)) {
                    return false;
                }
            }
            return true;
        }

        private boolean checkPartitionKeysContainPartitionToCheck(List<Expression> partitionKeys,
                Plan currentPlan, PartitionIncrementCheckContext context) {
            // Match by slot exprId, not catalog Column: Column.equals ignores the owning table, so an
            // unrelated same-schema column (e.g. l.p vs r.p) would be wrongly accepted as the tracked key.
            Set<SlotReference> partitionKeySlotSet = new HashSet<>();
            partitionKeys.forEach(partitionKey -> {
                if (partitionKey instanceof SlotReference && partitionKey.isColumnFromTable()) {
                    partitionKeySlotSet.add((SlotReference) partitionKey);
                }
            });
            Set<SlotReference> contextPartitionColumnSet = getPartitionColumnsToCheck(context);
            if (contextPartitionColumnSet.isEmpty()) {
                return false;
            }
            if (contextPartitionColumnSet.stream().anyMatch(partitionKeySlotSet::contains)) {
                return true;
            }
            // Also accept a key that is a different slot but proven equal to the tracked column, e.g.
            // window over (partition by r.p) on an inner join l.p = r.p, or a forwarding alias p AS p_alias.
            // currentPlan's DataTrait carries these equalities (bottom-up) even though this top-down check
            // runs before the join equalities reach the context.
            ImmutableEqualSet<Slot> equalSet = currentPlan.getLogicalProperties().getTrait().getEqualSet();
            return contextPartitionColumnSet.stream().anyMatch(contextSlot ->
                    partitionKeySlotSet.stream().anyMatch(keySlot -> equalSet.isEqual(contextSlot, keySlot)));
        }

        private boolean planOutputContainsPartitionColumnToCheck(Plan plan, PartitionIncrementCheckContext context) {
            Set<Slot> outputSet = plan.getOutputSet();
            for (NamedExpression namedExpression : context.getPartitionAndRefExpressionMap().keySet()) {
                // Plan outputs are slots, so only tracked partition expressions already resolved
                // to slots can match here.
                if (namedExpression instanceof Slot && outputSet.contains(namedExpression)) {
                    return true;
                }
            }
            return false;
        }

        private Set<SlotReference> getPartitionColumnsToCheck(PartitionIncrementCheckContext context) {
            Set<NamedExpression> partitionExpressionSet = context.getPartitionAndRefExpressionMap().keySet();
            Set<SlotReference> partitionSlotSet = new HashSet<>();
            for (NamedExpression namedExpression : partitionExpressionSet) {
                if (!namedExpression.isColumnFromTable()) {
                    context.addFailReason(String.format("context partition column should be slot from column, "
                            + "context column is %s", namedExpression));
                    continue;
                }
                partitionSlotSet.add((SlotReference) namedExpression);
            }
            return partitionSlotSet;
        }

        /**
         * Given a partition named expression and expressionsToCheck, check the partition is valid
         * example 1:
         * partition expression is date_trunc(date_alias#25, 'hour') AS `date_trunc(date_alias, 'hour')`#30
         * expressionsToCheck is date_trunc(date_alias, 'hour')#30
         * expressionsToCheck is the slot to partition expression, but they are expression
         * example 2:
         * partition expression is L_SHIPDATE#10
         * expressionsToCheck isL_SHIPDATE#10
         * both of them are slot
         * example 3:
         * partition expression is date_trunc(L_SHIPDATE#10, 'hour')#30
         * expressionsToCheck is L_SHIPDATE#10
         * all above should check successfully
         */
        private static boolean checkPartition(Collection<? extends Expression> expressionsToCheck, Plan plan,
                PartitionIncrementCheckContext context) {
            List<Entry<NamedExpression, RelatedTableColumnInfo>> partitionAndExprEntryList
                    = new ArrayList<>(context.getPartitionAndRefExpressionMap().entrySet());
            List<Expression> partitionExpressions = new ArrayList<>(partitionAndExprEntryList.size());
            for (Entry<NamedExpression, RelatedTableColumnInfo> entry : partitionAndExprEntryList) {
                partitionExpressions.add(entry.getValue().getPartitionExpression().orElse(entry.getKey()));
            }
            List<? extends Expression> partitionExpressionActualList =
                    context.shuttleAndNormalizeExpressionWithLineage(partitionExpressions, context.getOriginalPlan());
            List<? extends Expression> expressionsShuttledToCheck =
                    context.shuttleAndNormalizeExpressionWithLineage(expressionsToCheck, context.getOriginalPlan());
            boolean checked = false;
            for (int i = 0; i < partitionAndExprEntryList.size(); i++) {
                Map.Entry<NamedExpression, RelatedTableColumnInfo> partitionExpressionEntry =
                        partitionAndExprEntryList.get(i);
                RelatedTableColumnInfo partitionTableColumnInfo = partitionExpressionEntry.getValue();
                Expression partitionExpressionActual = partitionExpressionActualList.get(i);
                OUTER_CHECK:
                for (Expression expressionShuttledToCheck : expressionsShuttledToCheck) {
                    Set<SlotReference> expressionToCheckSlots =
                            expressionShuttledToCheck.collectToSet(SlotReference.class::isInstance);
                    Set<SlotReference> partitionColumnSlots =
                            partitionExpressionActual.collectToSet(SlotReference.class::isInstance);
                    if (Sets.intersection(expressionToCheckSlots, partitionColumnSlots).isEmpty()
                            || expressionToCheckSlots.isEmpty() || partitionColumnSlots.isEmpty()) {
                        // this expression doesn't use partition column
                        continue;
                    }
                    if (expressionToCheckSlots.size() != 1 || partitionColumnSlots.size() != 1) {
                        context.addFailReason(
                                String.format("partition expression use more than one slot reference, invalid "
                                                + "expressionToCheckSlots is %s, partitionColumnDateColumns is %s",
                                        expressionToCheckSlots, partitionColumnSlots));
                        continue;
                    }
                    List<Expression> expressionsToCheckList = expressionShuttledToCheck.collectToList(
                            Expression.class::isInstance);
                    for (Expression expression : expressionsToCheckList) {
                        if (SUPPORT_EXPRESSION_TYPES.stream().noneMatch(
                                supportExpression -> supportExpression.isAssignableFrom(expression.getClass()))) {
                            context.addFailReason(
                                    String.format("column to check use invalid implicit expression, invalid "
                                            + "expression is %s", expression));
                            continue OUTER_CHECK;
                        }
                    }
                    List<Expression> partitionExpressionList = partitionExpressionActual.collectToList(
                            Expression.class::isInstance);
                    for (Expression expression : partitionExpressionList) {
                        if (SUPPORT_EXPRESSION_TYPES.stream().noneMatch(
                                supportExpression -> supportExpression.isAssignableFrom(expression.getClass()))) {
                            context.addFailReason(
                                    String.format("partition column use invalid implicit expression, invalid "
                                            + "expression is %s", expression));
                            continue OUTER_CHECK;
                        }
                    }
                    List<DateTrunc> expressionToCheckDataTruncList =
                            expressionShuttledToCheck.collectToList(DateTrunc.class::isInstance);
                    List<DateTrunc> partitionExpressionDateTrucList =
                            partitionExpressionActual.collectToList(DateTrunc.class::isInstance);
                    if (expressionToCheckDataTruncList.size() > 1 || partitionExpressionDateTrucList.size() > 1) {
                        // mv time unit level is little then query
                        context.addFailReason("partition column time unit level should be "
                                + "greater than sql select column");
                        continue;
                    }
                    SlotReference checkedPartitionSlot = partitionColumnSlots.iterator().next();
                    if (!context.putPartitionAndRefExpression(checkedPartitionSlot,
                            RelatedTableColumnInfo.of(checkedPartitionSlot, partitionExpressionActual,
                                    partitionTableColumnInfo.isOriginalPartition(),
                                    partitionTableColumnInfo.isFromTablePartitionColumn()))) {
                        return false;
                    }
                    checked = true;
                }
            }
            return checked;
        }
    }

    /**
     * Extract the normalized lower-case time unit literal from a date_trunc expression,
     * supporting both {@code date_trunc(col, unit)} (including non-date columns such as STRING
     * partition columns) and {@code date_trunc(unit, col)}. Returns null if no string literal unit
     * argument is present.
     */
    public static Optional<String> extractDateTruncUnit(DateTrunc dateTrunc) {
        int unitIndex = 1 - dateTrunc.getMonotonicFunctionChildIndex();
        Expression unitExpr = dateTrunc.getArgument(unitIndex);
        if (!(unitExpr instanceof StringLikeLiteral)) {
            Expression otherExpr = dateTrunc.getArgument(1 - unitIndex);
            if (otherExpr instanceof StringLikeLiteral) {
                unitExpr = otherExpr;
            } else {
                return null;
            }
        }
        return Optional.of(((StringLikeLiteral) unitExpr).getStringValue().toLowerCase(Locale.ROOT));
    }

    /**
     * Return the normalized lower-case date_trunc time unit of a partition column info,
     * empty when the expression contains no effective date_trunc (including day truncation on
     * DATE/DATEV2), or null when it contains multiple date_trunc calls or a non-literal unit.
     */
    public static Optional<String> extractDateTruncUnit(RelatedTableColumnInfo columnInfo) {
        Optional<Expression> partitionExpression = columnInfo.getPartitionExpression();
        if (!partitionExpression.isPresent()) {
            return Optional.empty();
        }
        List<DateTrunc> dateTruncs = partitionExpression.get().collectToList(DateTrunc.class::isInstance);
        if (dateTruncs.isEmpty()) {
            return Optional.empty();
        }
        if (dateTruncs.size() > 1) {
            return null;
        }
        DateTrunc dateTrunc = dateTruncs.get(0);
        Optional<String> extractedUnit = extractDateTruncUnit(dateTrunc);
        if (extractedUnit == null || !extractedUnit.isPresent()) {
            return null;
        }
        String unit = extractedUnit.get();
        DataType dataType = columnInfo.getPartitionNamedExpression().getDataType();
        if ("day".equals(unit) && (dataType.isDateType() || dataType.isDateV2Type())) {
            return Optional.empty();
        }
        if ("second".equals(unit) && (dataType.isDateTimeType()
                || (dataType instanceof DateTimeV2Type && ((DateTimeV2Type) dataType).getScale() == 0))) {
            return Optional.empty();
        }
        return extractedUnit;
    }

    /**
     * Get valid related table column info from check context by predicate
     */
    public static List<RelatedTableColumnInfo> getRelatedTableColumnInfosWithCheck(
            PartitionIncrementCheckContext checkContext,
            Predicate<RelatedTableColumnInfo> predicate) {
        Set<DataType> dataTypeSet = new HashSet<>();
        List<RelatedTableColumnInfo> checkedTableColumnInfos = new ArrayList<>();
        boolean anyIsFromTablePartitionColumn = false;
        // Reconcile failed tables collected after earlier scans were visited so table eligibility
        // does not depend on join/plan traversal order.
        Set<BaseTableInfo> failedTableSet = checkContext.getShouldFailCatalogRelation().stream()
                .map(catalog -> new BaseTableInfo(catalog.getTable()))
                .collect(Collectors.toSet());
        // if predicate use isReachRelationCheck, this also need to check isFromTablePartitionColumn
        Map<BaseTableInfo, Integer> checkedTableIndexMap = new HashMap<>();
        for (Map.Entry<NamedExpression, RelatedTableColumnInfo> entry
                : checkContext.getPartitionAndRefExpressionMap().entrySet()) {
            NamedExpression partitionColumn = entry.getKey();
            RelatedTableColumnInfo tableColumnInfo = entry.getValue();
            if (!partitionColumn.isColumnFromTable() || tableColumnInfo.getColumn() == null) {
                continue;
            }
            BaseTableInfo tableInfo = tableColumnInfo.getTableInfo();
            if (tableInfo != null && failedTableSet.contains(tableInfo)) {
                continue;
            }
            dataTypeSet.add(partitionColumn.getDataType());
            if (dataTypeSet.size() > 1) {
                return null;
            }
            if (predicate.test(tableColumnInfo)) {
                Integer existingIndex = checkedTableIndexMap.get(tableInfo);
                if (existingIndex != null) {
                    // Prefer an entry carrying an effective date_trunc rollup over a bare entry,
                    // and prefer a bare entry over a redundant identity date_trunc (e.g. SECOND on DATETIME(0)).
                    RelatedTableColumnInfo existingInfo = checkedTableColumnInfos.get(existingIndex);
                    Optional<String> existingUnit = extractDateTruncUnit(existingInfo);
                    Optional<String> candidateUnit = extractDateTruncUnit(tableColumnInfo);
                    if (existingUnit == null || !existingUnit.isPresent()) {
                        if (candidateUnit != null && candidateUnit.isPresent()) {
                            checkedTableColumnInfos.set(existingIndex, tableColumnInfo);
                        } else if (existingInfo.getPartitionExpression().isPresent()
                                && !tableColumnInfo.getPartitionExpression().isPresent()) {
                            checkedTableColumnInfos.set(existingIndex, tableColumnInfo);
                        }
                    }
                } else {
                    checkedTableIndexMap.put(tableInfo, checkedTableColumnInfos.size());
                    checkedTableColumnInfos.add(tableColumnInfo);
                }
            }
            anyIsFromTablePartitionColumn
                    = anyIsFromTablePartitionColumn || tableColumnInfo.isFromTablePartitionColumn();
        }
        if (!anyIsFromTablePartitionColumn) {
            return ImmutableList.of();
        }
        // Verify that every original UNION arm still retains at least one surviving partition table
        // after failed-table reconciliation.
        for (Set<BaseTableInfo> armTables : checkContext.getRequiredUnionArmTables()) {
            if (armTables.stream().noneMatch(checkedTableIndexMap::containsKey)) {
                return ImmutableList.of();
            }
        }
        return checkedTableColumnInfos;
    }

    /**
     * Get valid related table column info from check context by predicate
     */
    public static List<RelatedTableColumnInfo> getRelatedTableColumnInfosByTable(
            PartitionIncrementCheckContext checkContext,
            BaseTableInfo tableInfo) {
        List<RelatedTableColumnInfo> checkedTableColumnInfos = new ArrayList<>();
        for (Map.Entry<NamedExpression, RelatedTableColumnInfo> entry
                : checkContext.getPartitionAndRefExpressionMap().entrySet()) {
            RelatedTableColumnInfo tableColumnInfo = entry.getValue();
            if (tableColumnInfo.getTableInfo() != null && tableColumnInfo.getTableInfo().equals(tableInfo)) {
                checkedTableColumnInfos.add(tableColumnInfo);
            }
        }
        return checkedTableColumnInfos;
    }

    /**
     * The context used in IncrementChecker
     */
    public static final class PartitionIncrementCheckContext {
        private static final ExpressionNormalization EXPRESSION_NORMALIZATION = new ExpressionNormalization();

        // This is used to record partition slot, and the value of map is ref date expression and bool value which
        // identify it's original partition or not, the key of map is the namedExpression to check
        private final Map<NamedExpression, RelatedTableColumnInfo> partitionAndRefExpressionMap
                = new HashMap<>();
        private final Set<String> failReasons = new HashSet<>();
        private final CascadesContext cascadesContext;
        // This record the invalid relation, such as the right side of left join
        private final Set<LogicalCatalogRelation> invalidCatalogRelationToCheck = new HashSet<>();
        // This record should fail relation, such as invalid child of checked plan node
        private final Set<LogicalCatalogRelation> shouldFailCatalogRelation = new HashSet<>();
        // Required table sets per original UNION arm, verified after failed-table exclusion
        private final List<Set<BaseTableInfo>> requiredUnionArmTables = new ArrayList<>();
        // This is used to record the equal slot set shuttled from children which are equals to partition column
        // to check, this expends the partition slot to check
        private final Set<Set<Slot>> shuttledEqualSlotSet = new HashSet<>();
        private final Map<CTEId, Plan> producerCteIdToPlanMap;
        private final Plan originalPlan;
        // Cache lineage-visible named expressions per plan identity to avoid repeated full plan walks.
        private final Map<Plan, List<NamedExpression>> planLineageExpressionIndexes = new IdentityHashMap<>();
        // Reuse the rewrite context because all normalization in this checker shares the same CascadesContext.
        private final ExpressionRewriteContext expressionRewriteContext;
        private boolean failFast = false;

        /**
         * Construct partition increment check context.
         */
        public PartitionIncrementCheckContext(NamedExpression mvPartitionColumn,
                Expression mvPartitionExpression, Map<CTEId, Plan> producerCteIdToPlanMap,
                Plan originalPlan,
                CascadesContext cascadesContext) {
            this(mvPartitionColumn, mvPartitionExpression, producerCteIdToPlanMap, originalPlan, cascadesContext, true);
        }

        /**
         * Construct partition increment check context with explicit original-partition provenance.
         */
        public PartitionIncrementCheckContext(NamedExpression mvPartitionColumn,
                Expression mvPartitionExpression, Map<CTEId, Plan> producerCteIdToPlanMap,
                Plan originalPlan,
                CascadesContext cascadesContext,
                boolean isOriginalPartition) {
            this.partitionAndRefExpressionMap.put(mvPartitionColumn, RelatedTableColumnInfo.of(
                    mvPartitionColumn, mvPartitionExpression, isOriginalPartition, false));
            this.cascadesContext = cascadesContext;
            this.producerCteIdToPlanMap = producerCteIdToPlanMap;
            this.originalPlan = originalPlan;
            this.expressionRewriteContext = new ExpressionRewriteContext(cascadesContext);
        }

        public Set<String> getFailReasons() {
            return failReasons;
        }

        public void addFailReason(String failReason) {
            if (failFast) {
                return;
            }
            this.failReasons.add(failReason);
        }

        public Set<LogicalCatalogRelation> getInvalidCatalogRelationToCheck() {
            return invalidCatalogRelationToCheck;
        }

        public Set<LogicalCatalogRelation> getShouldFailCatalogRelation() {
            return shouldFailCatalogRelation;
        }

        public List<Set<BaseTableInfo>> getRequiredUnionArmTables() {
            return requiredUnionArmTables;
        }

        public void addRequiredUnionArmTables(Set<BaseTableInfo> armTables) {
            this.requiredUnionArmTables.add(armTables);
        }

        public void addAllRequiredUnionArmTables(List<Set<BaseTableInfo>> armTableList) {
            this.requiredUnionArmTables.addAll(armTableList);
        }

        public CascadesContext getCascadesContext() {
            return cascadesContext;
        }

        public Set<Set<Slot>> getShuttledEqualSlotSet() {
            return shuttledEqualSlotSet;
        }

        public Map<NamedExpression, RelatedTableColumnInfo> getPartitionAndRefExpressionMap() {
            return partitionAndRefExpressionMap;
        }

        /**
         * Record a tracked partition expression for a slot, failing fast if an existing entry for the
         * same slot has a conflicting date_trunc unit.
         */
        public boolean putPartitionAndRefExpression(NamedExpression key, RelatedTableColumnInfo value) {
            RelatedTableColumnInfo existing = partitionAndRefExpressionMap.get(key);
            if (existing != null) {
                Optional<String> existingUnit = extractDateTruncUnit(existing);
                Optional<String> newUnit = extractDateTruncUnit(value);
                if (existingUnit == null || newUnit == null || !existingUnit.equals(newUnit)) {
                    addFailReason(String.format("conflicting partition expressions for %s: %s vs %s",
                            key, existing.getPartitionExpression().orElse(null),
                            value.getPartitionExpression().orElse(null)));
                    setFailFast(true);
                    return false;
                }
                if (existing.isOriginalPartition() && !value.isOriginalPartition()) {
                    if (value.isFromTablePartitionColumn()) {
                        existing.setFromTablePartitionColumn(true);
                    }
                    if (value.isReachRelationCheck()) {
                        existing.setReachRelationCheck(true);
                    }
                    return true;
                }
                if (existing.isFromTablePartitionColumn()) {
                    value.setFromTablePartitionColumn(true);
                }
                if (existing.isReachRelationCheck()) {
                    value.setReachRelationCheck(true);
                }
            }
            partitionAndRefExpressionMap.put(key, value);
            return true;
        }

        /**
         * Record all tracked partition expressions via {@link #putPartitionAndRefExpression}.
         */
        public boolean putAllPartitionAndRefExpressions(Map<NamedExpression, RelatedTableColumnInfo> entries) {
            for (Map.Entry<NamedExpression, RelatedTableColumnInfo> entry : entries.entrySet()) {
                if (!putPartitionAndRefExpression(entry.getKey(), entry.getValue())) {
                    return false;
                }
            }
            return true;
        }

        public Map<CTEId, Plan> getProducerCteIdToPlanMap() {
            return producerCteIdToPlanMap;
        }

        public boolean isFailFast() {
            return failFast;
        }

        public void setFailFast(boolean failFast) {
            this.failFast = failFast;
        }

        public Plan getOriginalPlan() {
            return originalPlan;
        }

        private Expression shuttleExpressionWithLineage(Expression expression, Plan plan) {
            return shuttleExpressionWithLineage(ImmutableList.of(expression), plan).get(0);
        }

        private List<? extends Expression> shuttleExpressionWithLineage(List<? extends Expression> expressions,
                Plan plan) {
            if (expressions.isEmpty()) {
                return ImmutableList.of();
            }
            ExpressionLineageReplacer.ExpressionReplaceContext replaceContext =
                    new ExpressionLineageReplacer.ExpressionReplaceContext(expressions);
            for (NamedExpression namedExpression : getLineageExpressionIndex(plan)) {
                if (!replaceContext.getUsedExprIdSet().contains(namedExpression.getExprId())) {
                    continue;
                }
                namedExpression.accept(ExpressionLineageReplacer.NamedExpressionCollector.INSTANCE, replaceContext);
            }
            return replaceContext.getReplacedExpressions();
        }

        private List<? extends Expression> shuttleAndNormalizeExpressionWithLineage(
                Collection<? extends Expression> expressions, Plan plan) {
            if (expressions.isEmpty()) {
                return ImmutableList.of();
            }
            List<? extends Expression> shuttledExpressions =
                    shuttleExpressionWithLineage(ImmutableList.copyOf(expressions), plan);
            List<Expression> normalizedExpressions = new ArrayList<>(shuttledExpressions.size());
            for (Expression expression : shuttledExpressions) {
                normalizedExpressions.add(EXPRESSION_NORMALIZATION.rewrite(expression, expressionRewriteContext));
            }
            return normalizedExpressions;
        }

        private List<NamedExpression> getLineageExpressionIndex(Plan plan) {
            List<NamedExpression> lineageExpressionIndex = planLineageExpressionIndexes.get(plan);
            if (lineageExpressionIndex == null) {
                List<NamedExpression> collectedIndex = new ArrayList<>();
                plan.accept(LineageExpressionCollector.INSTANCE, collectedIndex);
                lineageExpressionIndex = collectedIndex;
                planLineageExpressionIndexes.put(plan, lineageExpressionIndex);
            }
            return lineageExpressionIndex;
        }

        /**
         * collect invalid table set to check self join
         */
        public void collectInvalidTableSet(Plan plan) {
            plan.accept(new DefaultPlanVisitor<Void, Set<LogicalCatalogRelation>>() {
                @Override
                public Void visitLogicalCatalogRelation(LogicalCatalogRelation relation,
                        Set<LogicalCatalogRelation> invalidTableSet) {
                    invalidTableSet.add(relation);
                    return null;
                }
            }, this.invalidCatalogRelationToCheck);
        }

        /**
         * collect invalid table set to check self join
         */
        public void collectFailedTableSet(Plan plan) {
            Set<CTEId> visitedCteIds = new HashSet<>();
            plan.accept(new DefaultPlanVisitor<Void, Set<LogicalCatalogRelation>>() {
                @Override
                public Void visitLogicalCatalogRelation(LogicalCatalogRelation relation,
                        Set<LogicalCatalogRelation> failedTableSet) {
                    failedTableSet.add(relation);
                    return null;
                }

                @Override
                public Void visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer,
                        Set<LogicalCatalogRelation> failedTableSet) {
                    if (visitedCteIds.add(cteConsumer.getCteId())) {
                        Plan producerPlan = producerCteIdToPlanMap.get(cteConsumer.getCteId());
                        if (producerPlan != null) {
                            producerPlan.accept(this, failedTableSet);
                        }
                    }
                    return null;
                }
            }, this.shouldFailCatalogRelation);
        }
    }

    private static final class LineageExpressionCollector extends DefaultPlanVisitor<Void, List<NamedExpression>> {
        private static final LineageExpressionCollector INSTANCE = new LineageExpressionCollector();

        @Override
        public Void visitGroupPlan(GroupPlan groupPlan, List<NamedExpression> lineageExpressionIndex) {
            return null;
        }

        @Override
        public Void visit(Plan plan, List<NamedExpression> lineageExpressionIndex) {
            for (Expression expression : plan.getExpressions()) {
                if (expression instanceof NamedExpression) {
                    lineageExpressionIndex.add((NamedExpression) expression);
                }
            }
            return super.visit(plan, lineageExpressionIndex);
        }
    }

    /**
     * Add partitionEqualSlot to partitionAndRefExpressionToCheck if partitionExpression use the partitionSlot
     */
    private static Optional<Expression> replace(NamedExpression partitionEqualSlot,
            NamedExpression partitionSlot,
            Optional<Expression> partitionExpression) {
        if (Objects.equals(partitionSlot, partitionEqualSlot)) {
            return partitionExpression;
        }
        if (!partitionExpression.isPresent()) {
            return Optional.empty();
        }
        // Replace partitionSlot in partitionExpression with partitionEqualSlot
        Expression replacedExpression = partitionExpression.map(
                partitionExpr -> partitionExpr.accept(new DefaultExpressionRewriter<Void>() {
                    @Override
                    public Expression visitNamedExpression(NamedExpression namedExpression, Void context) {
                        if (namedExpression.equals(partitionSlot)) {
                            return partitionEqualSlot;
                        }
                        return namedExpression;
                    }
                }, null)).orElse(null);
        // if replacedExpression doesn't contain partitionSlot which means replace successfully, then add
        if (replacedExpression == null) {
            return Optional.empty();
        }
        Set<NamedExpression> partitionSlotSet =
                replacedExpression.collectToSet(expr -> expr.equals(partitionSlot));
        if (partitionSlotSet.isEmpty()) {
            // If replaced successfully, then add partitionEqualSlot to partition and ref
            // expression map to check
            return Optional.of(replacedExpression);
        }
        return Optional.empty();
    }

    /**
     * the key of result is the equal slot set to slot, which are not shuttled
     * the value of result is the equal slot set to slot, which are shuttled from children
     * the key equal set should not contain the slot itself
     * the value equal set contain the slot itself
     */
    private static Pair<Set<Slot>, Set<Slot>> calEqualSet(Slot slot,
            LogicalJoin<? extends Plan, ? extends Plan> join,
            PartitionIncrementCheckContext context) {
        Set<Slot> partitionEqualSlotSet = new HashSet<>();
        JoinType joinType = join.getJoinType();
        if (joinType.isInnerJoin() || joinType.isSemiJoin()) {
            partitionEqualSlotSet.addAll(join.getLogicalProperties().getTrait().calEqualSet(slot));
        }
        // construct shuttled partitionEqualSlotSet
        Set<Slot> shuttledPartitionEqualSlotSet = new HashSet<>();
        if (partitionEqualSlotSet.isEmpty()) {
            return Pair.of(partitionEqualSlotSet, shuttledPartitionEqualSlotSet);
        }
        List<Expression> extendedPartitionEqualSlotSet = new ArrayList<>(partitionEqualSlotSet);
        extendedPartitionEqualSlotSet.add(slot);
        List<? extends Expression> shuttledEqualExpressions = context.shuttleExpressionWithLineage(
                extendedPartitionEqualSlotSet, join);
        for (Expression shuttledEqualExpression : shuttledEqualExpressions) {
            Set<Slot> objects = shuttledEqualExpression.collectToSet(expr -> expr instanceof SlotReference);
            if (objects.size() != 1 || !(shuttledEqualExpression instanceof SlotReference)) {
                continue;
            }
            shuttledPartitionEqualSlotSet.add((Slot) shuttledEqualExpression);
        }
        return Pair.of(partitionEqualSlotSet, shuttledPartitionEqualSlotSet);
    }

    /**
     * Remove the sink node from materialized view plan
     */
    public static Plan removeSink(Plan materializedViewPlan) {
        return materializedViewPlan.accept(new DefaultPlanRewriter<Void>() {
            @Override
            public Plan visitLogicalSink(LogicalSink<? extends Plan> logicalSink, Void context) {
                return new LogicalProject<>(logicalSink.getOutputExprs(), logicalSink.child());
            }
        }, null);
    }
}
