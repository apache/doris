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

import org.apache.doris.analysis.ColumnAccessPath;
import org.apache.doris.analysis.ColumnAccessPathType;
import org.apache.doris.catalog.Column;
import org.apache.doris.common.Pair;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.rewrite.NestedColumnPruning.DataTypeAccessTree;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.functions.table.TableValuedFunction;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalExcept;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalGenerate;
import org.apache.doris.nereids.trees.plans.logical.LogicalIntersect;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalRepeat;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.logical.SupportPruneNestedColumn;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NestedColumnPrunable;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.MoreFieldsThread;

import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableMultimap.Builder;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;

import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

/** SlotTypeReplacer */
public class SlotTypeReplacer extends DefaultPlanRewriter<Void> {
    private Plan plan;
    private Map<Integer, AccessPathInfo> replacedDataTypes;
    private IdentityHashMap<Plan, Void> shouldPrunePlans = new IdentityHashMap();

    public SlotTypeReplacer(Map<Integer, AccessPathInfo> bottomReplacedDataTypes, Plan plan) {
        this.replacedDataTypes = Maps.newLinkedHashMap(bottomReplacedDataTypes);
        this.plan = plan;
    }

    /** replace */
    public Plan replace() {
        Set<Integer> shouldReplaceSlots = Sets.newLinkedHashSet();
        plan.foreachUp(p -> {
            if (p instanceof LogicalTVFRelation) {
                TableValuedFunction function = ((LogicalTVFRelation) p).getFunction();
                tryRecordReplaceSlots((Plan) p, function, shouldReplaceSlots);
            } else {
                tryRecordReplaceSlots((Plan) p, p, shouldReplaceSlots);
            }
        });
        replacedDataTypes.keySet().retainAll(shouldReplaceSlots);

        if (replacedDataTypes.isEmpty()) {
            return plan;
        }
        return plan.accept(this, null);
    }

    @Override
    public Plan visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> cteProducer, Void context) {
        return super.visitLogicalCTEProducer(cteProducer, context);
    }

    @Override
    public Plan visitLogicalWindow(LogicalWindow<? extends Plan> window, Void context) {
        window = visitChildren(this, window, context);
        Pair<Boolean, ? extends List<? extends Expression>> replaced = replaceExpressions(
                window.getExpressions(), false, false);
        if (replaced.first) {
            return window.withExpressionsAndChild((List) replaced.second, window.child());
        }
        return window;
    }

    @Override
    public Plan visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, Void context) {
        Map<Slot, Slot> consumerToProducerOutputMap = cteConsumer.getConsumerToProducerOutputMap();
        Multimap<Slot, Slot> producerToConsumerOutputMap = cteConsumer.getProducerToConsumerOutputMap();

        Map<Slot, Slot> replacedConsumerToProducerOutputMap = new LinkedHashMap<>();
        Builder<Slot, Slot> replacedProducerToConsumerOutputMap = ImmutableMultimap.builder();

        boolean changed = false;
        for (Entry<Slot, Slot> kv : consumerToProducerOutputMap.entrySet()) {
            Slot consumerSlot = kv.getKey();
            Slot producerSlot = kv.getValue();
            AccessPathInfo accessPathInfo = replacedDataTypes.get(producerSlot.getExprId().asInt());
            if (accessPathInfo != null) {
                DataType prunedType = accessPathInfo.getPrunedType();
                if (!prunedType.equals(producerSlot.getDataType())) {
                    replacedDataTypes.put(consumerSlot.getExprId().asInt(), accessPathInfo);
                    changed = true;
                    producerSlot = producerSlot.withNullableAndDataType(producerSlot.nullable(), prunedType);
                    consumerSlot = consumerSlot.withNullableAndDataType(consumerSlot.nullable(), prunedType);
                }
            }
            replacedConsumerToProducerOutputMap.put(consumerSlot, producerSlot);
        }

        for (Entry<Slot, Collection<Slot>> kv : producerToConsumerOutputMap.asMap().entrySet()) {
            Slot producerSlot = kv.getKey();
            Collection<Slot> consumerSlots = kv.getValue();
            AccessPathInfo accessPathInfo = replacedDataTypes.get(producerSlot.getExprId().asInt());
            if (accessPathInfo != null && !accessPathInfo.getPrunedType().equals(producerSlot.getDataType())) {
                DataType replacedDataType = accessPathInfo.getPrunedType();
                changed = true;
                producerSlot = producerSlot.withNullableAndDataType(producerSlot.nullable(), replacedDataType);
                for (Slot consumerSlot : consumerSlots) {
                    consumerSlot = consumerSlot.withNullableAndDataType(consumerSlot.nullable(), replacedDataType);
                    replacedProducerToConsumerOutputMap.put(producerSlot, consumerSlot);
                }
            } else {
                replacedProducerToConsumerOutputMap.putAll(producerSlot, consumerSlots);
            }
        }

        if (changed) {
            return new LogicalCTEConsumer(
                    cteConsumer.getRelationId(), cteConsumer.getCteId(), cteConsumer.getName(),
                    replacedConsumerToProducerOutputMap, replacedProducerToConsumerOutputMap.build()
            );
        }
        return cteConsumer;
    }

    @Override
    public Plan visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, Void context) {
        join = visitChildren(this, join, context);
        Pair<Boolean, List<Expression>> replacedHashJoinConjuncts
                = replaceExpressions(join.getHashJoinConjuncts(), false, false);
        Pair<Boolean, List<Expression>> replacedOtherJoinConjuncts
                = replaceExpressions(join.getOtherJoinConjuncts(), false, false);

        if (replacedHashJoinConjuncts.first || replacedOtherJoinConjuncts.first) {
            return join.withJoinConjuncts(
                    replacedHashJoinConjuncts.second,
                    replacedOtherJoinConjuncts.second,
                    join.getJoinReorderContext());
        }
        return join;
    }

    @Override
    public Plan visitLogicalProject(LogicalProject<? extends Plan> project, Void context) {
        project = visitChildren(this, project, context);

        Pair<Boolean, List<NamedExpression>> projects = replaceExpressions(project.getProjects(), true, false);
        if (projects.first) {
            return project.withProjects(projects.second);
        }
        return project;
    }

    @Override
    public Plan visitLogicalPartitionTopN(LogicalPartitionTopN<? extends Plan> partitionTopN, Void context) {
        partitionTopN = visitChildren(this, partitionTopN, context);

        Pair<Boolean, List<Expression>> replacedPartitionKeys = replaceExpressions(
                partitionTopN.getPartitionKeys(), false, false);
        Pair<Boolean, List<OrderExpression>> replacedOrderExpressions
                = replaceOrderExpressions(partitionTopN.getOrderKeys());
        if (replacedPartitionKeys.first || replacedOrderExpressions.first) {
            return partitionTopN.withPartitionKeysAndOrderKeys(
                    replacedPartitionKeys.second, replacedOrderExpressions.second);
        }
        return partitionTopN;
    }

    @Override
    public Plan visitLogicalExcept(LogicalExcept except, Void context) {
        except = visitChildren(this, except, context);

        Pair<Boolean, List<List<SlotReference>>> replacedRegularChildrenOutputs = replaceMultiExpressions(
                except.getRegularChildrenOutputs());

        Pair<Boolean, List<NamedExpression>> replacedOutputs
                = replaceExpressions(except.getOutputs(), true, false);

        if (replacedRegularChildrenOutputs.first || replacedOutputs.first) {
            return new LogicalExcept(except.getQualifier(), except.getOutputs(),
                    except.getRegularChildrenOutputs(), except.children());
        }

        return except;
    }

    @Override
    public Plan visitLogicalIntersect(LogicalIntersect intersect, Void context) {
        intersect = visitChildren(this, intersect, context);

        Pair<Boolean, List<List<SlotReference>>> replacedRegularChildrenOutputs = replaceMultiExpressions(
                intersect.getRegularChildrenOutputs());

        Pair<Boolean, List<NamedExpression>> replacedOutputs
                = replaceExpressions(intersect.getOutputs(), true, false);

        if (replacedRegularChildrenOutputs.first || replacedOutputs.first) {
            return new LogicalIntersect(intersect.getQualifier(), intersect.getOutputs(),
                    intersect.getRegularChildrenOutputs(), intersect.children());
        }
        return intersect;
    }

    @Override
    public Plan visitLogicalUnion(LogicalUnion union, Void context) {
        union = visitChildren(this, union, context);

        Pair<Boolean, List<List<SlotReference>>> replacedRegularChildrenOutputs = replaceMultiExpressions(
                union.getRegularChildrenOutputs());

        Pair<Boolean, List<NamedExpression>> replacedOutputs
                = replaceExpressions(union.getOutputs(), true, false);

        if (replacedRegularChildrenOutputs.first || replacedOutputs.first) {
            return new LogicalUnion(
                    union.getQualifier(),
                    replacedOutputs.second,
                    replacedRegularChildrenOutputs.second,
                    union.getConstantExprsList(),
                    union.hasPushedFilter(),
                    union.children()
            );
        }

        return union;
    }

    @Override
    public Plan visitLogicalRepeat(LogicalRepeat<? extends Plan> repeat, Void context) {
        repeat = visitChildren(this, repeat, context);

        Pair<Boolean, List<List<Expression>>> replacedGroupingSets
                = replaceMultiExpressions(repeat.getGroupingSets());
        Pair<Boolean, List<NamedExpression>> replacedOutputs
                = replaceExpressions(repeat.getOutputExpressions(), true, false);

        if (replacedGroupingSets.first || replacedOutputs.first) {
            return repeat.withGroupSetsAndOutput(replacedGroupingSets.second, replacedOutputs.second);
        }
        return repeat;
    }

    @Override
    public Plan visitLogicalGenerate(LogicalGenerate<? extends Plan> generate, Void context) {
        generate = visitChildren(this, generate, context);

        Pair<Boolean, List<Function>> replacedGenerators
                = replaceExpressions(generate.getGenerators(), false, false);
        for (int i = 0; i < replacedGenerators.second.size(); i++) {
            DataType dataType = replacedGenerators.second.get(i).getDataType();
            replacedDataTypes.put(generate.getGeneratorOutput().get(i).getExprId().asInt(),
                    new AccessPathInfo(dataType, null, null)
            );
        }
        Pair<Boolean, List<Slot>> replacedGeneratorOutput
                = replaceExpressions(generate.getGeneratorOutput(), false, false);
        Pair<Boolean, List<Expression>> replacedConjuncts
                = replaceExpressions(generate.getConjuncts(), false, false);
        if (replacedGenerators.first || replacedGeneratorOutput.first || replacedConjuncts.first) {
            return new LogicalGenerate<>(replacedGenerators.second, replacedGeneratorOutput.second,
                    generate.getExpandColumnAlias(), replacedConjuncts.second, generate.child());
        }
        return generate;
    }

    @Override
    public Plan visitLogicalAggregate(LogicalAggregate<? extends Plan> aggregate, Void context) {
        aggregate = visitChildren(this, aggregate, context);

        Pair<Boolean, List<Expression>> replacedGroupBy = replaceExpressions(
                aggregate.getGroupByExpressions(), false, false);
        Pair<Boolean, List<NamedExpression>> replacedOutput = replaceExpressions(
                aggregate.getOutputExpressions(), true, false);

        if (replacedGroupBy.first || replacedOutput.first) {
            return aggregate.withGroupByAndOutput(replacedGroupBy.second, replacedOutput.second);
        }
        return aggregate;
    }

    @Override
    public Plan visitLogicalSort(LogicalSort<? extends Plan> sort, Void context) {
        sort = visitChildren(this, sort, context);

        Pair<Boolean, List<OrderKey>> replaced = replaceOrderKeys(sort.getOrderKeys());
        if (replaced.first) {
            return sort.withOrderKeys(replaced.second);
        }
        return sort;
    }

    @Override
    public Plan visitLogicalTopN(LogicalTopN<? extends Plan> topN, Void context) {
        topN = visitChildren(this, topN, context);

        Pair<Boolean, List<OrderKey>> replaced = replaceOrderKeys(topN.getOrderKeys());
        if (replaced.first) {
            return topN.withOrderKeys(replaced.second);
        }
        return topN;
    }

    @Override
    public Plan visitLogicalFilter(LogicalFilter<? extends Plan> filter, Void context) {
        filter = visitChildren(this, filter, context);

        Pair<Boolean, Set<Expression>> replaced = replaceExpressions(filter.getConjuncts(), false, false);
        if (replaced.first) {
            return filter.withConjuncts(replaced.second);
        }
        return filter;
    }

    @Override
    public Plan visitLogicalFileScan(LogicalFileScan fileScan, Void context) {
        if (!shouldPrunePlans.containsKey(fileScan)) {
            return fileScan;
        }

        Pair<Boolean, List<Slot>> replaced = replaceExpressions(fileScan.getOutput(), false, true);
        if (replaced.first) {
            List<Slot> replaceSlots = new ArrayList<>(replaced.second);
            // Gate the name-to-field-id access-path rewrite on the field-id access-path capability, which is
            // separate from the prune capability: a connector can honour a pruned nested type while still
            // being addressed by name. (Not the legacy exact-class IcebergExternalTable, which is dead
            // post-flip — the table is a PluginDrivenExternalTable.) The translation below is
            // connector-agnostic: it reads column.getUniqueId()/getChildren(), which the connector populates
            // with its stable field ids.
            if (fileScan.getTable() instanceof PluginDrivenExternalTable
                    && ((PluginDrivenExternalTable) fileScan.getTable()).usesFieldIdAccessPath()) {
                for (int i = 0; i < replaceSlots.size(); i++) {
                    Slot slot = replaceSlots.get(i);
                    if (!(slot instanceof SlotReference)) {
                        continue;
                    }
                    SlotReference slotReference = (SlotReference) slot;
                    Optional<List<ColumnAccessPath>> allAccessPaths = slotReference.getAllAccessPaths();
                    if (!allAccessPaths.isPresent() || !slotReference.getOriginalColumn().isPresent()) {
                        continue;
                    }
                    List<ColumnAccessPath> allAccessPathsWithId
                            = replaceAccessPathToFieldId(allAccessPaths.get(), slotReference);
                    List<ColumnAccessPath> predicateAccessPathsWithId = replaceAccessPathToFieldId(
                            slotReference.getPredicateAccessPaths().get(), slotReference);
                    replaceSlots.set(i, ((SlotReference) slot).withAccessPaths(
                            allAccessPathsWithId,
                            predicateAccessPathsWithId,
                            allAccessPaths.get(),
                            slotReference.getPredicateAccessPaths().get()
                    ));
                }
            }
            return fileScan.withCachedOutput(replaceSlots);
        }
        return fileScan;
    }

    @Override
    public Plan visitLogicalTVFRelation(LogicalTVFRelation tvfRelation, Void context) {
        if (!shouldPrunePlans.containsKey(tvfRelation)) {
            return tvfRelation;
        }
        Pair<Boolean, List<Slot>> replaced
                = replaceExpressions(tvfRelation.getOutput(), false, true);
        if (replaced.first) {
            return tvfRelation.withCachedOutputs(replaced.second);
        }
        return tvfRelation;
    }

    @Override
    public Plan visitLogicalOlapScan(LogicalOlapScan olapScan, Void context) {
        if (!shouldPrunePlans.containsKey(olapScan)) {
            return olapScan;
        }
        Pair<Boolean, List<Slot>> replaced = replaceExpressions(olapScan.getOutput(), false, true);
        if (replaced.first) {
            return olapScan.withCachedOutput(replaced.second);
        }
        return olapScan;
    }

    @Override
    public Plan visitLogicalEmptyRelation(LogicalEmptyRelation emptyRelation, Void context) {
        Pair<Boolean, List<NamedExpression>> replacedProjects
                = replaceExpressions(emptyRelation.getProjects(), true, false);

        if (replacedProjects.first) {
            return emptyRelation.withProjects(replacedProjects.second);
        }
        return emptyRelation;
    }

    @Override
    public Plan visitLogicalOneRowRelation(LogicalOneRowRelation oneRowRelation, Void context) {
        Pair<Boolean, List<NamedExpression>> replacedProjects
                = replaceExpressions(oneRowRelation.getProjects(), true, false);

        if (replacedProjects.first) {
            return oneRowRelation.withProjects(replacedProjects.second);
        }
        return oneRowRelation;
    }

    @Override
    public Plan visitLogicalResultSink(LogicalResultSink<? extends Plan> logicalResultSink, Void context) {
        logicalResultSink = visitChildren(this, logicalResultSink, context);

        Pair<Boolean, List<NamedExpression>> replacedOutput = replaceExpressions(logicalResultSink.getOutputExprs(),
                false, false);
        if (replacedOutput.first) {
            return logicalResultSink.withOutputExprs(replacedOutput.second);
        }
        return logicalResultSink;
    }

    private Pair<Boolean, List<OrderExpression>> replaceOrderExpressions(List<OrderExpression> orderExpressions) {
        ImmutableList.Builder<OrderExpression> newOrderKeys
                = ImmutableList.builderWithExpectedSize(orderExpressions.size());
        boolean changed = false;
        for (OrderExpression orderExpression : orderExpressions) {
            Expression newOrderKeyExpr = replaceSlot(orderExpression.getOrderKey().getExpr(), false);
            if (newOrderKeyExpr != orderExpression.getOrderKey().getExpr()) {
                newOrderKeys.add(new OrderExpression(orderExpression.getOrderKey().withExpression(newOrderKeyExpr)));
                changed = true;
            } else {
                newOrderKeys.add(orderExpression);
            }
        }
        return Pair.of(changed, newOrderKeys.build());
    }

    private Pair<Boolean, List<OrderKey>> replaceOrderKeys(List<OrderKey> orderKeys) {
        ImmutableList.Builder<OrderKey> newOrderKeys = ImmutableList.builderWithExpectedSize(orderKeys.size());
        boolean changed = false;
        for (OrderKey orderKey : orderKeys) {
            Expression newOrderKeyExpr = replaceSlot(orderKey.getExpr(), false);
            if (newOrderKeyExpr != orderKey.getExpr()) {
                newOrderKeys.add(orderKey.withExpression(newOrderKeyExpr));
                changed = true;
            } else {
                newOrderKeys.add(orderKey);
            }
        }
        return Pair.of(changed, newOrderKeys.build());
    }

    private <C extends Collection<E>, E extends Expression>
            Pair<Boolean, List<C>> replaceMultiExpressions(List<C> expressionsList) {
        ImmutableList.Builder<C> result = ImmutableList.builderWithExpectedSize(expressionsList.size());
        boolean changed = false;
        for (C expressions : expressionsList) {
            Pair<Boolean, C> replaced = replaceExpressions(expressions, false, false);
            changed |= replaced.first;
            result.add(replaced.second);
        }
        return Pair.of(changed, result.build());
    }

    private <C extends Collection<E>, E extends Expression> Pair<Boolean, C> replaceExpressions(
            C expressions, boolean propagateType, boolean fillAccessPaths) {
        ImmutableCollection.Builder<E> newExprs;
        if (expressions instanceof List) {
            newExprs = ImmutableList.builder();
        } else if (expressions instanceof Set) {
            newExprs = ImmutableSet.builder();
        } else {
            throw new AnalysisException("Unsupported expression type: " + expressions.getClass());
        }

        boolean changed = false;
        for (Expression oldExpr : expressions) {
            Expression newExpr = replaceSlot(oldExpr, fillAccessPaths);
            if (newExpr != oldExpr) {
                newExprs.add((E) newExpr);
                changed = true;

                if (propagateType && oldExpr instanceof NamedExpression
                        && !oldExpr.getDataType().equals(newExpr.getDataType())) {
                    replacedDataTypes.put(
                            ((NamedExpression) oldExpr).getExprId().asInt(),
                            // not need access path in the upper slots
                            new AccessPathInfo(newExpr.getDataType(), null, null)
                    );
                }
            } else {
                newExprs.add((E) oldExpr);
            }
        }
        return Pair.of(changed, (C) newExprs.build());
    }

    private Expression replaceSlot(Expression e, boolean fillAccessPath) {
        return MoreFieldsThread.keepFunctionSignature(false,
                () -> doRewriteExpression(e, fillAccessPath)
        );
    }

    private Expression doRewriteExpression(Expression e, boolean fillAccessPath) {
        if (e instanceof Lambda) {
            return rewriteLambda((Lambda) e, fillAccessPath);
        } else if (e instanceof Cast) {
            return rewriteCast((Cast) e, fillAccessPath);
        } else if (e instanceof ElementAt) {
            return rewriteElementAt((ElementAt) e, fillAccessPath);
        } else if (e instanceof SlotReference) {
            AccessPathInfo accessPathInfo = replacedDataTypes.get(((SlotReference) e).getExprId().asInt());
            if (accessPathInfo != null) {
                SlotReference newSlot = (SlotReference) ((SlotReference) e).withNullableAndDataType(
                        e.nullable(), accessPathInfo.getPrunedType());
                if (fillAccessPath) {
                    newSlot = newSlot.withAccessPaths(
                            accessPathInfo.getAllAccessPaths(), accessPathInfo.getPredicateAccessPaths()
                    );
                }
                return newSlot;
            }
        }

        ImmutableList.Builder<Expression> newChildren = ImmutableList.builderWithExpectedSize(e.arity());
        boolean changed = false;
        for (Expression child : e.children()) {
            Expression newChild = doRewriteExpression(child, fillAccessPath);
            changed |= child != newChild;
            newChildren.add(newChild);
        }
        return changed ? e.withChildren(newChildren.build()) : e;
    }

    private Expression rewriteLambda(Lambda e, boolean fillAccessPath) {
        // we should rewrite ArrayItemReference first, then we can replace the ArrayItemSlot int the lambda
        Expression[] newChildren = new Expression[e.arity()];
        for (int i = 0; i < e.arity(); i++) {
            Expression child = e.child(i);
            if (child instanceof ArrayItemReference) {
                Expression newRef = child.withChildren(doRewriteExpression(child.child(0), fillAccessPath));
                replacedDataTypes.put(((ArrayItemReference) child).getExprId().asInt(),
                        new AccessPathInfo(newRef.getDataType(), null, null));
                newChildren[i] = newRef;
            } else {
                newChildren[i] = child;
            }
        }

        for (int i = 0; i < newChildren.length; i++) {
            Expression child = newChildren[i];
            if (!(child instanceof ArrayItemReference)) {
                newChildren[i] = doRewriteExpression(child, fillAccessPath);
            }
        }

        return e.withChildren(newChildren);
    }

    private Expression rewriteCast(Cast cast, boolean fillAccessPath) {
        Expression newChild = doRewriteExpression(cast.child(0), fillAccessPath);
        if (newChild == cast.child(0)) {
            return cast;
        }

        DataType newType = cast.getDataType();
        if (cast.getDataType() instanceof NestedColumnPrunable
                && newChild.getDataType() instanceof NestedColumnPrunable) {
            DataTypeAccessTree originTree = DataTypeAccessTree.of(
                    cast.child().getDataType(), ColumnAccessPathType.DATA);
            DataTypeAccessTree prunedTree = DataTypeAccessTree.of(
                    newChild.getDataType(), ColumnAccessPathType.DATA);
            DataTypeAccessTree castTree = DataTypeAccessTree.of(
                    cast.getDataType(), ColumnAccessPathType.DATA);
            newType = prunedTree.pruneCastType(originTree, castTree);
        }

        // Rebuild through withChildren/withTargetType so the concrete cast kind survives. A
        // TRY_CAST that reaches here has kept its whole immediate child value (see
        // AccessPathExpressionCollector.visitTryCast, which never translates an access path
        // through the cast), but that child can still be rebuilt: for
        // element_at(try_cast(element_at(wrapper, 'f') as struct<...>), 'g') the collector
        // records [wrapper, f], so pruning may drop a sibling of wrapper and replace the
        // inner element_at. Constructing a Cast here would silently downgrade the whole-value
        // TRY_CAST into a strict CAST, turning its NULL result into a cast error.
        return cast.withChildren(ImmutableList.of(newChild)).withTargetType(newType);
    }

    private Expression rewriteElementAt(ElementAt elementAt, boolean fillAccessPath) {
        Expression oldTarget = elementAt.child(0);
        Expression oldIndex = elementAt.child(1);
        DataType oldTargetType = oldTarget.getDataType();
        Expression newTarget = doRewriteExpression(oldTarget, fillAccessPath);
        Expression newIndex = doRewriteExpression(oldIndex, fillAccessPath);
        if (newTarget == oldTarget && newIndex == oldIndex) {
            return elementAt;
        }
        // Resolve numeric struct selectors against the original struct before replacing the target
        // so dropping leading fields cannot shift an ordinal onto another field or out of bounds.
        if (oldTargetType instanceof StructType
                && oldIndex instanceof IntegerLikeLiteral
                && !oldTargetType.equals(newTarget.getDataType())) {
            StructField selected = ((StructType) oldTargetType)
                    .getFieldByOrdinal(((IntegerLikeLiteral) oldIndex).getBigDecimalValue());
            if (selected != null) {
                newIndex = new StringLiteral(selected.getName());
            }
        }
        return elementAt.withChildren(ImmutableList.of(newTarget, newIndex));
    }

    private List<ColumnAccessPath> replaceAccessPathToFieldId(
            List<ColumnAccessPath> originAccessPaths, SlotReference slotReference) {
        Column column = slotReference.getOriginalColumn().get();
        List<ColumnAccessPath> replacedAccessPaths = new ArrayList<>();
        for (ColumnAccessPath accessPath : originAccessPaths) {
            List<String> fieldIdAccessPath = new ArrayList<>(accessPath.getPath());
            replaceAccessPathToFieldId(
                    fieldIdAccessPath, 0, slotReference.getDataType(), column
            );
            replacedAccessPaths.add(new ColumnAccessPath(accessPath.getType(), fieldIdAccessPath));
        }
        return replacedAccessPaths;
    }

    private void replaceAccessPathToFieldId(List<String> originPath, int index, DataType type, Column column) {
        if (index >= originPath.size()) {
            return;
        }
        if (index == 0) {
            originPath.set(index, String.valueOf(column.getUniqueId()));
            replaceAccessPathToFieldId(originPath, index + 1, type, column);
        } else {
            String fieldName = originPath.get(index);
            if (type instanceof ArrayType) {
                // skip replace *
                replaceAccessPathToFieldId(
                        originPath, index + 1, ((ArrayType) type).getItemType(), column.getChildren().get(0)
                );
            } else if (type instanceof MapType) {
                if (fieldName.equals(AccessPathInfo.ACCESS_ALL) || fieldName.equals(AccessPathInfo.ACCESS_MAP_VALUES)) {
                    replaceAccessPathToFieldId(
                            originPath, index + 1, ((MapType) type).getValueType(), column.getChildren().get(1)
                    );
                }
            } else if (type instanceof StructType) {
                for (Column child : column.getChildren()) {
                    if (child.getName().equals(fieldName)) {
                        originPath.set(index, String.valueOf(child.getUniqueId()));
                        DataType childType = ((StructType) type).getNameToFields().get(fieldName).getDataType();
                        replaceAccessPathToFieldId(originPath, index + 1, childType, child);
                        break;
                    }
                }
            } else if (type instanceof VariantType) {
                // Variant object keys are data, not Iceberg schema field IDs. Replacing them with
                // the root ID destroys the physical shredding path before it reaches the scanner.
                return;
            } else {
                originPath.set(index, String.valueOf(column.getUniqueId()));
            }
        }
    }

    private void tryRecordReplaceSlots(Plan plan, Object checkObj, Set<Integer> shouldReplaceSlots) {
        if (checkObj instanceof SupportPruneNestedColumn
                && ((SupportPruneNestedColumn) checkObj).supportPruneNestedColumn()) {
            List<Slot> output = plan.getOutput();
            boolean shouldPrune = false;
            for (Slot slot : output) {
                int slotId = slot.getExprId().asInt();
                if ((slot.getDataType() instanceof NestedColumnPrunable
                        || slot.getDataType().isVariantType()
                        || slot.getDataType().isStringLikeType()
                        || slot.nullable())
                        && replacedDataTypes.containsKey(slotId)) {
                    shouldReplaceSlots.add(slotId);
                    shouldPrune = true;
                }
            }
            if (shouldPrune) {
                shouldPrunePlans.put(plan, null);
            }
        }
    }
}
