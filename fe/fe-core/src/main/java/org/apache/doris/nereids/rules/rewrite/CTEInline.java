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

import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.trees.copier.DeepCopierContext;
import org.apache.doris.nereids.trees.copier.LogicalPlanDeepCopier;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.visitor.CustomRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.trees.plans.visitor.NondeterministicFunctionCollector;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * pull up LogicalCteAnchor to the top of plan to avoid CteAnchor break other rewrite rules pattern
 * The front producer may depend on the back producer in {@code List<LogicalCTEProducer<Plan>>}
 * After this rule, we normalize all CteAnchor in plan, all CteAnchor under CteProducer should pull out
 * and put all of them to the top of plan depends on dependency tree of them.
 */
public class CTEInline extends DefaultPlanRewriter<LogicalCTEProducer<?>> implements CustomRewriter {
    // all cte used by recursive cte's recursive child should be inline
    private Set<CTEId> mustInlineCTEs;
    // MATCH filters need to reach their underlying OLAP scans.
    private Set<CTEId> matchInlineCTEs;

    @Override
    public Plan rewriteRoot(Plan plan, JobContext jobContext) {
        mustInlineCTEs = jobContext.getCascadesContext().getStatementContext().getMustInlineCTEs();
        if (!mustInlineCTEs.isEmpty()) {
            collectRecursiveCteDependencies(plan);
        }
        matchInlineCTEs = collectMatchInlineCTEs(plan);

        Plan root = plan.accept(this, null);
        // collect cte id to consumer
        root.foreach(p -> {
            if (p instanceof LogicalCTEConsumer) {
                jobContext.getCascadesContext().putCTEIdToConsumer(((LogicalCTEConsumer) p));
            }
        });
        return root;
    }

    private Set<CTEId> collectMatchInlineCTEs(Plan plan) {
        if (!plan.containsType(LogicalCTEConsumer.class)) {
            return ImmutableSet.of();
        }

        List<Plan> reachablePlans = collectReachablePlans(plan);
        List<Expression> matchPredicates = new ArrayList<>();
        for (Plan node : reachablePlans) {
            if (node instanceof LogicalFilter) {
                for (Expression conjunct : ((LogicalFilter<?>) node).getConjuncts()) {
                    if (conjunct.containsType(Match.class)) {
                        matchPredicates.add(conjunct);
                    }
                }
            } else if (node instanceof LogicalJoin) {
                LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) node;
                for (Expression conjunct : join.getOtherJoinConjuncts()) {
                    if (conjunct.containsType(Match.class)
                            && PushDownJoinOtherCondition.getPushDownChild(join, conjunct) != null) {
                        matchPredicates.add(conjunct);
                    }
                }
            }
        }
        if (matchPredicates.isEmpty()) {
            return ImmutableSet.of();
        }

        MatchLineage lineage = new MatchLineage();
        reachablePlans.forEach(lineage::collect);
        Set<CTEId> result = new HashSet<>();
        for (Expression predicate : matchPredicates) {
            List<Match> matches = predicate.collectToList(Match.class::isInstance);
            Set<CTEId> candidates = new HashSet<>();
            // Do not inline only part of an OR or a set-output lineage whose
            // remaining MATCH operands cannot be evaluated on the scans.
            if (matches.stream().allMatch(match -> lineage.trace(match, candidates))) {
                result.addAll(candidates);
            }
        }
        return result;
    }

    private List<Plan> collectReachablePlans(Plan plan) {
        Map<CTEId, LogicalCTEProducer<?>> producers = new HashMap<>();
        List<LogicalCTEProducer<?>> allProducers = plan.collectToList(p -> p instanceof LogicalCTEProducer);
        allProducers.forEach(producer -> producers.put(producer.getCteId(), producer));

        List<Plan> reachable = new ArrayList<>();
        Set<CTEId> visitedProducers = new HashSet<>();
        Deque<Plan> pending = new ArrayDeque<>();
        pending.add(plan);
        while (!pending.isEmpty()) {
            Plan node = pending.removeFirst();
            if (node instanceof LogicalCTEAnchor) {
                // Start on the query side; a producer is live only when a
                // reachable consumer refers to it.
                pending.addFirst(node.child(1));
                continue;
            }
            reachable.add(node);
            if (node instanceof LogicalCTEConsumer) {
                CTEId cteId = ((LogicalCTEConsumer) node).getCteId();
                LogicalCTEProducer<?> producer = producers.get(cteId);
                // A subtree can reference a producer outside this rewrite.
                if (producer != null && visitedProducers.add(cteId)) {
                    pending.addFirst(producer.child());
                }
            } else {
                pending.addAll(node.children());
            }
        }
        return reachable;
    }

    private static class MatchLineage {
        private final Map<ExprId, CTEId> consumerSlots = new HashMap<>();
        private final Map<ExprId, List<Expression>> slotSources = new HashMap<>();
        private final Map<ExprId, Slot> scanSlots = new HashMap<>();

        private void collect(Plan plan) {
            if (plan instanceof LogicalCTEConsumer) {
                LogicalCTEConsumer consumer = (LogicalCTEConsumer) plan;
                consumer.getConsumerToProducerOutputMap().forEach((consumerSlot, producerSlot) -> {
                    consumerSlots.put(consumerSlot.getExprId(), consumer.getCteId());
                    slotSources.put(consumerSlot.getExprId(), ImmutableList.of(producerSlot));
                });
            } else if (plan instanceof LogicalProject) {
                for (NamedExpression projection : ((LogicalProject<?>) plan).getProjects()) {
                    if (projection instanceof Alias) {
                        Expression source = ((Alias) projection).child();
                        SlotReference slot = CheckMatchExpression.getSlotFromSlotCastOrAliasChain(source);
                        if (slot != null && !projection.getExprId().equals(slot.getExprId())) {
                            slotSources.put(projection.getExprId(), ImmutableList.of(source));
                        }
                    }
                }
            } else if (plan instanceof LogicalSetOperation) {
                LogicalSetOperation setOperation = (LogicalSetOperation) plan;
                if (setOperation instanceof LogicalUnion
                        && !((LogicalUnion) setOperation).getConstantExprsList().isEmpty()) {
                    // Constant branches have no scan on which to evaluate MATCH.
                    return;
                }
                // Use the same positional mapping as PushDownFilterThroughSetOperation.
                for (int i = 0; i < setOperation.getOutputs().size(); i++) {
                    List<Expression> sources = new ArrayList<>();
                    for (List<SlotReference> childOutput : setOperation.getRegularChildrenOutputs()) {
                        sources.add(childOutput.get(i));
                    }
                    slotSources.put(setOperation.getOutputs().get(i).getExprId(), sources);
                }
            } else if (plan instanceof LogicalOlapScan) {
                for (Slot slot : plan.getOutput()) {
                    scanSlots.put(slot.getExprId(), slot);
                }
            }
        }

        private boolean trace(Match match, Set<CTEId> candidates) {
            if (!(match.right() instanceof Literal)) {
                return false;
            }
            Deque<Expression> pending = new ArrayDeque<>();
            Set<Expression> visited = new HashSet<>();
            pending.add(match.left());
            while (!pending.isEmpty()) {
                Expression left = pending.removeFirst();
                if (!visited.add(left)) {
                    continue;
                }
                SlotReference slot = CheckMatchExpression.getSlotFromSlotCastOrAliasChain(left);
                if (slot == null) {
                    return false;
                }
                ExprId id = slot.getExprId();
                Slot scanSlot = scanSlots.get(id);
                if (scanSlot != null) {
                    // Preserve the cast chain and validate using the actual scan
                    // column (including its type and index metadata).
                    Expression scanLeft = ExpressionUtils.replace(left, ImmutableMap.of(slot, scanSlot));
                    if (!CheckMatchExpression.isValidForScan(
                            match.withChildren(ImmutableList.of(scanLeft, match.right())))) {
                        return false;
                    }
                    continue;
                }
                List<Expression> sources = slotSources.get(id);
                if (sources == null || sources.isEmpty()) {
                    // An unsupported/computed projection cannot establish a scan operand.
                    return false;
                }
                CTEId cteId = consumerSlots.get(id);
                if (cteId != null) {
                    candidates.add(cteId);
                }
                for (Expression source : sources) {
                    pending.add(ExpressionUtils.replace(left, ImmutableMap.of(slot, source)));
                }
            }
            return true;
        }
    }

    private void collectRecursiveCteDependencies(Plan plan) {
        // Resolve the transitive dependencies before making any materialization decisions.
        // Otherwise an outer producer can remain shared by independent recursive controllers
        // even when its consumers are inside CTEs that must be inlined.
        List<LogicalCTEProducer<?>> producers = plan.collectToList(p -> p instanceof LogicalCTEProducer);
        boolean changed;
        do {
            changed = false;
            for (LogicalCTEProducer<?> producer : producers) {
                if (mustInlineCTEs.contains(producer.getCteId())) {
                    List<LogicalCTEConsumer> consumers = producer.child()
                            .collectToList(p -> p instanceof LogicalCTEConsumer);
                    for (LogicalCTEConsumer consumer : consumers) {
                        changed |= mustInlineCTEs.add(consumer.getCteId());
                    }
                }
            }
        } while (changed);
    }

    @Override
    public Plan visitLogicalCTEAnchor(LogicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor,
            LogicalCTEProducer<?> producer) {
        if (producer != null) {
            // process upper anchor
            List<Plan> children = cteAnchor.children().stream()
                    .map(c -> c.accept(this, producer))
                    .collect(ImmutableList.toImmutableList());
            return cteAnchor.withChildren(children);
        } else {
            // process this anchor
            List<LogicalCTEConsumer> consumers = cteAnchor.child(1).collectToList(p -> {
                if (p instanceof LogicalCTEConsumer) {
                    return ((LogicalCTEConsumer) p).getCteId().equals(cteAnchor.getCteId());
                }
                return false;
            });
            if (mustInlineCTEs.contains(cteAnchor.getCteId())) {
                // should inline
                Plan root = cteAnchor.right().accept(this, (LogicalCTEProducer<?>) cteAnchor.left());
                // process child
                return root.accept(this, null);
            } else {
                ConnectContext connectContext = ConnectContext.get();
                LogicalCTEProducer<?> cteProducer = (LogicalCTEProducer<?>) cteAnchor.left();
                if (connectContext.getSessionVariable().enableCTEMaterialize
                        && ((consumers.size() > connectContext.getSessionVariable().inlineCTEReferencedThreshold
                                && (!matchInlineCTEs.contains(cteAnchor.getCteId())
                                        || containsUnseededTableSample(cteProducer)))
                                || containsNondeterministicFunction(cteProducer))) {
                    // not inline
                    Plan right = cteAnchor.right().accept(this, null);
                    return cteAnchor.withChildren(cteAnchor.left(), right);
                } else {
                    // should inline
                    Plan root = cteAnchor.right().accept(this, cteProducer);
                    // process child
                    return root.accept(this, null);
                }
            }
        }
    }

    @Override
    public Plan visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, LogicalCTEProducer<?> producer) {
        if (producer != null && cteConsumer.getCteId().equals(producer.getCteId())) {
            DeepCopierContext deepCopierContext = new DeepCopierContext();
            Plan inlinedPlan = LogicalPlanDeepCopier.INSTANCE
                    .deepCopy((LogicalPlan) producer.child(), deepCopierContext);
            List<NamedExpression> projects = Lists.newArrayList();
            for (Slot consumerSlot : cteConsumer.getOutput()) {
                Slot producerSlot = cteConsumer.getProducerSlot(consumerSlot);
                ExprId inlineExprId = deepCopierContext.exprIdReplaceMap.get(producerSlot.getExprId());
                List<Expression> childrenExprs = new ArrayList<>();
                childrenExprs.add(producerSlot.withExprId(inlineExprId));
                Alias alias = new Alias(consumerSlot.getExprId(), childrenExprs, consumerSlot.getName(),
                        producerSlot.getQualifier(), false);
                projects.add(alias);
            }
            return new LogicalProject<>(projects, inlinedPlan);
        }
        return cteConsumer;
    }

    private boolean containsNondeterministicFunction(LogicalCTEProducer<?> producer) {
        List<Expression> nondeterministicFunctions = new ArrayList<>();
        producer.accept(NondeterministicFunctionCollector.INSTANCE, nondeterministicFunctions);
        return !nondeterministicFunctions.isEmpty();
    }

    private boolean containsUnseededTableSample(LogicalCTEProducer<?> producer) {
        // MATCH-driven inlining must not turn one shared random sample into
        // independently sampled scans. Keep the normal reference-count policy.
        return producer.anyMatch(p -> (p instanceof LogicalOlapScan
                && ((LogicalOlapScan) p).getTableSample().filter(sample -> sample.seek == -1).isPresent())
                || (p instanceof LogicalFileScan
                && ((LogicalFileScan) p).getTableSample().filter(sample -> sample.seek == -1).isPresent()));
    }
}
