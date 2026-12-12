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
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSetOperation;
import org.apache.doris.nereids.trees.plans.logical.LogicalTopN;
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
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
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

        Map<CTEId, LogicalCTEProducer<?>> producers = new HashMap<>();
        List<LogicalCTEProducer<?>> allProducers = plan.collectToList(p -> p instanceof LogicalCTEProducer);
        allProducers.forEach(producer -> producers.put(producer.getCteId(), producer));

        MatchLineage lineage = new MatchLineage(producers);
        List<Set<CTEId>> candidateGroups = new ArrayList<>();
        Set<CTEId> keepShared = new HashSet<>();
        for (Plan node : collectReachablePlans(plan, producers)) {
            if (node instanceof LogicalFilter) {
                for (Expression conjunct : ((LogicalFilter<?>) node).getConjuncts()) {
                    collectMatchCandidates(node.child(0), conjunct, lineage, candidateGroups, keepShared);
                }
            } else if (node instanceof LogicalJoin) {
                LogicalJoin<?, ?> join = (LogicalJoin<?, ?>) node;
                for (Expression conjunct : join.getOtherJoinConjuncts()) {
                    if (conjunct.containsType(Match.class)) {
                        Plan child = PushDownJoinOtherCondition.getPushDownChild(join, conjunct);
                        if (child != null) {
                            collectMatchCandidates(child, conjunct, lineage, candidateGroups, keepShared);
                        }
                    }
                }
            }
        }
        Set<CTEId> result = new HashSet<>();
        for (Set<CTEId> group : candidateGroups) {
            // Inlining a CTE replaces all its consumers. Another predicate may
            // need the shared columns to evaluate a computed MATCH operand.
            if (Collections.disjoint(group, keepShared)) {
                result.addAll(group);
            }
        }
        return result;
    }

    private void collectMatchCandidates(Plan input, Expression predicate, MatchLineage lineage,
            List<Set<CTEId>> candidateGroups, Set<CTEId> keepShared) {
        List<Match> matches = predicate.collectToList(Match.class::isInstance);
        if (matches.isEmpty()) {
            return;
        }
        Set<CTEId> candidates = new HashSet<>();
        boolean canPushToScans = true;
        for (Match match : matches) {
            // Examine every MATCH even when another operand already failed.
            if (!lineage.trace(input, match, candidates, keepShared)) {
                canPushToScans = false;
            }
        }
        if (canPushToScans && !candidates.isEmpty()) {
            candidateGroups.add(candidates);
        }
    }

    private List<Plan> collectReachablePlans(Plan plan, Map<CTEId, LogicalCTEProducer<?>> producers) {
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
        private final Map<CTEId, LogicalCTEProducer<?>> producers;

        private MatchLineage(Map<CTEId, LogicalCTEProducer<?>> producers) {
            this.producers = producers;
        }

        private boolean trace(Plan input, Match match, Set<CTEId> candidates, Set<CTEId> keepShared) {
            MatchTrace trace = new MatchTrace(match, candidates, keepShared);
            boolean literal = match.right() instanceof Literal;
            if (!literal) {
                trace(input, new Operand(match.right(), false), trace);
            }
            return trace(input, new Operand(match.left(), literal), trace) == Pushdown.VALID;
        }

        private Pushdown trace(Plan plan, Operand operand, MatchTrace trace) {
            Map<Operand, Pushdown> results = trace.results.computeIfAbsent(plan, key -> new HashMap<>());
            Pushdown result = results.get(operand);
            if (result == null) {
                result = traceSources(plan, operand, trace);
                results.put(operand, result);
            }
            return result;
        }

        private Pushdown traceSources(Plan plan, Operand operand, MatchTrace trace) {
            // A filter above a row limit cannot be evaluated below it. Keep
            // the plan position because the limit forwards the same ExprIds.
            if (plan instanceof LogicalLimit || plan instanceof LogicalTopN) {
                return Pushdown.BLOCKED;
            }
            Expression expression = operand.expression();
            SlotReference slot = CheckMatchExpression.getSlotFromSlotCastOrAliasChain(expression);
            if (slot == null) {
                // Follow the inputs of a computed operand to identify the
                // consumers whose inlining could expose it to a scan filter.
                for (Slot input : expression.getInputSlots()) {
                    trace(plan, new Operand(input, false), trace);
                }
                return Pushdown.INVALID;
            }
            if (plan instanceof LogicalOlapScan) {
                boolean valid = operand.valid() && plan.getOutput().stream().filter(slot::equals).anyMatch(scanSlot -> {
                    Expression scanLeft = ExpressionUtils.replace(expression, ImmutableMap.of(slot, scanSlot));
                    return CheckMatchExpression.isValidForScan(
                            trace.match.withChildren(ImmutableList.of(scanLeft, trace.match.right())));
                });
                return valid ? Pushdown.VALID : Pushdown.INVALID;
            }
            List<MatchInput> sources = getSources(plan, expression, slot);
            Pushdown result = sources.isEmpty() ? Pushdown.INVALID : Pushdown.VALID;
            if (plan instanceof LogicalUnion && !((LogicalUnion) plan).getConstantExprsList().isEmpty()) {
                result = Pushdown.BLOCKED;
            }
            for (MatchInput source : sources) {
                Pushdown child = trace(source.plan(), new Operand(source.expression(), operand.valid()), trace);
                result = result.combine(child);
            }
            if (plan instanceof LogicalCTEConsumer) {
                CTEId cteId = ((LogicalCTEConsumer) plan).getCteId();
                if (result == Pushdown.INVALID) {
                    trace.keepShared.add(cteId);
                } else if (result == Pushdown.VALID) {
                    trace.candidates.add(cteId);
                }
            }
            return result;
        }

        private List<MatchInput> getSources(Plan plan, Expression expression, SlotReference slot) {
            if (plan instanceof LogicalCTEConsumer) {
                LogicalCTEConsumer consumer = (LogicalCTEConsumer) plan;
                LogicalCTEProducer<?> producer = producers.get(consumer.getCteId());
                // A subtree can reference a producer outside the current rewrite.
                return producer == null ? ImmutableList.of()
                        : ImmutableList.of(remap(producer.child(), expression, slot, consumer.getProducerSlot(slot)));
            }
            ExprId id = slot.getExprId();
            if (plan instanceof LogicalProject) {
                for (NamedExpression projection : ((LogicalProject<?>) plan).getProjects()) {
                    if (projection instanceof Alias && projection.getExprId().equals(id)) {
                        return ImmutableList.of(remap(plan.child(0), expression, slot, ((Alias) projection).child()));
                    }
                }
            } else if (plan instanceof LogicalSetOperation) {
                LogicalSetOperation set = (LogicalSetOperation) plan;
                // Use the same positional mapping as PushDownFilterThroughSetOperation.
                for (int i = 0; i < set.getOutputs().size(); i++) {
                    if (set.getOutputs().get(i).getExprId().equals(id)) {
                        List<MatchInput> sources = new ArrayList<>();
                        for (int child = 0; child < set.arity(); child++) {
                            sources.add(remap(set.child(child), expression, slot,
                                    set.getRegularChildrenOutputs().get(child).get(i)));
                        }
                        return sources;
                    }
                }
            }
            List<MatchInput> sources = new ArrayList<>();
            for (Plan child : plan.children()) {
                if (child.getOutputExprIdSet().contains(id)) {
                    sources.add(new MatchInput(child, expression));
                }
            }
            return sources;
        }

        private MatchInput remap(Plan plan, Expression expression, SlotReference slot, Expression source) {
            return new MatchInput(plan, ExpressionUtils.replace(expression, ImmutableMap.of(slot, source)));
        }

        private enum Pushdown {
            VALID, BLOCKED, INVALID;

            private Pushdown combine(Pushdown other) {
                if (this == INVALID || other == INVALID) {
                    return INVALID;
                }
                return this == BLOCKED || other == BLOCKED ? BLOCKED : VALID;
            }
        }

        private static class MatchTrace {
            private final Match match;
            private final Set<CTEId> candidates;
            private final Set<CTEId> keepShared;
            private final Map<Plan, Map<Operand, Pushdown>> results = new IdentityHashMap<>();

            private MatchTrace(Match match, Set<CTEId> candidates, Set<CTEId> keepShared) {
                this.match = match;
                this.candidates = candidates;
                this.keepShared = keepShared;
            }
        }

        private record MatchInput(Plan plan, Expression expression) {
        }

        private record Operand(Expression expression, boolean valid) {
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
                                        || containsTableSample(cteProducer)))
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

    private boolean containsTableSample(LogicalCTEProducer<?> producer) {
        // Consumer filters can prune different partitions in inlined copies.
        // Even a fixed seed can pick different tablets from those partitions.
        return producer.anyMatch(p -> (p instanceof LogicalOlapScan
                && ((LogicalOlapScan) p).getTableSample().isPresent())
                || (p instanceof LogicalFileScan
                && ((LogicalFileScan) p).getTableSample().isPresent()));
    }
}
