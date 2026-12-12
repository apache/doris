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

import org.apache.doris.catalog.OlapTable;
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
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Score;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.visitor.CustomRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.trees.plans.visitor.NondeterministicFunctionCollector;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Lists;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

    @Override
    public Plan rewriteRoot(Plan plan, JobContext jobContext) {
        mustInlineCTEs = jobContext.getCascadesContext().getStatementContext().getMustInlineCTEs();
        if (!mustInlineCTEs.isEmpty()) {
            collectRecursiveCteDependencies(plan);
        }
        Plan root = plan.accept(this, null);
        // A MATCH projection does not produce the BM25 scores of a MATCH filter.
        if (root.containsType(LogicalCTEConsumer.class) && root.anyMatch(p -> hasMatchPredicate((Plan) p))
                && !root.anyMatch(p -> ((Plan) p).getExpressions().stream()
                        .anyMatch(e -> e.containsType(Score.class)))) {
            root = new SharedMatchProjection(root).rewrite(root);
        }
        // collect cte id to consumer
        root.foreach(p -> {
            if (p instanceof LogicalCTEConsumer) {
                jobContext.getCascadesContext().putCTEIdToConsumer(((LogicalCTEConsumer) p));
            }
        });
        return root;
    }

    private static boolean hasMatchPredicate(Plan plan) {
        return (plan instanceof LogicalFilter || plan instanceof LogicalJoin)
                && plan.getExpressions().stream().anyMatch(e -> e.containsType(Match.class));
    }

    /** Add MATCH projections to producers and update their consumers in the same rewrite. */
    private static class SharedMatchProjection extends DefaultPlanRewriter<Void> {
        private final Map<CTEId, LogicalCTEProducer<?>> producers = new HashMap<>();
        private final Set<CTEId> reachableProducers = new HashSet<>();
        private final Map<CTEId, Map<Match, Alias>> matchOutputs = new HashMap<>();

        private SharedMatchProjection(Plan root) {
            List<LogicalCTEProducer<?>> all = root.collectToList(LogicalCTEProducer.class::isInstance);
            all.forEach(producer -> producers.put(producer.getCteId(), producer));
            Deque<Plan> pending = new ArrayDeque<>();
            pending.add(root);
            while (!pending.isEmpty()) {
                Plan node = pending.removeFirst();
                if (node instanceof LogicalCTEAnchor) {
                    pending.add(node.child(1));
                } else if (node instanceof LogicalCTEConsumer) {
                    CTEId id = ((LogicalCTEConsumer) node).getCteId();
                    LogicalCTEProducer<?> producer = producers.get(id);
                    // An independently rewritten subtree can refer to an outside producer.
                    if (producer != null && reachableProducers.add(id)) {
                        pending.add(producer.child());
                    }
                } else {
                    pending.addAll(node.children());
                }
            }
        }

        private Plan rewrite(Plan root) {
            Plan consumers = root.accept(this, null);
            if (matchOutputs.isEmpty()) {
                return consumers;
            }
            return consumers.accept(new DefaultPlanRewriter<Void>() {
                @Override
                public Plan visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> producer, Void context) {
                    LogicalCTEProducer<?> rewritten = (LogicalCTEProducer<?>) super.visit(producer, context);
                    Map<Match, Alias> matches = matchOutputs.get(producer.getCteId());
                    if (matches == null) {
                        return rewritten;
                    }
                    Plan child = rewritten.child();
                    List<NamedExpression> outputs = new ArrayList<>(child.getOutput());
                    outputs.addAll(matches.values());
                    // A normal Project output carries the Boolean across the CTE,
                    // even when the expression is later evaluated in a Scan virtual slot.
                    return rewritten.withChildren(ImmutableList.of(new LogicalProject<>(outputs, child)));
                }
            }, null);
        }

        @Override
        public Plan visitLogicalCTEProducer(LogicalCTEProducer<? extends Plan> producer, Void context) {
            return reachableProducers.contains(producer.getCteId()) ? super.visit(producer, context) : producer;
        }

        @Override
        public Plan visitLogicalFilter(LogicalFilter<? extends Plan> filter, Void context) {
            LogicalFilter<?> rewritten = (LogicalFilter<?>) super.visit(filter, context);
            Plan input = rewritten.child();
            ImmutableSet.Builder<Expression> conjuncts = ImmutableSet.builder();
            boolean changed = false;
            for (Expression conjunct : rewritten.getConjuncts()) {
                RewrittenPredicate result = rewritePredicate(input, conjunct);
                input = result.input();
                conjuncts.add(result.expression());
                changed |= result.expression() != conjunct;
            }
            if (!changed) {
                return rewritten;
            }
            return new LogicalProject<>(ImmutableList.copyOf(filter.getOutput()),
                    rewritten.withConjunctsAndChild(conjuncts.build(), input));
        }

        @Override
        public Plan visitLogicalJoin(LogicalJoin<? extends Plan, ? extends Plan> join, Void context) {
            LogicalJoin<?, ?> rewritten = (LogicalJoin<?, ?>) super.visit(join, context);
            Plan left = rewritten.left();
            Plan right = rewritten.right();
            List<Expression> conjuncts = new ArrayList<>(rewritten.getOtherJoinConjuncts().size());
            boolean changed = false;
            for (Expression conjunct : rewritten.getOtherJoinConjuncts()) {
                Plan input = conjunct.containsType(Match.class)
                        ? PushDownJoinOtherCondition.getPushDownChild(rewritten, conjunct) : null;
                if (input == rewritten.left()) {
                    RewrittenPredicate result = rewritePredicate(left, conjunct);
                    left = result.input();
                    conjuncts.add(result.expression());
                    changed |= result.expression() != conjunct;
                } else if (input == rewritten.right()) {
                    RewrittenPredicate result = rewritePredicate(right, conjunct);
                    right = result.input();
                    conjuncts.add(result.expression());
                    changed |= result.expression() != conjunct;
                } else {
                    conjuncts.add(conjunct);
                }
            }
            if (!changed) {
                return rewritten;
            }
            return new LogicalProject<>(ImmutableList.copyOf(join.getOutput()), rewritten.withConjunctsChildren(
                    rewritten.getHashJoinConjuncts(), conjuncts, left, right, rewritten.getJoinReorderContext()));
        }

        private RewrittenPredicate rewritePredicate(Plan input, Expression predicate) {
            Map<Expression, Expression> replacements = new HashMap<>();
            for (Match match : predicate.<Match>collectToList(Match.class::isInstance)) {
                if (!(match.left() instanceof SlotReference) || !(match.right() instanceof Literal)
                        || !match.left().getDataType().isStringLikeType()) {
                    continue;
                }
                Optional<ProjectedMatch> result = addMatchOutput(input, (SlotReference) match.left(), match);
                if (result.isPresent()) {
                    input = result.get().input();
                    replacements.put(match, result.get().slot());
                }
            }
            return new RewrittenPredicate(input,
                    replacements.isEmpty() ? predicate : ExpressionUtils.replace(predicate, replacements));
        }

        private Optional<ProjectedMatch> addMatchOutput(Plan input, SlotReference slot, Match match) {
            if (input instanceof LogicalCTEConsumer) {
                return addConsumerOutput((LogicalCTEConsumer) input, slot, match);
            }
            if (input instanceof LogicalProject && !((LogicalProject<?>) input).isDistinct()) {
                LogicalProject<?> project = (LogicalProject<?>) input;
                for (NamedExpression projection : project.getProjects()) {
                    if (projection.getExprId().equals(slot.getExprId())) {
                        Expression source = projection instanceof Alias ? ((Alias) projection).child() : projection;
                        // Substituting a cast or computation can expose a different analyzer.
                        if (source instanceof SlotReference && sameMatchColumn(slot, (SlotReference) source)) {
                            return addMatchOutput(project.child(), (SlotReference) source, match).map(result -> {
                                if (project.getOutputSet().contains(result.slot())) {
                                    return new ProjectedMatch(project, result.slot());
                                }
                                List<NamedExpression> outputs = new ArrayList<>(project.getProjects());
                                outputs.add(result.slot());
                                return new ProjectedMatch(project.withProjectsAndChild(outputs, result.input()),
                                        result.slot());
                            });
                        }
                        break;
                    }
                }
            } else if (input instanceof LogicalSubQueryAlias || input instanceof LogicalFilter) {
                // These operators forward the original column and retain the new Boolean.
                return addMatchOutput(input.child(0), slot, match)
                        .map(result -> new ProjectedMatch(input.withChildren(result.input()), result.slot()));
            }
            return Optional.empty();
        }

        private Optional<ProjectedMatch> addConsumerOutput(
                LogicalCTEConsumer consumer, SlotReference slot, Match match) {
            if (!reachableProducers.contains(consumer.getCteId()) || !consumer.getOutputSet().contains(slot)) {
                return Optional.empty();
            }
            Slot mappedSource = consumer.getProducerSlot(slot);
            Slot producerSource = producers.get(consumer.getCteId()).getOutput().stream()
                    .filter(mappedSource::equals).findFirst().orElse(null);
            if (!(producerSource instanceof SlotReference) || !sameMatchColumn(slot, (SlotReference) producerSource)
                    || !sameMatchColumn((SlotReference) match.left(), (SlotReference) producerSource)
                    || !slot.getOriginalTable().filter(OlapTable.class::isInstance).isPresent()
                    || !slot.getOriginalColumn().isPresent() || !slot.getSubPath().isEmpty()) {
                return Optional.empty();
            }
            Match mapped = match.withChildren(ImmutableList.of(producerSource, match.right()));
            Alias result = matchOutputs.computeIfAbsent(consumer.getCteId(), id -> new LinkedHashMap<>())
                    .computeIfAbsent(mapped, expression -> {
                        ExprId id = StatementScopeIdGenerator.newExprId();
                        return new Alias(id, expression, "__DORIS_CTE_MATCH_" + id);
                    });
            Slot producerOutput = result.toSlot();
            for (Slot existing : consumer.getProducerToConsumerOutputMap().get(producerOutput)) {
                return Optional.of(new ProjectedMatch(consumer, existing));
            }
            Slot consumerOutput = LogicalCTEConsumer.generateConsumerSlot(consumer.getName(), producerOutput);
            Map<Slot, Slot> consumerToProducer = new LinkedHashMap<>(consumer.getConsumerToProducerOutputMap());
            consumerToProducer.put(consumerOutput, producerOutput);
            LinkedHashMultimap<Slot, Slot> producerToConsumer =
                    LinkedHashMultimap.create(consumer.getProducerToConsumerOutputMap());
            producerToConsumer.put(producerOutput, consumerOutput);
            return Optional.of(new ProjectedMatch(
                    consumer.withTwoMaps(consumerToProducer, producerToConsumer), consumerOutput));
        }

        private boolean sameMatchColumn(SlotReference left, SlotReference right) {
            return left.getDataType().equals(right.getDataType())
                    && left.getOriginalTable().equals(right.getOriginalTable())
                    && left.getOriginalColumn().equals(right.getOriginalColumn())
                    && left.getSubPath().equals(right.getSubPath());
        }

        private record RewrittenPredicate(Plan input, Expression expression) {
        }

        private record ProjectedMatch(Plan input, Slot slot) {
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
                        && (consumers.size() > connectContext.getSessionVariable().inlineCTEReferencedThreshold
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

}
