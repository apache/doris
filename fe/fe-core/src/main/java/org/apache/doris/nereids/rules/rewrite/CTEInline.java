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

import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.trees.copier.DeepCopierContext;
import org.apache.doris.nereids.trees.copier.LogicalPlanDeepCopier;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEAnchor;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.nereids.trees.plans.visitor.CustomRewriter;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.trees.plans.visitor.NondeterministicFunctionCollector;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;

import java.util.ArrayList;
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

    @Override
    public Plan rewriteRoot(Plan plan, JobContext jobContext) {
        mustInlineCTEs = jobContext.getCascadesContext().getStatementContext().getMustInlineCTEs();
        if (!mustInlineCTEs.isEmpty()) {
            collectRecursiveCteDependencies(plan);
        }

        Plan root = plan.accept(this, null);
        // collect cte id to consumer
        root.foreach(p -> {
            if (p instanceof LogicalCTEConsumer) {
                jobContext.getCascadesContext().putCTEIdToConsumer(((LogicalCTEConsumer) p));
            }
        });
        return root;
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
            return inlineConsumer(cteConsumer, producer);
        }
        return cteConsumer;
    }

    static Plan inlineConsumer(LogicalCTEConsumer cteConsumer, LogicalCTEProducer<?> producer) {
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

    private boolean containsNondeterministicFunction(LogicalCTEProducer<?> producer) {
        List<Expression> nondeterministicFunctions = new ArrayList<>();
        producer.accept(NondeterministicFunctionCollector.INSTANCE, nondeterministicFunctions);
        return !nondeterministicFunctions.isEmpty();
    }

    /**
     * Inlines only the given CTE producers in a single traversal, including references inside
     * other CTE producers, without reconsidering materialization for unrelated CTEs.
     * Eligible producer bodies contain no CTE consumers, so no dependency expansion is needed.
     */
    static Plan inlineSpecificProducers(Plan plan, Map<CTEId, LogicalCTEProducer<?>> producersToInline) {
        if (producersToInline.isEmpty()) {
            return plan;
        }
        return plan.accept(new DefaultPlanRewriter<Void>() {
            @Override
            public Plan visitLogicalCTEAnchor(LogicalCTEAnchor<? extends Plan, ? extends Plan> cteAnchor,
                    Void context) {
                if (producersToInline.containsKey(cteAnchor.getCteId())) {
                    return cteAnchor.right().accept(this, context);
                }
                Plan left = cteAnchor.left().accept(this, context);
                Plan right = cteAnchor.right().accept(this, context);
                return cteAnchor.withChildren(left, right);
            }

            @Override
            public Plan visitLogicalCTEConsumer(LogicalCTEConsumer cteConsumer, Void context) {
                LogicalCTEProducer<?> producer = producersToInline.get(cteConsumer.getCteId());
                if (producer != null) {
                    return inlineConsumer(cteConsumer, producer);
                }
                return cteConsumer;
            }
        }, null);
    }

    /**
     * Clears CTE rewrite caches and rebuilds producer and consumer maps from {@code plan}.
     */
    public static void refreshCteContext(CascadesContext cascadesContext, Plan plan) {
        StatementContext statementContext = cascadesContext.getStatementContext();
        statementContext.clearCteEnvironment();
        plan.foreach(p -> {
            if (p instanceof LogicalCTEAnchor) {
                LogicalCTEAnchor<?, ?> anchor = (LogicalCTEAnchor<?, ?>) p;
                statementContext.setCteProducer(anchor.getCteId(), (LogicalCTEProducer<?>) anchor.left());
            } else if (p instanceof LogicalCTEConsumer) {
                cascadesContext.putCTEIdToConsumer((LogicalCTEConsumer) p);
            }
            return false;
        });
    }

    static boolean isSimpleScanForIvmCte(Plan plan) {
        if (plan instanceof LogicalProject || plan instanceof LogicalFilter || plan instanceof LogicalSubQueryAlias) {
            return isSimpleScanForIvmCte(plan.child(0));
        }
        if (plan instanceof LogicalEmptyRelation) {
            return true;
        }
        if (plan instanceof LogicalOlapScan && !(plan instanceof LogicalOlapTableStreamScan)) {
            return !(((LogicalOlapScan) plan).getTable() instanceof OlapChangelogTableWrapper);
        }
        return false;
    }
}
