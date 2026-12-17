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
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.Sort;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.nereids.util.ExpressionUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Multimap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Part of the final RewriteCteChildren pass. Only a standalone positive filter requests a search.
 * Trace each request down the input column's lineage, then carry its result back to each use.
 * A projection or negation can reuse a result, but cannot cause a guarded search to run eagerly.
 */
final class SharedMatchProjection extends DefaultPlanRewriter<Void> {
    private final Map<CTEId, Plan> producers = new HashMap<>();
    // Key by the original plan instance: equivalent readers still need independent slot mappings.
    private final Map<Plan, Map<Match, NamedExpression>> outputs = new IdentityHashMap<>();
    private final Map<LogicalCTEConsumer, Map<Slot, Slot>> readerSlots = new IdentityHashMap<>();

    SharedMatchProjection(Plan plan) {
        // Anchor producers precede their readers. Register all searches before resolving uses, so
        // SELECT and NOT can refer to a search requested by a later reader or dependent producer.
        plan.foreach(p -> {
            if (p instanceof LogicalCTEProducer<?> producer) {
                producers.put(producer.getCteId(), producer.child());
            } else if (p instanceof LogicalFilter<?> filter && filter.child() instanceof LogicalCTEConsumer reader) {
                for (Expression predicate : filter.getConjuncts()) {
                    if (predicate instanceof Match match) {
                        resolve(reader, match.withResolvedAnalyzer(), true);
                    }
                }
            }
        });
    }

    private Optional<Slot> resolve(Plan plan, Match match, boolean create) {
        NamedExpression existing = outputs.getOrDefault(plan, Map.of()).get(match);
        if (existing != null) {
            return Optional.of(existing.toSlot());
        }
        Optional<Slot> result;
        if (plan instanceof LogicalCTEConsumer reader) {
            result = read(reader, match, create);
        } else if (create && plan instanceof LogicalOlapScan scan && scan.canPushDownVirtualColumns()) {
            // Leave the scan virtual column to PushDownMatchProjectionAsVirtualColumn.
            return Optional.of(compute(plan, match));
        } else {
            result = inputMatch(plan, match).flatMap(input -> resolve(plan.child(0), input, create));
        }
        result.ifPresent(slot -> outputs.computeIfAbsent(plan, key -> new LinkedHashMap<>()).put(match, slot));
        return result;
    }

    /** Only a direct column or rename can keep the same analyzer and the same result for each row. */
    private Optional<Match> inputMatch(Plan plan, Match match) {
        Expression input = match.left();
        if (plan instanceof LogicalProject<?> project && !project.isDistinct()) {
            input = project.getAliasToProducer().getOrDefault(input, input);
        } else if (plan instanceof LogicalAggregate<?> aggregate && !aggregate.getSourceRepeat().isPresent()) {
            // A search on an unmodified grouping key is constant within each group. Carrying it as
            // an additional key therefore cannot split a group or change an aggregate value.
            input = ExpressionUtils.generateReplaceMap(aggregate.getOutputExpressions()).getOrDefault(input, input);
            if (!aggregate.getGroupByExpressions().contains(input)) {
                return Optional.empty();
            }
        } else if (!(plan instanceof LogicalFilter<?> || plan instanceof Sort || plan instanceof LogicalLimit<?>
                || plan instanceof LogicalWindow<?>)) {
            return Optional.empty();
        }
        if (!(input instanceof SlotReference) || !plan.child(0).getOutputSet().contains(input)) {
            return Optional.empty();
        }
        return Optional.of(input == match.left() ? match : match.withChildren(ImmutableList.of(input, match.right())));
    }

    private Optional<Slot> read(LogicalCTEConsumer reader, Match match, boolean create) {
        Plan producer = producers.get(reader.getCteId());
        // An independently rewritten subtree can refer to an outside producer.
        if (producer == null || !(match.left() instanceof SlotReference slot) || !(match.right() instanceof Literal)
                || !Match.isTextOperand(slot.getDataType()) || !reader.getOutputSet().contains(slot)
                || !slot.getOriginalTable().filter(OlapTable.class::isInstance).isPresent()
                || !slot.getOriginalColumn().isPresent() || !slot.getSubPath().isEmpty()) {
            return Optional.empty();
        }
        // Compare the actual producer output, since a cast or computation can change the analyzer.
        Slot mapped = reader.getProducerSlot(slot);
        Slot source = producer.getOutput().stream().filter(mapped::equals).findFirst().orElse(null);
        if (!(source instanceof SlotReference original) || !slot.getDataType().equals(original.getDataType())
                || !slot.getOriginalTable().equals(original.getOriginalTable())
                || !slot.getOriginalColumn().equals(original.getOriginalColumn())
                || !slot.getSubPath().equals(original.getSubPath())) {
            return Optional.empty();
        }
        Match key = match.withChildren(ImmutableList.of(source, match.right()));
        Slot producerSlot;
        if (create) {
            // If the producer has no safe path to a scan, retain evaluation on its original output.
            producerSlot = resolve(producer, key, true).orElseGet(() -> compute(producer, key));
        } else {
            NamedExpression output = outputs.getOrDefault(producer, Map.of()).get(key);
            if (output == null) {
                return Optional.empty();
            }
            producerSlot = output.toSlot();
        }
        return Optional.of(readerSlots.computeIfAbsent(reader, ignored -> new LinkedHashMap<>())
                .computeIfAbsent(producerSlot, s -> LogicalCTEConsumer.generateConsumerSlot(reader.getName(), s)));
    }

    private Slot compute(Plan plan, Match match) {
        ExprId id = StatementScopeIdGenerator.newExprId();
        Alias result = new Alias(id, match, "__DORIS_CTE_MATCH_" + id);
        outputs.computeIfAbsent(plan, key -> new LinkedHashMap<>()).put(match, result);
        return result.toSlot();
    }

    @Override
    public Plan visit(Plan plan, Void context) {
        // Resolve local uses before visiting the child. Only the path from the source to a use needs
        // the extra slot. An alias computes a new value, a slot forwards an existing one.
        Map<Match, NamedExpression> requested = outputs.getOrDefault(plan, Map.of());
        Set<Slot> forwarded = requested.isEmpty() ? Set.of() : new LinkedHashSet<>();
        List<Alias> computed = requested.isEmpty() ? List.of() : new ArrayList<>();
        for (NamedExpression output : requested.values()) {
            if (output instanceof Alias alias) {
                computed.add(alias);
            } else {
                forwarded.add(output.toSlot());
            }
        }
        Plan result;
        if (plan instanceof LogicalProject<?> project) {
            result = rewriteProject(project, forwarded);
        } else if (plan instanceof LogicalFilter<?> filter && filter.child() instanceof LogicalCTEConsumer reader) {
            result = rewriteFilter(filter, reader, forwarded);
        } else if (plan instanceof LogicalCTEConsumer reader && readerSlots.containsKey(reader)) {
            result = extendReader(reader);
        } else if (plan instanceof LogicalAggregate<?> aggregate && !forwarded.isEmpty()) {
            List<Expression> keys = new ArrayList<>(aggregate.getGroupByExpressions());
            keys.addAll(forwarded);
            List<NamedExpression> expressions = new ArrayList<>(aggregate.getOutputExpressions());
            expressions.addAll(forwarded);
            result = aggregate.withChildGroupByAndOutput(keys, expressions, aggregate.child().accept(this, context));
        } else {
            result = super.visit(plan, context);
        }
        if (computed.isEmpty()) {
            return result;
        }
        List<NamedExpression> projects = new ArrayList<>(result.getOutput());
        projects.addAll(computed);
        return new LogicalProject<>(projects, result);
    }

    private Plan rewriteProject(LogicalProject<?> project, Set<Slot> forwarded) {
        Map<Match, Slot> replacements = new HashMap<>();
        for (NamedExpression expression : project.getProjects()) {
            if (!expression.containsType(Match.class)) {
                continue;
            }
            for (Match match : expression.<Match>collect(e -> e instanceof Match)) {
                resolve(project.child(), match.withResolvedAnalyzer(), false)
                        .ifPresent(slot -> replacements.put(match, slot));
            }
        }
        if (replacements.isEmpty() && forwarded.isEmpty()) {
            return super.visit(project, null);
        }
        List<NamedExpression> projects = ImmutableList.<NamedExpression>builder()
                .addAll(ExpressionUtils.replaceNamedExpressions(project.getProjects(), replacements))
                .addAll(forwarded).build();
        return project.withProjectsAndChild(projects, project.child().accept(this, null));
    }

    private Plan rewriteFilter(LogicalFilter<?> filter, LogicalCTEConsumer reader, Set<Slot> forwarded) {
        ImmutableSet.Builder<Expression> predicates = ImmutableSet.builder();
        for (Expression predicate : filter.getConjuncts()) {
            // Only unwrap a standalone NOT. Never pull MATCH out of a short-circuit expression.
            Expression operand = predicate instanceof Not ? predicate.child(0) : predicate;
            if (operand instanceof Match match) {
                Optional<Slot> slot = resolve(reader, match.withResolvedAnalyzer(), false);
                if (slot.isPresent()) {
                    predicates.add(predicate instanceof Not ? predicate.withChildren(slot.get()) : slot.get());
                    continue;
                }
            }
            predicates.add(predicate);
        }
        if (!readerSlots.containsKey(reader)) {
            return filter;
        }
        Plan rewritten = filter.withConjunctsAndChild(predicates.build(), extendReader(reader));
        // Keep a slot past the filter only if another expression needs it.
        if (forwarded.containsAll(readerSlots.get(reader).values())) {
            return rewritten;
        }
        List<NamedExpression> visible = new ArrayList<>(filter.getOutput());
        visible.addAll(forwarded);
        return new LogicalProject<>(visible, rewritten);
    }

    private Plan extendReader(LogicalCTEConsumer reader) {
        Map<Slot, Slot> consumerToProducer = new LinkedHashMap<>(reader.getConsumerToProducerOutputMap());
        Multimap<Slot, Slot> producerToConsumer = LinkedHashMultimap.create(reader.getProducerToConsumerOutputMap());
        readerSlots.get(reader).forEach((producerSlot, readerSlot) -> {
            producerToConsumer.put(producerSlot, readerSlot);
            consumerToProducer.put(readerSlot, producerSlot);
        });
        return reader.withTwoMaps(consumerToProducer, producerToConsumer);
    }
}
