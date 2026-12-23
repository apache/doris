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

package org.apache.doris.nereids.trees.plans.algebra;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.properties.DataTrait;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.NoneMovableFunction;
import org.apache.doris.nereids.trees.plans.logical.ProjectMergeable;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.PlanUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Common interface for logical/physical project.
 */
public interface Project extends ProjectMergeable {

    @Override
    default void computeProvenConjuncts(DataTrait.Builder builder) {
        Set<Expression> proven = child(0).getLogicalProperties().getTrait().getProvenConjuncts();
        if (proven.isEmpty()) {
            return;
        }
        // A computed expression, even an injective one, cannot reuse the input predicate verbatim.
        ImmutableListMultimap.Builder<Slot, Slot> mapping = ImmutableListMultimap.builder();
        for (NamedExpression project : getProjects()) {
            if (project instanceof Slot) {
                mapping.put((Slot) project, (Slot) project);
            } else if (project instanceof Alias && project.child(0) instanceof Slot) {
                mapping.put((Slot) project.child(0), project.toSlot());
            }
        }
        ImmutableListMultimap<Slot, Slot> outputs = mapping.build();
        ImmutableSet.Builder<Expression> projected = ImmutableSet.builder();
        for (Expression predicate : proven) {
            Set<Slot> inputs = predicate.getInputSlots();
            if (inputs.size() == 1) {
                Slot input = inputs.iterator().next();
                for (Slot output : outputs.get(input)) {
                    projected.add(ExpressionUtils.replace(predicate, ImmutableMap.of(input, output)));
                }
            } else if (outputs.keySet().containsAll(inputs)) {
                // Choose one output per input to avoid a cross product of aliases.
                Map<Slot, Slot> replacements = inputs.stream()
                        .collect(ImmutableMap.toImmutableMap(slot -> slot, slot -> outputs.get(slot).get(0)));
                projected.add(ExpressionUtils.replace(predicate, replacements));
            }
        }
        builder.setProvenConjuncts(projected.build());
    }

    @Override
    default boolean canProcessProject(List<NamedExpression> parentProjects) {
        List<NamedExpression> bottomProjects = getProjects();
        if (ExpressionUtils.containsWindowExpression(parentProjects)
                && ExpressionUtils.containsWindowExpression(bottomProjects)) {
            return false;
        }

        return ProjectMergeable.super.canProcessProject(parentProjects);
    }

    /**
     * Generate a map that the key is the alias slot, corresponding value is the expression produces the slot.
     * For example:
     * <pre>
     * projects:
     * [a, alias(b as c), alias((d + e + 1) as f)]
     * result map:
     * c -> b
     * f -> d + e + 1
     * </pre>
     */
    default Map<Slot, Expression> getAliasToProducer() {
        return ExpressionUtils.generateReplaceMap(getProjects());
    }

    /**
     * combine upper level and bottom level projections.
     * if the combined expressions too huge, will return empty.
     * 1. alias combination, for example
     * proj(x as y, b) --> proj(a as x, b, c) =>(a as y, b)
     * 2. remove used projection in bottom project
     * @param childProject bottom project
     * @return project list for merged project
     */
    default Optional<List<NamedExpression>> mergeProjections(Project childProject) {
        Optional<List<NamedExpression>> parentProjectsOpt
                = PlanUtils.tryMergeProjections(childProject.getProjects(), getProjects());
        if (!parentProjectsOpt.isPresent()) {
            return Optional.empty();
        }
        ImmutableList.Builder<NamedExpression> projectsBuilder
                = ImmutableList.builderWithExpectedSize(parentProjectsOpt.get().size());
        projectsBuilder.addAll(parentProjectsOpt.get());
        Set<ExprId> outputExprIds = parentProjectsOpt.get().stream()
                .map(NamedExpression::getExprId)
                .collect(Collectors.toCollection(HashSet::new));
        for (NamedExpression expression : childProject.getProjects()) {
            // keep NoneMovableFunction for later use, unless the parent already outputs it:
            // a parent slot referencing the alias has been replaced by the alias itself
            if (expression.containsType(NoneMovableFunction.class) && outputExprIds.add(expression.getExprId())) {
                projectsBuilder.add(expression);
            }
        }
        return Optional.of(projectsBuilder.build());
    }

    /** check can merge two projects */
    default boolean canMergeChildProjections(Project childProject) {
        return childProject.canProcessProject(getProjects());
    }

    /**
     * find projects, if not found the slot, then throw AnalysisException
     */
    static List<? extends Expression> findProject(
            Collection<? extends Expression> expressions,
            List<? extends NamedExpression> projects) throws AnalysisException {
        Map<ExprId, NamedExpression> exprIdToProject = projects.stream()
                .collect(ImmutableMap.toImmutableMap(NamedExpression::getExprId, p -> p));

        return ExpressionUtils.rewriteDownShortCircuit(expressions,
                expr -> {
                    if (expr instanceof Slot) {
                        Slot slot = (Slot) expr;
                        ExprId exprId = slot.getExprId();
                        NamedExpression project = exprIdToProject.get(exprId);
                        if (project == null) {
                            throw new AnalysisException("ExprId " + slot.getExprId() + " no exists in " + projects);
                        }
                        return project;
                    }
                    return expr;
                });
    }

    /** isAllSlots */
    default boolean isAllSlots() {
        for (NamedExpression project : getProjects()) {
            if (!project.isSlot()) {
                return false;
            }
        }
        return true;
    }

    /**
     * project(A as B) is eventually slot project, where A is a slot
     */
    default boolean isEventuallyAllSlots() {
        for (NamedExpression project : getProjects()) {
            if (!project.isSlot() && !(project instanceof Alias && project.child(0) instanceof Slot)) {
                return false;
            }
        }
        return true;
    }

    /** containsNoneMovableFunction */
    default boolean containsNoneMovableFunction() {
        for (NamedExpression expression : getProjects()) {
            if (expression.containsType(NoneMovableFunction.class)) {
                return true;
            }
        }
        return false;
    }
}
