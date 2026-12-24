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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lambda;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;

import com.google.common.collect.ImmutableList;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Bind single-sided MERGE references on their own side of the join. Only forward slots:
 * evaluation of predicates and assignments must stay in the short-circuit branch above the join.
 */
final class MergeClauseScope {
    private final StatementContext statement;
    private final boolean singleSide;
    private final Map<UnboundSlot, String> inputs = new LinkedHashMap<>();
    private String marker;

    MergeClauseScope(StatementContext statement, boolean singleSide) {
        this.statement = statement;
        this.singleSide = singleSide;
    }

    /** A real source row can have NULL in every user column, including the ON key. */
    Expression presence() {
        marker = statement.generateColumnName();
        return new UnboundSlot(marker);
    }

    Expression bind(Expression expression) {
        return singleSide ? bind(expression, Collections.emptySet()) : expression;
    }

    private Expression bind(Expression expression, Set<String> arguments) {
        if (expression instanceof UnboundSlot) {
            UnboundSlot slot = (UnboundSlot) expression;
            if (slot.getQualifier().isEmpty() && arguments.contains(slot.getName())) {
                return slot;
            }
            return new UnboundSlot(inputs.computeIfAbsent(slot, ignored -> statement.generateColumnName()));
        }
        if (expression instanceof Lambda) {
            Set<String> local = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            local.addAll(arguments);
            local.addAll(((Lambda) expression).getLambdaArgumentNames());
            return expression.withChildren(child -> bind(child, local));
        }
        if (expression instanceof SubqueryExpr) {
            throw new AnalysisException("Subqueries are not supported in single-sided MERGE actions");
        }
        return expression.withChildren(child -> bind(child, arguments));
    }

    LogicalPlan project(LogicalPlan input, List<NamedExpression> hidden) {
        if (inputs.isEmpty() && marker == null) {
            return input;
        }
        ImmutableList.Builder<NamedExpression> projects = ImmutableList.builder();
        projects.add(new UnboundStar(ImmutableList.of())).addAll(hidden);
        inputs.forEach((slot, name) -> projects.add(new UnboundAlias(slot, name)));
        if (marker != null) {
            projects.add(new UnboundAlias(new TinyIntLiteral((byte) 1), marker));
        }
        return new LogicalProject<>(projects.build(), input);
    }
}
