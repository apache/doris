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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.PlannerHook;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.NullIf;
import org.apache.doris.nereids.trees.expressions.functions.table.Changelog;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalTVFRelation;
import org.apache.doris.nereids.trees.plans.visitor.DefaultPlanRewriter;
import org.apache.doris.tso.TSOTimestamp;

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Expose same-transaction predecessors as SQL NULL, including in predicates and aggregates. */
public class DecodeChangelogPredecessor extends DefaultPlanRewriter<Void> implements PlannerHook {
    public static final DecodeChangelogPredecessor INSTANCE = new DecodeChangelogPredecessor();

    private DecodeChangelogPredecessor() {
    }

    @Override
    public void afterAnalyze(NereidsPlanner planner) {
        CascadesContext context = planner.getCascadesContext();
        context.setRewritePlan(context.getRewritePlan().accept(this, null));
    }

    @Override
    public Plan visitLogicalTVFRelation(LogicalTVFRelation relation, Void context) {
        return relation.getFunction() instanceof Changelog ? decode(relation, relation::withCachedOutputs) : relation;
    }

    @Override
    public Plan visitLogicalOlapScan(LogicalOlapScan scan, Void context) {
        return scan.getTable() instanceof OlapChangelogTableWrapper ? decode(scan, scan::withCachedOutput) : scan;
    }

    private Plan decode(Plan scan, Function<List<Slot>, ? extends Plan> withOutputs) {
        List<Slot> output = scan.getOutput();
        for (int i = 0; i < output.size(); i++) {
            Slot logical = output.get(i);
            if (Column.CHANGELOG_PREV_COMMIT_TSO_COL.equals(logical.getName())) {
                // Keep the bound ExprId above the project, including references introduced by SELECT *.
                Slot stored = logical.withExprId(StatementScopeIdGenerator.newExprId());
                List<Slot> physical = new ArrayList<>(output);
                physical.set(i, stored);
                List<NamedExpression> project = new ArrayList<>(output);
                project.set(i, new Alias(logical.getExprId(), ImmutableList.of(
                        new NullIf(stored, new BigIntLiteral(TSOTimestamp.UNBOUNDED_TSO))),
                        logical.getName(), logical.getQualifier(), false));
                return new LogicalProject<>(project, withOutputs.apply(physical));
            }
        }
        return scan;
    }
}
