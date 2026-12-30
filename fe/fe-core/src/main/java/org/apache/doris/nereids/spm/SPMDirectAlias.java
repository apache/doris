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

package org.apache.doris.nereids.spm;

import org.apache.doris.catalog.Env;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.analyzer.UnboundResultSink;
import org.apache.doris.nereids.spm.builder.SPMExprSqlBuilder;
import org.apache.doris.nereids.spm.builder.SPMPlan2SQLBuilder;
import org.apache.doris.nereids.spm.builder.SQLRelation;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdfBuilder;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalResultSink;
import org.apache.doris.qe.ConnectContext;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Restores a direct, single-row alias function call; never serializes its expanded body. */
final class SPMDirectAlias {
    private SPMDirectAlias() {
    }

    static String restore(ConnectContext ctx, Plan original, Map<Long, List<String>> targets) {
        Plan root = original instanceof LogicalResultSink || original instanceof UnboundResultSink
                ? original.child(0) : original;
        if (!(root instanceof UnboundOneRowRelation)) {
            return null;
        }
        List<NamedExpression> projects = ((UnboundOneRowRelation) root).getProjects();
        if (projects.size() != 1 || !(projects.get(0) instanceof UnboundAlias)) {
            return null;
        }
        UnboundAlias alias = (UnboundAlias) projects.get(0);
        if (!alias.getAlias().isPresent() || !(alias.child() instanceof UnboundFunction)) {
            return null;
        }
        UnboundFunction call = (UnboundFunction) alias.child();
        if (SPMExprSqlBuilder.INTERNAL_PSEUDO_FUNCTION_NAMES.contains(call.getName())
                || call.isDistinct() || call.children().stream().anyMatch(
                        arg -> !(arg instanceof SpmConstVar) && !(arg instanceof Literal))) {
            return null;
        }
        List<Expression> originalArgs = call.children().stream().map(arg ->
                arg instanceof SpmConstVar ? ((SpmConstVar) arg).getValue() : arg).collect(Collectors.toList());
        String db = call.getDbName();
        String scope = db == null || db.isEmpty() ? ctx.getDatabase() : db;
        if (scope == null || scope.isEmpty()
                || !(Env.getCurrentEnv().getFunctionRegistry().findFunctionBuilder(
                        db, call.getName(), originalArgs) instanceof AliasUdfBuilder)) {
            return null;
        }
        // Qualify the very same lookup scope used by the original call.
        SPMExprSqlBuilder renderer = new SPMExprSqlBuilder(targets);
        SQLRelation relation = new SQLRelation();
        String args = call.children().stream().map(arg -> arg.accept(renderer, relation))
                .collect(Collectors.joining(", "));
        return "SELECT " + SPMPlan2SQLBuilder.quoteIdentifier(scope) + "."
                + SPMPlan2SQLBuilder.quoteIdentifier(call.getName()) + "(" + args + ") AS "
                + SPMPlan2SQLBuilder.quoteIdentifier(alias.getAlias().get());
    }
}
