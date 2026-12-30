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
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.analyzer.UnboundStar;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.NoneMovableFunction;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.StrToDate;
import org.apache.doris.nereids.trees.expressions.functions.udf.AliasUdfBuilder;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalApply;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;

import java.util.Locale;

/** Pre-binding shape restrictions, not an independent registry of SQL functions. */
public final class SPMFreezeShape {
    private SPMFreezeShape() {
    }

    static boolean supports(Plan plan) {
        boolean[] supported = {true};
        SPMPlanTreeSupport.<RuntimeException>walkPlans(plan, node -> {
            if (!supported[0]) {
                return;
            }
            if (node instanceof LogicalSort
                    && ((LogicalSort<?>) node).getOrderKeys().stream().anyMatch(key ->
                            key.getExpr().anyMatch(expr -> expr instanceof Cast)
                                    && !key.getExpr().anyMatch(expr -> expr instanceof UnboundSlot))) {
                supported[0] = false;
            } else if (node.getExpressions().stream()
                    .anyMatch(expr -> expr.anyMatch(e -> unsupported((Expression) e)))) {
                supported[0] = false;
            }
        });
        return supported[0];
    }

    /** Check function traits after binding, before capture rewrites can move or prune expressions. */
    static void checkBoundFunctions(Plan analyzed) {
        SPMPlanTreeSupport.<RuntimeException>walkPlans(analyzed, node -> {
            for (Expression expression : node.getExpressions()) {
                expression.foreach(e -> {
                    if (e instanceof Udf) {
                        throw new UnsupportedOperationException("SPM cannot freeze an external UDF");
                    }
                    // A replay projection can evaluate an assertion before its enclosing IF selects a branch.
                    if (e instanceof NoneMovableFunction && !isScalarRowCheck(node, expression, (Expression) e)) {
                        throw new UnsupportedOperationException("SPM cannot freeze a non-movable function");
                    }
                    // An unevaluated format can make a sibling NULL retain DATETIME(6) even for a DATE.
                    if (e instanceof StrToDate && !(((StrToDate) e).getArgument(1) instanceof StringLikeLiteral)) {
                        throw new UnsupportedOperationException("SPM requires a literal STR_TO_DATE format");
                    }
                });
            }
        });
    }

    // SubqueryToApply adds a dedicated project for the correlated scalar row-count check.
    // It must survive replay to reject multiple rows. User expressions sit above this project.
    private static boolean isScalarRowCheck(Plan node, Expression output, Expression function) {
        if (!(function instanceof AssertTrue) || !(output instanceof Alias) || output.child(0) != function
                || !(node instanceof LogicalProject) || !(node.child(0) instanceof LogicalApply)) {
            return false;
        }
        LogicalApply<?, ?> apply = (LogicalApply<?, ?>) node.child(0);
        return apply.isScalar() && apply.isCorrelated();
    }

    private static boolean unsupported(Expression expression) {
        if (expression instanceof UnboundStar) {
            // The replacements are not ordinary expression children. Apply the
            // same shape checks recursively, rather than a payload function whitelist.
            return ((UnboundStar) expression).getReplacedAlias().stream()
                    .anyMatch(value -> value.anyMatch(e -> unsupported((Expression) e)));
        }
        if (!(expression instanceof UnboundFunction)) {
            return false;
        }
        UnboundFunction function = (UnboundFunction) expression;
        String name = function.getName().toLowerCase(Locale.ROOT);
        if (name.startsWith("_spm_") || name.startsWith("ai_") || name.equals("embed")) {
            return true;
        }
        if (function.getDbName() == null || function.getDbName().isEmpty()) {
            // CREATE has already validated the original SQL. Let ordinary binding
            // resolve builtins, parser-generated calls and aliases; check the actual
            // bound function rather than reimplementing name resolution here.
            return false;
        }
        // Qualified names are UDFs. The actual ALIAS binding is checked during capture.
        return Env.getCurrentEnv().getFunctionRegistry().findUdfBuilder(function.getDbName(), name)
                .stream().noneMatch(builder -> builder instanceof AliasUdfBuilder);
    }
}
