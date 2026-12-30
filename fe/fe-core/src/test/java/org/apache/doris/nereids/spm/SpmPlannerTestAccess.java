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

import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.spm.placeholder.SPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SqlModeHelper;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/** Matching fixtures built from the production parser, parameterizer and baseline assembly. */
public final class SpmPlannerTestAccess {
    private SpmPlannerTestAccess() {
    }

    public static BaselinePlan buildBaseline(SPMPlanner planner, String bindSql, String planSql)
            throws UserException {
        long mode = SqlModeHelper.currentMode();
        LogicalPlan bind = parse(mode, bindSql, "SPM bindSql must be a SELECT statement: ");
        LogicalPlan plan = bindSql.equals(planSql) ? bind
                : parse(mode, planSql, "SPM planSql must be a SELECT statement: ");
        return SqlModeHelper.withSqlMode(mode,
                () -> buildBaseline(planner, bind, plan, bindSql, planSql, 0.0));
    }

    public static BaselinePlan buildBaseline(SPMPlanner planner, LogicalPlan bind, LogicalPlan plan,
            String bindSql, String planSql, double cost) {
        try {
            invoke(null, "rejectCreatorContextExpressions",
                    new Class<?>[] {LogicalPlan.class, LogicalPlan.class, String.class}, bind, plan, bindSql);
            ConnectContext ctx = ConnectContext.get();
            String catalog = invoke(null, "captureCatalogName", new Class<?>[] {ConnectContext.class}, ctx);
            String database = invoke(null, "captureDatabaseName", new Class<?>[] {ConnectContext.class}, ctx);
            LogicalPlan qualifiedBind = SPMPlanTreeSupport.namespaceQualified(bind, catalog, database);
            LogicalPlan qualifiedPlan = bind == plan ? qualifiedBind
                    : SPMPlanTreeSupport.namespaceQualified(plan, catalog, database);
            SPMPlanTreeSupport.rejectManualPlanMismatch(qualifiedBind, qualifiedPlan, bindSql);
            SPMPlanTreeSupport.rejectVolatileFunctionDependencies(bind, plan);
            Pair<LogicalPlan, LogicalPlan> trees = invoke(null, "parameterizeWholeTrees",
                    new Class<?>[] {LogicalPlan.class, LogicalPlan.class, SPMPlaceholderBuilder.class},
                    bind, plan, new SPMPlaceholderBuilder());
            String bindDigest = qualifiedBind.toSpmDigest();
            String planDigest = bind == plan ? bindDigest : qualifiedPlan.toSpmDigest();
            BaselinePlan baseline = invoke(null, "assembleBaseline", new Class<?>[] {
                    LogicalPlan.class, LogicalPlan.class, LogicalPlan.class, String.class, String.class,
                    double.class, String.class, String.class, long.class},
                    bind, trees.first, trees.second, bindSql, planSql, cost, bindDigest, planDigest,
                    SqlModeHelper.currentMode());
            baseline.setSchemaFingerprint(SPMPlanTreeSupport.schemaFingerprint(ctx, bind));
            return baseline;
        } catch (UserException e) {
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    static PhysicalPlan planReplay(ConnectContext context, LogicalPlan plan) {
        return new NereidsPlanner(context.getStatementContext()).planWithLock(plan, PhysicalProperties.ANY);
    }

    static BaselinePlan frozenBaseline(String bind, String body) throws UserException {
        BaselinePlan row = buildBaseline(new SPMPlanner(), bind, bind);
        String prefix = SPMPlanner.frozenContractPrefix(row, ConnectContext.get().getSessionVariable());
        row.setPlanSql(prefix + body);
        return row;
    }

    private static LogicalPlan parse(long mode, String sql, String message) throws UserException {
        return invoke(null, "parseSelectWithSqlMode", new Class<?>[] {long.class, String.class, String.class},
                mode, sql, message + sql);
    }

    private static <T> T invoke(SPMPlanner receiver, String name, Class<?>[] params, Object... args)
            throws UserException {
        try {
            Method method = SPMPlanner.class.getDeclaredMethod(name, params);
            method.setAccessible(true);
            return (T) method.invoke(receiver, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof UserException) {
                throw (UserException) cause;
            }
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IllegalStateException(cause);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
