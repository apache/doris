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

import org.apache.doris.catalog.TableIf;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

/**
 * The EXPLAIN fallback must replan the ORIGINAL tree from FRESH planner state.
 *
 * The retry used to reuse the StatementContext of the abandoned rewritten plan and
 * clear only privChecked. The first pass can leave hintForcePreAggOn (a plan-side
 * PREAGGOPEN hint) behind - a spurious PREAGGOPEN failure on a valid
 * t&#64;incr(...) EXPLAIN - and its resolved TableIf objects survive an intervening DDL
 * (DROP + CREATE), binding the retry to the OLD table. StmtExecutor calls
 * resetPlannerStateForReplan() in its equivalent fallback; ExplainCommand must do the
 * same.
 */
public class SPMExplainFallbackTest {

    @AfterEach
    public void tearDown() {
        ConnectContext.remove();
    }

    @Test
    public void testFallbackResetsPlannerStateForTheOriginalExplain() throws Exception {
        ConnectContext ctx = new ConnectContext();
        SessionVariable session = new SessionVariable();
        session.setEnableSpmRewrite(true);
        session.setEnableSpmFallback(true);
        ctx.setSessionVariable(session);
        ctx.setThreadLocalInfo();
        ctx.setStatementContext(new StatementContext(ctx,
                new OriginStatement("EXPLAIN SELECT * FROM t1 WHERE a > 42", 0)));
        StatementContext statementContext = ctx.getStatementContext();

        // A missing table would already fail the matcher's analysis. Inject the accepted
        // replacement here to model a table disappearing between matching and planning.
        LogicalPlan replacement = parse("SELECT * FROM t_missing WHERE a > 42");

        // Leak the first-pass planner state exactly like a plan-side PREAGGOPEN hint and
        // a resolved-table cache would (the fix must clear both before the retry).
        statementContext.setHintForcePreAggOn(true);
        statementContext.getTables().put(List.of("internal", "db", "t_leak"),
                Mockito.mock(TableIf.class));

        ExplainCommand command = new ExplainCommand(ExplainLevel.NORMAL,
                parse("SELECT * FROM t1 WHERE a > 42"), false);
        StmtExecutor executor = Mockito.mock(StmtExecutor.class);

        Exception thrown;
        try (org.mockito.MockedConstruction<SPMPlanner> planners = Mockito.mockConstruction(
                SPMPlanner.class, (planner, ignored) -> {
                    Mockito.when(planner.tryRewritePlan(Mockito.any(), Mockito.anyLong())).thenReturn(replacement);
                    Mockito.when(planner.getUsedBaselineId()).thenReturn(42L);
                })) {
            thrown = Assertions.assertThrows(Exception.class, () -> command.run(ctx, executor));
            Mockito.verify(planners.constructed().get(0)).tryRewritePlan(Mockito.any(), Mockito.anyLong());
            Mockito.verify(executor, Mockito.times(2)).setParsedStmt(Mockito.any());
        }

        Assertions.assertFalse(String.valueOf(thrown.getMessage()).contains("t_missing"),
                "the surfaced failure must come from the ORIGINAL tree, not the frozen"
                        + " one: " + thrown.getMessage());
        Assertions.assertFalse(statementContext.isSpmBaselineApplied(),
                "the abandoned rewrite must not stay marked as applied");
        Assertions.assertFalse(statementContext.isHintForcePreAggOn(),
                "the plan-side PREAGGOPEN hint must not leak into the retried EXPLAIN");
        Assertions.assertTrue(statementContext.getTables().isEmpty(),
                "stale resolved tables must be re-resolved for the retried EXPLAIN");
    }

    /** Parses a single SELECT SQL into an unbound logical plan. */
    private static LogicalPlan parse(String sql) {
        return (LogicalPlan) new NereidsParser().parseSingle(sql);
    }
}
