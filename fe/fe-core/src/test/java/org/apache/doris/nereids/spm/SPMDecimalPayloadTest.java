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

import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.placeholder.SPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DecimalV3Literal;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Captures concrete DECIMAL payloads with independent, reload-stable marker identities. */
class SPMDecimalPayloadTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("spm_decimal_payload_db");
        connectContext.setDatabase("spm_decimal_payload_db");
        createTable("CREATE TABLE t (k INT, d DECIMALV3(10,2), e DECIMALV3(10,2)) DUPLICATE KEY(k)"
                + " DISTRIBUTED BY HASH(k) BUCKETS 1 PROPERTIES('replication_num'='1')");
        connectContext.getSessionVariable().setEnableSpmFallback(false);
    }

    @Test
    void testCreateUsesBindSettingsAndRejectsPlanOverrides() throws Exception {
        SessionVariable original = connectContext.getSessionVariable();
        try {
            String lossy = "SUM(d)>'1.1234567'";
            for (String output : List.of("SUM(d)", "SUM(d)>1", lossy)) {
                SessionVariable planSession = VariableMgr.cloneSessionVariable(original);
                planSession.enableDecimal256 = false;
                connectContext.setSessionVariable(planSession);
                String plan = "SELECT " + output + " AS v FROM t";
                String bind = plan.replace("SELECT", "SELECT /*+ SET_VAR(enable_decimal256=true) */");
                createStatementCtx(plan);
                Exception failure = Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                        () -> new SPMPlanner().buildBaselineFromSql(connectContext, plan, bind, false));
                Assertions.assertTrue(failure.getMessage().contains("WITH SET_VAR"));
                Assertions.assertFalse(planSession.enableDecimal256);
                createStatementCtx(bind);
                if (output.equals(lossy)) {
                    Exception lossyError = Assertions.assertThrows(org.apache.doris.common.AnalysisException.class,
                            () -> new SPMPlanner().buildBaselineFromSql(connectContext, bind, plan, false));
                    Assertions.assertTrue(lossyError.getMessage().contains("placeholder substitution failed"));
                } else {
                    BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, bind, plan, false);
                    Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"));
                    if (output.equals("SUM(d)>1")) {
                        Assertions.assertTrue(baseline.getPlanSql().contains("DECIMALV3(76, 2)"),
                                baseline.getPlanSql());
                    }
                }
                // Statement cleanup must still see the original object carrying the BIND assignment.
                Assertions.assertSame(planSession, connectContext.getSessionVariable());
                Assertions.assertTrue(planSession.enableDecimal256);
            }
        } finally {
            connectContext.setSessionVariable(original);
        }
    }

    @Test
    void testIndependentPayloadMarkersAndConcreteShape() {
        for (String[] test : List.of(
                new String[] {"SELECT * REPLACE(1.20 AS d, 1.20 AS e) FROM t",
                        "SELECT * REPLACE(2.30 AS d, 3.456 AS e) FROM t"},
                new String[] {"SELECT * FROM (VALUES (1.20, 1.20), (1.20, 1.20)) x",
                        "SELECT * FROM (VALUES (2.30, 3.456), (4.50, 5.678)) x"})) {
            LogicalPlan bind = SPMPlanTreeSupport.transform(parse(test[0]), new SPMPlaceholderBuilder());
            Map<Long, Expression> values = new HashMap<>();
            Assertions.assertTrue(SPMPlanTreeSupport.check(bind, parse(test[1]), values), test[1]);
            Assertions.assertEquals(test[0].contains("VALUES") ? 4 : 2, values.size());
            Assertions.assertEquals(values.size(), SPMPlanTreeSupport.collectConcretePayloadMarkerIds(bind).size());
            Assertions.assertTrue(SPMPlanTreeSupport.containsPlaceholder(bind));
        }
        LogicalPlan bind = SPMPlanTreeSupport.transform(parse(
                "SELECT * FROM (VALUES (CAST(1.235 AS DECIMALV3(6,2)))) x"), new SPMPlaceholderBuilder());
        Assertions.assertFalse(SPMPlanTreeSupport.check(bind,
                parse("SELECT * FROM (VALUES (CAST(1.235 AS DECIMALV3(6,3)))) x"), new HashMap<>()));
        LogicalPlan values = SPMPlanTreeSupport.transform(parse("SELECT * FROM (VALUES (1.20),(3.40)) x"),
                new SPMPlaceholderBuilder());
        Assertions.assertFalse(SPMPlanTreeSupport.check(values, parse("SELECT * FROM (VALUES (1.20,3.40)) x"),
                new HashMap<>()));
        Assertions.assertFalse(SPMPlanTreeSupport.check(values, parse("SELECT * FROM (VALUES (now()),(3.40)) x"),
                new HashMap<>()));
    }

    @Test
    void onlyImplicitSameScaleArrayWideningCanBeStripped() {
        ArrayLiteral array = new ArrayLiteral(List.of(new DecimalV3Literal(new BigDecimal("12.3"))));
        ArrayType wider = ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 1));
        Assertions.assertTrue(SPMContextFunctions.isDecimalArrayWidening(new Cast(array, wider, false)));
        Assertions.assertFalse(SPMContextFunctions.isDecimalArrayWidening(new Cast(array, wider, true)));
        Assertions.assertFalse(SPMContextFunctions.isDecimalArrayWidening(
                new Cast(array, ArrayType.of(DecimalV3Type.createDecimalV3Type(38, 0)), false)));
        Assertions.assertFalse(SPMContextFunctions.isDecimalArrayWidening(
                new Cast(array, ArrayType.of(DecimalV3Type.createDecimalV3Type(2, 1)), false)));
    }

    @Test
    void testFrozenDecimalPayloadsAndReload() throws Exception {
        String average = "SELECT * REPLACE(array_avg([1.2]) AS d) FROM t";
        String sum = average.replace("array_avg", "array_sum");
        for (String[] test : List.of(
                new String[] {"SELECT * REPLACE(1.2 * 3.4 AS d) FROM t",
                        "SELECT * REPLACE(2.2 * 3.4 AS d) FROM t"},
                new String[] {average, average.replace("1.2", "2.3")},
                new String[] {sum, sum.replace("1.2", "2.3")},
                new String[] {"SELECT * REPLACE(CAST(1.235 AS DECIMALV3(6,2)) AS d) FROM t",
                        "SELECT * REPLACE(CAST(2.345 AS DECIMALV3(6,2)) AS d) FROM t"},
                new String[] {"SELECT * FROM (VALUES (1.20)) x",
                        "SELECT * FROM (VALUES (3.456)) x"},
                new String[] {"SELECT * FROM (VALUES (1.20),(1.20)) x",
                        "SELECT * FROM (VALUES (2.30),(3.456)) x"})) {
            createStatementCtx(test[0]);
            BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, test[0], test[0], false);
            Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"),
                    test[0] + ": " + baseline.getPlanSql());
            Assertions.assertFalse(SPMPlanTreeSupport.collectConcretePayloadMarkerIds(
                    baseline.getParameterizedBindPlan()).isEmpty(), test[0]);
            LogicalPlan rebuilt = SPMPlanner.rebuildParameterizedBindPlan(
                    baseline.getBindSql(), baseline.getCreatorSqlMode());
            Assertions.assertEquals(SPMPlanTreeSupport.collectPlaceholderIds(baseline.getParameterizedBindPlan()),
                    SPMPlanTreeSupport.collectPlaceholderIds(rebuilt));
            baseline.setParameterizedBindPlan(rebuilt);
            long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
            try {
                createStatementCtx(test[1]);
                SPMPlanner planner = new SPMPlanner();
                LogicalPlan replay = planner.tryRewritePlan(parse(test[1]), System.currentTimeMillis() + 5000);
                Assertions.assertNotNull(replay, test[1]);
                Assertions.assertEquals(id, planner.getUsedBaselineId(), test[1]);
                Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(replay));
                Assertions.assertNotNull(SpmPlannerTestAccess.planReplay(connectContext, replay));
                if (test[0].equals(average) || test[0].equals(sum)) {
                    String changed = test[0].replace("[1.2]", "[1.2,2.3]");
                    createStatementCtx(changed);
                    Assertions.assertNull(new SPMPlanner().tryRewritePlan(parse(changed),
                            System.currentTimeMillis() + 5000), changed);
                }
            } finally {
                connectContext.getSessionBaselineStore().dropBaseline(id);
            }
        }
    }

    private static LogicalPlan parse(String sql) {
        return new NereidsParser().parseSingle(sql);
    }
}
