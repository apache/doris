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
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.spm.placeholder.SPMPlaceholderBuilder;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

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
    void testFrozenDecimalPayloadsAndReload() throws Exception {
        for (String[] test : List.of(
                new String[] {"SELECT * REPLACE(1.2 * 3.4 AS d) FROM t",
                        "SELECT * REPLACE(2.2 * 3.4 AS d) FROM t"},
                new String[] {"SELECT * REPLACE(array_avg([1.2]) AS d) FROM t",
                        "SELECT * REPLACE(array_avg([2.3]) AS d) FROM t"},
                new String[] {"SELECT * REPLACE(CAST(1.235 AS DECIMALV3(6,2)) AS d) FROM t",
                        "SELECT * REPLACE(CAST(2.345 AS DECIMALV3(6,2)) AS d) FROM t"},
                new String[] {"SELECT * FROM (VALUES (1.20)) x",
                        "SELECT * FROM (VALUES (3.456)) x"},
                new String[] {"SELECT * FROM (VALUES (1.20),(1.20)) x",
                        "SELECT * FROM (VALUES (2.30),(3.456)) x"})) {
            createStatementCtx(test[0]);
            BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, test[0], test[0], false);
            Assertions.assertTrue(baseline.getPlanFrozen(), test[0] + ": " + baseline.getPlanSql());
            Assertions.assertFalse(SPMPlanTreeSupport.collectConcretePayloadMarkerIds(
                    baseline.getParameterizedBindPlan()).isEmpty());
            Pair<LogicalPlan, LogicalPlan> rebuilt = SPMPlanner.rebuildParameterizedTrees(
                    baseline.getBindSql(), baseline.getPlanSql(), baseline.getCreatorSqlMode(), baseline.getPlanSqlMode());
            Assertions.assertEquals(SPMPlanTreeSupport.collectPlaceholderIds(baseline.getParameterizedBindPlan()),
                    SPMPlanTreeSupport.collectPlaceholderIds(rebuilt.first));
            baseline.setParameterizedBindPlan(rebuilt.first);
            baseline.setParameterizedPlanPlan(null);
            long id = connectContext.getSessionBaselineStore().createBaseline(baseline);
            try {
                createStatementCtx(test[1]);
                SPMPlanner planner = new SPMPlanner();
                LogicalPlan replay = planner.tryRewritePlan(parse(test[1]), System.currentTimeMillis() + 5000);
                Assertions.assertNotNull(replay, test[1]);
                Assertions.assertEquals(id, planner.getUsedBaselineId(), test[1]);
                Assertions.assertFalse(SPMPlanTreeSupport.containsFrozenPlaceholder(replay));
                Assertions.assertNotNull(SPMOptimizer.optimize(connectContext, replay, test[1], false)
                        .getPhysicalPlan());
            } finally {
                connectContext.getSessionBaselineStore().dropBaseline(id);
            }
        }
    }

    private static LogicalPlan parse(String sql) {
        return new NereidsParser().parseSingle(sql);
    }
}
