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
import org.apache.doris.nereids.spm.manager.BaselineManager;
import org.apache.doris.nereids.spm.manager.BaselineManagerTestAccess;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;

/** Replay analyzes both the caller and the substituted SQL against the catalog. */
abstract class SPMReplayTestBase extends TestWithFeService {
    protected BaselineManager manager;

    @Override
    protected void runBeforeAll() throws Exception {
        manager = BaselineManager.getInstance();
        createDatabase("spm_replay");
        connectContext.setDatabase("spm_replay");
        createReplayTable("t1", "a", "a INT, b INT, c INT, k INT, p STRING, c1 INT, c2 INT, c3 INT");
        createReplayTable("t2", "x", "x INT, y INT, z INT, b INT, c INT, id INT");
        createReplayTable("t", "k", "k INT");
        createReplayTable("u", "k", "k INT");
        createReplayTable("customer", "c_customer_sk", "c_customer_sk INT, c_customer_id STRING");
    }

    private void createReplayTable(String table, String key, String columns) throws Exception {
        createTable("CREATE TABLE " + table + " (" + columns + ") DUPLICATE KEY(" + key
                + ") DISTRIBUTED BY HASH(" + key + ") BUCKETS 1 PROPERTIES('replication_num'='1')");
    }

    @Override
    protected void runBeforeEach() {
        connectContext.setThreadLocalInfo();
        connectContext.getSessionVariable().enableStrictCast = false;
        connectContext.getSessionBaselineStore().clear();
        BaselineManagerTestAccess.clear(manager);
    }

    @Override
    protected void runAfterAll() {
        BaselineManagerTestAccess.clear(manager);
        connectContext.getSessionBaselineStore().clear();
    }

    protected LogicalPlan parse(String sql) {
        createStatementCtx(sql);
        return new NereidsParser().parseSingle(sql);
    }

    protected BaselinePlan capture(String sql) throws Exception {
        createStatementCtx(sql);
        BaselinePlan baseline = new SPMPlanner().buildBaselineFromSql(connectContext, sql, sql, false);
        Assertions.assertTrue(baseline.getPlanSql().startsWith("/* SPM_FREEZE_V1 */"), sql);
        return baseline;
    }

    /** Supply a specific replay shape while using the actual parameter roles, namespace and session contract. */
    protected BaselinePlan frozenBaseline(String bind, String body) throws Exception {
        createStatementCtx(bind);
        return SpmPlannerTestAccess.frozenBaseline(bind, body);
    }

    protected void assertHit(String sql, long expectedId) {
        SPMPlanner planner = new SPMPlanner();
        Assertions.assertNotNull(planner.tryRewritePlan(parse(sql), System.currentTimeMillis() + 5000), sql);
        Assertions.assertEquals(expectedId, planner.getUsedBaselineId(), sql);
    }

    /** Prove the same caller can replay a valid body before testing a malformed one. */
    protected void assertReplayControl(String bind, String body, String caller) throws Exception {
        long id = manager.createBaseline(frozenBaseline(bind, body));
        assertHit(caller, id);
        Assertions.assertTrue(manager.dropBaseline(id));
    }
}
