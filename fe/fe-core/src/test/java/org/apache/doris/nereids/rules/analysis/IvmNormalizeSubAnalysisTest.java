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

import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.mtmv.ivm.IvmException;
import org.apache.doris.mtmv.ivm.IvmFailureReason;
import org.apache.doris.mtmv.ivm.IvmRewriteContext;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.properties.PhysicalProperties;
import org.apache.doris.nereids.trees.plans.commands.ExplainCommand.ExplainLevel;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Optional;

public class IvmNormalizeSubAnalysisTest extends TestWithFeService {
    private static final String DB_NAME = "test_ivm_normalize_sub_analysis";

    @Override
    public void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.allow_replica_on_same_host = true;
        Config.enable_table_stream = true;
        Config.enable_feature_changelog = true;

        createDatabaseAndUse(DB_NAME);
        createTable("CREATE TABLE tmow (id INT NOT NULL, k INT, v INT)\n"
                + "UNIQUE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  'replication_num' = '1',\n"
                + "  'enable_unique_key_merge_on_write' = 'true',\n"
                + "  'changelog.enable' = 'true',\n"
                + "  'changelog.need_historical_value' = 'true'\n"
                + ")");
        createTable("CREATE TABLE tmow2 (id INT NOT NULL, k INT, v INT)\n"
                + "UNIQUE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  'replication_num' = '1',\n"
                + "  'enable_unique_key_merge_on_write' = 'true',\n"
                + "  'changelog.enable' = 'true',\n"
                + "  'changelog.need_historical_value' = 'true'\n"
                + ")");
        createView("CREATE VIEW vmow AS SELECT id, k, v FROM tmow WHERE v > 0");
    }

    @Test
    public void testCteOnMowReportsUnsupportedPlanNode() {
        String sql = "WITH c AS (SELECT id, k, v FROM tmow WHERE v > 0) SELECT id, k, v FROM c";
        IvmException ex = Assertions.assertThrows(IvmException.class, () -> analyzeForIvmCreate(sql));
        Assertions.assertEquals(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED, ex.getFailureReason());
        Assertions.assertTrue(ex.getMessage().contains("IVM does not support plan node: LogicalCTEAnchor"),
                "Unexpected error message: " + ex.getMessage());
    }

    @Test
    public void testViewOnMowReportsUnsupportedPlanNode() {
        String sql = "SELECT id, k, v FROM vmow";
        IvmException ex = Assertions.assertThrows(IvmException.class, () -> analyzeForIvmCreate(sql));
        Assertions.assertEquals(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED, ex.getFailureReason());
        Assertions.assertTrue(ex.getMessage().contains("IVM does not support plan node: LogicalView"),
                "Unexpected error message: " + ex.getMessage());
    }

    @Test
    public void testExistsDisjunctionSubqueryOnMowReportsUnsupportedPlanNode() {
        String sql = "SELECT t1.id, t1.v FROM tmow t1 "
                + "WHERE EXISTS (SELECT 1 FROM tmow2 t2 WHERE t2.k = t1.k) OR t1.v > 100";
        IvmException ex = Assertions.assertThrows(IvmException.class, () -> analyzeForIvmCreate(sql));
        Assertions.assertEquals(IvmFailureReason.PLAN_PATTERN_UNSUPPORTED, ex.getFailureReason());
        Assertions.assertTrue(ex.getMessage().contains("IVM does not support plan node: LogicalApply"),
                "Unexpected error message: " + ex.getMessage());
    }

    @Test
    public void testDerivedSubqueryOnMowStillNormalizes() {
        String sql = "SELECT id, k, v2 FROM (SELECT id, k, v * 2 AS v2 FROM tmow WHERE v > 0) sub";
        CascadesContext ctx = analyzeForIvmCreate(sql);
        Assertions.assertTrue(ctx.getIvmRewriteResult().isPresent());
        Assertions.assertTrue(ctx.getIvmRewriteResult().get().isNormalizeRewritten());
    }

    private CascadesContext analyzeForIvmCreate(String sql) {
        StatementContext statementContext = new StatementContext(connectContext, new OriginStatement(sql, 0));
        statementContext.setIvmRewriteContext(Optional.of(IvmRewriteContext.create("mv_test")));
        connectContext.setStatementContext(statementContext);
        LogicalPlan parsed = new NereidsParser().parseSingle(sql);
        NereidsPlanner planner = new NereidsPlanner(statementContext);
        planner.planWithLock(parsed, PhysicalProperties.ANY, ExplainLevel.ANALYZED_PLAN);
        return planner.getCascadesContext();
    }
}
