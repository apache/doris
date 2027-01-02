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

package org.apache.doris.blockrule;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.mysql.privilege.Auth;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class SqlBlockRuleMgrTest {
    @Test
    public void testPartitionMetadataIsRequiredOnlyByEnabledPartitionRules() {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("r", "NULL", "NULL", 0L, 0L, 10L,
                false, false, true);
        mgr.getNameToSqlBlockRuleMap().put("r", rule);
        Assertions.assertFalse(mgr.hasPartitionMetadataRules());
        rule.setPartitionNum(2L);
        Assertions.assertTrue(mgr.hasPartitionMetadataRules());
        rule.setEnable(false);
        Assertions.assertFalse(mgr.hasPartitionMetadataRules());
        rule.setPartitionNum(0L);
        rule.setRequirePartitionFilter(true);
        rule.setEnable(true);
        Assertions.assertTrue(mgr.hasPartitionMetadataRules());
    }

    @Test
    public void testNewPartitionRuleCannotTreatAnUnknownUniverseAsZero() {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("r", "NULL", "NULL", 1L, 0L, 0L,
                false, true, true);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> mgr.checkLimitations(rule, -1L, 1L, () -> 10L, true, false));
        Assertions.assertTrue(error.getMessage().contains("retry the query"));
    }

    @Test
    public void testOnlyCardinalityRulesNeedRowEstimates() throws AnalysisException {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("r", "NULL", "NULL", 1L, 2L, 0L,
                false, true, true);
        mgr.checkLimitations(rule, 1L, 2L, () -> Assertions.fail("unexpected replica walk"), true, true);
        rule.setCardinality(3L);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> mgr.checkLimitations(rule, 1L, 2L, () -> 4L, true, true));
        Assertions.assertTrue(error.getMessage().contains("reach cardinality : 3"));
    }

    @Test
    public void testGlobalAndUserRulesShareOneEstimate() throws AnalysisException {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        SqlBlockRule global = new SqlBlockRule("global_limit", "NULL", "NULL", 0L, 2L, 0L, false, true, true);
        SqlBlockRule user = new SqlBlockRule("user_limit", "NULL", "NULL", 2L, 0L, 0L, false, false, true);
        mgr.getNameToSqlBlockRuleMap().put(global.getName(), global);
        mgr.getNameToSqlBlockRuleMap().put(user.getName(), user);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getState()).thenReturn(new QueryState());
        Env env = Mockito.mock(Env.class);
        Auth auth = Mockito.mock(Auth.class);
        Mockito.when(env.getAuth()).thenReturn(auth);
        Mockito.when(auth.getSqlBlockRules("alice")).thenReturn(new String[] {"user_limit"});
        AtomicInteger calls = new AtomicInteger();
        try (MockedStatic<ConnectContext> contexts = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Env> envs = Mockito.mockStatic(Env.class)) {
            contexts.when(ConnectContext::get).thenReturn(context);
            envs.when(Env::getCurrentEnv).thenReturn(env);
            mgr.checkLimitations(1L, 1L, () -> Assertions.fail("unexpected replica walk"), true, true, "alice");

            global.setCardinality(10L);
            user.setCardinality(3L);
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> mgr.checkLimitations(1L, 1L, () -> {
                        calls.incrementAndGet();
                        return 4L;
                    }, false, false, "alice"));
            Assertions.assertTrue(error.getMessage().contains("user_limit, reach cardinality : 3"));
            Assertions.assertEquals(1, calls.get());
        }
    }

    @BeforeAll
    public static void setUp() {
        MetricRepo.init();
    }

    @Test
    public void testToInfoString() {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        Assertions.assertTrue(mgr.getNameToSqlBlockRuleMap() instanceof ConcurrentHashMap);
        SqlBlockRule rule = new SqlBlockRule();
        mgr.getNameToSqlBlockRuleMap().put("r1", rule);
        String mgrJson = GsonUtils.GSON.toJson(mgr);
        SqlBlockRuleMgr mgrNew = GsonUtils.GSON.fromJson(mgrJson, SqlBlockRuleMgr.class);
        Map<String, SqlBlockRule> nameToSqlBlockRuleMap = mgrNew.getNameToSqlBlockRuleMap();
        Assertions.assertTrue(nameToSqlBlockRuleMap instanceof ConcurrentHashMap);
        Assertions.assertTrue(nameToSqlBlockRuleMap.containsKey("r1"));
    }

    @Test
    public void testRuleSerializeRequirePartitionFilter() {
        SqlBlockRule rule = new SqlBlockRule("r1", "NULL", "NULL", 0L, 0L, 0L,
                true, true, true);
        String json = GsonUtils.GSON.toJson(rule);
        SqlBlockRule roundTrip = GsonUtils.GSON.fromJson(json, SqlBlockRule.class);
        Assertions.assertTrue(roundTrip.getRequirePartitionFilter());
    }

    @Test
    public void testShowInfoUseNumericBooleanForRequirePartitionFilter() {
        SqlBlockRule enabledRule = new SqlBlockRule("r1", "NULL", "NULL", 0L, 0L, 0L,
                true, true, true);
        List<String> enabledShowInfo = enabledRule.getShowInfo();
        Assertions.assertEquals(9, enabledShowInfo.size());
        Assertions.assertEquals("1", enabledShowInfo.get(8));

        SqlBlockRule disabledRule = new SqlBlockRule("r2", "NULL", "NULL", 0L, 0L, 0L,
                false, true, true);
        List<String> disabledShowInfo = disabledRule.getShowInfo();
        Assertions.assertEquals("0", disabledShowInfo.get(8));
    }

    @Test
    public void testConstructorPlaceRequirePartitionFilterBeforeGlobal() {
        SqlBlockRule rule = new SqlBlockRule("r1", "NULL", "NULL", 0L, 0L, 0L,
                true, false, true);
        Assertions.assertTrue(rule.getRequirePartitionFilter());
        Assertions.assertFalse(rule.getGlobal());
        Assertions.assertTrue(rule.getEnable());
    }

    @Test
    public void testRequirePartitionFilterBlocksPartitionedScanWithoutFilter() {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("r1", "NULL", "NULL", 0L, 0L, 0L,
                true, true, true);

        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> mgr.checkLimitations(rule, 2L, 3L, () -> 4L, true, false));
        Assertions.assertTrue(exception.getMessage().contains("sql hits sql block rule: r1, missing partition filter"));
    }

    @Test
    public void testRequirePartitionFilterAllowsPartitionedScanWithFilter() throws AnalysisException {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("r1", "NULL", "NULL", 0L, 0L, 0L,
                true, true, true);

        mgr.checkLimitations(rule, 2L, 3L, () -> 4L, true, true);
    }

    @Test
    public void testRequirePartitionFilterAllowsUnpartitionedScan() throws AnalysisException {
        SqlBlockRuleMgr mgr = new SqlBlockRuleMgr();
        SqlBlockRule rule = new SqlBlockRule("r1", "NULL", "NULL", 0L, 0L, 0L,
                true, true, true);

        mgr.checkLimitations(rule, 0L, 3L, () -> 4L, false, false);
    }
}
