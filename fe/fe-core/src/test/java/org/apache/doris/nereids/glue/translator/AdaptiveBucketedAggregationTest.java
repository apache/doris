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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.FeConstants;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.cache.StatisticsCache;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

class AdaptiveBucketedAggregationTest extends TestWithFeService {
    private static final int ROWS = 1_000_000;

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("adaptive_bucket_test");
        createTable("create table events(d int not null, k bigint not null, ip int not null, "
                + "v smallint not null, n int null, s varchar(32) not null, url string not null) duplicate key(d) "
                + "distributed by hash(d) buckets 8 properties ('replication_num'='1')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("adaptive_bucket_test")
                .getTableOrMetaException("events");
        for (Partition partition : table.getPartitions()) {
            partition.getBaseIndex().setRowCount(ROWS);
            partition.getBaseIndex().setRowCountReported(true);
        }
        StatisticsCache cache = Env.getCurrentEnv().getStatisticsCache();
        StatisticsCache.OlapTableStatistics ids = cache.getOlapTableStats(table, table.getBaseIndexId());
        // Both keys have known hot-value statistics. The balanced first key alone suffices for shuffling.
        Map<String, Integer> ndvs = Map.of("k", ROWS, "ip", 50000, "v", 10000, "n", ROWS, "s", ROWS);
        for (Map.Entry<String, Integer> entry : ndvs.entrySet()) {
            int width = table.getColumn(entry.getKey()).getType().getSlotSize();
            cache.updateColStatsCache(ids.catalogId, ids.schemaId, table.getId(), -1, entry.getKey(),
                    new ColumnStatisticBuilder(ROWS).setNdv(entry.getValue()).setNumNulls(0)
                            .setAvgSizeByte(width).setDataSize((long) ROWS * width).setHotValues(Map.of())
                            .setIsUnknown(false).build());
        }
    }

    @Test
    void testHighCardinalityWithShufflePruning() throws Exception {
        boolean internalDb = FeConstants.enableInternalSchemaDb;
        SessionVariable saved = connectContext.getSessionVariable();
        SessionVariable session = new SessionVariable();
        try {
            FeConstants.enableInternalSchemaDb = true;
            connectContext.setSessionVariable(session);
            session.setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
            session.setBeNumberForTest(1);
            session.parallelPipelineTaskNum = 8;
            session.enableStats = true;
            String keys = "k, ip";
            String functions = "count(*), sum(v), avg(ip)";
            checkPlan(keys, functions, true);
            checkPlan("k", "count(*)", true);
            // Only the combined output estimate exceeds 30% for this pair.
            checkPlan("ip, v", "count(*)", true);
            checkPlan("n", "count(*)", false);
            checkPlan("s", "count(*)", false);
            checkPlan("k", "sum(n)", false);
            checkPlan("k", "max(v)", false);
            session.bucketedAggFreezeThreshold = 0;
            checkPlan(keys, functions, false);
            session.bucketedAggFreezeThreshold = 64;
            session.bucketedAggNumBuckets = 16;
            checkPlan(keys, functions, false);
            session.bucketedAggNumBuckets = 64;
            checkPlan(keys, functions, true);
            session.bucketedAggMaxGroupKeys = 1000;
            checkPlan(keys, functions, false);
            session.bucketedAggMaxGroupKeys = 0;
            session.bucketedAggMinInputRows = ROWS + 1;
            checkPlan(keys, functions, false);
            session.bucketedAggMinInputRows = 0;
            session.enableAdaptiveBucketedAgg = false;
            checkPlan(keys, functions, false);
            checkPlan("ip, v", "count(*)", false);
            checkPlan("ip", "sum(v)", true);
        } finally {
            connectContext.setSessionVariable(saved);
            FeConstants.enableInternalSchemaDb = internalDb;
        }
    }

    @Test
    void testUnestimatedStringCount() throws Exception {
        boolean internalDb = FeConstants.enableInternalSchemaDb;
        SessionVariable saved = connectContext.getSessionVariable();
        SessionVariable session = new SessionVariable();
        try {
            FeConstants.enableInternalSchemaDb = true;
            connectContext.setSessionVariable(session);
            session.setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
            session.setBeNumberForTest(1);
            session.parallelPipelineTaskNum = 8;
            session.enableStats = true;
            checkPlan("url", "count(*)", true);
            checkPlan("1, url", "count(*)", true);
            checkPlan("s", "count(*)", false);
            checkPlan("url", "sum(v)", false);
            session.bucketedAggHighCardThreshold = 0.1;
            checkPlan("url", "count(*)", false);
            session.bucketedAggHighCardThreshold = SessionVariable.DEFAULT_BUCKETED_AGG_HIGH_CARD_THRESHOLD;
            session.bucketedAggMaxGroupKeys = 1000;
            checkPlan("url", "count(*)", false);
        } finally {
            connectContext.setSessionVariable(saved);
            FeConstants.enableInternalSchemaDb = internalDb;
        }
    }

    private void checkPlan(String keys, String functions, boolean bucketed) throws Exception {
        String plan = getSQLPlanOrErrorMsg("explain select " + keys + ", " + functions
                + " from events group by " + keys);
        Assertions.assertTrue(plan.contains("VOlapScanNode"), plan);
        Assertions.assertEquals(bucketed, plan.contains("VBUCKETED AGGREGATE"), plan);
    }
}
