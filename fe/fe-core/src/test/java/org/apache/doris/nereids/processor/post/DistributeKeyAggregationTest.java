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

package org.apache.doris.nereids.processor.post;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.common.FeConstants;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.statistics.cache.StatisticsCache;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.utframe.TestWithFeService;

import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

class DistributeKeyAggregationTest extends TestWithFeService {
    private static final String QUERY = "explain select region, sum(v), count(*), avg(v), count(distinct uid)"
            + " from events group by region order by count(*) desc limit 10";
    private static final String LOCAL_COUNT = "multi_distinct_count_distribute_key(";

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabaseAndUse("test_bucket_count");
        createTable("create table events(uid bigint not null, region int not null, v smallint not null) "
                + "duplicate key(uid, region) distributed by hash(uid) buckets 32 "
                + "properties ('replication_num'='1')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test_bucket_count")
                .getTableOrMetaException("events");
        for (Partition partition : table.getPartitions()) {
            partition.getBaseIndex().setRowCount(10000000);
            partition.getBaseIndex().setRowCountReported(true);
        }
        SessionVariable session = connectContext.getSessionVariable();
        session.setDisableNereidsRules("PRUNE_EMPTY_PARTITION");
        session.parallelPipelineTaskNum = 8;
        session.enableStats = true;
        StatisticsCache cache = Env.getCurrentEnv().getStatisticsCache();
        StatisticsCache.OlapTableStatistics ids = cache.getOlapTableStats(table, table.getBaseIndexId());
        Map<String, Integer> ndv = Map.of("uid", 2000000, "region", 80, "v", 32);
        for (Map.Entry<String, Integer> entry : ndv.entrySet()) {
            int width = table.getColumn(entry.getKey()).getType().getSlotSize();
            cache.updateColStatsCache(ids.catalogId, ids.schemaId, table.getId(), -1, entry.getKey(),
                    new ColumnStatisticBuilder(10000000).setNdv(entry.getValue()).setNumNulls(0)
                            .setAvgSizeByte(width).setDataSize(10000000L * width).setIsUnknown(false).build());
        }
    }

    @Test
    void testOnlyUseDisjointPartialCounts() throws Exception {
        boolean internalDb = FeConstants.enableInternalSchemaDb;
        SessionVariable session = connectContext.getSessionVariable();
        int savedPhase = session.aggPhase;
        boolean savedSpill = session.enableSpill;
        try {
            FeConstants.enableInternalSchemaDb = true;
            String plan = getSQLPlanOrErrorMsg(QUERY);
            Assertions.assertTrue(plan.contains("partial_" + LOCAL_COUNT), plan);
            Assertions.assertEquals(2, StringUtils.countMatches(plan, LOCAL_COUNT), plan);
            Assertions.assertEquals(2, StringUtils.countMatches(plan, "VAGGREGATE"), plan);
            Assertions.assertFalse(plan.contains("STREAMING"), plan);
            checkFallback(QUERY.replace("distinct uid", "distinct v"));
            checkFallback(QUERY.replace("distinct uid", "distinct uid % 5"));
            session.enableSpill = true;
            checkFallback(QUERY);
            session.enableSpill = false;
            session.setAggPhase(3);
            checkFallback(QUERY);
        } finally {
            FeConstants.enableInternalSchemaDb = internalDb;
            session.enableSpill = savedSpill;
            session.setAggPhase(savedPhase);
        }
    }

    private void checkFallback(String query) throws Exception {
        String plan = getSQLPlanOrErrorMsg(query);
        Assertions.assertTrue(plan.contains("VOlapScanNode"), plan);
        Assertions.assertFalse(plan.contains(LOCAL_COUNT), plan);
    }
}
