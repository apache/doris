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

package org.apache.doris.load;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.Predicate;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.task.PushTask;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TPushReq;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class DeleteJobPushTaskTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
    }

    @Test
    public void testPushTaskMarksBloomFilterColumns() throws Exception {
        createTable("CREATE TABLE test.t_bf (k1 INT, v1 VARCHAR(20), v2 VARCHAR(20)) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'bloom_filter_columns' = 'v1')");
        Map<Long, TPushReq> requests = dispatch("t_bf");
        Assertions.assertEquals(1, requests.size());
        Map<String, Boolean> bloomFilterColumns = requests.values().iterator().next().getColumnsDesc().stream()
                .collect(Collectors.toMap(TColumn::getColumnName, TColumn::isIsBloomFilterColumn));
        Assertions.assertTrue(bloomFilterColumns.get("v1"));
        Assertions.assertFalse(bloomFilterColumns.get("v2"));
    }

    @Test
    public void testRollupUsesLoadSchemaVersion() throws Exception {
        createTable("CREATE TABLE test.t_rollup (k1 INT, k2 INT, v INT) "
                + "DUPLICATE KEY(k1, k2) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "ROLLUP (r1 (k2, k1)) PROPERTIES ('replication_num' = '1')");
        OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test")
                .getTableOrMetaException("t_rollup");
        // A rollup created after base schema changes starts its own version counter at zero.
        table.getBaseIndexMeta().setSchemaVersion(4);
        long rollupId = table.getIndexIdByName("r1");
        Assertions.assertEquals(0, table.getIndexMetaByIndexId(rollupId).getSchemaVersion());

        Map<Long, TPushReq> requests = dispatch("t_rollup");
        Assertions.assertEquals(4, requests.get(table.getBaseIndexId()).getSchemaVersion());
        TPushReq rollup = requests.get(rollupId);
        Assertions.assertEquals(4, rollup.getSchemaVersion());
        Assertions.assertEquals("k2", rollup.getColumnsDesc().get(0).getColumnName());
    }

    private Map<Long, TPushReq> dispatch(String tableName) throws Exception {
        Database database = Env.getCurrentInternalCatalog().getDbOrMetaException("test");
        OlapTable table = (OlapTable) database.getTableOrMetaException(tableName);
        Predicate condition = new BinaryPredicate(BinaryPredicate.Operator.EQ,
                new SlotRef(null, "k1"), new IntLiteral(1));
        DeleteJob job = DeleteJob.newBuilder().buildWithNereids(new DeleteJob.BuildParams(database, table,
                Collections.emptyList(), Lists.newArrayList(table.getPartitions()),
                Collections.singletonList(condition)));
        try {
            job.dispatch();
            Set<PushTask> tasks = Deencapsulation.getField(job, "pushTasks");
            return tasks.stream().collect(Collectors.toMap(PushTask::getIndexId, PushTask::toThrift));
        } finally {
            job.cleanUp();
        }
    }
}
