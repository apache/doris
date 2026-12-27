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
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.task.PushTask;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TOlapTableIndex;
import org.apache.doris.thrift.TPushReq;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class DeleteJobPushTaskTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
    }

    @Test
    public void testPushTaskSendsRenamedIndexColumn() throws Exception {
        createTable("CREATE TABLE test.t_rename (k1 INT, v1 VARCHAR(20), INDEX idx_v1 (v1) USING INVERTED) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        OlapTable table = getTable("t_rename");
        separateIndexObjects(table);
        alterTableSync("ALTER TABLE test.t_rename RENAME COLUMN v1 v2");

        assertOnlyIndex(table, table.getBaseIndexId(), "v2", pushRequests(table));
    }

    @Test
    public void testPushTaskSendsRenamedIndexColumnOfRollup() throws Exception {
        createTable("CREATE TABLE test.t_rollup (k1 INT, k2 INT, v1 VARCHAR(20)) DUPLICATE KEY(k1, k2) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 ROLLUP (r1 (k2, k1, v1), r2 (k2, k1)) "
                + "PROPERTIES ('replication_num' = '1')");
        alterTableSync("ALTER TABLE test.t_rollup ADD INDEX idx_v1 (v1) USING INVERTED");
        OlapTable table = getTable("t_rollup");
        table.getIndexMetaByIndexId(table.getIndexIdByName("r2")).setIndexes(null);
        separateIndexObjects(table);
        alterTableSync("ALTER TABLE test.t_rollup RENAME COLUMN v1 v2");

        Map<Long, TPushReq> requests = pushRequests(table);
        assertOnlyIndex(table, table.getBaseIndexId(), "v2", requests);
        assertOnlyIndex(table, table.getIndexIdByName("r1"), "v2", requests);
        // A rollup without indexes must not get the table's.
        Assertions.assertTrue(requests.get(table.getIndexIdByName("r2")).getIndexList().isEmpty());
    }

    @Test
    public void testPushTaskKeepsIndexColumnsAfterDispatch() throws Exception {
        createTable("CREATE TABLE test.t_swap (k1 INT, a INT, b INT, INDEX idx_b (b) USING INVERTED) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
        OlapTable table = getTable("t_swap");
        int indexedColumn = table.getColumn("b").getUniqueId();

        // The columns were captured before these changes, so the index must still name b.
        TOlapTableIndex index = pushRequests(table, "ALTER TABLE test.t_swap RENAME COLUMN a tmp",
                "ALTER TABLE test.t_swap RENAME COLUMN b a").get(table.getBaseIndexId()).getIndexList().get(0);
        Assertions.assertEquals(Collections.singletonList("b"), index.getColumns());
        Assertions.assertEquals(Collections.singletonList(indexedColumn), index.getColumnUniqueIds());
    }

    @Test
    public void testPushTaskMarksBloomFilterColumns() throws Exception {
        createTable("CREATE TABLE test.t_bf (k1 INT, v1 VARCHAR(20), v2 VARCHAR(20)) "
                + "DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1 "
                + "PROPERTIES ('replication_num' = '1', 'bloom_filter_columns' = 'v1')");

        OlapTable table = getTable("t_bf");
        Map<String, Boolean> bloomFilterColumns = pushRequests(table).get(table.getBaseIndexId()).getColumnsDesc()
                .stream()
                .collect(Collectors.toMap(TColumn::getColumnName, TColumn::isIsBloomFilterColumn));
        Assertions.assertTrue(bloomFilterColumns.get("v1"));
        Assertions.assertFalse(bloomFilterColumns.get("v2"));
    }

    private OlapTable getTable(String name) throws Exception {
        return (OlapTable) getDatabase().getTableOrMetaException(name);
    }

    private Database getDatabase() throws Exception {
        return Env.getCurrentInternalCatalog().getDbOrMetaException("test");
    }

    // Loading an image gives the table and each index meta separate Index objects.
    private void separateIndexObjects(OlapTable table) {
        table.getIndexIdToMeta().values().forEach(meta -> meta.setIndexes(meta.getIndexes().stream()
                .map(index -> GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(index), Index.class))
                .collect(Collectors.toList())));
    }

    private void assertOnlyIndex(OlapTable table, long indexId, String column, Map<Long, TPushReq> requests) {
        List<TOlapTableIndex> indexes = requests.get(indexId).getIndexList();
        Assertions.assertEquals(1, indexes.size());
        Assertions.assertEquals(Collections.singletonList(column), indexes.get(0).getColumns());
        int uniqueId = table.getIndexMetaByIndexId(indexId).getColumnByName(column).getUniqueId();
        Assertions.assertEquals(Collections.singletonList(uniqueId), indexes.get(0).getColumnUniqueIds());
    }

    // Dispatches a DELETE on k1, runs the statements, and returns the request for each index's only replica.
    private Map<Long, TPushReq> pushRequests(OlapTable table, String... statementsAfterDispatch) throws Exception {
        Predicate condition = new BinaryPredicate(BinaryPredicate.Operator.EQ,
                new SlotRef(null, "k1"), new IntLiteral(1));
        DeleteJob job = DeleteJob.newBuilder().buildWithNereids(new DeleteJob.BuildParams(getDatabase(), table,
                Collections.emptyList(), Lists.newArrayList(table.getPartitions()),
                Collections.singletonList(condition)));
        try {
            job.dispatch();
            for (String statement : statementsAfterDispatch) {
                alterTableSync(statement);
            }
            Set<PushTask> tasks = Deencapsulation.getField(job, "pushTasks");
            return tasks.stream().collect(Collectors.toMap(PushTask::getIndexId, PushTask::toThrift));
        } finally {
            job.cleanUp();
        }
    }
}
