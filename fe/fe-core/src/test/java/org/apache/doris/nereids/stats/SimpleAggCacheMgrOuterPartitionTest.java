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

package org.apache.doris.nereids.stats;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.statistics.repository.ResultRow;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.MoreExecutors;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

class SimpleAggCacheMgrOuterPartitionTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
        // Partitions are declared out of order on purpose.
        createTable("CREATE TABLE test.date_tbl (d DATE NOT NULL, v INT NOT NULL)\n"
                + "DUPLICATE KEY(d)\n"
                + "PARTITION BY RANGE(d) (\n"
                + "  PARTITION p3 VALUES [('2025-01-03'), ('2025-01-04')),\n"
                + "  PARTITION p1 VALUES [('2025-01-01'), ('2025-01-02')),\n"
                + "  PARTITION p2 VALUES [('2025-01-02'), ('2025-01-03'))\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(d) BUCKETS 1\n"
                + "PROPERTIES('replication_num' = '1');");
        createTable("CREATE TABLE test.int_tbl (k INT NOT NULL)\n"
                + "DUPLICATE KEY(k)\n"
                + "PARTITION BY RANGE(k) (\n"
                + "  PARTITION p1 VALUES LESS THAN ('10'),\n"
                + "  PARTITION p2 VALUES LESS THAN ('20'),\n"
                + "  PARTITION p3 VALUES LESS THAN (MAXVALUE)\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                + "PROPERTIES('replication_num' = '1');");
        createTable("CREATE TABLE test.two_tbl (k INT NOT NULL)\n"
                + "DUPLICATE KEY(k)\n"
                + "PARTITION BY RANGE(k) (\n"
                + "  PARTITION p1 VALUES LESS THAN ('10'),\n"
                + "  PARTITION p2 VALUES LESS THAN ('20')\n"
                + ")\n"
                + "DISTRIBUTED BY HASH(k) BUCKETS 1\n"
                + "PROPERTIES('replication_num' = '1');");
    }

    private OlapTable table(String name) throws Exception {
        return (OlapTable) Env.getCurrentInternalCatalog()
                .getDbOrMetaException("test").getTableOrMetaException(name);
    }

    private Optional<SimpleAggCacheMgr.OuterPartitions> find(String tableName, String column) throws Exception {
        OlapTable table = table(tableName);
        return SimpleAggCacheMgr.findOuterPartitions(table, table.getColumn(column));
    }

    @Test
    void testDatePartitionKey() throws Exception {
        OlapTable table = table("date_tbl");
        String sql = SimpleAggCacheMgr.genOuterPartitionsMinMaxSql(table.getFullQualifiers(),
                table.getColumn("d"), find("date_tbl", "d").get());
        Assertions.assertTrue(sql.endsWith("PARTITION (`p1`, `p3`)"
                + " HAVING min(`d`) < '2025-01-02' AND max(`d`) >= '2025-01-03'"), sql);
    }

    @Test
    void testIntegerPartitionKey() throws Exception {
        OlapTable table = table("int_tbl");
        String sql = SimpleAggCacheMgr.genOuterPartitionsMinMaxSql(table.getFullQualifiers(),
                table.getColumn("k"), find("int_tbl", "k").get());
        Assertions.assertTrue(sql.endsWith("PARTITION (`p1`, `p3`) HAVING min(`k`) < 10 AND max(`k`) >= 20"), sql);
    }

    @Test
    void testNotApplicable() throws Exception {
        // not the partition key
        Assertions.assertFalse(find("date_tbl", "v").isPresent());
        // fewer than three partitions
        Assertions.assertFalse(find("two_tbl", "k").isPresent());
    }

    @Test
    void testOnlyOuterPartitionsQueriedWhenBothHaveValues() throws Exception {
        List<String> sqls = load(true);
        Assertions.assertEquals(1, sqls.size());
        Assertions.assertTrue(sqls.get(0).contains("PARTITION (`p1`, `p3`)"), sqls.get(0));
    }

    @Test
    void testFallBackToFullScan() throws Exception {
        List<String> sqls = load(false);
        Assertions.assertEquals(2, sqls.size());
        Assertions.assertFalse(sqls.get(1).contains("PARTITION"), sqls.get(1));
    }

    // Loads MIN/MAX of date_tbl.d on the current thread and returns the internal SQL which was run.
    private List<String> load(boolean probeReturnsRow) throws Exception {
        OlapTable table = table("date_tbl");
        List<String> sqls = new ArrayList<>();
        ResultRow row = new ResultRow(ImmutableList.of("2025-01-01", "2025-01-03"));
        SimpleAggCacheMgr mgr = SimpleAggCacheMgr.createForTest(MoreExecutors.newDirectExecutorService());
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                (executor, context) -> {
                    String sql = (String) context.arguments().get(1);
                    sqls.add(sql);
                    boolean empty = sql.contains("PARTITION") && !probeReturnsRow;
                    Mockito.when(executor.executeInternalQuery())
                            .thenReturn(empty ? ImmutableList.of() : ImmutableList.of(row));
                })) {
            Optional<SimpleAggCacheMgr.ColumnMinMax> minMax = mgr.getStats(
                    new SimpleAggCacheMgr.ColumnMinMaxKey(table.getId(), "d"),
                    table.getVisibleVersionTime(), () -> {
                        try {
                            return table.getVisibleVersion();
                        } catch (Exception e) {
                            throw new IllegalStateException(e);
                        }
                    });
            Assertions.assertEquals("2025-01-03", minMax.get().maxValue());
        }
        return sqls;
    }
}
