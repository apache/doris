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

package org.apache.doris.planner;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TOlapTableIndex;
import org.apache.doris.thrift.TOlapTableIndexSchema;
import org.apache.doris.thrift.TOlapTableSchemaParam;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.thrift.TUniqueKeyUpdateMode;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Checks the index definitions that a load sends to the BE. */
public class OlapTableSinkIndexTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
    }

    @Test
    public void testLoadAfterRenameColumn() throws Exception {
        OlapTable table = createIndexedTable("t_rename");
        copyIndexesOfMetas(table);
        alterTableSync("ALTER TABLE test.t_rename RENAME COLUMN v1 v2");

        assertLoadUsesColumn(table, "v2");
    }

    @Test
    public void testRenameColumnAfterPlanningLoad() throws Exception {
        OlapTable table = createIndexedTable("t_planned");
        copyIndexesOfMetas(table);
        TOlapTableSchemaParam planned = planLoad(table);
        alterTableSync("ALTER TABLE test.t_planned RENAME COLUMN v1 v2");

        // The columns in the plan have the old name too.
        assertIndexesUseColumn(planned, table, "v1", table.getColumn("v2").getUniqueId());
        assertLoadUsesColumn(table, "v2");
    }

    @Test
    public void testLoadAfterReadingOldColumnNameFromImage() throws Exception {
        OlapTable table = createIndexedTable("t_image");
        alterTableSync("ALTER TABLE test.t_image RENAME COLUMN v1 v2");
        // Older versions saved the old column name in the index metas.
        copyIndexesOfMetas(table);
        table.getIndexIdToMeta().values().forEach(meta ->
                meta.getIndexes().forEach(index -> index.setColumns(Collections.singletonList("v1"))));

        assertLoadUsesColumn(copy(table, OlapTable.class), "v2");
    }

    @Test
    public void testImageKeepsNewIndexWithSameName() throws Exception {
        OlapTable table = createIndexedTable("t_new_index");
        copyIndexesOfMetas(table);
        long rollupId = table.getIndexIdByName("r1");
        table.getIndexMetaByIndexId(rollupId).getIndexes().get(0).setIndexId(12345);

        OlapTable loaded = copy(table, OlapTable.class);
        Assertions.assertEquals(12345, loaded.getIndexMetaByIndexId(rollupId).getIndexes().get(0).getIndexId());
    }

    // Creates a table with an index on v1. Rollup r1 has the index too, and r2 has none.
    private OlapTable createIndexedTable(String name) throws Exception {
        createTable("CREATE TABLE test." + name + " (k1 INT, k2 INT, v1 VARCHAR(20)) DUPLICATE KEY(k1, k2) "
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1 ROLLUP (r1 (k2, k1, v1), r2 (k2, k1)) "
                + "PROPERTIES ('replication_num' = '1')");
        alterTableSync("ALTER TABLE test." + name + " ADD INDEX idx_v1 (v1) USING INVERTED");
        OlapTable table = (OlapTable) getDatabase().getTableOrMetaException(name);
        table.getIndexMetaByIndexId(table.getIndexIdByName("r2")).setIndexes(null);
        return table;
    }

    // Gives each index meta its own Index objects, as reading an image does.
    private void copyIndexesOfMetas(OlapTable table) {
        table.getIndexIdToMeta().values().forEach(meta -> meta.setIndexes(meta.getIndexes().stream()
                .map(index -> copy(index, Index.class)).collect(Collectors.toList())));
    }

    private <T> T copy(T object, Class<T> clazz) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(object), clazz);
    }

    private TOlapTableSchemaParam planLoad(OlapTable table) throws Exception {
        OlapTableSink sink = new OlapTableSink(table, new TupleDescriptor(new TupleId(0)), null);
        sink.init(new TUniqueId(0, 0), 1, getDatabase().getId(), 10, 1, false, false, 10,
                TUniqueKeyUpdateMode.UPSERT, null, null);
        return sink.toThrift().getOlapTableSink().getSchema();
    }

    private void assertLoadUsesColumn(OlapTable table, String column) throws Exception {
        assertIndexesUseColumn(planLoad(table), table, column, table.getColumn(column).getUniqueId());
    }

    private void assertIndexesUseColumn(TOlapTableSchemaParam schema, OlapTable table, String column, int uniqueId) {
        Map<Long, List<TOlapTableIndex>> indexes = schema.getIndexes().stream()
                .collect(Collectors.toMap(TOlapTableIndexSchema::getId, TOlapTableIndexSchema::getIndexesDesc));
        for (long indexId : new long[] {table.getBaseIndexId(), table.getIndexIdByName("r1")}) {
            Assertions.assertEquals(1, indexes.get(indexId).size());
            TOlapTableIndex index = indexes.get(indexId).get(0);
            Assertions.assertEquals(Collections.singletonList(column), index.getColumns());
            Assertions.assertEquals(Collections.singletonList(uniqueId), index.getColumnUniqueIds());
        }
        Assertions.assertTrue(indexes.get(table.getIndexIdByName("r2")).isEmpty());
    }

    private Database getDatabase() throws Exception {
        return Env.getCurrentInternalCatalog().getDbOrMetaException("test");
    }
}
