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

package org.apache.doris.alter;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/** A rollup must have only the indexes whose column it has. In these tests, r1 has column v1 and r2 does not. */
public class RollupIndexTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("test");
    }

    @Test
    public void testAddIndex() throws Exception {
        OlapTable table = createTableWithRollups("t_add_index", "");
        alterTable(table, "ADD INDEX idx_v1 (v1) USING INVERTED");

        assertIndexes(table);
    }

    @Test
    public void testAddColumnToTableWithIndex() throws Exception {
        OlapTable table = createTableWithRollups("t_add_column", ", INDEX idx_v1 (v1) USING INVERTED");
        alterTable(table, "ADD COLUMN v2 INT");

        assertIndexes(table);
    }

    @Test
    public void testAddColumnToRollup() throws Exception {
        OlapTable table = createTableWithRollups("t_rollup_column", "");
        alterTable(table, "ADD INDEX idx_v1 (v1) USING INVERTED");
        alterTable(table, "ADD COLUMN v2 INT TO r2");
        alterTable(table, "ADD INDEX idx_v2 (v2) USING INVERTED");
        Assertions.assertEquals(List.of("idx_v1"), indexNames(table, "r1"));
        Assertions.assertEquals(List.of("idx_v2"), indexNames(table, "r2"));
    }

    @Test
    public void testAddIndexThatRewritesData() throws Exception {
        OlapTable table = createTableWithRollups("t_rewrite", "");
        alterTable(table, "ADD INDEX idx_v1 (v1) USING NGRAM_BF "
                + "PROPERTIES ('gram_size' = '3', 'bf_size' = '256')");

        assertIndexes(table);
    }

    @Test
    public void testTableOfOlderVersionIsCorrectedWithNewSchemaVersion() throws Exception {
        OlapTable table = createTableWithRollups("t_older_version", "");
        alterTable(table, "ADD INDEX idx_v1 (v1) USING INVERTED");
        // Older versions gave every rollup all indexes of the table.
        MaterializedIndexMeta rollup = table.getIndexMetaByIndexId(table.getIndexIdByName("r2"));
        Deencapsulation.setField(rollup, "indexes", table.getCopiedIndexes());

        // Reading the table does not change the indexes, because rowsets of one schema version must be alike.
        Assertions.assertEquals(List.of("idx_v1"), indexNames(copy(table, OlapTable.class), "r2"));
        int schemaVersion = rollup.getSchemaVersion();
        alterTable(table, "ADD COLUMN v2 INT");
        Assertions.assertEquals(schemaVersion + 1, rollup.getSchemaVersion());
        assertIndexes(table);
    }

    @Test
    public void testRewriteAfterRenameKeepsIndexes() throws Exception {
        OlapTable table = createTableWithRollups("t_rename",
                ", INDEX idx_v1 (v1) USING INVERTED, INDEX idx_k2 (k2) USING INVERTED");
        alterTable(table, "ADD COLUMN v2 INT");
        // After an image is read, the base index has its own copies of the table's indexes.
        Deencapsulation.setField(table.getBaseIndexMeta(), "indexes", table.getIndexes().stream()
                .map(index -> copy(index, Index.class)).collect(Collectors.toList()));
        alterTable(table, "RENAME COLUMN v1 w1");
        alterTable(table, "MODIFY COLUMN v2 BIGINT");

        Assertions.assertEquals(List.of("idx_v1", "idx_k2"), indexNames(table, table.getName()));
    }

    private <T> T copy(T object, Class<T> clazz) {
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(object), clazz);
    }

    private void alterTable(OlapTable table, String operation) throws Exception {
        alterTableSync("ALTER TABLE test." + table.getName() + " " + operation);
        // Some operations rewrite the data in a background job.
        for (int i = 0; i < 300 && table.getState() != OlapTable.OlapTableState.NORMAL; i++) {
            Thread.sleep(100);
        }
        Assertions.assertEquals(OlapTable.OlapTableState.NORMAL, table.getState());
    }

    private OlapTable createTableWithRollups(String name, String index) throws Exception {
        createTable("CREATE TABLE test." + name + " (k1 INT, k2 INT, v1 VARCHAR(20)" + index + ") "
                + "DUPLICATE KEY(k1, k2) DISTRIBUTED BY HASH(k1) BUCKETS 1 ROLLUP (r1 (k2, k1, v1), r2 (k2, k1)) "
                + "PROPERTIES ('replication_num' = '1')");
        return (OlapTable) Env.getCurrentInternalCatalog().getDbOrMetaException("test").getTableOrMetaException(name);
    }

    private void assertIndexes(OlapTable table) {
        Assertions.assertEquals(List.of("idx_v1"), indexNames(table, table.getName()));
        Assertions.assertEquals(List.of("idx_v1"), indexNames(table, "r1"));
        Assertions.assertEquals(Collections.emptyList(), indexNames(table, "r2"));
    }

    private List<String> indexNames(OlapTable table, String index) {
        return table.getIndexMetaByIndexId(table.getIndexIdByName(index)).getIndexes().stream()
                .map(Index::getIndexName).collect(Collectors.toList());
    }
}
