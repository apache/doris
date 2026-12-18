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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ExceptionChecker;
import org.apache.doris.common.FeConstants;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

public class ChangelogRollupSchemaChangeTest extends TestWithFeService {

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        Config.enable_feature_changelog = true;
        createDatabase("test_changelog_rollup");
    }

    private List<String> getVisibleColumnNames(OlapTable table, String indexName) {
        long indexId = table.getIndexIdByName(indexName);
        return table.getSchemaByIndexId(indexId, false).stream()
                .map(Column::getName)
                .collect(Collectors.toList());
    }

    private List<String> getChangelogColumnNames(OlapTable table) {
        return table.getChangelogIndexMeta().getSchema(true).stream()
                .map(Column::getName)
                .collect(Collectors.toList());
    }

    @Test
    public void testDropColumnFromRollupPreservesChangelogSchema() throws Exception {
        createTable("CREATE TABLE test_changelog_rollup.mow_drop_rollup (\n"
                + "    k1 INT,\n"
                + "    k2 INT,\n"
                + "    v1 INT,\n"
                + "    v2 VARCHAR(32)\n"
                + ") UNIQUE KEY(k1, k2)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "ROLLUP (\n"
                + "    r1(k2, k1, v1, v2)\n"
                + ")\n"
                + "PROPERTIES (\n"
                + "    'replication_num' = '1',\n"
                + "    'enable_unique_key_merge_on_write' = 'true',\n"
                + "    'changelog.enable' = 'true',\n"
                + "    'changelog.need_historical_value' = 'true'\n"
                + ");");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test_changelog_rollup");
        OlapTable table = (OlapTable) db.getTableOrMetaException("mow_drop_rollup", Table.TableType.OLAP);

        // Dropping v2 only from rollup r1 must NOT remove v2 / __BEFORE_v2__ from base changelog schema.
        alterTableSync("ALTER TABLE test_changelog_rollup.mow_drop_rollup DROP COLUMN v2 FROM r1");

        table.readLock();
        try {
            Assertions.assertEquals(Lists.newArrayList("k1", "k2", "v1", "v2"),
                    getVisibleColumnNames(table, "mow_drop_rollup"));
            Assertions.assertEquals(Lists.newArrayList("k2", "k1", "v1"),
                    getVisibleColumnNames(table, "r1"));
            Assertions.assertEquals(Lists.newArrayList(
                    "k1", "k2", "v1", "v2",
                    Column.generateBeforeColName("v1"), Column.generateBeforeColName("v2"),
                    Column.CHANGELOG_TSO_COL, Column.CHANGELOG_LSN_COL, Column.CHANGELOG_OP_COL),
                    getChangelogColumnNames(table));
        } finally {
            table.readUnlock();
        }

        // Subsequent drop of v2 from base table (now absent from r1) must succeed and remove v2 from changelog.
        alterTableSync("ALTER TABLE test_changelog_rollup.mow_drop_rollup DROP COLUMN v2");

        table.readLock();
        try {
            Assertions.assertEquals(Lists.newArrayList("k1", "k2", "v1"),
                    getVisibleColumnNames(table, "mow_drop_rollup"));
            Assertions.assertEquals(Lists.newArrayList(
                    "k1", "k2", "v1",
                    Column.generateBeforeColName("v1"),
                    Column.CHANGELOG_TSO_COL, Column.CHANGELOG_LSN_COL, Column.CHANGELOG_OP_COL),
                    getChangelogColumnNames(table));
        } finally {
            table.readUnlock();
        }

        // Single-statement drop from rollup followed by drop from base table must also succeed atomically.
        alterTableSync("ALTER TABLE test_changelog_rollup.mow_drop_rollup ADD COLUMN v3 INT TO r1");
        alterTableSync("ALTER TABLE test_changelog_rollup.mow_drop_rollup DROP COLUMN v3 FROM r1, DROP COLUMN v3");

        table.readLock();
        try {
            Assertions.assertEquals(Lists.newArrayList("k1", "k2", "v1"),
                    getVisibleColumnNames(table, "mow_drop_rollup"));
            Assertions.assertEquals(Lists.newArrayList("k2", "k1", "v1"),
                    getVisibleColumnNames(table, "r1"));
            Assertions.assertEquals(Lists.newArrayList(
                    "k1", "k2", "v1",
                    Column.generateBeforeColName("v1"),
                    Column.CHANGELOG_TSO_COL, Column.CHANGELOG_LSN_COL, Column.CHANGELOG_OP_COL),
                    getChangelogColumnNames(table));
        } finally {
            table.readUnlock();
        }
    }

    @Test
    public void testDupTableRollupDropValueAndRejectKeyColumn() throws Exception {
        createTable("CREATE TABLE test_changelog_rollup.dup_drop_rollup (\n"
                + "    k1 INT,\n"
                + "    k2 INT,\n"
                + "    v1 INT,\n"
                + "    v2 VARCHAR(16)\n"
                + ") DUPLICATE KEY(k1, k2)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "ROLLUP (\n"
                + "    r1(k2, k1, v1, v2)\n"
                + ")\n"
                + "PROPERTIES (\n"
                + "    'replication_num' = '1',\n"
                + "    'changelog.enable' = 'true'\n"
                + ");");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test_changelog_rollup");
        OlapTable table = (OlapTable) db.getTableOrMetaException("dup_drop_rollup", Table.TableType.OLAP);

        alterTableSync("ALTER TABLE test_changelog_rollup.dup_drop_rollup DROP COLUMN v2 FROM r1");
        table.readLock();
        try {
            Assertions.assertEquals(Lists.newArrayList("k1", "k2", "v1", "v2"),
                    getVisibleColumnNames(table, "dup_drop_rollup"));
            Assertions.assertEquals(Lists.newArrayList("k2", "k1", "v1"),
                    getVisibleColumnNames(table, "r1"));
            Assertions.assertTrue(getChangelogColumnNames(table).contains("v2"));
        } finally {
            table.readUnlock();
        }

        // Dropping a key column from rollup requires heavy schema change and must be rejected on changelog tables.
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "table with changelog only support light schema change,drop column: k2",
                () -> alterTableSync("ALTER TABLE test_changelog_rollup.dup_drop_rollup DROP COLUMN k2 FROM r1"));
    }

    @Test
    public void testAddColumnToMultipleRollupsInSingleStatement() throws Exception {
        createTable("CREATE TABLE test_changelog_rollup.mow_multi_rollup (\n"
                + "    k1 INT,\n"
                + "    k2 INT,\n"
                + "    k3 INT,\n"
                + "    v1 INT\n"
                + ") UNIQUE KEY(k1, k2, k3)\n"
                + "DISTRIBUTED BY HASH(k1) BUCKETS 1\n"
                + "ROLLUP (\n"
                + "    r1(k2, k1, k3, v1),\n"
                + "    r2(k3, k1, k2, v1)\n"
                + ")\n"
                + "PROPERTIES (\n"
                + "    'replication_num' = '1',\n"
                + "    'enable_unique_key_merge_on_write' = 'true',\n"
                + "    'changelog.enable' = 'true',\n"
                + "    'changelog.need_historical_value' = 'true'\n"
                + ");");

        Database db = Env.getCurrentInternalCatalog().getDbOrMetaException("test_changelog_rollup");
        OlapTable table = (OlapTable) db.getTableOrMetaException("mow_multi_rollup", Table.TableType.OLAP);

        alterTableSync("ALTER TABLE test_changelog_rollup.mow_multi_rollup "
                + "ADD COLUMN v3 INT TO r1, ADD COLUMN v3 INT TO r2");

        table.readLock();
        try {
            Assertions.assertEquals(Lists.newArrayList("k1", "k2", "k3", "v1", "v3"),
                    getVisibleColumnNames(table, "mow_multi_rollup"));
            Assertions.assertEquals(Lists.newArrayList("k2", "k1", "k3", "v1", "v3"),
                    getVisibleColumnNames(table, "r1"));
            Assertions.assertEquals(Lists.newArrayList("k3", "k1", "k2", "v1", "v3"),
                    getVisibleColumnNames(table, "r2"));
            Assertions.assertEquals(Lists.newArrayList(
                    "k1", "k2", "k3", "v1", "v3",
                    Column.generateBeforeColName("v1"), Column.generateBeforeColName("v3"),
                    Column.CHANGELOG_TSO_COL, Column.CHANGELOG_LSN_COL, Column.CHANGELOG_OP_COL),
                    getChangelogColumnNames(table));
        } finally {
            table.readUnlock();
        }

        // Overlapping multi-column clauses across two rollups must also deduplicate in changelog schema.
        alterTableSync("ALTER TABLE test_changelog_rollup.mow_multi_rollup "
                + "ADD COLUMN (v4 INT, v5 VARCHAR(16)) TO r1, ADD COLUMN (v4 INT, v6 INT) TO r2");

        table.readLock();
        try {
            Assertions.assertEquals(Lists.newArrayList("k1", "k2", "k3", "v1", "v3", "v4", "v5", "v6"),
                    getVisibleColumnNames(table, "mow_multi_rollup"));
            Assertions.assertEquals(Lists.newArrayList("k2", "k1", "k3", "v1", "v3", "v4", "v5"),
                    getVisibleColumnNames(table, "r1"));
            Assertions.assertEquals(Lists.newArrayList("k3", "k1", "k2", "v1", "v3", "v4", "v6"),
                    getVisibleColumnNames(table, "r2"));
            Assertions.assertEquals(Lists.newArrayList(
                    "k1", "k2", "k3", "v1", "v3", "v4", "v5", "v6",
                    Column.generateBeforeColName("v1"), Column.generateBeforeColName("v3"),
                    Column.generateBeforeColName("v4"), Column.generateBeforeColName("v5"),
                    Column.generateBeforeColName("v6"),
                    Column.CHANGELOG_TSO_COL, Column.CHANGELOG_LSN_COL, Column.CHANGELOG_OP_COL),
                    getChangelogColumnNames(table));
        } finally {
            table.readUnlock();
        }

        // Negative cases: duplicate add to the same rollup or conflicting column definitions across rollups.
        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Repeatedly add column: v7",
                () -> alterTableSync("ALTER TABLE test_changelog_rollup.mow_multi_rollup "
                        + "ADD COLUMN v7 INT TO r1, ADD COLUMN v7 INT TO r1"));

        ExceptionChecker.expectThrowsWithMsg(DdlException.class,
                "Repeatedly add same column with different definition: v8",
                () -> alterTableSync("ALTER TABLE test_changelog_rollup.mow_multi_rollup "
                        + "ADD COLUMN v8 INT TO r1, ADD COLUMN v8 VARCHAR(16) TO r2"));
    }
}
